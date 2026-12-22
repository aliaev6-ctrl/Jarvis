package com.example.data.sync

import com.example.data.local.SyncOperation
import com.example.data.local.SyncQueueEntity
import com.example.data.local.SyncQueueStatus
import com.example.data.repository.JarvisRepository
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.sync.Mutex
import java.util.concurrent.ConcurrentHashMap

enum class SyncStopReason {
    COMPLETED,
    NO_PENDING_TASKS,
    AUTH_MISMATCH,
    SYNC_DISABLED,
    DEFERRED_BUSY
}

data class SyncProcessResult(
    val stoppedReason: SyncStopReason,
    val succeededCount: Int = 0,
    val transientFailureCount: Int = 0,
    val permanentFailureCount: Int = 0,
    val maxAttemptsReachedCount: Int = 0,
    val recoveredStaleCount: Int = 0,
    val hasPendingDueOrFuture: Boolean = false,
    val nextDelayMillis: Long? = null,
    val firstError: Throwable? = null,
    val shouldRetryWork: Boolean = false
)

/**
 * Shared, mutex-protected processor for the persistent Room `sync_queue`.
 *
 * Guarantees:
 * - Strictly isolates execution to the active authenticated `ownerUid`. Stops immediately
 *   on null/mismatched UID without deleting, mutating, or sending another account's tasks.
 * - Never loses a sync signal when the Mutex is busy: records the requested `ownerUid`,
 *   loops inside the active holder if a new signal arrives during execution, and invokes
 *   [onRescheduleRequired] if a signal lands in the unlock window.
 * - Recovers stale `IN_PROGRESS` tasks strictly scoped to `ownerUid` while holding the
 *   process-wide Mutex, preventing duplicate concurrent execution.
 * - Uses atomic `PENDING -> IN_PROGRESS` claim in Room before sending each task.
 * - Moves permanent errors immediately to `FAILED` without retry loops.
 * - Preserves tasks in Room with status `FAILED` once `MAX_SYNC_ATTEMPTS` is reached.
 */
class SyncQueueProcessor(
    private val repository: JarvisRepository,
    private val cloudGateway: SyncCloudGateway,
    private val currentUserUidProvider: () -> String?,
    private val isCloudSyncEnabledProvider: suspend () -> Boolean = { true },
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val mutex: Mutex = sharedMutex,
    private val pendingOwnerRequests: MutableSet<String> = sharedPendingOwnerRequests,
    private val staleInProgressTimeoutMs: Long = DEFAULT_STALE_IN_PROGRESS_TIMEOUT_MS,
    private val maxAttempts: Int = JarvisRepository.MAX_SYNC_ATTEMPTS,
    private val batchLimit: Int = DEFAULT_BATCH_LIMIT,
    private val onRescheduleRequired: ((ownerUid: String) -> Unit)? = null
) {

    suspend fun processQueue(ownerUid: String): SyncProcessResult {
        val expectedUid = ownerUid.trim()
        if (expectedUid.isEmpty()) {
            return SyncProcessResult(stoppedReason = SyncStopReason.AUTH_MISMATCH)
        }

        if (currentUserUidProvider() != expectedUid) {
            return SyncProcessResult(stoppedReason = SyncStopReason.AUTH_MISMATCH)
        }

        if (!isCloudSyncEnabledProvider()) {
            return SyncProcessResult(stoppedReason = SyncStopReason.SYNC_DISABLED)
        }

        // Record the sync signal BEFORE attempting tryLock so no trigger is ever lost.
        pendingOwnerRequests.add(expectedUid)

        if (!mutex.tryLock()) {
            return SyncProcessResult(
                stoppedReason = SyncStopReason.DEFERRED_BUSY,
                hasPendingDueOrFuture = true,
                shouldRetryWork = true
            )
        }

        var totalSucceeded = 0
        var totalTransientFailures = 0
        var totalPermanentFailures = 0
        var totalMaxAttemptsReached = 0
        var totalRecovered = 0
        var firstError: Throwable? = null
        var stoppedReason = SyncStopReason.COMPLETED
        var shouldRetryWork = false
        var hasPending = false
        var nextDelayMs: Long? = null
        var sawAuthMismatch = false
        var sawSyncDisabled = false

        try {
            while (true) {
                if (currentUserUidProvider() != expectedUid) {
                    pendingOwnerRequests.remove(expectedUid)
                    stoppedReason = SyncStopReason.AUTH_MISMATCH
                    sawAuthMismatch = true
                    shouldRetryWork = false
                    break
                }
                if (!isCloudSyncEnabledProvider()) {
                    pendingOwnerRequests.remove(expectedUid)
                    stoppedReason = SyncStopReason.SYNC_DISABLED
                    sawSyncDisabled = true
                    shouldRetryWork = false
                    break
                }

                // Clear the signal for this pass; any new call during this pass re-adds it.
                pendingOwnerRequests.remove(expectedUid)

                val nowStart = clock()
                val staleBefore = nowStart - staleInProgressTimeoutMs
                val recovered = repository.recoverStaleInProgressTasks(
                    ownerUid = expectedUid,
                    staleBeforeMs = staleBefore,
                    nowMs = nowStart
                )
                totalRecovered += recovered

                val passResult = processPendingBatches(expectedUid)
                totalSucceeded += passResult.succeededCount
                totalTransientFailures += passResult.transientFailureCount
                totalPermanentFailures += passResult.permanentFailureCount
                totalMaxAttemptsReached += passResult.maxAttemptsReachedCount
                if (firstError == null) {
                    firstError = passResult.firstError
                }

                when (passResult.stoppedReason) {
                    SyncStopReason.AUTH_MISMATCH -> {
                        pendingOwnerRequests.remove(expectedUid)
                        stoppedReason = SyncStopReason.AUTH_MISMATCH
                        sawAuthMismatch = true
                        shouldRetryWork = false
                        break
                    }
                    SyncStopReason.SYNC_DISABLED -> {
                        pendingOwnerRequests.remove(expectedUid)
                        stoppedReason = SyncStopReason.SYNC_DISABLED
                        sawSyncDisabled = true
                        shouldRetryWork = false
                        break
                    }
                    else -> {
                        stoppedReason = passResult.stoppedReason
                    }
                }

                // If another caller requested sync for this same ownerUid while we worked,
                // run one more pass before releasing the mutex.
                if (pendingOwnerRequests.contains(expectedUid)) {
                    continue
                }

                // Compute remaining PENDING/IN_PROGRESS state for bounded follow-up scheduling.
                val nowEnd = clock()
                val remainingPending = repository.countPendingSyncTasks(expectedUid)
                val nextPendingRetryAt = repository.getNextPendingRetryAt(expectedUid)
                val earliestInProgress = repository.getEarliestInProgressUpdatedAt(expectedUid)

                val pendingDelay = nextPendingRetryAt?.let { (it - nowEnd).coerceAtLeast(0L) }
                val recoveryDelay = earliestInProgress?.let {
                    ((it + staleInProgressTimeoutMs) - nowEnd).coerceAtLeast(MIN_STALE_CHECK_DELAY_MS)
                }

                hasPending = remainingPending > 0 || earliestInProgress != null
                nextDelayMs = listOfNotNull(pendingDelay, recoveryDelay).minOrNull()
                shouldRetryWork = when {
                    totalTransientFailures > 0 && remainingPending > 0 -> true
                    remainingPending > 0 && pendingDelay != null -> true
                    recoveryDelay != null -> true
                    else -> false
                }
                if (stoppedReason == SyncStopReason.NO_PENDING_TASKS && totalSucceeded > 0) {
                    stoppedReason = SyncStopReason.COMPLETED
                }
                break
            }
        } catch (e: CancellationException) {
            throw e
        } finally {
            mutex.unlock()
            // Close the tiny window where another caller added expectedUid between the final
            // contains() check and mutex.unlock().
            if (!sawAuthMismatch &&
                !sawSyncDisabled &&
                pendingOwnerRequests.contains(expectedUid) &&
                currentUserUidProvider() == expectedUid
            ) {
                onRescheduleRequired?.invoke(expectedUid)
            }
        }

        return SyncProcessResult(
            stoppedReason = stoppedReason,
            succeededCount = totalSucceeded,
            transientFailureCount = totalTransientFailures,
            permanentFailureCount = totalPermanentFailures,
            maxAttemptsReachedCount = totalMaxAttemptsReached,
            recoveredStaleCount = totalRecovered,
            hasPendingDueOrFuture = hasPending,
            nextDelayMillis = nextDelayMs,
            firstError = firstError,
            shouldRetryWork = shouldRetryWork
        )
    }

    private suspend fun processPendingBatches(ownerUid: String): SyncProcessResult {
        var succeeded = 0
        var transientFailures = 0
        var permanentFailures = 0
        var maxAttemptsReached = 0
        var firstError: Throwable? = null
        var sawAnyTask = false

        while (true) {
            if (currentUserUidProvider() != ownerUid) {
                return SyncProcessResult(
                    stoppedReason = SyncStopReason.AUTH_MISMATCH,
                    succeededCount = succeeded,
                    transientFailureCount = transientFailures,
                    permanentFailureCount = permanentFailures,
                    maxAttemptsReachedCount = maxAttemptsReached,
                    firstError = firstError
                )
            }
            if (!isCloudSyncEnabledProvider()) {
                return SyncProcessResult(
                    stoppedReason = SyncStopReason.SYNC_DISABLED,
                    succeededCount = succeeded,
                    transientFailureCount = transientFailures,
                    permanentFailureCount = permanentFailures,
                    maxAttemptsReachedCount = maxAttemptsReached,
                    firstError = firstError
                )
            }

            val dueTasks = repository.getDuePendingSyncTasks(
                ownerUid = ownerUid,
                nowMs = clock(),
                limit = batchLimit
            )
            if (dueTasks.isEmpty()) {
                break
            }
            sawAnyTask = true

            var progressedThisBatch = false
            for (task in dueTasks) {
                if (currentUserUidProvider() != ownerUid) {
                    return SyncProcessResult(
                        stoppedReason = SyncStopReason.AUTH_MISMATCH,
                        succeededCount = succeeded,
                        transientFailureCount = transientFailures,
                        permanentFailureCount = permanentFailures,
                        maxAttemptsReachedCount = maxAttemptsReached,
                        firstError = firstError
                    )
                }
                if (!isCloudSyncEnabledProvider()) {
                    return SyncProcessResult(
                        stoppedReason = SyncStopReason.SYNC_DISABLED,
                        succeededCount = succeeded,
                        transientFailureCount = transientFailures,
                        permanentFailureCount = permanentFailures,
                        maxAttemptsReachedCount = maxAttemptsReached,
                        firstError = firstError
                    )
                }

                // Atomic PENDING -> IN_PROGRESS claim prevents concurrent double execution.
                val claimTime = clock()
                if (!repository.claimTaskForExecution(ownerUid, task.id, claimTime)) {
                    continue
                }
                progressedThisBatch = true

                // Re-verify account right before touching the cloud gateway.
                if (currentUserUidProvider() != ownerUid) {
                    return SyncProcessResult(
                        stoppedReason = SyncStopReason.AUTH_MISMATCH,
                        succeededCount = succeeded,
                        transientFailureCount = transientFailures,
                        permanentFailureCount = permanentFailures,
                        maxAttemptsReachedCount = maxAttemptsReached,
                        firstError = firstError
                    )
                }

                val outcome = executeSingleTask(ownerUid, task)
                when (outcome) {
                    SingleTaskOutcome.SUCCEEDED -> succeeded += 1
                    SingleTaskOutcome.TRANSIENT_FAILURE -> {
                        transientFailures += 1
                        if (firstError == null) firstError = lastTaskError
                    }
                    SingleTaskOutcome.PERMANENT_FAILURE -> {
                        permanentFailures += 1
                        if (firstError == null) firstError = lastTaskError
                    }
                    SingleTaskOutcome.MAX_ATTEMPTS_FAILED -> {
                        maxAttemptsReached += 1
                        if (firstError == null) firstError = lastTaskError
                    }
                    SingleTaskOutcome.AUTH_MISMATCH -> {
                        return SyncProcessResult(
                            stoppedReason = SyncStopReason.AUTH_MISMATCH,
                            succeededCount = succeeded,
                            transientFailureCount = transientFailures,
                            permanentFailureCount = permanentFailures,
                            maxAttemptsReachedCount = maxAttemptsReached,
                            firstError = firstError
                        )
                    }
                }
            }

            if (!progressedThisBatch) {
                break
            }
        }

        return SyncProcessResult(
            stoppedReason = if (sawAnyTask) SyncStopReason.COMPLETED else SyncStopReason.NO_PENDING_TASKS,
            succeededCount = succeeded,
            transientFailureCount = transientFailures,
            permanentFailureCount = permanentFailures,
            maxAttemptsReachedCount = maxAttemptsReached,
            firstError = firstError
        )
    }

    @Volatile
    private var lastTaskError: Throwable? = null

    private enum class SingleTaskOutcome {
        SUCCEEDED,
        TRANSIENT_FAILURE,
        PERMANENT_FAILURE,
        MAX_ATTEMPTS_FAILED,
        AUTH_MISMATCH
    }

    private suspend fun executeSingleTask(
        ownerUid: String,
        task: SyncQueueEntity
    ): SingleTaskOutcome {
        lastTaskError = null
        return when (task.operation) {
            SyncOperation.DELETE_CONV -> executeDeleteConversation(ownerUid, task)
            SyncOperation.UPSERT_CONV -> executeUpsertConversation(ownerUid, task)
            SyncOperation.CREATE_MESSAGE -> executeCreateMessage(ownerUid, task)
            else -> {
                val err = IllegalArgumentException("Unsupported sync operation: ${task.operation}")
                handleFailure(
                    ownerUid = ownerUid,
                    task = task,
                    error = err,
                    onEntityTerminalFailure = {}
                )
            }
        }
    }

    private suspend fun executeDeleteConversation(
        ownerUid: String,
        task: SyncQueueEntity
    ): SingleTaskOutcome {
        val result = try {
            cloudGateway.deleteCloudConversation(task.remoteConversationId)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }

        if (currentUserUidProvider() != ownerUid) {
            return SingleTaskOutcome.AUTH_MISMATCH
        }

        return result.fold(
            onSuccess = {
                val localConvId = task.localEntityId
                    ?: repository.getConversationByRemoteId(ownerUid, task.remoteConversationId)?.id
                if (localConvId != null) {
                    repository.finalizeRemoteDeletion(
                        ownerUid = ownerUid,
                        conversationId = localConvId,
                        remoteConversationId = task.remoteConversationId,
                        taskId = task.id
                    )
                } else {
                    repository.markTaskSucceeded(ownerUid, task.id)
                }
                SingleTaskOutcome.SUCCEEDED
            },
            onFailure = { err ->
                handleFailure(
                    ownerUid = ownerUid,
                    task = task,
                    error = err,
                    onEntityTerminalFailure = {
                        // Tombstones remain PENDING_DELETE; never hard-delete on failure.
                    }
                )
            }
        )
    }

    private suspend fun executeUpsertConversation(
        ownerUid: String,
        task: SyncQueueEntity
    ): SingleTaskOutcome {
        val conv = repository.getConversationByRemoteId(ownerUid, task.remoteConversationId)
        if (conv == null || conv.isDeleted) {
            if (currentUserUidProvider() != ownerUid) return SingleTaskOutcome.AUTH_MISMATCH
            repository.markTaskSucceeded(ownerUid, task.id)
            return SingleTaskOutcome.SUCCEEDED
        }

        val result = try {
            cloudGateway.syncConversationHeader(
                remoteConversationId = task.remoteConversationId,
                title = conv.title,
                messagePreview = conv.lastMessagePreview,
                messageCount = conv.messageCount,
                languageCode = conv.languageCode
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }

        if (currentUserUidProvider() != ownerUid) {
            return SingleTaskOutcome.AUTH_MISMATCH
        }

        return result.fold(
            onSuccess = {
                repository.markConversationSynced(
                    ownerUid = ownerUid,
                    conversationId = conv.id,
                    remoteId = task.remoteConversationId,
                    syncedAt = clock()
                )
                repository.markTaskSucceeded(ownerUid, task.id)
                SingleTaskOutcome.SUCCEEDED
            },
            onFailure = { err ->
                val message = err.localizedMessage ?: err.message ?: "Conversation sync failed"
                handleFailure(
                    ownerUid = ownerUid,
                    task = task,
                    error = err,
                    onEntityTerminalFailure = {
                        repository.markConversationSyncFailed(
                            ownerUid = ownerUid,
                            conversationId = conv.id,
                            remoteId = task.remoteConversationId,
                            error = message,
                            retryCount = task.attemptCount + 1
                        )
                    },
                    onEntityTransientFailure = {
                        repository.markConversationSyncRetryPending(
                            ownerUid = ownerUid,
                            conversationId = conv.id,
                            remoteId = task.remoteConversationId,
                            error = message,
                            retryCount = task.attemptCount + 1
                        )
                    }
                )
            }
        )
    }

    private suspend fun executeCreateMessage(
        ownerUid: String,
        task: SyncQueueEntity
    ): SingleTaskOutcome {
        val conv = repository.getConversationByRemoteId(ownerUid, task.remoteConversationId)
        val msg = task.localEntityId?.let { repository.getMessageById(ownerUid, it) }
        if (conv == null || conv.isDeleted || msg == null) {
            if (currentUserUidProvider() != ownerUid) return SingleTaskOutcome.AUTH_MISMATCH
            repository.markTaskSucceeded(ownerUid, task.id)
            return SingleTaskOutcome.SUCCEEDED
        }

        val result = try {
            cloudGateway.syncConversationMessage(
                remoteConversationId = task.remoteConversationId,
                title = conv.title,
                messagePreview = msg.content,
                messageCount = conv.messageCount,
                isUser = msg.isUser,
                content = msg.content,
                languageCode = msg.languageCode,
                voiceInput = msg.isVoiceInput,
                engineId = msg.engineId,
                messageId = task.remoteMessageId,
                isHistoricalBackfill = msg.timestamp < conv.updatedAt
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }

        if (currentUserUidProvider() != ownerUid) {
            return SingleTaskOutcome.AUTH_MISMATCH
        }

        return result.fold(
            onSuccess = {
                val now = clock()
                repository.markMessageSynced(
                    ownerUid = ownerUid,
                    messageId = msg.id,
                    remoteId = task.remoteMessageId,
                    syncedAt = now
                )
                repository.markTaskSucceeded(ownerUid, task.id)
                if (!repository.hasPendingTasksForConversation(ownerUid, task.remoteConversationId)) {
                    repository.markConversationSynced(
                        ownerUid = ownerUid,
                        conversationId = conv.id,
                        remoteId = task.remoteConversationId,
                        syncedAt = now
                    )
                }
                SingleTaskOutcome.SUCCEEDED
            },
            onFailure = { err ->
                val message = err.localizedMessage ?: err.message ?: "Message sync failed"
                handleFailure(
                    ownerUid = ownerUid,
                    task = task,
                    error = err,
                    onEntityTerminalFailure = {
                        repository.markMessageSyncFailed(
                            ownerUid = ownerUid,
                            messageId = msg.id,
                            remoteId = task.remoteMessageId,
                            error = message,
                            retryCount = task.attemptCount + 1
                        )
                    },
                    onEntityTransientFailure = {
                        repository.markMessageSyncRetryPending(
                            ownerUid = ownerUid,
                            messageId = msg.id,
                            remoteId = task.remoteMessageId,
                            error = message,
                            retryCount = task.attemptCount + 1
                        )
                    }
                )
            }
        )
    }

    private suspend fun handleFailure(
        ownerUid: String,
        task: SyncQueueEntity,
        error: Throwable,
        onEntityTerminalFailure: suspend () -> Unit,
        onEntityTransientFailure: suspend () -> Unit = {}
    ): SingleTaskOutcome {
        if (currentUserUidProvider() != ownerUid) {
            return SingleTaskOutcome.AUTH_MISMATCH
        }

        val disposition = SyncErrorClassifier.classify(error)
        if (disposition == SyncErrorDisposition.AUTH_REQUIRED) {
            // Do not delete or mark FAILED; leave safely preserved for re-authentication.
            // Revert only if still signed in as ownerUid so the task isn't stuck IN_PROGRESS.
            if (currentUserUidProvider() == ownerUid) {
                val now = clock()
                repository.revertInProgressTaskToPending(
                    ownerUid = ownerUid,
                    taskId = task.id,
                    nextRetryAt = now,
                    nowMs = now
                )
            }
            return SingleTaskOutcome.AUTH_MISMATCH
        }

        lastTaskError = error
        val message = error.localizedMessage?.takeIf { it.isNotBlank() }
            ?: error.message?.takeIf { it.isNotBlank() }
            ?: "Sync task failed"
        val isPermanent = disposition == SyncErrorDisposition.PERMANENT
        val now = clock()

        val nextStatus = repository.markTaskFailed(
            ownerUid = ownerUid,
            task = task,
            errorMessage = message,
            nowMs = now,
            maxAttempts = maxAttempts,
            isPermanent = isPermanent
        )
        val isTerminalFailure = isPermanent || nextStatus == SyncQueueStatus.FAILED
        if (isTerminalFailure) {
            onEntityTerminalFailure()
        } else {
            onEntityTransientFailure()
        }

        return when {
            isPermanent -> SingleTaskOutcome.PERMANENT_FAILURE
            nextStatus == SyncQueueStatus.FAILED -> SingleTaskOutcome.MAX_ATTEMPTS_FAILED
            else -> SingleTaskOutcome.TRANSIENT_FAILURE
        }
    }

    companion object {
        const val DEFAULT_STALE_IN_PROGRESS_TIMEOUT_MS: Long = 2 * 60 * 1_000L
        const val DEFAULT_BATCH_LIMIT: Int = 25
        private const val MIN_STALE_CHECK_DELAY_MS: Long = 5_000L

        internal val sharedMutex: Mutex = Mutex()
        internal val sharedPendingOwnerRequests: MutableSet<String> = ConcurrentHashMap.newKeySet()
    }
}
