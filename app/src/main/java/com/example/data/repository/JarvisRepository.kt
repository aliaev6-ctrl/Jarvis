package com.example.data.repository

import com.example.core.localization.AppLanguage
import com.example.data.cloud.CloudSyncIds
import com.example.data.cloud.MessageSyncComparable
import com.example.data.cloud.SyncedConversation
import com.example.data.cloud.SyncedMessage
import com.example.data.cloud.reconcileMessagesForPull
import com.example.data.cloud.sortMessagesDeterministically
import com.example.data.local.ConversationEntity
import com.example.data.local.JarvisDao
import com.example.data.local.LocalDeleteOutcome
import com.example.data.local.MessageEntity
import com.example.data.local.SYNC_QUEUE_NO_MESSAGE_ID
import com.example.data.local.SyncEntityType
import com.example.data.local.SyncOperation
import com.example.data.local.SyncQueueEntity
import com.example.data.local.SyncQueueStatus
import com.example.data.local.SyncStatus
import com.example.data.local.computeSyncBackoffMillis
import kotlinx.coroutines.flow.Flow
import java.util.UUID

data class CreatedMessageRecord(
    val localMessageId: Long,
    val remoteMessageId: String,
    val remoteConversationId: String
)

data class LegacyClaimPlan(
    val conversationId: Long,
    val remoteConversationId: String,
    val remoteConversationAlreadyExists: Boolean,
    val messageRemoteIds: Map<Long, String>
)

data class CloudPullSummary(
    val insertedConversations: Int,
    val updatedConversations: Int,
    val skippedTombstones: Int,
    val skippedConflicts: Int
)

/**
 * Multi-account-isolated Room repository with persistent `remoteId` assignment,
 * offline retry queue management, soft-delete tombstones, and safe cloud pull
 * reconciliation.
 */
class JarvisRepository(private val dao: JarvisDao) {

    fun observeConversations(ownerUid: String): Flow<List<ConversationEntity>> =
        dao.observeConversations(requireOwner(ownerUid))

    fun searchConversations(ownerUid: String, query: String): Flow<List<ConversationEntity>> =
        dao.searchConversations(requireOwner(ownerUid), query.trim())

    fun observeMessages(ownerUid: String, conversationId: Long): Flow<List<MessageEntity>> =
        dao.observeMessages(requireOwner(ownerUid), conversationId)

    fun observePendingSyncCount(ownerUid: String): Flow<Int> =
        dao.observePendingSyncCount(requireOwner(ownerUid))

    fun observeFailedSyncCount(ownerUid: String): Flow<Int> =
        dao.observeFailedSyncCount(requireOwner(ownerUid))

    fun observeLegacyConversationCount(): Flow<Int> =
        dao.observeLegacyConversationCount()

    suspend fun getAllConversationsSnapshot(ownerUid: String): List<ConversationEntity> =
        dao.getAllConversations(requireOwner(ownerUid))

    suspend fun getConversationById(ownerUid: String, conversationId: Long): ConversationEntity? =
        dao.getConversationById(requireOwner(ownerUid), conversationId)

    suspend fun getConversationByRemoteId(ownerUid: String, remoteId: String): ConversationEntity? =
        dao.getConversationByRemoteId(requireOwner(ownerUid), remoteId)

    suspend fun getMessagesSnapshot(ownerUid: String, conversationId: Long): List<MessageEntity> =
        dao.getMessagesForConversation(requireOwner(ownerUid), conversationId)

    suspend fun getMessageById(ownerUid: String, messageId: Long): MessageEntity? =
        dao.getMessageById(requireOwner(ownerUid), messageId)

    suspend fun getSyncedConversations(ownerUid: String): List<ConversationEntity> =
        dao.getSyncedConversations(requireOwner(ownerUid))

    suspend fun getConversationsNeedingHydration(ownerUid: String, limit: Int = 20): List<ConversationEntity> =
        dao.getConversationsNeedingHydration(requireOwner(ownerUid), limit)

    suspend fun getPendingDeleteConversations(ownerUid: String): List<ConversationEntity> =
        dao.getPendingDeleteConversations(requireOwner(ownerUid))

    /**
     * Creates a new conversation with a permanent `remoteId` persisted ONCE at creation.
     */
    suspend fun createConversation(
        ownerUid: String,
        title: String,
        language: AppLanguage,
        remoteId: String? = null,
        enqueueSync: Boolean = false
    ): Long {
        val uid = requireOwner(ownerUid)
        val now = System.currentTimeMillis()
        val stableRemoteId = remoteId?.takeIf { CloudSyncIds.isValidFirestoreId(it) }
            ?: "conv_${UUID.randomUUID()}"

        val convId = dao.insertConversation(
            ConversationEntity(
                title = title,
                languageCode = language.code,
                createdAt = now,
                updatedAt = now,
                lastMessagePreview = "",
                messageCount = 0,
                remoteId = stableRemoteId,
                ownerUid = uid,
                syncStatus = if (enqueueSync) SyncStatus.PENDING_CREATE else SyncStatus.LOCAL_ONLY,
                isDeleted = false,
                messagesHydrated = true
            )
        )
        if (enqueueSync) {
            dao.enqueueSyncTaskSafely(
                ownerUid = uid,
                entityType = SyncEntityType.CONVERSATION,
                localEntityId = convId,
                remoteConversationId = stableRemoteId,
                remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
                operation = SyncOperation.UPSERT_CONV,
                nowMs = now
            )
        }
        return convId
    }

    suspend fun updateConversation(ownerUid: String, conversation: ConversationEntity): Int {
        val uid = requireOwner(ownerUid)
        require(conversation.ownerUid == uid) { "Conversation ownerUid mismatch." }
        return dao.updateConversation(conversation)
    }

    suspend fun saveConversationSafely(ownerUid: String, conversation: ConversationEntity): Long {
        val uid = requireOwner(ownerUid)
        return dao.saveConversationSafely(uid, conversation)
    }

    /**
     * Persists a new message with a permanent `remoteId` and atomically enqueues
     * sync work when [enqueueSync] is enabled.
     */
    suspend fun addMessage(
        ownerUid: String,
        conversationId: Long,
        isUser: Boolean,
        content: String,
        language: AppLanguage,
        isVoiceInput: Boolean = false,
        engineId: String = DEFAULT_ENGINE_ID,
        remoteMessageId: String? = null,
        enqueueSync: Boolean = false
    ): CreatedMessageRecord = addMessage(
        ownerUid = ownerUid,
        conversationId = conversationId,
        isUser = isUser,
        content = content,
        languageCode = language.code,
        isVoiceInput = isVoiceInput,
        engineId = engineId,
        remoteMessageId = remoteMessageId,
        enqueueSync = enqueueSync
    )

    suspend fun addMessage(
        ownerUid: String,
        conversationId: Long,
        isUser: Boolean,
        content: String,
        languageCode: String,
        isVoiceInput: Boolean = false,
        engineId: String = DEFAULT_ENGINE_ID,
        remoteMessageId: String? = null,
        enqueueSync: Boolean = false,
        timestamp: Long = System.currentTimeMillis()
    ): CreatedMessageRecord {
        val uid = requireOwner(ownerUid)
        val existingConv = dao.getConversationById(uid, conversationId)
            ?: throw IllegalStateException("Conversation $conversationId not found for active account")
        val convRemoteId = existingConv.remoteId?.takeIf { CloudSyncIds.isValidFirestoreId(it) }
            ?: "conv_${UUID.randomUUID()}".also { generated ->
                dao.updateConversationSyncState(
                    ownerUid = uid,
                    conversationId = conversationId,
                    remoteId = generated,
                    syncStatus = if (enqueueSync) SyncStatus.PENDING_CREATE else existingConv.syncStatus,
                    lastSyncedAt = existingConv.lastSyncedAt,
                    lastSyncError = existingConv.lastSyncError,
                    retryCount = existingConv.retryCount
                )
            }

        val stableMsgRemoteId = remoteMessageId?.takeIf { CloudSyncIds.isValidFirestoreId(it) }
            ?: "msg_${UUID.randomUUID()}"

        val msgId = dao.insertMessageAndUpdateConversation(
            ownerUid = uid,
            conversationId = conversationId,
            isUser = isUser,
            content = content,
            languageCode = languageCode,
            isVoiceInput = isVoiceInput,
            engineId = engineId,
            timestamp = timestamp,
            remoteMessageId = stableMsgRemoteId,
            syncStatus = if (enqueueSync) SyncStatus.PENDING_CREATE else SyncStatus.LOCAL_ONLY,
            enqueueSync = enqueueSync
        )
        return CreatedMessageRecord(
            localMessageId = msgId,
            remoteMessageId = stableMsgRemoteId,
            remoteConversationId = convRemoteId
        )
    }

    /**
     * Deletes a conversation safely:
     * - If never synced to Firestore (`LOCAL_ONLY`/`PENDING_CREATE` with no in-flight task),
     *   cancels pending tasks and deletes locally WITHOUT scheduling a cloud delete.
     * - Otherwise marks a tombstone (`isDeleted = 1`, `syncStatus = PENDING_DELETE`) and
     *   enqueues `DELETE_CONV` so Firestore deletion is retried reliably when online.
     */
    suspend fun deleteConversationSafely(
        ownerUid: String,
        conversationId: Long,
        nowMs: Long = System.currentTimeMillis()
    ): LocalDeleteOutcome = dao.deleteConversationSafely(requireOwner(ownerUid), conversationId, nowMs)

    suspend fun clearAllForOwnerSafely(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis()
    ): Int = dao.clearAllConversationsForOwnerSafely(requireOwner(ownerUid), nowMs)

    suspend fun finalizeRemoteDeletion(
        ownerUid: String,
        conversationId: Long,
        remoteConversationId: String,
        taskId: Long? = null
    ) {
        val uid = requireOwner(ownerUid)
        dao.deleteAllTasksForConversation(uid, remoteConversationId)
        if (taskId != null) {
            dao.deleteSyncTask(uid, taskId)
        }
        dao.hardDeleteConversation(uid, conversationId)
    }

    // -------------------------------------------------------------------------
    // Sync queue helpers
    // -------------------------------------------------------------------------

    suspend fun enqueueConversationUpsert(
        ownerUid: String,
        conversationId: Long,
        remoteConversationId: String,
        nowMs: Long = System.currentTimeMillis()
    ): Long {
        val uid = requireOwner(ownerUid)
        return dao.enqueueSyncTaskSafely(
            ownerUid = uid,
            entityType = SyncEntityType.CONVERSATION,
            localEntityId = conversationId,
            remoteConversationId = remoteConversationId,
            remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
            operation = SyncOperation.UPSERT_CONV,
            nowMs = nowMs
        )
    }

    suspend fun enqueueMessageCreate(
        ownerUid: String,
        messageId: Long,
        remoteConversationId: String,
        remoteMessageId: String,
        nowMs: Long = System.currentTimeMillis()
    ): Long {
        val uid = requireOwner(ownerUid)
        return dao.enqueueSyncTaskSafely(
            ownerUid = uid,
            entityType = SyncEntityType.MESSAGE,
            localEntityId = messageId,
            remoteConversationId = remoteConversationId,
            remoteMessageId = remoteMessageId,
            operation = SyncOperation.CREATE_MESSAGE,
            nowMs = nowMs
        )
    }

    suspend fun enqueueConversationDelete(
        ownerUid: String,
        conversationId: Long?,
        remoteConversationId: String,
        nowMs: Long = System.currentTimeMillis()
    ): Long {
        val uid = requireOwner(ownerUid)
        return dao.enqueueSyncTaskSafely(
            ownerUid = uid,
            entityType = SyncEntityType.CONVERSATION,
            localEntityId = conversationId,
            remoteConversationId = remoteConversationId,
            remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
            operation = SyncOperation.DELETE_CONV,
            nowMs = nowMs
        )
    }

    suspend fun enqueueUnsyncedLocalConversations(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis()
    ): Int {
        val uid = requireOwner(ownerUid)
        val allConvs = dao.getAllConversations(uid)
        var enqueued = 0
        for (conv in allConvs) {
            val remoteConvId = conv.remoteId?.takeIf { CloudSyncIds.isValidFirestoreId(it) }
                ?: "conv_${UUID.randomUUID()}".also { generated ->
                    dao.updateConversationSyncState(
                        ownerUid = uid,
                        conversationId = conv.id,
                        remoteId = generated,
                        syncStatus = SyncStatus.PENDING_CREATE,
                        lastSyncedAt = conv.lastSyncedAt,
                        lastSyncError = null,
                        retryCount = conv.retryCount
                    )
                }

            val messages = dao.getMessagesForConversation(uid, conv.id)
            var enqueuedAnyMsg = false
            for (msg in messages) {
                if (msg.syncStatus == SyncStatus.SYNCED) continue
                val remoteMsgId = msg.remoteId?.takeIf { CloudSyncIds.isValidFirestoreId(it) }
                    ?: "msg_${UUID.randomUUID()}".also { generated ->
                        dao.updateMessageSyncState(
                            ownerUid = uid,
                            messageId = msg.id,
                            remoteId = generated,
                            syncStatus = SyncStatus.PENDING_CREATE,
                            lastSyncedAt = msg.lastSyncedAt,
                            lastSyncError = null,
                            retryCount = msg.retryCount
                        )
                    }
                dao.enqueueSyncTaskSafely(
                    ownerUid = uid,
                    entityType = SyncEntityType.MESSAGE,
                    localEntityId = msg.id,
                    remoteConversationId = remoteConvId,
                    remoteMessageId = remoteMsgId,
                    operation = SyncOperation.CREATE_MESSAGE,
                    nowMs = nowMs
                )
                enqueuedAnyMsg = true
                enqueued += 1
            }

            if (!enqueuedAnyMsg && conv.syncStatus != SyncStatus.SYNCED) {
                dao.enqueueSyncTaskSafely(
                    ownerUid = uid,
                    entityType = SyncEntityType.CONVERSATION,
                    localEntityId = conv.id,
                    remoteConversationId = remoteConvId,
                    remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
                    operation = SyncOperation.UPSERT_CONV,
                    nowMs = nowMs
                )
                enqueued += 1
            }
        }
        return enqueued
    }

    suspend fun getDueSyncTasks(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis(),
        limit: Int = 25
    ): List<SyncQueueEntity> = dao.getDueSyncTasks(requireOwner(ownerUid), nowMs, limit)

    suspend fun getDuePendingSyncTasks(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis(),
        limit: Int = 25
    ): List<SyncQueueEntity> = dao.getDuePendingSyncTasks(requireOwner(ownerUid), nowMs, limit)

    suspend fun countPendingSyncTasks(ownerUid: String): Int =
        dao.countPendingSyncTasks(requireOwner(ownerUid))

    suspend fun getNextPendingRetryAt(ownerUid: String): Long? =
        dao.getNextPendingRetryAt(requireOwner(ownerUid))

    suspend fun getEarliestInProgressUpdatedAt(ownerUid: String): Long? =
        dao.getEarliestInProgressUpdatedAt(requireOwner(ownerUid))

    suspend fun getAllSyncTasksForOwner(ownerUid: String): List<SyncQueueEntity> =
        dao.getAllSyncTasksForOwner(requireOwner(ownerUid))

    suspend fun hasPendingTasksForConversation(ownerUid: String, remoteConversationId: String): Boolean =
        dao.hasAnyTaskForConversation(requireOwner(ownerUid), remoteConversationId)

    suspend fun markTaskInProgress(ownerUid: String, taskId: Long, nowMs: Long = System.currentTimeMillis()) {
        dao.markSyncTaskInProgress(requireOwner(ownerUid), taskId, nowMs)
    }

    suspend fun claimTaskForExecution(
        ownerUid: String,
        taskId: Long,
        nowMs: Long = System.currentTimeMillis()
    ): Boolean = dao.claimSyncTaskPendingToInProgress(requireOwner(ownerUid), taskId, nowMs) > 0

    suspend fun recoverStaleInProgressTasks(
        ownerUid: String,
        staleBeforeMs: Long,
        nowMs: Long = System.currentTimeMillis()
    ): Int = dao.recoverStaleInProgressTasks(requireOwner(ownerUid), staleBeforeMs, nowMs)

    suspend fun revertInProgressTaskToPending(
        ownerUid: String,
        taskId: Long,
        nextRetryAt: Long = System.currentTimeMillis(),
        nowMs: Long = System.currentTimeMillis()
    ): Boolean = dao.revertInProgressTaskToPending(requireOwner(ownerUid), taskId, nextRetryAt, nowMs) > 0

    suspend fun resetFailedTasksToPending(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis()
    ): Int = dao.resetFailedTasksToPending(requireOwner(ownerUid), nowMs)

    suspend fun deleteFailedSyncTasks(ownerUid: String): Int =
        dao.deleteFailedSyncTasks(requireOwner(ownerUid))

    suspend fun markTaskSucceeded(ownerUid: String, taskId: Long) {
        dao.deleteSyncTask(requireOwner(ownerUid), taskId)
    }

    suspend fun markTaskFailed(
        ownerUid: String,
        task: SyncQueueEntity,
        errorMessage: String,
        nowMs: Long = System.currentTimeMillis(),
        maxAttempts: Int = MAX_SYNC_ATTEMPTS,
        isPermanent: Boolean = false
    ): String {
        val uid = requireOwner(ownerUid)
        val nextAttempt = task.attemptCount + 1
        val nextStatus = if (isPermanent || nextAttempt >= maxAttempts) {
            SyncQueueStatus.FAILED
        } else {
            SyncQueueStatus.PENDING
        }
        val nextRetryAt = if (nextStatus == SyncQueueStatus.FAILED) {
            nowMs
        } else {
            nowMs + computeSyncBackoffMillis(nextAttempt)
        }
        dao.updateSyncTaskFailure(
            ownerUid = uid,
            taskId = task.id,
            status = nextStatus,
            attemptCount = nextAttempt,
            nextRetryAt = nextRetryAt,
            error = errorMessage.take(300),
            updatedAt = nowMs
        )
        return nextStatus
    }

    suspend fun markConversationSynced(
        ownerUid: String,
        conversationId: Long,
        remoteId: String,
        syncedAt: Long = System.currentTimeMillis()
    ) {
        dao.updateConversationSyncState(
            ownerUid = requireOwner(ownerUid),
            conversationId = conversationId,
            remoteId = remoteId,
            syncStatus = SyncStatus.SYNCED,
            lastSyncedAt = syncedAt,
            lastSyncError = null,
            retryCount = 0
        )
    }

    suspend fun markConversationSyncFailed(
        ownerUid: String,
        conversationId: Long,
        remoteId: String?,
        error: String,
        retryCount: Int
    ) {
        val uid = requireOwner(ownerUid)
        val conv = dao.getConversationById(uid, conversationId) ?: return
        if (conv.isDeleted || conv.syncStatus == SyncStatus.PENDING_DELETE) return
        dao.updateConversationSyncState(
            ownerUid = uid,
            conversationId = conversationId,
            remoteId = remoteId ?: conv.remoteId,
            syncStatus = SyncStatus.FAILED,
            lastSyncedAt = conv.lastSyncedAt,
            lastSyncError = error.take(300),
            retryCount = retryCount
        )
    }

    suspend fun markConversationSyncRetryPending(
        ownerUid: String,
        conversationId: Long,
        remoteId: String?,
        error: String,
        retryCount: Int
    ) {
        val uid = requireOwner(ownerUid)
        val conv = dao.getConversationById(uid, conversationId) ?: return
        if (conv.isDeleted || conv.syncStatus == SyncStatus.PENDING_DELETE) return
        val pendingStatus = when (conv.syncStatus) {
            SyncStatus.PENDING_CREATE, SyncStatus.PENDING_UPDATE -> conv.syncStatus
            else -> if (conv.lastSyncedAt == null) SyncStatus.PENDING_CREATE else SyncStatus.PENDING_UPDATE
        }
        dao.updateConversationSyncState(
            ownerUid = uid,
            conversationId = conversationId,
            remoteId = remoteId ?: conv.remoteId,
            syncStatus = pendingStatus,
            lastSyncedAt = conv.lastSyncedAt,
            lastSyncError = error.take(300),
            retryCount = retryCount
        )
    }

    suspend fun markMessageSynced(
        ownerUid: String,
        messageId: Long,
        remoteId: String,
        syncedAt: Long = System.currentTimeMillis()
    ) {
        dao.updateMessageSyncState(
            ownerUid = requireOwner(ownerUid),
            messageId = messageId,
            remoteId = remoteId,
            syncStatus = SyncStatus.SYNCED,
            lastSyncedAt = syncedAt,
            lastSyncError = null,
            retryCount = 0
        )
    }

    suspend fun markMessageSyncFailed(
        ownerUid: String,
        messageId: Long,
        remoteId: String?,
        error: String,
        retryCount: Int
    ) {
        val uid = requireOwner(ownerUid)
        val msg = dao.getMessageById(uid, messageId) ?: return
        dao.updateMessageSyncState(
            ownerUid = uid,
            messageId = messageId,
            remoteId = remoteId ?: msg.remoteId,
            syncStatus = SyncStatus.FAILED,
            lastSyncedAt = msg.lastSyncedAt,
            lastSyncError = error.take(300),
            retryCount = retryCount
        )
    }

    suspend fun markMessageSyncRetryPending(
        ownerUid: String,
        messageId: Long,
        remoteId: String?,
        error: String,
        retryCount: Int
    ) {
        val uid = requireOwner(ownerUid)
        val msg = dao.getMessageById(uid, messageId) ?: return
        val pendingStatus = when (msg.syncStatus) {
            SyncStatus.PENDING_CREATE, SyncStatus.PENDING_UPDATE -> msg.syncStatus
            else -> if (msg.lastSyncedAt == null) SyncStatus.PENDING_CREATE else SyncStatus.PENDING_UPDATE
        }
        dao.updateMessageSyncState(
            ownerUid = uid,
            messageId = messageId,
            remoteId = remoteId ?: msg.remoteId,
            syncStatus = pendingStatus,
            lastSyncedAt = msg.lastSyncedAt,
            lastSyncError = error.take(300),
            retryCount = retryCount
        )
    }

    // -------------------------------------------------------------------------
    // Cloud Pull / Restoration (preserves exact Firestore IDs including "1", "2")
    // -------------------------------------------------------------------------

    suspend fun upsertCloudConversationsSnapshot(
        ownerUid: String,
        cloudConversations: List<SyncedConversation>,
        syncedAt: Long = System.currentTimeMillis()
    ): CloudPullSummary {
        val uid = requireOwner(ownerUid)
        var inserted = 0
        var updated = 0
        var skippedTombstones = 0
        var skippedConflicts = 0

        for (cloud in cloudConversations) {
            val exactRemoteId = cloud.id.trim()
            if (!CloudSyncIds.isValidFirestoreId(exactRemoteId)) continue

            val existing = dao.getConversationByRemoteId(uid, exactRemoteId)
            val createdMs = cloud.createdAt?.toDate()?.time ?: syncedAt
            val updatedMs = cloud.updatedAt?.toDate()?.time ?: createdMs

            if (existing == null) {
                val rowId = dao.insertConversationOrIgnore(
                    ConversationEntity(
                        title = cloud.title.ifBlank { "Briefing" },
                        languageCode = cloud.languageCode.ifBlank { "en-GB" },
                        createdAt = createdMs,
                        updatedAt = updatedMs,
                        lastMessagePreview = cloud.lastMessagePreview,
                        messageCount = cloud.messageCount.toInt().coerceAtLeast(0),
                        remoteId = exactRemoteId, // Exact Firestore ID preserved (incl. "1", "2")!
                        ownerUid = uid,
                        syncStatus = SyncStatus.SYNCED,
                        isDeleted = false,
                        lastSyncedAt = syncedAt,
                        lastSyncError = null,
                        retryCount = 0,
                        messagesHydrated = false
                    )
                )
                if (rowId != -1L) inserted += 1
            } else if (existing.isDeleted || existing.syncStatus == SyncStatus.PENDING_DELETE) {
                skippedTombstones += 1
            } else if (existing.syncStatus == SyncStatus.SYNCED) {
                dao.refreshSyncedConversationFromCloud(
                    ownerUid = uid,
                    conversationId = existing.id,
                    title = cloud.title.ifBlank { existing.title },
                    languageCode = cloud.languageCode.ifBlank { existing.languageCode },
                    preview = cloud.lastMessagePreview.ifBlank { existing.lastMessagePreview },
                    count = maxOf(cloud.messageCount.toInt(), existing.messageCount),
                    updatedAt = maxOf(updatedMs, existing.updatedAt),
                    syncedAt = syncedAt
                )
                updated += 1
            } else {
                // Keep pending local modifications intact.
                skippedConflicts += 1
            }
        }

        return CloudPullSummary(
            insertedConversations = inserted,
            updatedConversations = updated,
            skippedTombstones = skippedTombstones,
            skippedConflicts = skippedConflicts
        )
    }

    /**
     * Merges fetched cloud messages into a local conversation preserving exact
     * Firestore document IDs (including legacy random auto-IDs) without duplicates.
     */
    suspend fun mergeCloudMessages(
        ownerUid: String,
        conversationId: Long,
        cloudMessages: List<SyncedMessage>,
        markHydrated: Boolean,
        syncedAt: Long = System.currentTimeMillis()
    ): Int {
        val uid = requireOwner(ownerUid)
        val conv = dao.getConversationById(uid, conversationId) ?: return 0
        val orderedCloud = sortMessagesDeterministically(cloudMessages)
        val existingLocal = dao.getMessagesForConversation(uid, conversationId)

        // Match legacy local rows that have no remoteId yet via content comparison
        val unlinkedLocals = existingLocal.filter { it.remoteId.isNullOrBlank() }
        val toInsert = if (unlinkedLocals.isNotEmpty()) {
            reconcileMessagesForPull(
                localMessages = unlinkedLocals.map {
                    MessageSyncComparable(
                        isUser = it.isUser,
                        content = it.content,
                        languageCode = it.languageCode
                    )
                },
                cloudMessages = orderedCloud
            )
        } else {
            orderedCloud
        }

        // Link matched unlinked local rows to their exact remote IDs when unambiguous
        val remainingCloud = orderedCloud.toMutableList()
        for (local in unlinkedLocals) {
            val matchIndex = remainingCloud.indexOfFirst { cloud ->
                val isUserCloud = cloud.role.equals("user", ignoreCase = true)
                isUserCloud == local.isUser &&
                    cloud.content.trim() == local.content.trim() &&
                    cloud.languageCode.trim().equals(local.languageCode.trim(), ignoreCase = true) &&
                    CloudSyncIds.isValidFirestoreId(cloud.id)
            }
            if (matchIndex >= 0) {
                val matched = remainingCloud.removeAt(matchIndex)
                if (dao.getMessageByRemoteId(uid, conversationId, matched.id) == null) {
                    dao.markMessageMatchedToRemote(uid, local.id, matched.id, syncedAt)
                }
            }
        }

        var inserted = 0
        for (msg in toInsert) {
            val exactMsgId = msg.id.trim()
            if (!CloudSyncIds.isValidFirestoreId(exactMsgId)) continue
            if (dao.getMessageByRemoteId(uid, conversationId, exactMsgId) != null) continue

            val rowId = dao.insertMessageOrIgnore(
                MessageEntity(
                    conversationId = conversationId,
                    isUser = msg.role.equals("user", ignoreCase = true),
                    content = msg.content,
                    languageCode = msg.languageCode.ifBlank { conv.languageCode },
                    timestamp = msg.createdAt?.toDate()?.time ?: syncedAt,
                    isVoiceInput = msg.voiceInput,
                    engineId = msg.engineId.ifBlank { DEFAULT_ENGINE_ID },
                    remoteId = exactMsgId, // Exact Firestore message ID preserved!
                    ownerUid = uid,
                    syncStatus = SyncStatus.SYNCED,
                    lastSyncedAt = syncedAt,
                    lastSyncError = null,
                    retryCount = 0
                )
            )
            if (rowId != -1L) inserted += 1
        }

        if (inserted > 0) {
            val allAfter = dao.getMessagesForConversation(uid, conversationId)
            val last = allAfter.lastOrNull()
            if (last != null) {
                dao.updateConversationMetadataPreservingStatus(
                    ownerUid = uid,
                    conversationId = conversationId,
                    title = conv.title,
                    updatedAt = maxOf(conv.updatedAt, last.timestamp),
                    preview = last.content.trim().replace(Regex("[\\r\\n]+"), " ").take(96),
                    count = allAfter.size
                )
            }
        }
        if (markHydrated) {
            dao.setConversationMessagesHydrated(uid, conversationId, true)
        }
        return inserted
    }

    /**
     * Removes a locally `SYNCED` conversation after a best-effort `docRef.get()` confirmed
     * it no longer exists in Firestore (and no pending local tasks exist for it).
     */
    suspend fun removeConfirmedDeletedRemoteConversation(
        ownerUid: String,
        conversationId: Long,
        remoteConversationId: String
    ): Boolean {
        val uid = requireOwner(ownerUid)
        val existing = dao.getConversationById(uid, conversationId) ?: return false
        if (existing.syncStatus != SyncStatus.SYNCED || existing.remoteId != remoteConversationId) {
            return false
        }
        if (dao.hasAnyTaskForConversation(uid, remoteConversationId)) {
            return false
        }
        dao.hardDeleteConversation(uid, conversationId)
        return true
    }

    // -------------------------------------------------------------------------
    // Explicit legacy claim (ownerUid = '' → consented ownerUid)
    // -------------------------------------------------------------------------

    suspend fun getLegacyConversations(): List<ConversationEntity> =
        dao.getLegacyConversations()

    suspend fun getLegacyMessages(conversationId: Long): List<MessageEntity> =
        dao.getLegacyMessagesForConversation(conversationId)

    suspend fun applyLegacyClaimPlan(
        ownerUid: String,
        plan: LegacyClaimPlan,
        nowMs: Long = System.currentTimeMillis()
    ): Boolean {
        val uid = requireOwner(ownerUid)
        // Guard against UNIQUE(ownerUid, remoteId) collision if cloud pull already restored this remoteId.
        val existingOwned = dao.getConversationByRemoteId(uid, plan.remoteConversationId)
        if (existingOwned != null) {
            return false
        }
        return dao.claimLegacyConversationTransaction(
            ownerUid = uid,
            conversationId = plan.conversationId,
            remoteConversationId = plan.remoteConversationId,
            messageRemoteIds = plan.messageRemoteIds,
            remoteConversationAlreadyExists = plan.remoteConversationAlreadyExists,
            nowMs = nowMs
        )
    }

    private fun requireOwner(ownerUid: String): String {
        val clean = ownerUid.trim()
        require(clean.isNotEmpty()) { "Active Google account ownerUid must not be blank." }
        return clean
    }

    companion object {
        const val DEFAULT_ENGINE_ID: String = "local_demo"
        const val MAX_SYNC_ATTEMPTS: Int = 5
    }
}
