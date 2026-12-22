package com.example

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import androidx.work.Data
import androidx.work.ListenableWorker
import androidx.work.testing.TestListenableWorkerBuilder
import com.example.core.localization.AppLanguage
import com.example.data.local.JarvisDatabase
import com.example.data.local.LocalDeleteOutcome
import com.example.data.local.SyncOperation
import com.example.data.local.SyncQueueStatus
import com.example.data.local.SyncStatus
import com.example.data.repository.JarvisRepository
import com.example.data.sync.SyncCloudGateway
import com.example.data.sync.SyncErrorClassifier
import com.example.data.sync.SyncErrorDisposition
import com.example.data.sync.SyncQueueProcessor
import com.example.data.sync.SyncQueueWorker
import com.example.data.sync.SyncStopReason
import com.example.data.sync.SyncWorkScheduler
import com.example.data.sync.SyncWorkerDependencies
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class SyncQueueProcessorAndWorkerTest {

    private val uidA = "account_uid_A"
    private val uidB = "account_uid_B"

    private lateinit var context: Context
    private lateinit var db: JarvisDatabase
    private lateinit var repo: JarvisRepository

    @Before
    fun setUp() {
        context = ApplicationProvider.getApplicationContext()
        db = Room.inMemoryDatabaseBuilder(context, JarvisDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        repo = JarvisRepository(db.jarvisDao())
        SyncQueueWorker.dependenciesProvider = null
    }

    @After
    fun tearDown() {
        SyncQueueWorker.dependenciesProvider = null
        db.close()
    }

    private class FakeCloudGateway(
        var onDelete: suspend (remoteConversationId: String) -> Result<Unit> = { Result.success(Unit) },
        var onUpsertHeader: suspend (remoteConversationId: String) -> Result<Unit> = { Result.success(Unit) },
        var onCreateMessage: suspend (remoteConversationId: String, messageId: String) -> Result<Unit> = { _, _ -> Result.success(Unit) }
    ) : SyncCloudGateway {
        val deletedIds = mutableListOf<String>()
        val upsertedHeaders = mutableListOf<String>()
        val createdMessages = mutableListOf<Pair<String, String>>()

        override suspend fun deleteCloudConversation(remoteConversationId: String): Result<Unit> {
            deletedIds.add(remoteConversationId)
            return onDelete(remoteConversationId)
        }

        override suspend fun syncConversationHeader(
            remoteConversationId: String,
            title: String,
            messagePreview: String,
            messageCount: Int,
            languageCode: String
        ): Result<Unit> {
            upsertedHeaders.add(remoteConversationId)
            return onUpsertHeader(remoteConversationId)
        }

        override suspend fun syncConversationMessage(
            remoteConversationId: String,
            title: String,
            messagePreview: String,
            messageCount: Int,
            isUser: Boolean,
            content: String,
            languageCode: String,
            voiceInput: Boolean,
            engineId: String,
            messageId: String,
            isHistoricalBackfill: Boolean
        ): Result<Unit> {
            createdMessages.add(remoteConversationId to messageId)
            return onCreateMessage(remoteConversationId, messageId)
        }
    }

    private fun newProcessor(
        gateway: SyncCloudGateway,
        activeUidProvider: () -> String?,
        cloudEnabledProvider: suspend () -> Boolean = { true },
        clock: () -> Long = { System.currentTimeMillis() },
        mutex: Mutex = Mutex(),
        pendingSet: MutableSet<String> = ConcurrentHashMap.newKeySet(),
        staleTimeoutMs: Long = SyncQueueProcessor.DEFAULT_STALE_IN_PROGRESS_TIMEOUT_MS,
        onReschedule: ((String) -> Unit)? = null
    ) = SyncQueueProcessor(
        repository = repo,
        cloudGateway = gateway,
        currentUserUidProvider = activeUidProvider,
        isCloudSyncEnabledProvider = cloudEnabledProvider,
        clock = clock,
        mutex = mutex,
        pendingOwnerRequests = pendingSet,
        staleInProgressTimeoutMs = staleTimeoutMs,
        maxAttempts = JarvisRepository.MAX_SYNC_ATTEMPTS,
        onRescheduleRequired = onReschedule
    )

    @Test
    fun `auth mismatch, null uid, and mid-flight account switch leave tasks untouched`() = runBlocking {
        repo.createConversation(uidA, "A Conv 1", AppLanguage.ENGLISH, remoteId = "conv_a1", enqueueSync = true)
        repo.createConversation(uidA, "A Conv 2", AppLanguage.ENGLISH, remoteId = "conv_a2", enqueueSync = true)
        repo.createConversation(uidB, "B Conv 1", AppLanguage.RUSSIAN, remoteId = "conv_b1", enqueueSync = true)

        val gateway = FakeCloudGateway()

        // Case 1: signed out (null UID)
        val signedOutProcessor = newProcessor(gateway, activeUidProvider = { null })
        val nullResult = signedOutProcessor.processQueue(uidA)
        assertEquals(SyncStopReason.AUTH_MISMATCH, nullResult.stoppedReason)
        assertFalse(nullResult.shouldRetryWork)
        assertTrue(gateway.upsertedHeaders.isEmpty())
        assertEquals(2, repo.getAllSyncTasksForOwner(uidA).size)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).all { it.status == SyncQueueStatus.PENDING })

        // Case 2: active account is B while targeting A
        val wrongUserProcessor = newProcessor(gateway, activeUidProvider = { uidB })
        val mismatchResult = wrongUserProcessor.processQueue(uidA)
        assertEquals(SyncStopReason.AUTH_MISMATCH, mismatchResult.stoppedReason)
        assertFalse(mismatchResult.shouldRetryWork)
        assertTrue(gateway.upsertedHeaders.isEmpty())
        assertEquals(2, repo.getAllSyncTasksForOwner(uidA).size)
        assertEquals(1, repo.getAllSyncTasksForOwner(uidB).size)

        // Case 3: account switches mid-flight during task 1
        var currentUid: String? = uidA
        gateway.onUpsertHeader = { _ ->
            currentUid = uidB // User switched account while cloud request was in flight
            Result.success(Unit)
        }
        val switchProcessor = newProcessor(gateway, activeUidProvider = { currentUid })
        val switchResult = switchProcessor.processQueue(uidA)
        assertEquals(SyncStopReason.AUTH_MISMATCH, switchResult.stoppedReason)
        assertEquals(listOf("conv_a1"), gateway.upsertedHeaders)
        // Neither task 1 nor task 2 was deleted after account switched away from A
        val aTasksAfterSwitch = repo.getAllSyncTasksForOwner(uidA)
        assertEquals(2, aTasksAfterSwitch.size)
        assertEquals(SyncQueueStatus.IN_PROGRESS, aTasksAfterSwitch[0].status)
        assertEquals(SyncQueueStatus.PENDING, aTasksAfterSwitch[1].status)
        // Account B tasks remain untouched
        assertEquals(1, repo.getAllSyncTasksForOwner(uidB).size)
        assertEquals(SyncQueueStatus.PENDING, repo.getAllSyncTasksForOwner(uidB).first().status)
    }

    @Test
    fun `unauthenticated firestore error reverts task to PENDING without incrementing attemptCount`() = runBlocking {
        repo.createConversation(uidA, "Auth Expired", AppLanguage.ENGLISH, remoteId = "conv_auth", enqueueSync = true)
        val gateway = FakeCloudGateway(
            onUpsertHeader = {
                Result.failure(
                    FirebaseFirestoreException("Token expired", FirebaseFirestoreException.Code.UNAUTHENTICATED)
                )
            }
        )
        val processor = newProcessor(gateway, activeUidProvider = { uidA })
        val result = processor.processQueue(uidA)

        assertEquals(SyncStopReason.AUTH_MISMATCH, result.stoppedReason)
        assertFalse(result.shouldRetryWork)
        val tasks = repo.getAllSyncTasksForOwner(uidA)
        assertEquals(1, tasks.size)
        assertEquals(SyncQueueStatus.PENDING, tasks.first().status)
        assertEquals(0, tasks.first().attemptCount)
    }

    @Test
    fun `permanent errors immediately mark task FAILED without retry and stop worker retries`() = runBlocking {
        val convId = repo.createConversation(uidA, "Denied Conv", AppLanguage.ENGLISH, remoteId = "conv_denied", enqueueSync = true)
        val permanentError = FirebaseFirestoreException(
            "Missing or insufficient permissions",
            FirebaseFirestoreException.Code.PERMISSION_DENIED
        )
        val gateway = FakeCloudGateway(
            onUpsertHeader = { Result.failure(permanentError) }
        )
        val processor = newProcessor(gateway, activeUidProvider = { uidA })

        val firstRun = processor.processQueue(uidA)
        assertEquals(1, firstRun.permanentFailureCount)
        assertEquals(0, firstRun.transientFailureCount)
        assertFalse(firstRun.shouldRetryWork)
        assertFalse(firstRun.hasPendingDueOrFuture)

        val taskAfter = repo.getAllSyncTasksForOwner(uidA).single()
        assertEquals(SyncQueueStatus.FAILED, taskAfter.status)
        assertEquals(1, taskAfter.attemptCount)
        assertEquals(SyncStatus.FAILED, repo.getConversationById(uidA, convId)!!.syncStatus)

        // Second automatic run must NOT pick up FAILED task
        gateway.upsertedHeaders.clear()
        val secondRun = processor.processQueue(uidA)
        assertEquals(SyncStopReason.NO_PENDING_TASKS, secondRun.stoppedReason)
        assertFalse(secondRun.shouldRetryWork)
        assertTrue(gateway.upsertedHeaders.isEmpty())

        // Explicit user retry resets FAILED -> PENDING and succeeds
        gateway.onUpsertHeader = { Result.success(Unit) }
        assertEquals(1, repo.resetFailedTasksToPending(uidA))
        val manualRetryRun = processor.processQueue(uidA)
        assertEquals(1, manualRetryRun.succeededCount)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())
        assertEquals(SyncStatus.SYNCED, repo.getConversationById(uidA, convId)!!.syncStatus)
    }

    @Test
    fun `max sync attempts preserves FAILED record in Room until explicit user action`() = runBlocking {
        var now = System.currentTimeMillis() + 60_000L
        val convId = repo.createConversation(uidA, "Flaky Conv", AppLanguage.ENGLISH, remoteId = "conv_flaky", enqueueSync = true)
        val gateway = FakeCloudGateway(
            onUpsertHeader = {
                Result.failure(
                    FirebaseFirestoreException("Unavailable", FirebaseFirestoreException.Code.UNAVAILABLE)
                )
            }
        )
        val processor = newProcessor(gateway, activeUidProvider = { uidA }, clock = { now })

        // Attempts 1..4 stay PENDING with backoff and shouldRetryWork = true
        for (expectedAttempt in 1 until JarvisRepository.MAX_SYNC_ATTEMPTS) {
            val res = processor.processQueue(uidA)
            assertEquals(1, res.transientFailureCount)
            assertEquals(0, res.maxAttemptsReachedCount)
            assertTrue(res.shouldRetryWork)
            val task = repo.getAllSyncTasksForOwner(uidA).single()
            assertEquals(SyncQueueStatus.PENDING, task.status)
            assertEquals(expectedAttempt, task.attemptCount)
            assertEquals(SyncStatus.PENDING_CREATE, repo.getConversationById(uidA, convId)!!.syncStatus)
            now = task.nextRetryAt
        }

        // Attempt 5 hits MAX_SYNC_ATTEMPTS -> stays in Room as FAILED, no auto-retry!
        val finalRes = processor.processQueue(uidA)
        assertEquals(1, finalRes.maxAttemptsReachedCount)
        assertFalse(finalRes.shouldRetryWork)
        assertFalse(finalRes.hasPendingDueOrFuture)

        val preservedTask = repo.getAllSyncTasksForOwner(uidA).single()
        assertEquals(SyncQueueStatus.FAILED, preservedTask.status)
        assertEquals(JarvisRepository.MAX_SYNC_ATTEMPTS, preservedTask.attemptCount)
        assertNotNull(preservedTask.lastError)
        assertEquals(SyncStatus.FAILED, repo.getConversationById(uidA, convId)!!.syncStatus)

        // Subsequent automatic run does NOT retry or delete the FAILED task
        gateway.upsertedHeaders.clear()
        val subsequent = processor.processQueue(uidA)
        assertEquals(SyncStopReason.NO_PENDING_TASKS, subsequent.stoppedReason)
        assertFalse(subsequent.shouldRetryWork)
        assertEquals(1, repo.getAllSyncTasksForOwner(uidA).size)
        assertTrue(gateway.upsertedHeaders.isEmpty())

        // Explicit user deletion removes the FAILED row
        assertEquals(1, repo.deleteFailedSyncTasks(uidA))
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())
    }

    @Test
    fun `busy mutex preserves sync signal and processes newly added PENDING task without losing trigger`() = runBlocking {
        repo.createConversation(uidA, "First", AppLanguage.ENGLISH, remoteId = "conv_1", enqueueSync = true)

        val sharedMutex = Mutex()
        val sharedPending = ConcurrentHashMap.newKeySet<String>()
        val startedFirst = CompletableDeferred<Unit>()
        val allowFinishFirst = CompletableDeferred<Unit>()
        val rescheduleCalls = AtomicInteger(0)

        val gateway = FakeCloudGateway(
            onUpsertHeader = { id ->
                if (id == "conv_1") {
                    startedFirst.complete(Unit)
                    allowFinishFirst.await()
                }
                Result.success(Unit)
            }
        )

        val processor = newProcessor(
            gateway = gateway,
            activeUidProvider = { uidA },
            mutex = sharedMutex,
            pendingSet = sharedPending,
            onReschedule = { rescheduleCalls.incrementAndGet() }
        )

        val firstJob = async { processor.processQueue(uidA) }
        withTimeout(5_000L) { startedFirst.await() }

        // While mutex is held, enqueue a second conversation and trigger sync again.
        repo.createConversation(uidA, "Second", AppLanguage.ENGLISH, remoteId = "conv_2", enqueueSync = true)
        val secondResult = processor.processQueue(uidA)
        assertEquals(SyncStopReason.DEFERRED_BUSY, secondResult.stoppedReason)
        assertTrue(secondResult.shouldRetryWork)
        assertTrue(sharedPending.contains(uidA))

        allowFinishFirst.complete(Unit)
        val firstResult = withTimeout(5_000L) { firstJob.await() }

        // Active processor MUST loop and drain conv_2 before finishing!
        assertEquals(2, firstResult.succeededCount)
        assertEquals(listOf("conv_1", "conv_2"), gateway.upsertedHeaders)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())
        assertFalse(sharedPending.contains(uidA))
        assertEquals(0, rescheduleCalls.get())

        // Verify unlock-window safety callback fires when a signal remains in pendingOwnerRequests at unlock
        val unlockTestMutex = Mutex()
        val unlockTestPending = ConcurrentHashMap.newKeySet<String>()
        var rescheduleTriggeredFor: String? = null
        val unlockProcessor = newProcessor(
            gateway = FakeCloudGateway(),
            activeUidProvider = { uidA },
            mutex = unlockTestMutex,
            pendingSet = unlockTestPending,
            onReschedule = { uid -> rescheduleTriggeredFor = uid }
        )
        unlockTestMutex.lock()
        val deferredWhileLocked = unlockProcessor.processQueue(uidA)
        assertEquals(SyncStopReason.DEFERRED_BUSY, deferredWhileLocked.stoppedReason)
        assertTrue(unlockTestPending.contains(uidA))
        unlockTestMutex.unlock()
        // When no signal arrives during run, processor clears it and does not spuriously reschedule
        val drainAfterUnlock = unlockProcessor.processQueue(uidA)
        assertEquals(SyncStopReason.NO_PENDING_TASKS, drainAfterUnlock.stoppedReason)
        assertFalse(unlockTestPending.contains(uidA))
        assertNull(rescheduleTriggeredFor)
    }

    @Test
    fun `stale IN_PROGRESS recovery is scoped to ownerUid and ignores fresh IN_PROGRESS tasks`() = runBlocking {
        val now = System.currentTimeMillis() + 60_000L
        val staleTimeout = 120_000L

        repo.createConversation(uidA, "Stale A", AppLanguage.ENGLISH, remoteId = "conv_stale_a", enqueueSync = true)
        repo.createConversation(uidA, "Fresh A", AppLanguage.ENGLISH, remoteId = "conv_fresh_a", enqueueSync = true)
        repo.createConversation(uidB, "Stale B", AppLanguage.RUSSIAN, remoteId = "conv_stale_b", enqueueSync = true)

        val staleTaskA = repo.getAllSyncTasksForOwner(uidA).first { it.remoteConversationId == "conv_stale_a" }
        val freshTaskA = repo.getAllSyncTasksForOwner(uidA).first { it.remoteConversationId == "conv_fresh_a" }
        val staleTaskB = repo.getAllSyncTasksForOwner(uidB).single()

        // Mark A stale (now - 150s), A fresh (now - 20s), B stale (now - 150s)
        repo.markTaskInProgress(uidA, staleTaskA.id, now - 150_000L)
        repo.markTaskInProgress(uidA, freshTaskA.id, now - 20_000L)
        repo.markTaskInProgress(uidB, staleTaskB.id, now - 150_000L)

        // Atomic claim rejects claiming an already IN_PROGRESS task
        assertFalse(repo.claimTaskForExecution(uidA, freshTaskA.id, now))

        val gateway = FakeCloudGateway()
        val processor = newProcessor(
            gateway = gateway,
            activeUidProvider = { uidA },
            clock = { now },
            staleTimeoutMs = staleTimeout
        )

        val res = processor.processQueue(uidA)
        assertEquals(1, res.recoveredStaleCount)
        assertEquals(1, res.succeededCount)
        assertEquals(listOf("conv_stale_a"), gateway.upsertedHeaders)

        // Fresh A task MUST remain IN_PROGRESS (no premature duplicate execution)
        val remainingA = repo.getAllSyncTasksForOwner(uidA)
        assertEquals(1, remainingA.size)
        assertEquals("conv_fresh_a", remainingA.first().remoteConversationId)
        assertEquals(SyncQueueStatus.IN_PROGRESS, remainingA.first().status)
        assertTrue(res.shouldRetryWork)
        assertNotNull(res.nextDelayMillis)

        // Account B's stale IN_PROGRESS task MUST remain completely untouched!
        val remainingB = repo.getAllSyncTasksForOwner(uidB).single()
        assertEquals(SyncQueueStatus.IN_PROGRESS, remainingB.status)
    }

    @Test
    fun `atomic claim prevents double execution across two concurrent claim attempts`() = runBlocking {
        repo.createConversation(uidA, "Single Claim", AppLanguage.ENGLISH, remoteId = "conv_once", enqueueSync = true)
        val task = repo.getAllSyncTasksForOwner(uidA).single()
        assertTrue(repo.claimTaskForExecution(uidA, task.id, 100L))
        assertFalse(repo.claimTaskForExecution(uidA, task.id, 101L))
    }

    @Test
    fun `SyncQueueWorker honors auth mismatch, busy mutex, permanent errors, transient retry, and success`() = runBlocking {
        val convId = repo.createConversation(uidA, "Worker Chat", AppLanguage.ENGLISH, remoteId = "conv_w1", enqueueSync = true)
        repo.markConversationSynced(uidA, convId, "conv_w1")
        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, convId))

        var activeUid: String? = uidB
        var cloudEnabled = true
        val gateway = FakeCloudGateway()
        val mutex = Mutex()
        val processor = newProcessor(
            gateway = gateway,
            activeUidProvider = { activeUid },
            cloudEnabledProvider = { cloudEnabled },
            mutex = mutex
        )
        SyncQueueWorker.dependenciesProvider = {
            SyncWorkerDependencies(
                processor = processor,
                currentUserUidProvider = { activeUid },
                isCloudSyncEnabledProvider = { cloudEnabled }
            )
        }

        val input = Data.Builder().putString(SyncQueueWorker.KEY_OWNER_UID, uidA).build()

        // 1. Missing ownerUid -> success (no-op)
        val noUidWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context).build()
        assertEquals(ListenableWorker.Result.success(), noUidWorker.doWork())

        // 2. Account mismatch (active is B, worker targets A) -> success, tasks preserved
        val mismatchWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.success(), mismatchWorker.doWork())
        assertEquals(1, repo.getAllSyncTasksForOwner(uidA).size)
        assertTrue(gateway.deletedIds.isEmpty())

        // 3. Disabled sync -> success, tasks preserved
        activeUid = uidA
        cloudEnabled = false
        val disabledWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.success(), disabledWorker.doWork())
        assertEquals(1, repo.getAllSyncTasksForOwner(uidA).size)

        // 4. Busy mutex -> retry
        cloudEnabled = true
        mutex.lock()
        val busyWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.retry(), busyWorker.doWork())
        mutex.unlock()

        // 5. Transient error -> retry (task stays PENDING)
        gateway.onDelete = { Result.failure(IOException("Network unreachable")) }
        val transientWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.retry(), transientWorker.doWork())
        assertEquals(SyncQueueStatus.PENDING, repo.getAllSyncTasksForOwner(uidA).single().status)

        // 6. Permanent error -> success (NO infinite retry!), task preserved as FAILED, tombstone kept
        val currentTask = repo.getAllSyncTasksForOwner(uidA).single()
        repo.revertInProgressTaskToPending(uidA, currentTask.id, nextRetryAt = 0L, nowMs = 0L)
        db.jarvisDao().updateSyncTaskFailure(
            ownerUid = uidA,
            taskId = currentTask.id,
            status = SyncQueueStatus.PENDING,
            attemptCount = currentTask.attemptCount,
            nextRetryAt = 0L,
            error = null,
            updatedAt = 0L
        )
        gateway.onDelete = {
            Result.failure(
                FirebaseFirestoreException("Permission denied", FirebaseFirestoreException.Code.PERMISSION_DENIED)
            )
        }
        val permanentWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.success(), permanentWorker.doWork())
        assertEquals(SyncQueueStatus.FAILED, repo.getAllSyncTasksForOwner(uidA).single().status)
        assertNotNull(repo.getConversationByRemoteId(uidA, "conv_w1")) // Tombstone preserved

        // 7. Reset via explicit action and confirm successful delete finalizes tombstone & queue task
        repo.resetFailedTasksToPending(uidA, nowMs = 0L)
        gateway.onDelete = { Result.success(Unit) }
        val successWorker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(input)
            .build()
        assertEquals(ListenableWorker.Result.success(), successWorker.doWork())
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())
        assertNull(repo.getConversationByRemoteId(uidA, "conv_w1"))
    }

    @Test
    fun `SyncErrorClassifier and SyncWorkScheduler behave deterministically`() {
        assertEquals(
            SyncErrorDisposition.AUTH_REQUIRED,
            SyncErrorClassifier.classify(
                FirebaseFirestoreException("Auth", FirebaseFirestoreException.Code.UNAUTHENTICATED)
            )
        )
        assertEquals(
            SyncErrorDisposition.PERMANENT,
            SyncErrorClassifier.classify(
                FirebaseFirestoreException("Denied", FirebaseFirestoreException.Code.PERMISSION_DENIED)
            )
        )
        assertEquals(
            SyncErrorDisposition.PERMANENT,
            SyncErrorClassifier.classify(IllegalArgumentException("Bad id"))
        )
        assertEquals(
            SyncErrorDisposition.TRANSIENT,
            SyncErrorClassifier.classify(
                FirebaseFirestoreException("Down", FirebaseFirestoreException.Code.UNAVAILABLE)
            )
        )
        assertEquals(
            SyncErrorDisposition.TRANSIENT,
            SyncErrorClassifier.classify(IOException("Connection reset"))
        )

        val workA = SyncWorkScheduler.uniqueWorkNameForOwner(uidA)
        val workA2 = SyncWorkScheduler.uniqueWorkNameForOwner(uidA)
        val workB = SyncWorkScheduler.uniqueWorkNameForOwner(uidB)
        assertEquals(workA, workA2)
        assertNotEquals(workA, workB)
        assertFalse(workA.contains(uidA))
    }
}
