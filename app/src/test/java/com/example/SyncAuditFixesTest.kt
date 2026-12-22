package com.example

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import androidx.work.Configuration
import androidx.work.Data
import androidx.work.ExistingWorkPolicy
import androidx.work.ListenableWorker
import androidx.work.WorkInfo
import androidx.work.WorkManager
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.TestListenableWorkerBuilder
import androidx.work.testing.WorkManagerTestInitHelper
import com.example.core.localization.AppLanguage
import com.example.data.local.JarvisDatabase
import com.example.data.local.LocalDeleteOutcome
import com.example.data.local.SyncQueueStatus
import com.example.data.local.SyncStatus
import com.example.data.repository.JarvisRepository
import com.example.data.settings.JarvisSettings
import com.example.data.settings.SettingsRepository
import com.example.data.sync.QueueSchedulePlan
import com.example.data.sync.SyncCloudGateway
import com.example.data.sync.SyncQueueProcessor
import com.example.data.sync.SyncQueueWorker
import com.example.data.sync.SyncStopReason
import com.example.data.sync.SyncWorkScheduler
import com.example.data.sync.SyncWorkerDependencies
import com.example.data.sync.computeQueueSchedulePlan
import com.example.data.sync.followUpDelayIfNeeded
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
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
import java.util.concurrent.atomic.AtomicBoolean

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class SyncAuditFixesTest {

    private val uidA = "audit_uid_A"
    private val uidB = "audit_uid_B"

    private lateinit var context: Context
    private lateinit var db: JarvisDatabase
    private lateinit var repo: JarvisRepository
    private lateinit var workManager: WorkManager

    @Before
    fun setUp() {
        context = ApplicationProvider.getApplicationContext()
        val config = Configuration.Builder()
            .setExecutor(SynchronousExecutor())
            .setTaskExecutor(SynchronousExecutor())
            .build()
        WorkManagerTestInitHelper.initializeTestWorkManager(context, config)
        workManager = WorkManager.getInstance(context)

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
        var onDelete: suspend (String) -> Result<Unit> = { Result.success(Unit) },
        var onUpsertHeader: suspend (String) -> Result<Unit> = { Result.success(Unit) },
        var onCreateMessage: suspend (String, String) -> Result<Unit> = { _, _ -> Result.success(Unit) }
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
        activeUidProvider: () -> String? = { uidA },
        cloudEnabledProvider: suspend () -> Boolean = { true },
        clock: () -> Long = { System.currentTimeMillis() },
        mutex: Mutex = Mutex(),
        pendingSet: MutableSet<String> = ConcurrentHashMap.newKeySet(),
        onReschedule: ((String) -> Unit)? = null
    ) = SyncQueueProcessor(
        repository = repo,
        cloudGateway = gateway,
        currentUserUidProvider = activeUidProvider,
        isCloudSyncEnabledProvider = cloudEnabledProvider,
        clock = clock,
        mutex = mutex,
        pendingOwnerRequests = pendingSet,
        onRescheduleRequired = onReschedule
    )

    // -------------------------------------------------------------------------
    // Fix 1: Bounded WorkManager scheduling (no unbounded APPEND_OR_REPLACE chains)
    // -------------------------------------------------------------------------

    @Test
    fun `fix1 repeated followUp enqueues stay bounded with zero chaining and isolate accounts`() {
        repeat(6) {
            SyncWorkScheduler.enqueueFollowUpSync(context, uidA, delayMillis = 0L)
            SyncWorkScheduler.enqueueFollowUpSync(context, uidA, delayMillis = 15_000L)
        }
        SyncWorkScheduler.enqueueFollowUpSync(context, uidB, delayMillis = 10_000L)

        val mainInfosA = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueWorkNameForOwner(uidA)).get()
        val followUpInfosA = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueFollowUpWorkNameForOwner(uidA)).get()
        val followUpInfosB = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueFollowUpWorkNameForOwner(uidB)).get()

        assertEquals(1, mainInfosA.size)
        assertEquals(1, followUpInfosA.size)
        assertEquals(1, followUpInfosB.size)
        assertEquals(WorkInfo.State.ENQUEUED, mainInfosA.single().state)
        assertEquals(WorkInfo.State.ENQUEUED, followUpInfosA.single().state)

        // Two-slot ping-pong targets prevent self-cancellation inside a running worker.
        val externalImmediate = SyncWorkScheduler.resolveFollowUpTarget(uidA, 0L, null)
        assertEquals(SyncWorkScheduler.SLOT_MAIN, externalImmediate.slot)
        assertEquals(ExistingWorkPolicy.KEEP, externalImmediate.policy)

        val externalDelayed = SyncWorkScheduler.resolveFollowUpTarget(uidA, 5_000L, null)
        assertEquals(SyncWorkScheduler.SLOT_FOLLOWUP, externalDelayed.slot)
        assertEquals(ExistingWorkPolicy.REPLACE, externalDelayed.policy)

        val fromMain = SyncWorkScheduler.resolveFollowUpTarget(uidA, 5_000L, SyncWorkScheduler.SLOT_MAIN)
        assertEquals(SyncWorkScheduler.SLOT_FOLLOWUP, fromMain.slot)
        assertEquals(ExistingWorkPolicy.REPLACE, fromMain.policy)

        val fromFollowUp = SyncWorkScheduler.resolveFollowUpTarget(uidA, 5_000L, SyncWorkScheduler.SLOT_FOLLOWUP)
        assertEquals(SyncWorkScheduler.SLOT_MAIN, fromFollowUp.slot)
        assertEquals(ExistingWorkPolicy.REPLACE, fromFollowUp.policy)

        // Cancelling account A cancels both slots without touching account B.
        SyncWorkScheduler.cancelForOwner(context, uidA)
        val mainAfterA = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueWorkNameForOwner(uidA)).get()
        val followUpAfterA = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueFollowUpWorkNameForOwner(uidA)).get()
        val followUpAfterB = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueFollowUpWorkNameForOwner(uidB)).get()

        assertEquals(WorkInfo.State.CANCELLED, mainAfterA.single().state)
        assertEquals(WorkInfo.State.CANCELLED, followUpAfterA.single().state)
        assertEquals(WorkInfo.State.ENQUEUED, followUpAfterB.single().state)
    }

    @Test
    fun `fix1 worker returns retry on unlock reschedule signal without enqueuing duplicate followup`() = runBlocking {
        val unlockFlag = AtomicBoolean(true)
        var followUpCalls = 0
        val processor = newProcessor(FakeCloudGateway())

        SyncQueueWorker.dependenciesProvider = {
            SyncWorkerDependencies(
                processor = processor,
                currentUserUidProvider = { uidA },
                isCloudSyncEnabledProvider = { true },
                onFollowUpRequested = { _, _ -> followUpCalls += 1 },
                unlockRescheduleFlag = unlockFlag
            )
        }

        val worker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(Data.Builder().putString(SyncQueueWorker.KEY_OWNER_UID, uidA).build())
            .build()

        assertEquals(ListenableWorker.Result.retry(), worker.doWork())
        assertEquals(0, followUpCalls)
    }

    // -------------------------------------------------------------------------
    // Fix 2: NO_PENDING_TASKS follow-up scheduling
    // -------------------------------------------------------------------------

    @Test
    fun `fix2 NO_PENDING_TASKS schedules delayed follow-up when future backoff or fresh in-progress exists`() = runBlocking {
        val now = System.currentTimeMillis() + 60_000L
        repo.createConversation(uidA, "Future Retry", AppLanguage.ENGLISH, remoteId = "conv_future", enqueueSync = true)
        val task = repo.getAllSyncTasksForOwner(uidA).single()
        val futureRetryAt = now + 45_000L
        db.jarvisDao().updateSyncTaskFailure(
            ownerUid = uidA,
            taskId = task.id,
            status = SyncQueueStatus.PENDING,
            attemptCount = 1,
            nextRetryAt = futureRetryAt,
            error = "Temp error",
            updatedAt = now
        )

        val processor = newProcessor(FakeCloudGateway(), clock = { now })
        val result = processor.processQueue(uidA)

        assertEquals(SyncStopReason.NO_PENDING_TASKS, result.stoppedReason)
        assertTrue(result.hasPendingDueOrFuture)
        assertTrue(result.shouldRetryWork)
        assertEquals(45_000L, followUpDelayIfNeeded(result))

        // Worker must forward that delay to onFollowUpRequested and return success (no tight retry loop).
        var scheduledOwner: String? = null
        var scheduledDelay: Long? = null
        SyncQueueWorker.dependenciesProvider = {
            SyncWorkerDependencies(
                processor = processor,
                currentUserUidProvider = { uidA },
                isCloudSyncEnabledProvider = { true },
                onFollowUpRequested = { uid, delay ->
                    scheduledOwner = uid
                    scheduledDelay = delay
                }
            )
        }
        val worker = TestListenableWorkerBuilder<SyncQueueWorker>(context)
            .setInputData(Data.Builder().putString(SyncQueueWorker.KEY_OWNER_UID, uidA).build())
            .build()
        assertEquals(ListenableWorker.Result.success(), worker.doWork())
        assertEquals(uidA, scheduledOwner)
        assertEquals(45_000L, scheduledDelay)
    }

    // -------------------------------------------------------------------------
    // Fix 3: Skip unnecessary empty WorkManager wakeups
    // -------------------------------------------------------------------------

    @Test
    fun `fix3 computeQueueSchedulePlan skips empty queues and delays non-due work`() {
        val now = 1_000_000L
        val staleTimeout = 120_000L

        assertEquals(
            QueueSchedulePlan.NoWork,
            computeQueueSchedulePlan(0, null, null, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.RunNow,
            computeQueueSchedulePlan(1, now - 100L, null, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.RunNow,
            computeQueueSchedulePlan(1, null, null, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.ScheduleDelayed(20_000L),
            computeQueueSchedulePlan(1, now + 20_000L, null, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.ScheduleDelayed(90_000L),
            computeQueueSchedulePlan(0, null, now - 30_000L, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.RunNow,
            computeQueueSchedulePlan(0, null, now - 130_000L, now, staleTimeout)
        )
        assertEquals(
            QueueSchedulePlan.ScheduleDelayed(15_000L),
            computeQueueSchedulePlan(1, now + 15_000L, now - 30_000L, now, staleTimeout)
        )
    }

    // -------------------------------------------------------------------------
    // Fix 4: Fresh DataStore cloudSyncEnabled instead of default true
    // -------------------------------------------------------------------------

    @Test
    fun `fix4 processor reads persisted cloudSyncEnabled false from fresh SettingsRepository`() = runBlocking {
        // Default in-memory JarvisSettings() starts with cloudSyncEnabled = true.
        assertTrue(JarvisSettings().cloudSyncEnabled)

        val settingsWriter = SettingsRepository(context)
        settingsWriter.setCloudSyncEnabled(false)

        val freshReader = SettingsRepository(context)
        assertFalse(freshReader.settingsFlow.first().cloudSyncEnabled)

        repo.createConversation(uidA, "Sync Disabled Conv", AppLanguage.ENGLISH, remoteId = "conv_disabled", enqueueSync = true)
        val gateway = FakeCloudGateway()
        val processor = newProcessor(
            gateway = gateway,
            cloudEnabledProvider = { freshReader.settingsFlow.first().cloudSyncEnabled }
        )

        val result = processor.processQueue(uidA)
        assertEquals(SyncStopReason.SYNC_DISABLED, result.stoppedReason)
        assertFalse(result.shouldRetryWork)
        assertTrue(gateway.upsertedHeaders.isEmpty())
        assertEquals(SyncQueueStatus.PENDING, repo.getAllSyncTasksForOwner(uidA).single().status)

        // Restore default for subsequent tests.
        settingsWriter.setCloudSyncEnabled(true)
    }

    // -------------------------------------------------------------------------
    // Fix 5: Defensive WorkManager enqueue after FAILED -> PENDING reset
    // -------------------------------------------------------------------------

    @Test
    fun `fix5 reset FAILED to PENDING preserves other accounts and enqueues defensive immediate work`() = runBlocking {
        repo.createConversation(uidA, "Failed A", AppLanguage.ENGLISH, remoteId = "conv_fa", enqueueSync = true)
        repo.createConversation(uidB, "Failed B", AppLanguage.ENGLISH, remoteId = "conv_fb", enqueueSync = true)

        val taskA = repo.getAllSyncTasksForOwner(uidA).single()
        val taskB = repo.getAllSyncTasksForOwner(uidB).single()
        db.jarvisDao().updateSyncTaskFailure(uidA, taskA.id, SyncQueueStatus.FAILED, 5, 0L, "errA", 0L)
        db.jarvisDao().updateSyncTaskFailure(uidB, taskB.id, SyncQueueStatus.FAILED, 5, 0L, "errB", 0L)

        val resetCount = repo.resetFailedTasksToPending(uidA)
        assertEquals(1, resetCount)
        if (resetCount > 0) {
            SyncWorkScheduler.enqueueImmediateSync(context, uidA)
        }

        val updatedA = repo.getAllSyncTasksForOwner(uidA).single()
        assertEquals(SyncQueueStatus.PENDING, updatedA.status)
        assertEquals(0, updatedA.attemptCount)
        assertNull(updatedA.lastError)

        // Account B stays untouched.
        val unchangedB = repo.getAllSyncTasksForOwner(uidB).single()
        assertEquals(SyncQueueStatus.FAILED, unchangedB.status)
        assertEquals(5, unchangedB.attemptCount)

        val infosA = workManager.getWorkInfosForUniqueWork(SyncWorkScheduler.uniqueWorkNameForOwner(uidA)).get()
        assertEquals(1, infosA.size)
        assertEquals(WorkInfo.State.ENQUEUED, infosA.single().state)
    }

    // -------------------------------------------------------------------------
    // Fix 6: Transient errors do NOT mark entities FAILED prematurely
    // -------------------------------------------------------------------------

    @Test
    fun `fix6 transient errors keep conversation and message PENDING until MAX_SYNC_ATTEMPTS`() = runBlocking {
        var now = System.currentTimeMillis() + 60_000L
        val convId = repo.createConversation(uidA, "Retry Entity", AppLanguage.ENGLISH, remoteId = "conv_retry_e", enqueueSync = true)
        val msgRecord = repo.addMessage(
            ownerUid = uidA,
            conversationId = convId,
            isUser = true,
            content = "Hello retry",
            language = AppLanguage.ENGLISH,
            enqueueSync = true
        )

        val gateway = FakeCloudGateway(
            onUpsertHeader = { Result.failure(IOException("Temporary offline")) },
            onCreateMessage = { _, _ -> Result.failure(IOException("Temporary offline")) }
        )
        val processor = newProcessor(gateway, clock = { now })

        // Attempts 1..MAX_SYNC_ATTEMPTS-1: entities must remain PENDING_CREATE (never FAILED).
        for (attempt in 1 until JarvisRepository.MAX_SYNC_ATTEMPTS) {
            val res = processor.processQueue(uidA)
            assertEquals(2, res.transientFailureCount)
            assertEquals(0, res.maxAttemptsReachedCount)

            val conv = repo.getConversationById(uidA, convId)!!
            val msg = repo.getMessageById(uidA, msgRecord.localMessageId)!!
            assertEquals(SyncStatus.PENDING_CREATE, conv.syncStatus)
            assertEquals(attempt, conv.retryCount)
            assertNotNull(conv.lastSyncError)
            assertEquals(SyncStatus.PENDING_CREATE, msg.syncStatus)
            assertEquals(attempt, msg.retryCount)
            assertNotNull(msg.lastSyncError)

            val tasks = repo.getAllSyncTasksForOwner(uidA)
            assertTrue(tasks.all { it.status == SyncQueueStatus.PENDING })
            now = tasks.maxOf { it.nextRetryAt }
        }

        // Final attempt hits MAX_SYNC_ATTEMPTS -> queue tasks AND entities transition to FAILED.
        val terminalRes = processor.processQueue(uidA)
        assertEquals(2, terminalRes.maxAttemptsReachedCount)
        assertFalse(terminalRes.shouldRetryWork)
        assertEquals(SyncStatus.FAILED, repo.getConversationById(uidA, convId)!!.syncStatus)
        assertEquals(SyncStatus.FAILED, repo.getMessageById(uidA, msgRecord.localMessageId)!!.syncStatus)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).all { it.status == SyncQueueStatus.FAILED })

        // Permanent error on a new message marks it FAILED immediately.
        val msg2 = repo.addMessage(
            ownerUid = uidA,
            conversationId = convId,
            isUser = false,
            content = "Denied reply",
            language = AppLanguage.ENGLISH,
            enqueueSync = true
        )
        gateway.onCreateMessage = { _, _ ->
            Result.failure(
                FirebaseFirestoreException("Denied", FirebaseFirestoreException.Code.PERMISSION_DENIED)
            )
        }
        val permRes = processor.processQueue(uidA)
        assertEquals(1, permRes.permanentFailureCount)
        assertEquals(SyncStatus.FAILED, repo.getMessageById(uidA, msg2.localMessageId)!!.syncStatus)
    }

    // -------------------------------------------------------------------------
    // Fix 7: Protect PENDING_DELETE tombstones from SYNCED overwrite
    // -------------------------------------------------------------------------

    @Test
    fun `fix7 soft-deleted PENDING_DELETE conversation is never overwritten with SYNCED`() = runBlocking {
        // Case A: Direct DAO/Repository guard check.
        val directConvId = repo.createConversation(uidA, "Direct Tombstone", AppLanguage.ENGLISH, remoteId = "conv_td", enqueueSync = true)
        repo.markConversationSynced(uidA, directConvId, "conv_td")
        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, directConvId))

        repo.markConversationSynced(uidA, directConvId, "conv_td")
        val afterDirectSynced = repo.getConversationByRemoteId(uidA, "conv_td")!!
        assertTrue(afterDirectSynced.isDeleted)
        assertEquals(SyncStatus.PENDING_DELETE, afterDirectSynced.syncStatus)

        repo.markConversationSyncFailed(uidA, directConvId, "conv_td", "err", 1)
        val afterDirectFailed = repo.getConversationByRemoteId(uidA, "conv_td")!!
        assertTrue(afterDirectFailed.isDeleted)
        assertEquals(SyncStatus.PENDING_DELETE, afterDirectFailed.syncStatus)

        // Case B: Mid-flight UPSERT_CONV completes AFTER conversation is soft-deleted.
        val raceConvId = repo.createConversation(uidA, "Race Upsert", AppLanguage.ENGLISH, remoteId = "conv_race_upsert", enqueueSync = true)
        val upsertStarted = CompletableDeferred<Unit>()
        val allowUpsertFinish = CompletableDeferred<Unit>()
        val gateway = FakeCloudGateway(
            onUpsertHeader = { id ->
                if (id == "conv_race_upsert") {
                    upsertStarted.complete(Unit)
                    allowUpsertFinish.await()
                }
                Result.success(Unit)
            },
            onDelete = { id ->
                if (id == "conv_race_upsert") Result.failure(IOException("Keep tombstone for check"))
                else Result.success(Unit)
            }
        )
        val processor = newProcessor(gateway)
        val job = async { processor.processQueue(uidA) }
        withTimeout(5_000L) { upsertStarted.await() }

        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, raceConvId))
        allowUpsertFinish.complete(Unit)
        withTimeout(5_000L) { job.await() }

        val tombstoneAfterUpsert = repo.getConversationByRemoteId(uidA, "conv_race_upsert")!!
        assertTrue(tombstoneAfterUpsert.isDeleted)
        assertEquals(SyncStatus.PENDING_DELETE, tombstoneAfterUpsert.syncStatus)

        // Case C: Mid-flight CREATE_MESSAGE completes AFTER conversation is soft-deleted.
        val msgRaceConvId = repo.createConversation(uidA, "Race Msg", AppLanguage.ENGLISH, remoteId = "conv_race_msg", enqueueSync = false)
        repo.markConversationSynced(uidA, msgRaceConvId, "conv_race_msg")
        repo.addMessage(
            ownerUid = uidA,
            conversationId = msgRaceConvId,
            isUser = true,
            content = "In flight",
            language = AppLanguage.ENGLISH,
            enqueueSync = true
        )
        val msgStarted = CompletableDeferred<Unit>()
        val allowMsgFinish = CompletableDeferred<Unit>()
        val msgGateway = FakeCloudGateway(
            onCreateMessage = { convRemoteId, _ ->
                if (convRemoteId == "conv_race_msg") {
                    msgStarted.complete(Unit)
                    allowMsgFinish.await()
                }
                Result.success(Unit)
            },
            onDelete = { Result.failure(IOException("Hold tombstone")) }
        )
        val msgProcessor = newProcessor(msgGateway)
        val msgJob = async { msgProcessor.processQueue(uidA) }
        withTimeout(5_000L) { msgStarted.await() }

        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, msgRaceConvId))
        allowMsgFinish.complete(Unit)
        withTimeout(5_000L) { msgJob.await() }

        val tombstoneAfterMsg = repo.getConversationByRemoteId(uidA, "conv_race_msg")!!
        assertTrue(tombstoneAfterMsg.isDeleted)
        assertEquals(SyncStatus.PENDING_DELETE, tombstoneAfterMsg.syncStatus)
    }
}
