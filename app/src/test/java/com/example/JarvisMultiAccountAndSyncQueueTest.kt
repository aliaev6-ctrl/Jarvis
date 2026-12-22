package com.example

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.example.core.localization.AppLanguage
import com.example.data.cloud.CloudSyncIds
import com.example.data.cloud.SyncedConversation
import com.example.data.cloud.SyncedMessage
import com.example.data.local.ConversationEntity
import com.example.data.local.JarvisDatabase
import com.example.data.local.LocalDeleteOutcome
import com.example.data.local.SYNC_QUEUE_NO_MESSAGE_ID
import com.example.data.local.SyncOperation
import com.example.data.local.SyncQueueStatus
import com.example.data.local.SyncStatus
import com.example.data.repository.JarvisRepository
import com.example.data.repository.LegacyClaimPlan
import com.google.firebase.Timestamp
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class JarvisMultiAccountAndSyncQueueTest {

    private val uidA = "google_uid_A"
    private val uidB = "google_uid_B"

    private lateinit var db: JarvisDatabase
    private lateinit var repo: JarvisRepository

    @Before
    fun setUp() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(context, JarvisDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        repo = JarvisRepository(db.jarvisDao())
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `ownerUid strictly isolates conversations, messages, search, Flow, queue, and clearAll`() = runBlocking {
        val convA = repo.createConversation(uidA, "Alpha Secret", AppLanguage.ENGLISH, enqueueSync = true)
        val msgA = repo.addMessage(uidA, convA, true, "Alpha payload", "en-GB", enqueueSync = true)

        val convB = repo.createConversation(uidB, "Beta Secret", AppLanguage.RUSSIAN, enqueueSync = true)
        val msgB = repo.addMessage(uidB, convB, true, "Beta payload", "ru-RU", enqueueSync = true)

        // Legacy unowned record
        val legacyId = db.jarvisDao().insertConversation(
            ConversationEntity(title = "Legacy Secret", languageCode = "en-GB", ownerUid = "", syncStatus = SyncStatus.LOCAL_ONLY)
        )

        // Account A cannot see B or legacy in any query
        assertEquals(listOf(convA), repo.observeConversations(uidA).first().map { it.id })
        assertEquals(listOf(convA), repo.getAllConversationsSnapshot(uidA).map { it.id })
        assertTrue(repo.searchConversations(uidA, "Beta").first().isEmpty())
        assertTrue(repo.searchConversations(uidA, "Legacy").first().isEmpty())
        assertNull(repo.getConversationById(uidA, convB))
        assertNull(repo.getConversationById(uidA, legacyId))
        assertTrue(repo.observeMessages(uidA, convB).first().isEmpty())
        assertTrue(repo.getMessagesSnapshot(uidA, convB).isEmpty())
        assertNull(repo.getMessageById(uidA, msgB.localMessageId))
        assertEquals(0, db.jarvisDao().getMessageCount(uidA, convB))

        // Queue isolation
        val queueA = repo.getAllSyncTasksForOwner(uidA)
        val queueB = repo.getAllSyncTasksForOwner(uidB)
        assertTrue(queueA.all { it.ownerUid == uidA })
        assertTrue(queueB.all { it.ownerUid == uidB })
        assertEquals(1, queueA.count { it.operation == SyncOperation.CREATE_MESSAGE && it.remoteMessageId == msgA.remoteMessageId })

        // Cross-account delete does nothing
        assertEquals(LocalDeleteOutcome.NOT_FOUND, repo.deleteConversationSafely(uidA, convB))
        assertNotNull(repo.getConversationById(uidB, convB))

        // clearAllForOwnerSafely for A leaves B and legacy intact
        repo.clearAllForOwnerSafely(uidA)
        assertTrue(repo.getAllConversationsSnapshot(uidA).isEmpty())
        assertEquals(listOf(convB), repo.getAllConversationsSnapshot(uidB).map { it.id })
        assertEquals(1, repo.getLegacyConversations().size)
    }

    @Test
    fun `sync_queue enforces real SQLite uniqueness for UPSERT_CONV, CREATE_MESSAGE, and DELETE_CONV`() = runBlocking {
        val convId = repo.createConversation(uidA, "Queue Dedup", AppLanguage.ENGLISH, remoteId = "conv_dedup_1")

        // Repeated UPSERT_CONV (uses '' sentinel, never NULL!)
        val u1 = repo.enqueueConversationUpsert(uidA, convId, "conv_dedup_1", nowMs = 100L)
        val u2 = repo.enqueueConversationUpsert(uidA, convId, "conv_dedup_1", nowMs = 200L)
        assertEquals(u1, u2)
        val upserts = repo.getAllSyncTasksForOwner(uidA).filter { it.operation == SyncOperation.UPSERT_CONV }
        assertEquals(1, upserts.size)
        assertEquals(SYNC_QUEUE_NO_MESSAGE_ID, upserts.first().remoteMessageId)

        // Repeated CREATE_MESSAGE
        val m1 = repo.enqueueMessageCreate(uidA, 10L, "conv_dedup_1", "msg_fixed_1", nowMs = 100L)
        val m2 = repo.enqueueMessageCreate(uidA, 10L, "conv_dedup_1", "msg_fixed_1", nowMs = 300L)
        assertEquals(m1, m2)
        assertEquals(1, repo.getAllSyncTasksForOwner(uidA).count { it.operation == SyncOperation.CREATE_MESSAGE })

        // CREATE_MESSAGE rejects blank remoteMessageId
        try {
            repo.enqueueMessageCreate(uidA, 10L, "conv_dedup_1", "", nowMs = 300L)
            fail("Expected IllegalArgumentException for blank remoteMessageId")
        } catch (_: IllegalArgumentException) {
            // Expected.
        }

        // Repeated DELETE_CONV cancels UPSERT_CONV & CREATE_MESSAGE and keeps strictly 1 delete task
        val d1 = repo.enqueueConversationDelete(uidA, convId, "conv_dedup_1", nowMs = 400L)
        val d2 = repo.enqueueConversationDelete(uidA, convId, "conv_dedup_1", nowMs = 500L)
        assertEquals(d1, d2)
        val tasksAfterDelete = repo.getAllSyncTasksForOwner(uidA)
        assertEquals(1, tasksAfterDelete.size)
        assertEquals(SyncOperation.DELETE_CONV, tasksAfterDelete.first().operation)
        assertEquals(SYNC_QUEUE_NO_MESSAGE_ID, tasksAfterDelete.first().remoteMessageId)
    }

    @Test
    fun `deleting unsynced LOCAL_ONLY or PENDING_CREATE conversation skips cloud delete and cancels pending tasks`() = runBlocking {
        // Case 1: LOCAL_ONLY
        val localOnlyId = repo.createConversation(uidA, "Local Draft", AppLanguage.ENGLISH, enqueueSync = false)
        assertEquals(LocalDeleteOutcome.DELETED_LOCALLY_ONLY, repo.deleteConversationSafely(uidA, localOnlyId))
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())

        // Case 2: PENDING_CREATE with queued (not in-progress) tasks
        val pendingId = repo.createConversation(uidA, "Pending Draft", AppLanguage.ENGLISH, enqueueSync = true)
        repo.addMessage(uidA, pendingId, true, "Offline hello", "en-GB", enqueueSync = true)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isNotEmpty())

        val pendingOutcome = repo.deleteConversationSafely(uidA, pendingId)
        assertEquals(LocalDeleteOutcome.DELETED_LOCALLY_ONLY, pendingOutcome)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).isEmpty())
        assertTrue(repo.getAllConversationsSnapshot(uidA).isEmpty())

        // Case 3: PENDING_CREATE whose UPSERT_CONV is IN_PROGRESS must tombstone + queue DELETE_CONV
        val inFlightId = repo.createConversation(uidA, "In Flight", AppLanguage.ENGLISH, remoteId = "conv_inflight", enqueueSync = true)
        val task = repo.getAllSyncTasksForOwner(uidA).first()
        repo.markTaskInProgress(uidA, task.id)
        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, inFlightId))
        assertTrue(repo.getAllConversationsSnapshot(uidA).isEmpty())
        assertEquals(1, repo.getPendingDeleteConversations(uidA).size)
        assertTrue(repo.getAllSyncTasksForOwner(uidA).any { it.operation == SyncOperation.DELETE_CONV })

        // Case 4: SYNCED conversation tombstones + queues DELETE_CONV, finalizes only after cloud success
        val syncedId = repo.createConversation(uidA, "Synced", AppLanguage.ENGLISH, remoteId = "conv_synced_1")
        repo.markConversationSynced(uidA, syncedId, "conv_synced_1")
        assertEquals(LocalDeleteOutcome.QUEUED_CLOUD_DELETE, repo.deleteConversationSafely(uidA, syncedId))
        val deleteTask = repo.getAllSyncTasksForOwner(uidA).first { it.remoteConversationId == "conv_synced_1" }
        assertEquals(SyncOperation.DELETE_CONV, deleteTask.operation)
        assertEquals(SyncQueueStatus.PENDING, deleteTask.status)

        // Incoming pull MUST NOT resurrect tombstone
        val pull = repo.upsertCloudConversationsSnapshot(
            ownerUid = uidA,
            cloudConversations = listOf(SyncedConversation(id = "conv_synced_1", userId = uidA, title = "Synced"))
        )
        assertEquals(1, pull.skippedTombstones)
        assertTrue(repo.getAllConversationsSnapshot(uidA).isEmpty())

        // After cloud confirms delete, finalize removes tombstone & queue task
        repo.finalizeRemoteDeletion(uidA, syncedId, "conv_synced_1", deleteTask.id)
        assertNull(repo.getConversationByRemoteId(uidA, "conv_synced_1"))
    }

    @Test
    fun `pull restoration preserves exact legacy numeric conversation IDs and auto-ID messages without duplicates`() = runBlocking {
        val cloudConvs = listOf(
            SyncedConversation(
                id = "1",
                userId = uidA,
                title = "Legacy Numeric Chat",
                languageCode = "en-GB",
                lastMessagePreview = "Restored reply",
                messageCount = 2L,
                createdAt = Timestamp(1_700_000_000L, 0),
                updatedAt = Timestamp(1_700_000_010L, 0)
            ),
            SyncedConversation(
                id = "conv_modern-uuid",
                userId = uidA,
                title = "Modern Chat",
                languageCode = "ru-RU",
                lastMessagePreview = "Привет",
                messageCount = 1L,
                createdAt = Timestamp(1_700_000_020L, 0),
                updatedAt = Timestamp(1_700_000_020L, 0)
            )
        )

        val summary1 = repo.upsertCloudConversationsSnapshot(uidA, cloudConvs)
        assertEquals(2, summary1.insertedConversations)

        val restoredLegacy = repo.getConversationByRemoteId(uidA, "1")
        assertNotNull(restoredLegacy)
        assertEquals("1", restoredLegacy!!.remoteId) // Exact numeric ID preserved!
        assertEquals(SyncStatus.SYNCED, restoredLegacy.syncStatus)
        assertFalse(restoredLegacy.messagesHydrated)

        val legacyMsgs = listOf(
            SyncedMessage(id = "autoIdXyZ1", userId = uidA, conversationId = "1", role = "user", content = "Old Q", createdAt = Timestamp(1_700_000_001L, 0)),
            SyncedMessage(id = "autoIdXyZ2", userId = uidA, conversationId = "1", role = "assistant", content = "Restored reply", createdAt = Timestamp(1_700_000_005L, 0))
        )
        assertEquals(2, repo.mergeCloudMessages(uidA, restoredLegacy.id, legacyMsgs, markHydrated = true))
        // Repeated pull inserts 0 duplicates
        assertEquals(0, repo.mergeCloudMessages(uidA, restoredLegacy.id, legacyMsgs, markHydrated = true))
        val hydrated = repo.getConversationById(uidA, restoredLegacy.id)!!
        assertTrue(hydrated.messagesHydrated)
        assertEquals(listOf("autoIdXyZ1", "autoIdXyZ2"), repo.getMessagesSnapshot(uidA, restoredLegacy.id).map { it.remoteId })

        // Local PENDING_UPDATE is not clobbered by pull
        repo.addMessage(uidA, restoredLegacy.id, true, "New local turn", "en-GB", enqueueSync = true)
        val updatedSummary = repo.upsertCloudConversationsSnapshot(
            uidA,
            listOf(cloudConvs.first().copy(title = "Stale Cloud Title"))
        )
        assertEquals(1, updatedSummary.skippedConflicts)
        assertEquals("Legacy Numeric Chat", repo.getConversationById(uidA, restoredLegacy.id)!!.title)
    }

    @Test
    fun `explicit legacy claim assigns ownerUid, reuses Step 3 remoteId formula, and avoids UNIQUE collision`() = runBlocking {
        val legacyConvId = db.jarvisDao().insertConversation(
            ConversationEntity(title = "Before Auth", languageCode = "en-GB", ownerUid = "", syncStatus = SyncStatus.LOCAL_ONLY)
        )
        val legacyMsgId = db.jarvisDao().insertMessage(
            com.example.data.local.MessageEntity(
                conversationId = legacyConvId,
                isUser = true,
                content = "Keep me",
                languageCode = "en-GB",
                ownerUid = "",
                syncStatus = SyncStatus.LOCAL_ONLY
            )
        )

        val candidateConvId = CloudSyncIds.buildRemoteConversationId(uidA, "dev_prev", legacyConvId)
        val candidateMsgId = CloudSyncIds.buildRemoteMessageId(uidA, candidateConvId, legacyMsgId)

        val claimed = repo.applyLegacyClaimPlan(
            ownerUid = uidA,
            plan = LegacyClaimPlan(
                conversationId = legacyConvId,
                remoteConversationId = candidateConvId,
                remoteConversationAlreadyExists = true,
                messageRemoteIds = mapOf(legacyMsgId to candidateMsgId)
            )
        )
        assertTrue(claimed)
        assertEquals(0, repo.observeLegacyConversationCount().first())
        val owned = repo.getConversationById(uidA, legacyConvId)!!
        assertEquals(candidateConvId, owned.remoteId)
        assertEquals(SyncStatus.PENDING_UPDATE, owned.syncStatus)
        assertEquals(listOf(candidateMsgId), repo.getMessagesSnapshot(uidA, legacyConvId).map { it.remoteId })
        assertEquals(1, repo.getAllSyncTasksForOwner(uidA).size)
    }
}
