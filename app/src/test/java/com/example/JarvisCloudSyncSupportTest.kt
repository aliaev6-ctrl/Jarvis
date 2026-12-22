package com.example

import com.example.data.cloud.CloudSyncConstraints
import com.example.data.cloud.CloudSyncIds
import com.example.data.cloud.ConversationWritePlan
import com.example.data.cloud.ExistingConversationSnapshot
import com.example.data.cloud.MessageSyncComparable
import com.example.data.cloud.SyncedMessage
import com.example.data.cloud.chunkDocumentIdsForDelete
import com.example.data.cloud.planConversationWrite
import com.example.data.cloud.reconcileMessagesForPull
import com.example.data.cloud.sortMessagesDeterministically
import com.example.data.cloud.shouldCheckRemoteDeletion
import com.example.data.cloud.validateAndNormalizeSyncInput
import com.google.firebase.Timestamp
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

class JarvisCloudSyncSupportTest {

    @Test
    fun `isValidFirestoreId matches firestore rules regex and length bounds`() {
        assertTrue(CloudSyncIds.isValidFirestoreId("conv_1234-abcd"))
        assertTrue(CloudSyncIds.isValidFirestoreId("1"))
        assertTrue(CloudSyncIds.isValidFirestoreId("a".repeat(128)))

        assertFalse(CloudSyncIds.isValidFirestoreId(""))
        assertFalse(CloudSyncIds.isValidFirestoreId("a".repeat(129)))
        assertFalse(CloudSyncIds.isValidFirestoreId("conv/1"))
        assertFalse(CloudSyncIds.isValidFirestoreId("conv.1"))
        assertFalse(CloudSyncIds.isValidFirestoreId("conv 1"))
        assertFalse(CloudSyncIds.isValidFirestoreId("диалог_1"))
    }

    @Test
    fun `remote conversation IDs are deterministic per device and never collide across devices or users`() {
        val convA1 = CloudSyncIds.buildRemoteConversationId("userA", "dev_111", 1L)
        val convA1Repeat = CloudSyncIds.buildRemoteConversationId("userA", "dev_111", 1L)
        val convB1 = CloudSyncIds.buildRemoteConversationId("userA", "dev_222", 1L)
        val convOtherUser = CloudSyncIds.buildRemoteConversationId("userB", "dev_111", 1L)
        val convA2 = CloudSyncIds.buildRemoteConversationId("userA", "dev_111", 2L)

        assertEquals(convA1, convA1Repeat)
        assertNotEquals(convA1, convB1)
        assertNotEquals(convA1, convOtherUser)
        assertNotEquals(convA1, convA2)
        assertFalse(CloudSyncIds.isRawLocalNumericId(convA1))
        assertTrue(CloudSyncIds.isValidFirestoreId(convA1))
        assertTrue(convA1.startsWith("conv_"))
    }

    @Test
    fun `resolveConversationIdForWrite maps raw numeric IDs to UUID and preserves explicit remote IDs`() {
        val resolvedNumeric = CloudSyncIds.resolveConversationIdForWrite(
            rawConversationId = "42",
            userUid = "uid_1",
            deviceScopeId = "dev_abc"
        )
        assertTrue(resolvedNumeric.startsWith("conv_"))
        assertFalse(CloudSyncIds.isRawLocalNumericId(resolvedNumeric))
        assertTrue(CloudSyncIds.isValidFirestoreId(resolvedNumeric))

        val preservedLegacy = CloudSyncIds.resolveConversationIdForWrite(
            rawConversationId = "legacy_conv-99",
            userUid = "uid_1",
            deviceScopeId = "dev_abc"
        )
        assertEquals("legacy_conv-99", preservedLegacy)

        try {
            CloudSyncIds.resolveConversationIdForWrite("bad/id", "uid_1", "dev_abc")
            fail("Expected IllegalArgumentException for malformed conversation ID")
        } catch (_: IllegalArgumentException) {
            // Expected validation error.
        }
    }

    @Test
    fun `deterministic message IDs stay identical on retry and differ across messages`() {
        val convId = CloudSyncIds.buildRemoteConversationId("uid_1", "dev_abc", 7L)
        val msg1 = CloudSyncIds.buildRemoteMessageId("uid_1", convId, 10L)
        val msg1Retry = CloudSyncIds.buildRemoteMessageId("uid_1", convId, 10L)
        val msg2 = CloudSyncIds.buildRemoteMessageId("uid_1", convId, 11L)

        assertEquals(msg1, msg1Retry)
        assertNotEquals(msg1, msg2)
        assertTrue(CloudSyncIds.isValidFirestoreId(msg1))
        assertTrue(msg1.startsWith("msg_"))
    }

    @Test
    fun `planConversationWrite creates with count 1 when writing first message`() {
        val input = validateAndNormalizeSyncInput(
            title = "Mission Brief",
            messagePreview = "Hello Jarvis",
            messageCount = 5, // stale hint should not inflate first created cloud message
            isUser = true,
            content = "Hello Jarvis",
            languageCode = "en-GB",
            voiceInput = false,
            engineId = "gemini_ai"
        )
        val plan = planConversationWrite(
            existing = null,
            input = input,
            hasMessageContent = true,
            messageAlreadyExists = false,
            isHistoricalBackfill = false
        )
        assertTrue(plan is ConversationWritePlan.Create)
        val create = plan as ConversationWritePlan.Create
        assertEquals(1, create.messageCount)
        assertEquals("Hello Jarvis", create.lastMessagePreview)
    }

    @Test
    fun `planConversationWrite skips duplicate message IDs with NoOp`() {
        val existing = ExistingConversationSnapshot(
            title = "Existing",
            languageCode = "ru-RU",
            lastMessagePreview = "Latest message",
            messageCount = 4
        )
        val input = validateAndNormalizeSyncInput(
            title = "Existing",
            messagePreview = "Old message",
            messageCount = 2,
            isUser = true,
            content = "Old message",
            languageCode = "ru-RU",
            voiceInput = false,
            engineId = "gemini_ai"
        )
        val plan = planConversationWrite(
            existing = existing,
            input = input,
            hasMessageContent = true,
            messageAlreadyExists = true,
            isHistoricalBackfill = false
        )
        assertEquals(ConversationWritePlan.NoOp, plan)
    }

    @Test
    fun `planConversationWrite increments count atomically and protects preview on historical backfill`() {
        val existing = ExistingConversationSnapshot(
            title = "Session",
            languageCode = "en-GB",
            lastMessagePreview = "Newest reply",
            messageCount = 3
        )
        val oldMsgInput = validateAndNormalizeSyncInput(
            title = "Session",
            messagePreview = "Older question",
            messageCount = 1,
            isUser = true,
            content = "Older question",
            languageCode = "en-GB",
            voiceInput = false,
            engineId = "gemini_ai"
        )
        val backfillPlan = planConversationWrite(
            existing = existing,
            input = oldMsgInput,
            hasMessageContent = true,
            messageAlreadyExists = false,
            isHistoricalBackfill = true
        )
        assertTrue(backfillPlan is ConversationWritePlan.Update)
        val backfillUpdate = backfillPlan as ConversationWritePlan.Update
        assertEquals(4, backfillUpdate.messageCount)
        assertEquals("Newest reply", backfillUpdate.lastMessagePreview)

        val livePlan = planConversationWrite(
            existing = existing,
            input = oldMsgInput,
            hasMessageContent = true,
            messageAlreadyExists = false,
            isHistoricalBackfill = false
        )
        assertTrue(livePlan is ConversationWritePlan.Update)
        val liveUpdate = livePlan as ConversationWritePlan.Update
        assertEquals(4, liveUpdate.messageCount)
        assertEquals("Older question", liveUpdate.lastMessagePreview)
    }

    @Test
    fun `planConversationWrite metadata update preserves higher count and skips redundant write`() {
        val existing = ExistingConversationSnapshot(
            title = "Session",
            languageCode = "en-GB",
            lastMessagePreview = "Preview",
            messageCount = 6
        )
        val sameInput = validateAndNormalizeSyncInput(
            title = "Session",
            messagePreview = "Preview",
            messageCount = 2,
            isUser = true,
            content = "",
            languageCode = "en-GB",
            voiceInput = false,
            engineId = "room_sync"
        )
        assertEquals(
            ConversationWritePlan.NoOp,
            planConversationWrite(
                existing = existing,
                input = sameInput,
                hasMessageContent = false,
                messageAlreadyExists = false,
                isHistoricalBackfill = true
            )
        )
    }

    @Test
    fun `sortMessagesDeterministically breaks identical timestamp ties by id ascending`() {
        val ts = Timestamp(1_700_000_000L, 123_000)
        val messages = listOf(
            SyncedMessage(id = "msg_b", role = "assistant", content = "Second", createdAt = ts),
            SyncedMessage(id = "msg_null", role = "user", content = "Pending", createdAt = null),
            SyncedMessage(id = "msg_a", role = "user", content = "First", createdAt = ts),
            SyncedMessage(id = "msg_early", role = "user", content = "Zero", createdAt = Timestamp(1_699_999_999L, 0))
        )
        val ordered = sortMessagesDeterministically(messages)
        assertEquals(listOf("msg_early", "msg_a", "msg_b", "msg_null"), ordered.map { it.id })
    }

    @Test
    fun `reconcileMessagesForPull skips existing messages and preserves legitimate repeated copies in order`() {
        val local = listOf(
            MessageSyncComparable(isUser = true, content = "Yes", languageCode = "en-GB"),
            MessageSyncComparable(isUser = false, content = "Confirmed", languageCode = "en-GB")
        )
        val cloud = listOf(
            SyncedMessage(id = "m1", role = "user", content = "Yes", languageCode = "en-GB", createdAt = Timestamp(10, 0)),
            SyncedMessage(id = "m2", role = "assistant", content = "Confirmed", languageCode = "en-GB", createdAt = Timestamp(11, 0)),
            SyncedMessage(id = "m3", role = "user", content = "Yes", languageCode = "en-GB", createdAt = Timestamp(12, 0)),
            SyncedMessage(id = "m4", role = "assistant", content = "Proceeding", languageCode = "en-GB", createdAt = Timestamp(13, 0))
        )
        val missing = reconcileMessagesForPull(local, cloud)
        assertEquals(listOf("m3", "m4"), missing.map { it.id })
    }

    @Test
    fun `chunkDocumentIdsForDelete respects Firestore batch size limit`() {
        val ids = (1..950).map { "msg_$it" }
        val chunks = chunkDocumentIdsForDelete(ids)
        assertEquals(listOf(400, 400, 150), chunks.map { it.size })
        assertTrue(chunks.all { it.size <= CloudSyncConstraints.DELETE_BATCH_SIZE })
        assertTrue(chunkDocumentIdsForDelete(emptyList()).isEmpty())
    }

    @Test
    fun `firestore rules key sets exclude immutable fields from update keys`() {
        assertTrue("createdAt" in CloudSyncConstraints.CONVERSATION_CREATE_KEYS)
        assertTrue("userId" in CloudSyncConstraints.CONVERSATION_CREATE_KEYS)
        assertFalse("createdAt" in CloudSyncConstraints.CONVERSATION_UPDATE_KEYS)
        assertFalse("userId" in CloudSyncConstraints.CONVERSATION_UPDATE_KEYS)
        assertEquals(
            setOf("title", "languageCode", "lastMessagePreview", "messageCount", "updatedAt"),
            CloudSyncConstraints.CONVERSATION_UPDATE_KEYS
        )
        assertEquals(
            setOf("userId", "conversationId", "role", "content", "languageCode", "voiceInput", "engineId", "createdAt"),
            CloudSyncConstraints.MESSAGE_CREATE_KEYS
        )
    }

    @Test
    fun `clampQueryLimit stays within 1 to MAX_QUERY_LIMIT`() {
        assertEquals(1L, CloudSyncConstraints.clampQueryLimit(0L))
        assertEquals(1L, CloudSyncConstraints.clampQueryLimit(-50L))
        assertEquals(100L, CloudSyncConstraints.clampQueryLimit(100L))
        assertEquals(CloudSyncConstraints.MAX_QUERY_LIMIT, CloudSyncConstraints.clampQueryLimit(50_000L))
    }

    @Test
    fun `validateExplicitRemoteId preserves legacy numeric Firestore IDs without rewriting`() {
        assertEquals("1", CloudSyncIds.validateExplicitRemoteId("1"))
        assertEquals("42", CloudSyncIds.validateExplicitRemoteId(" 42 "))
        assertEquals("conv_abc-123", CloudSyncIds.validateExplicitRemoteId("conv_abc-123"))

        try {
            CloudSyncIds.validateExplicitRemoteId("bad/id")
            fail("Expected IllegalArgumentException for invalid explicit remote ID")
        } catch (_: IllegalArgumentException) {
            // Expected.
        }
    }

    @Test
    fun `shouldCheckRemoteDeletion only flags candidates inside loaded cloud window`() {
        // When cloud returned fewer than limit, entire archive is loaded -> check missing SYNCED docs
        assertTrue(
            shouldCheckRemoteDeletion(
                localUpdatedAtMs = 100L,
                cloudConversationCount = 10,
                queryLimit = 100L,
                oldestCloudUpdatedAtMs = 5_000L
            )
        )
        // When cloud hit the limit, older local docs outside the window MUST NOT be checked/deleted
        assertFalse(
            shouldCheckRemoteDeletion(
                localUpdatedAtMs = 4_999L,
                cloudConversationCount = 100,
                queryLimit = 100L,
                oldestCloudUpdatedAtMs = 5_000L
            )
        )
        assertTrue(
            shouldCheckRemoteDeletion(
                localUpdatedAtMs = 5_000L,
                cloudConversationCount = 100,
                queryLimit = 100L,
                oldestCloudUpdatedAtMs = 5_000L
            )
        )
    }
}
