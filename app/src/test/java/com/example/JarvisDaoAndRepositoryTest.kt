package com.example

import android.content.Context
import android.database.sqlite.SQLiteConstraintException
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.example.core.localization.AppLanguage
import com.example.data.local.JarvisDatabase
import com.example.data.local.MessageEntity
import com.example.data.repository.JarvisRepository
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class JarvisDaoAndRepositoryTest {

    private val ownerUid = "user_alpha"
    private lateinit var db: JarvisDatabase
    private lateinit var repository: JarvisRepository

    @Before
    fun setUp() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(context, JarvisDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        repository = JarvisRepository(db.jarvisDao())
    }

    @After
    fun tearDown() {
        db.close()
    }

    @Test
    fun `insertConversation aborts on duplicate primary key without cascading delete`() = runBlocking {
        val convId = repository.createConversation(ownerUid, "Original", AppLanguage.ENGLISH)
        repository.addMessage(ownerUid, convId, isUser = true, content = "Important note", languageCode = "en-GB")

        val existing = db.jarvisDao().getConversationById(ownerUid, convId)!!
        try {
            db.jarvisDao().insertConversation(existing.copy(title = "Overwrite attempt"))
            fail("Expected SQLiteConstraintException on duplicate conversation id")
        } catch (_: SQLiteConstraintException) {
            // Expected safe abort instead of destructive REPLACE.
        }

        val messagesAfter = repository.getMessagesSnapshot(ownerUid, convId)
        assertEquals(1, messagesAfter.size)
        assertEquals("Important note", messagesAfter.first().content)
        assertEquals("Important note", db.jarvisDao().getConversationById(ownerUid, convId)!!.title)
    }

    @Test
    fun `updateConversation and saveConversationSafely preserve child messages`() = runBlocking {
        val convId = repository.createConversation(ownerUid, "Session", AppLanguage.ENGLISH)
        repository.addMessage(ownerUid, convId, isUser = true, content = "First question", languageCode = "en-GB")
        repository.addMessage(ownerUid, convId, isUser = false, content = "First answer", languageCode = "en-GB")

        val original = db.jarvisDao().getConversationById(ownerUid, convId)!!
        val updatedRows = repository.updateConversation(ownerUid, original.copy(title = "Renamed Session"))
        assertEquals(1, updatedRows)
        assertEquals(2, repository.getMessagesSnapshot(ownerUid, convId).size)
        assertEquals("Renamed Session", db.jarvisDao().getConversationById(ownerUid, convId)!!.title)

        val savedId = repository.saveConversationSafely(ownerUid, original.copy(title = "Safe Upsert"))
        assertEquals(convId, savedId)
        assertEquals(2, repository.getMessagesSnapshot(ownerUid, convId).size)
        assertEquals("Safe Upsert", db.jarvisDao().getConversationById(ownerUid, convId)!!.title)
    }

    @Test
    fun `messages with identical timestamp are ordered deterministically by id asc`() = runBlocking {
        val convId = repository.createConversation(ownerUid, "Same Timestamp", AppLanguage.ENGLISH)
        val ts = 1_700_000_000_000L
        db.jarvisDao().insertMessageAndUpdateConversation(
            ownerUid = ownerUid,
            conversationId = convId,
            isUser = true,
            content = "First",
            languageCode = "en-GB",
            isVoiceInput = false,
            engineId = JarvisRepository.DEFAULT_ENGINE_ID,
            timestamp = ts
        )
        db.jarvisDao().insertMessageAndUpdateConversation(
            ownerUid = ownerUid,
            conversationId = convId,
            isUser = false,
            content = "Second",
            languageCode = "en-GB",
            isVoiceInput = false,
            engineId = JarvisRepository.DEFAULT_ENGINE_ID,
            timestamp = ts
        )

        val flowMessages = repository.observeMessages(ownerUid, convId).first()
        val snapshotMessages = repository.getMessagesSnapshot(ownerUid, convId)
        assertEquals(listOf("First", "Second"), flowMessages.map { it.content })
        assertEquals(listOf("First", "Second"), snapshotMessages.map { it.content })
    }

    @Test
    fun `concurrent addMessage calls keep metadata messageCount consistent`() = runBlocking {
        val convId = repository.createConversation(ownerUid, "Concurrent", AppLanguage.ENGLISH)
        val total = 12

        val jobs = (1..total).map { idx ->
            async {
                repository.addMessage(
                    ownerUid = ownerUid,
                    conversationId = convId,
                    isUser = idx % 2 == 1,
                    content = "Message #$idx",
                    languageCode = "en-GB"
                )
            }
        }
        jobs.awaitAll()

        val conv = db.jarvisDao().getConversationById(ownerUid, convId)!!
        val messages = repository.getMessagesSnapshot(ownerUid, convId)
        assertEquals(total, messages.size)
        assertEquals(total, conv.messageCount)
        assertTrue(conv.lastMessagePreview.startsWith("Message #"))
    }

    @Test
    fun `addMessage fails cleanly when conversation does not exist`() = runBlocking {
        try {
            repository.addMessage(
                ownerUid = ownerUid,
                conversationId = 9999L,
                isUser = true,
                content = "Orphan message",
                languageCode = "en-GB"
            )
            fail("Expected IllegalStateException for missing conversation")
        } catch (_: IllegalStateException) {
            // Expected.
        }
        assertTrue(repository.getAllConversationsSnapshot(ownerUid).isEmpty())
    }

    @Test
    fun `default engineId matches MessageEntity default`() = runBlocking {
        val entityDefault = MessageEntity(
            conversationId = 1L,
            isUser = true,
            content = "test",
            languageCode = "en-GB"
        ).engineId
        assertEquals(entityDefault, JarvisRepository.DEFAULT_ENGINE_ID)
    }
}
