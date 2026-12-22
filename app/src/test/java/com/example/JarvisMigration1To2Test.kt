package com.example

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import androidx.test.core.app.ApplicationProvider
import com.example.data.local.JarvisDatabase
import com.example.data.local.JarvisDbBackupManager
import com.example.data.local.SyncStatus
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class JarvisMigration1To2Test {

    private fun createV1Database(context: Context, dbName: String) {
        val dbFile = context.getDatabasePath(dbName)
        dbFile.parentFile?.mkdirs()
        if (dbFile.exists()) dbFile.delete()

        val db = SQLiteDatabase.openOrCreateDatabase(dbFile, null)
        try {
            db.execSQL(
                """
                CREATE TABLE IF NOT EXISTS `conversations` (
                    `id` INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                    `title` TEXT NOT NULL,
                    `languageCode` TEXT NOT NULL,
                    `createdAt` INTEGER NOT NULL,
                    `updatedAt` INTEGER NOT NULL,
                    `lastMessagePreview` TEXT NOT NULL,
                    `messageCount` INTEGER NOT NULL
                )
                """.trimIndent()
            )
            db.execSQL(
                """
                CREATE TABLE IF NOT EXISTS `messages` (
                    `id` INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                    `conversationId` INTEGER NOT NULL,
                    `isUser` INTEGER NOT NULL,
                    `content` TEXT NOT NULL,
                    `languageCode` TEXT NOT NULL,
                    `timestamp` INTEGER NOT NULL,
                    `isVoiceInput` INTEGER NOT NULL,
                    `engineId` TEXT NOT NULL,
                    FOREIGN KEY(`conversationId`) REFERENCES `conversations`(`id`) ON UPDATE NO ACTION ON DELETE CASCADE
                )
                """.trimIndent()
            )
            db.execSQL("CREATE INDEX IF NOT EXISTS `index_messages_conversationId` ON `messages` (`conversationId`)")

            // Seed rich v1 data: English, Cyrillic, identical timestamps, voice input, different engines.
            db.execSQL(
                "INSERT INTO conversations (id, title, languageCode, createdAt, updatedAt, lastMessagePreview, messageCount) " +
                    "VALUES (1, 'Брифинг по проекту', 'ru-RU', 1700000000000, 1700000005000, 'Всё готово к запуску', 2)"
            )
            db.execSQL(
                "INSERT INTO conversations (id, title, languageCode, createdAt, updatedAt, lastMessagePreview, messageCount) " +
                    "VALUES (2, 'Arc Reactor Notes', 'en-GB', 1700000010000, 1700000010000, 'Nominal output', 2)"
            )
            db.execSQL(
                "INSERT INTO messages (id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId) " +
                    "VALUES (10, 1, 1, 'Привет, Джарвис!', 'ru-RU', 1700000001000, 1, 'gemini_ai')"
            )
            db.execSQL(
                "INSERT INTO messages (id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId) " +
                    "VALUES (11, 1, 0, 'Всё готово к запуску', 'ru-RU', 1700000005000, 0, 'gemini_ai')"
            )
            db.execSQL(
                "INSERT INTO messages (id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId) " +
                    "VALUES (12, 2, 1, 'Status check', 'en-GB', 1700000010000, 0, 'local_demo')"
            )
            db.execSQL(
                "INSERT INTO messages (id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId) " +
                    "VALUES (13, 2, 0, 'Nominal output', 'en-GB', 1700000010000, 0, 'local_demo')"
            )
            db.version = 1
        } finally {
            db.close()
        }
    }

    @Test
    fun `parseSqliteVersion and VACUUM INTO probe check actual SQLite version`() {
        assertFalse(JarvisDbBackupManager.isVacuumIntoSupportedByVersion("3.26.9"))
        assertTrue(JarvisDbBackupManager.isVacuumIntoSupportedByVersion("3.27.0"))
        assertTrue(JarvisDbBackupManager.isVacuumIntoSupportedByVersion("3.45.2"))
        assertTrue(JarvisDbBackupManager.isVacuumIntoSupportedByVersion("4.0.0"))
        assertFalse(JarvisDbBackupManager.isVacuumIntoSupportedByVersion(null))
        assertFalse(JarvisDbBackupManager.isVacuumIntoSupportedByVersion("invalid"))
    }

    @Test
    fun `migration 1 to 2 preserves every original field, creates verified backup, and keeps legacy rows unowned`() = runBlocking {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbName = "test_jarvis_migrate_vacuum.db"
        createV1Database(context, dbName)

        val roomDb = JarvisDatabase.buildVerifiedDatabase(
            appContext = context,
            dbName = dbName,
            allowMainThreadQueries = true,
            forceCheckpointFallback = false
        )
        try {
            val backup = JarvisDatabase.lastBackupResult
            assertNotNull(backup)
            assertTrue(backup!!.backupFile.exists())
            assertEquals(2L, backup.baselineDigest.conversationsCount)
            assertEquals(4L, backup.baselineDigest.messagesCount)

            val dao = roomDb.jarvisDao()
            // Legacy rows MUST stay ownerUid = '' and never appear for any Google account.
            assertTrue(dao.getAllConversations("google_uid_a").isEmpty())
            assertEquals(2, dao.observeLegacyConversationCount().first())

            val legacyConvs = dao.getLegacyConversations()
            assertEquals(2, legacyConvs.size)
            val ruConv = legacyConvs.first { it.id == 1L }
            assertEquals("Брифинг по проекту", ruConv.title)
            assertEquals("ru-RU", ruConv.languageCode)
            assertEquals(1700000000000L, ruConv.createdAt)
            assertEquals(1700000005000L, ruConv.updatedAt)
            assertEquals("Всё готово к запуску", ruConv.lastMessagePreview)
            assertEquals(2, ruConv.messageCount)
            assertEquals("", ruConv.ownerUid)
            assertNull(ruConv.remoteId)
            assertEquals(SyncStatus.LOCAL_ONLY, ruConv.syncStatus)
            assertFalse(ruConv.isDeleted)
            assertTrue(ruConv.messagesHydrated)

            val ruMsgs = dao.getLegacyMessagesForConversation(1L)
            assertEquals(listOf("Привет, Джарвис!", "Всё готово к запуску"), ruMsgs.map { it.content })
            assertEquals(listOf(true, false), ruMsgs.map { it.isVoiceInput })
            assertEquals(listOf("gemini_ai", "gemini_ai"), ruMsgs.map { it.engineId })
            assertTrue(ruMsgs.all { it.ownerUid == "" && it.remoteId == null && it.syncStatus == SyncStatus.LOCAL_ONLY })

            val enMsgs = dao.getLegacyMessagesForConversation(2L)
            assertEquals(listOf(12L, 13L), enMsgs.map { it.id })
            assertEquals(listOf("Status check", "Nominal output"), enMsgs.map { it.content })
            assertEquals(listOf("local_demo", "local_demo"), enMsgs.map { it.engineId })

            // sync_queue table exists and is empty after migration.
            assertTrue(dao.getAllSyncTasksForOwner("google_uid_a").isEmpty())
        } finally {
            roomDb.close()
            context.deleteDatabase(dbName)
        }
    }

    @Test
    fun `checkpoint close single-file backup fallback produces verified integrity-checked backup and migrates safely`() = runBlocking {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbName = "test_jarvis_migrate_fallback.db"
        createV1Database(context, dbName)

        val roomDb = JarvisDatabase.buildVerifiedDatabase(
            appContext = context,
            dbName = dbName,
            allowMainThreadQueries = true,
            forceCheckpointFallback = true
        )
        try {
            val backup = JarvisDatabase.lastBackupResult
            assertNotNull(backup)
            assertFalse(backup!!.usedVacuumInto)
            assertTrue(backup.backupFile.exists())
            assertEquals(2, roomDb.jarvisDao().getLegacyConversations().size)
        } finally {
            roomDb.close()
            context.deleteDatabase(dbName)
        }
    }

    @Test
    fun `backup aborts migration without altering original database when v1 schema is incomplete`() {
        val context = ApplicationProvider.getApplicationContext<Context>()
        val dbName = "test_jarvis_corrupt_v1.db"
        val dbFile = context.getDatabasePath(dbName)
        dbFile.parentFile?.mkdirs()
        val raw = SQLiteDatabase.openOrCreateDatabase(dbFile, null)
        try {
            raw.execSQL("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
            raw.execSQL("INSERT INTO notes (id, body) VALUES (1, 'Keep me safe')")
            raw.version = 1
        } finally {
            raw.close()
        }

        val originalSize = dbFile.length()
        try {
            JarvisDatabase.buildVerifiedDatabase(
                appContext = context,
                dbName = dbName,
                allowMainThreadQueries = true
            )
            fail("Expected backup manager to abort migration safely on incomplete v1 schema")
        } catch (_: IllegalStateException) {
            // Expected abort without touching original DB.
        }

        assertTrue(dbFile.exists())
        assertEquals(originalSize, dbFile.length())
        val check = SQLiteDatabase.openDatabase(dbFile.absolutePath, null, SQLiteDatabase.OPEN_READONLY)
        try {
            assertEquals(1, check.version)
            check.rawQuery("SELECT body FROM notes WHERE id = 1", null).use { c ->
                assertTrue(c.moveToFirst())
                assertEquals("Keep me safe", c.getString(0))
            }
        } finally {
            check.close()
            context.deleteDatabase(dbName)
        }
    }
}
