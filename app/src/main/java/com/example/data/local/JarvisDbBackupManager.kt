package com.example.data.local

import android.content.Context
import android.database.Cursor
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteException
import android.util.Log
import androidx.sqlite.db.SupportSQLiteDatabase
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.security.MessageDigest

private const val TAG = "JarvisDbBackup"
private const val BACKUP_DIR_NAME = "db_backups"
private const val MAX_RETAINED_BACKUPS = 2

data class DatabaseSnapshotDigest(
    val conversationsCount: Long,
    val messagesCount: Long,
    val conversationsSha256: String,
    val messagesSha256: String
)

data class BackupResult(
    val backupFile: File,
    val baselineDigest: DatabaseSnapshotDigest,
    val usedVacuumInto: Boolean
)

/**
 * Safely backs up and verifies `jarvis_memory.db` BEFORE Room runs `MIGRATION_1_2`.
 *
 * Strategy:
 * 1. Probe actual SQLite version via `SELECT sqlite_version()` (not only Android API level).
 * 2. Prefer `VACUUM INTO` when SQLite >= 3.27.0 (atomic consistent single-file snapshot,
 *    even under WAL).
 * 3. Otherwise (or if `VACUUM INTO` fails), run `PRAGMA wal_checkpoint(TRUNCATE)` verifying
 *    `busy == 0`, explicitly `close()` the database handle, confirm `-wal` is absent/empty,
 *    and atomically copy the single checkpointed DB file.
 * 4. Open the backup read-only, verify `PRAGMA integrity_check == "ok"`, and verify row counts
 *    plus SHA-256 content digests of both `conversations` and `messages`.
 * 5. If safe backup or verification fails, throw BEFORE Room touches the original database.
 */
object JarvisDbBackupManager {

    fun parseSqliteVersion(versionStr: String?): Triple<Int, Int, Int>? {
        val clean = versionStr?.trim()?.takeIf { it.isNotEmpty() } ?: return null
        val parts = clean.split('.')
        if (parts.size < 2) return null
        val major = parts[0].takeWhile { it.isDigit() }.toIntOrNull() ?: return null
        val minor = parts[1].takeWhile { it.isDigit() }.toIntOrNull() ?: return null
        val patch = parts.getOrNull(2)?.takeWhile { it.isDigit() }?.toIntOrNull() ?: 0
        return Triple(major, minor, patch)
    }

    fun isVacuumIntoSupportedByVersion(versionStr: String?): Boolean {
        val (major, minor, _) = parseSqliteVersion(versionStr) ?: return false
        return major > 3 || (major == 3 && minor >= 27)
    }

    /**
     * If [dbName] exists on disk and has `user_version == 1`, creates and verifies
     * a pre-migration backup and returns [BackupResult]. Returns `null` on fresh
     * installs or already-migrated databases (`user_version >= 2`).
     */
    fun backupV1DatabaseIfNeeded(
        context: Context,
        dbName: String,
        targetVersion: Int,
        backupDirOverride: File? = null,
        forceCheckpointFallback: Boolean = false
    ): BackupResult? {
        val dbFile = context.getDatabasePath(dbName)
        if (!dbFile.exists() || dbFile.length() == 0L) {
            return null
        }

        val backupDir = backupDirOverride ?: File(context.filesDir, BACKUP_DIR_NAME)
        if (!backupDir.exists() && !backupDir.mkdirs()) {
            throw IllegalStateException("Cannot create backup directory; aborting migration safely.")
        }

        val timestamp = System.currentTimeMillis()
        val tmpBackup = File(backupDir, "${dbName}_v1_${timestamp}.db.tmp")
        val finalBackup = File(backupDir, "${dbName}_v1_${timestamp}.db")

        var usedVacuumInto = false
        val baselineDigest: DatabaseSnapshotDigest

        val sqliteDb = try {
            SQLiteDatabase.openDatabase(
                dbFile.absolutePath,
                null,
                SQLiteDatabase.OPEN_READWRITE
            )
        } catch (e: Exception) {
            throw IllegalStateException(
                "Unable to inspect existing v1 database for backup; aborting migration without changes.",
                e
            )
        }

        var closed = false
        try {
            val currentVersion = sqliteDb.version
            if (currentVersion >= targetVersion) {
                return null
            }
            if (currentVersion != 1) {
                throw IllegalStateException(
                    "Unexpected database version $currentVersion before v1->v2 migration; aborting safely."
                )
            }

            if (!hasTable(sqliteDb, "conversations") || !hasTable(sqliteDb, "messages")) {
                throw IllegalStateException(
                    "Expected v1 tables missing; aborting migration without altering original database."
                )
            }

            baselineDigest = computeSnapshotDigest(sqliteDb)

            val sqliteVersion = querySingleString(sqliteDb, "SELECT sqlite_version()")
            val canTryVacuumInto = !forceCheckpointFallback && isVacuumIntoSupportedByVersion(sqliteVersion)

            if (tmpBackup.exists()) {
                tmpBackup.delete()
            }

            if (canTryVacuumInto) {
                try {
                    val escapedPath = tmpBackup.absolutePath.replace("'", "''")
                    sqliteDb.execSQL("VACUUM INTO '$escapedPath'")
                    if (tmpBackup.exists() && tmpBackup.length() > 0L) {
                        usedVacuumInto = true
                    } else {
                        Log.w(TAG, "VACUUM INTO produced no file; falling back to checkpoint+close+copy.")
                    }
                } catch (e: SQLiteException) {
                    Log.w(TAG, "VACUUM INTO failed at runtime; falling back to checkpoint+close+copy.", e)
                    if (tmpBackup.exists()) tmpBackup.delete()
                }
            }

            if (!usedVacuumInto) {
                // Safe fallback: flush WAL completely, verify busy == 0, close handle, then copy single DB file.
                runWalCheckpointTruncateOrThrow(sqliteDb)
                sqliteDb.close()
                closed = true

                val walFile = File("${dbFile.absolutePath}-wal")
                if (walFile.exists() && walFile.length() > 0L) {
                    throw IllegalStateException(
                        "WAL file is still non-empty (${walFile.length()} bytes) after checkpoint; aborting migration safely."
                    )
                }

                copyFileAtomically(dbFile, tmpBackup)
            }
        } finally {
            if (!closed) {
                try {
                    sqliteDb.close()
                } catch (_: Exception) {
                }
            }
        }

        if (!tmpBackup.exists() || tmpBackup.length() == 0L) {
            throw IllegalStateException("Backup file was not created; aborting migration without changes.")
        }

        // Verify backup integrity & content digest BEFORE allowing Room migration to run.
        verifyBackupFile(tmpBackup, baselineDigest)

        if (finalBackup.exists()) {
            finalBackup.delete()
        }
        if (!tmpBackup.renameTo(finalBackup)) {
            copyFileAtomically(tmpBackup, finalBackup)
            tmpBackup.delete()
        }

        pruneOldBackups(backupDir, dbName)

        return BackupResult(
            backupFile = finalBackup,
            baselineDigest = baselineDigest,
            usedVacuumInto = usedVacuumInto
        )
    }

    fun verifyMigratedDatabase(
        db: SupportSQLiteDatabase,
        baseline: DatabaseSnapshotDigest
    ) {
        val integrity = querySingleString(db, "PRAGMA integrity_check")
        if (!integrity.equals("ok", ignoreCase = true)) {
            throw IllegalStateException(
                "Post-migration PRAGMA integrity_check failed: $integrity. Original backup has been preserved."
            )
        }
        val after = computeSnapshotDigest(db)
        if (after != baseline) {
            throw IllegalStateException(
                "Post-migration data verification failed! " +
                    "Before(conv=${baseline.conversationsCount}, msg=${baseline.messagesCount}) vs " +
                    "After(conv=${after.conversationsCount}, msg=${after.messagesCount}). " +
                    "Original backup has been preserved."
            )
        }
    }

    fun verifyBackupFile(
        backupFile: File,
        expectedDigest: DatabaseSnapshotDigest
    ) {
        val checkDb = SQLiteDatabase.openDatabase(
            backupFile.absolutePath,
            null,
            SQLiteDatabase.OPEN_READONLY
        )
        try {
            val integrity = querySingleString(checkDb, "PRAGMA integrity_check")
            if (!integrity.equals("ok", ignoreCase = true)) {
                throw IllegalStateException(
                    "Backup PRAGMA integrity_check failed: $integrity; aborting migration safely."
                )
            }
            val backupDigest = computeSnapshotDigest(checkDb)
            if (backupDigest != expectedDigest) {
                throw IllegalStateException(
                    "Backup content digest mismatch; aborting migration without altering original database."
                )
            }
        } finally {
            checkDb.close()
        }
    }

    fun computeSnapshotDigest(db: SQLiteDatabase): DatabaseSnapshotDigest {
        val convDigest = MessageDigest.getInstance("SHA-256")
        val convCount = db.rawQuery(
            "SELECT id, title, languageCode, createdAt, updatedAt, lastMessagePreview, messageCount " +
                "FROM conversations ORDER BY id ASC",
            null
        ).use { cursor ->
            hashConversationCursor(cursor, convDigest)
        }

        val msgDigest = MessageDigest.getInstance("SHA-256")
        val msgCount = db.rawQuery(
            "SELECT id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId " +
                "FROM messages ORDER BY id ASC",
            null
        ).use { cursor ->
            hashMessageCursor(cursor, msgDigest)
        }

        return DatabaseSnapshotDigest(
            conversationsCount = convCount,
            messagesCount = msgCount,
            conversationsSha256 = convDigest.digest().toHex(),
            messagesSha256 = msgDigest.digest().toHex()
        )
    }

    fun computeSnapshotDigest(db: SupportSQLiteDatabase): DatabaseSnapshotDigest {
        val convDigest = MessageDigest.getInstance("SHA-256")
        val convCount = db.query(
            "SELECT id, title, languageCode, createdAt, updatedAt, lastMessagePreview, messageCount " +
                "FROM conversations ORDER BY id ASC"
        ).use { cursor ->
            hashConversationCursor(cursor, convDigest)
        }

        val msgDigest = MessageDigest.getInstance("SHA-256")
        val msgCount = db.query(
            "SELECT id, conversationId, isUser, content, languageCode, timestamp, isVoiceInput, engineId " +
                "FROM messages ORDER BY id ASC"
        ).use { cursor ->
            hashMessageCursor(cursor, msgDigest)
        }

        return DatabaseSnapshotDigest(
            conversationsCount = convCount,
            messagesCount = msgCount,
            conversationsSha256 = convDigest.digest().toHex(),
            messagesSha256 = msgDigest.digest().toHex()
        )
    }

    private fun hashConversationCursor(cursor: Cursor, digest: MessageDigest): Long {
        var count = 0L
        while (cursor.moveToNext()) {
            appendField(digest, cursor.getLong(0).toString())
            appendField(digest, cursor.getString(1).orEmpty())
            appendField(digest, cursor.getString(2).orEmpty())
            appendField(digest, cursor.getLong(3).toString())
            appendField(digest, cursor.getLong(4).toString())
            appendField(digest, cursor.getString(5).orEmpty())
            appendField(digest, cursor.getInt(6).toString())
            digest.update('\n'.code.toByte())
            count += 1L
        }
        return count
    }

    private fun hashMessageCursor(cursor: Cursor, digest: MessageDigest): Long {
        var count = 0L
        while (cursor.moveToNext()) {
            appendField(digest, cursor.getLong(0).toString())
            appendField(digest, cursor.getLong(1).toString())
            appendField(digest, cursor.getInt(2).toString())
            appendField(digest, cursor.getString(3).orEmpty())
            appendField(digest, cursor.getString(4).orEmpty())
            appendField(digest, cursor.getLong(5).toString())
            appendField(digest, cursor.getInt(6).toString())
            appendField(digest, cursor.getString(7).orEmpty())
            digest.update('\n'.code.toByte())
            count += 1L
        }
        return count
    }

    private fun appendField(digest: MessageDigest, value: String) {
        val bytes = value.toByteArray(Charsets.UTF_8)
        digest.update(bytes.size.toString().toByteArray(Charsets.UTF_8))
        digest.update(':'.code.toByte())
        digest.update(bytes)
        digest.update('|'.code.toByte())
    }

    private fun runWalCheckpointTruncateOrThrow(db: SQLiteDatabase) {
        db.rawQuery("PRAGMA wal_checkpoint(TRUNCATE)", null).use { cursor ->
            if (!cursor.moveToFirst()) {
                throw IllegalStateException("WAL checkpoint returned no status; aborting migration safely.")
            }
            val busy = cursor.getInt(0)
            if (busy != 0) {
                throw IllegalStateException(
                    "WAL checkpoint was busy (busy=$busy); aborting migration without altering original database."
                )
            }
        }
    }

    private fun hasTable(db: SQLiteDatabase, tableName: String): Boolean {
        return db.rawQuery(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            arrayOf(tableName)
        ).use { cursor ->
            cursor.moveToFirst()
        }
    }

    private fun querySingleString(db: SQLiteDatabase, sql: String): String {
        return db.rawQuery(sql, null).use { cursor ->
            if (cursor.moveToFirst()) cursor.getString(0).orEmpty() else ""
        }
    }

    private fun querySingleString(db: SupportSQLiteDatabase, sql: String): String {
        return db.query(sql).use { cursor ->
            if (cursor.moveToFirst()) cursor.getString(0).orEmpty() else ""
        }
    }

    private fun copyFileAtomically(source: File, destination: File) {
        FileInputStream(source).use { input ->
            FileOutputStream(destination).use { output ->
                input.copyTo(output)
                output.flush()
                output.fd.sync()
            }
        }
    }

    private fun pruneOldBackups(backupDir: File, dbName: String) {
        val backups = backupDir.listFiles { file ->
            file.isFile && file.name.startsWith("${dbName}_v1_") && file.name.endsWith(".db")
        }?.sortedByDescending { it.lastModified() } ?: return

        backups.drop(MAX_RETAINED_BACKUPS).forEach { old ->
            try {
                old.delete()
            } catch (_: Exception) {
            }
        }
    }

    private fun ByteArray.toHex(): String = joinToString(separator = "") { "%02x".format(it) }
}
