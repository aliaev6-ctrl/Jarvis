package com.example.data.local

import android.content.Context
import androidx.room.Database
import androidx.room.Room
import androidx.room.RoomDatabase

@Database(
    entities = [ConversationEntity::class, MessageEntity::class, SyncQueueEntity::class],
    version = 2,
    exportSchema = false
)
abstract class JarvisDatabase : RoomDatabase() {
    abstract fun jarvisDao(): JarvisDao

    companion object {
        const val DATABASE_NAME = "jarvis_memory.db"
        const val DATABASE_VERSION = 2

        @Volatile
        private var instance: JarvisDatabase? = null

        @Volatile
        var lastBackupResult: BackupResult? = null
            private set

        /**
         * Opens the Room v2 database using explicit non-destructive [MIGRATION_1_2].
         *
         * Before upgrading an existing v1 database, [JarvisDbBackupManager] creates
         * and integrity-checks a backup (`VACUUM INTO` when SQLite supports it,
         * otherwise `wal_checkpoint(TRUNCATE)` + `close()` + atomic single-file copy).
         * After opening v2, it verifies `PRAGMA integrity_check` and exact SHA-256
         * content parity of all original `conversations` and `messages` rows.
         */
        fun getInstance(context: Context): JarvisDatabase {
            return instance ?: synchronized(this) {
                instance ?: buildVerifiedDatabase(context.applicationContext).also { instance = it }
            }
        }

        internal fun buildVerifiedDatabase(
            appContext: Context,
            dbName: String = DATABASE_NAME,
            allowMainThreadQueries: Boolean = false,
            forceCheckpointFallback: Boolean = false
        ): JarvisDatabase {
            val backupResult = JarvisDbBackupManager.backupV1DatabaseIfNeeded(
                context = appContext,
                dbName = dbName,
                targetVersion = DATABASE_VERSION,
                forceCheckpointFallback = forceCheckpointFallback
            )
            if (backupResult != null) {
                lastBackupResult = backupResult
            }

            val builder = Room.databaseBuilder(
                appContext,
                JarvisDatabase::class.java,
                dbName
            ).addMigrations(MIGRATION_1_2)

            if (allowMainThreadQueries) {
                builder.allowMainThreadQueries()
            }

            val db = builder.build()

            if (backupResult != null) {
                try {
                    // Triggers MIGRATION_1_2 and verifies integrity + exact content digest.
                    JarvisDbBackupManager.verifyMigratedDatabase(
                        db = db.openHelper.writableDatabase,
                        baseline = backupResult.baselineDigest
                    )
                } catch (e: Exception) {
                    try {
                        db.close()
                    } catch (_: Exception) {
                    }
                    throw e
                }
            }

            return db
        }
    }
}
