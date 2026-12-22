package com.example.data.local

import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

/**
 * Non-destructive Room migration from version 1 to version 2.
 *
 * Preserves every existing table, row, timestamp, and message without dropping
 * anything. Existing local records receive `ownerUid = ''`, `remoteId = NULL`,
 * `syncStatus = 'LOCAL_ONLY'`, `isDeleted = 0`, and `messagesHydrated = 1`.
 * They are NEVER automatically assigned to any Google account.
 */
val MIGRATION_1_2: Migration = object : Migration(1, 2) {
    override fun migrate(db: SupportSQLiteDatabase) {
        // 1. Extend `conversations` table with persistent sync metadata.
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `remoteId` TEXT DEFAULT NULL")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `ownerUid` TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `syncStatus` TEXT NOT NULL DEFAULT 'LOCAL_ONLY'")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `isDeleted` INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `lastSyncedAt` INTEGER DEFAULT NULL")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `lastSyncError` TEXT DEFAULT NULL")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `retryCount` INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE `conversations` ADD COLUMN `messagesHydrated` INTEGER NOT NULL DEFAULT 0")

        // Existing local v1 conversations already contain all their messages in Room.
        db.execSQL("UPDATE `conversations` SET `messagesHydrated` = 1")

        // 2. Extend `messages` table with persistent sync metadata.
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `remoteId` TEXT DEFAULT NULL")
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `ownerUid` TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `syncStatus` TEXT NOT NULL DEFAULT 'LOCAL_ONLY'")
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `lastSyncedAt` INTEGER DEFAULT NULL")
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `lastSyncError` TEXT DEFAULT NULL")
        db.execSQL("ALTER TABLE `messages` ADD COLUMN `retryCount` INTEGER NOT NULL DEFAULT 0")

        // 3. Add Room-aligned indices for account isolation, deduplication, and fast queries.
        db.execSQL(
            "CREATE UNIQUE INDEX IF NOT EXISTS `index_conversations_ownerUid_remoteId` " +
                "ON `conversations` (`ownerUid`, `remoteId`)"
        )
        db.execSQL(
            "CREATE INDEX IF NOT EXISTS `index_conversations_ownerUid_isDeleted_updatedAt` " +
                "ON `conversations` (`ownerUid`, `isDeleted`, `updatedAt`)"
        )
        db.execSQL(
            "CREATE UNIQUE INDEX IF NOT EXISTS `index_messages_conversationId_remoteId` " +
                "ON `messages` (`conversationId`, `remoteId`)"
        )
        db.execSQL(
            "CREATE INDEX IF NOT EXISTS `index_messages_ownerUid_syncStatus` " +
                "ON `messages` (`ownerUid`, `syncStatus`)"
        )

        // 4. Create persistent offline retry queue (`remoteMessageId` uses '' sentinel, never NULL).
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS `sync_queue` (
                `id` INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                `ownerUid` TEXT NOT NULL,
                `entityType` TEXT NOT NULL,
                `localEntityId` INTEGER,
                `remoteConversationId` TEXT NOT NULL,
                `remoteMessageId` TEXT NOT NULL DEFAULT '',
                `operation` TEXT NOT NULL,
                `status` TEXT NOT NULL DEFAULT 'PENDING',
                `attemptCount` INTEGER NOT NULL DEFAULT 0,
                `nextRetryAt` INTEGER NOT NULL,
                `lastError` TEXT,
                `createdAt` INTEGER NOT NULL,
                `updatedAt` INTEGER NOT NULL
            )
            """.trimIndent()
        )
        db.execSQL(
            "CREATE INDEX IF NOT EXISTS `index_sync_queue_ownerUid_status_nextRetryAt` " +
                "ON `sync_queue` (`ownerUid`, `status`, `nextRetryAt`)"
        )
        db.execSQL(
            "CREATE UNIQUE INDEX IF NOT EXISTS `index_sync_queue_ownerUid_operation_remoteConversationId_remoteMessageId` " +
                "ON `sync_queue` (`ownerUid`, `operation`, `remoteConversationId`, `remoteMessageId`)"
        )
    }
}
