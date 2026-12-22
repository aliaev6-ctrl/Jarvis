package com.example.data.local

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

object SyncStatus {
    const val LOCAL_ONLY = "LOCAL_ONLY"
    const val PENDING_CREATE = "PENDING_CREATE"
    const val PENDING_UPDATE = "PENDING_UPDATE"
    const val PENDING_DELETE = "PENDING_DELETE"
    const val SYNCED = "SYNCED"
    const val FAILED = "FAILED"
}

object SyncEntityType {
    const val CONVERSATION = "CONVERSATION"
    const val MESSAGE = "MESSAGE"
}

object SyncOperation {
    const val UPSERT_CONV = "UPSERT_CONV"
    const val CREATE_MESSAGE = "CREATE_MESSAGE"
    const val DELETE_CONV = "DELETE_CONV"
}

object SyncQueueStatus {
    const val PENDING = "PENDING"
    const val IN_PROGRESS = "IN_PROGRESS"
    const val FAILED = "FAILED"
}

/**
 * Sentinel used in [SyncQueueEntity.remoteMessageId] for conversation-level tasks
 * (`UPSERT_CONV`, `DELETE_CONV`) so SQLite's UNIQUE constraint deduplicates reliably
 * without hitting SQLite's `NULL != NULL` pitfall.
 */
const val SYNC_QUEUE_NO_MESSAGE_ID = ""

@Entity(
    tableName = "sync_queue",
    indices = [
        Index(value = ["ownerUid", "status", "nextRetryAt"]),
        Index(
            value = ["ownerUid", "operation", "remoteConversationId", "remoteMessageId"],
            unique = true
        )
    ]
)
data class SyncQueueEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0L,
    val ownerUid: String,
    val entityType: String,
    val localEntityId: Long? = null,
    val remoteConversationId: String,
    @ColumnInfo(defaultValue = "''") val remoteMessageId: String = SYNC_QUEUE_NO_MESSAGE_ID,
    val operation: String,
    @ColumnInfo(defaultValue = "'PENDING'") val status: String = SyncQueueStatus.PENDING,
    @ColumnInfo(defaultValue = "0") val attemptCount: Int = 0,
    val nextRetryAt: Long = System.currentTimeMillis(),
    val lastError: String? = null,
    val createdAt: Long = System.currentTimeMillis(),
    val updatedAt: Long = System.currentTimeMillis()
)

fun computeSyncBackoffMillis(attemptCount: Int): Long {
    val cappedAttempt = attemptCount.coerceIn(1, 8)
    val baseMs = 5_000L
    val multiplier = 1L shl (cappedAttempt - 1)
    return (baseMs * multiplier).coerceAtMost(15 * 60 * 1_000L)
}
