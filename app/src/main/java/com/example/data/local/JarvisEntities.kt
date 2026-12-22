package com.example.data.local

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.ForeignKey
import androidx.room.Index
import androidx.room.PrimaryKey

@Entity(
    tableName = "conversations",
    indices = [
        Index(value = ["ownerUid", "remoteId"], unique = true),
        Index(value = ["ownerUid", "isDeleted", "updatedAt"])
    ]
)
data class ConversationEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0L,
    val title: String,
    val languageCode: String,
    val createdAt: Long = System.currentTimeMillis(),
    val updatedAt: Long = System.currentTimeMillis(),
    val lastMessagePreview: String = "",
    val messageCount: Int = 0,
    val remoteId: String? = null,
    @ColumnInfo(defaultValue = "''") val ownerUid: String = "",
    @ColumnInfo(defaultValue = "'LOCAL_ONLY'") val syncStatus: String = SyncStatus.PENDING_CREATE,
    @ColumnInfo(defaultValue = "0") val isDeleted: Boolean = false,
    val lastSyncedAt: Long? = null,
    val lastSyncError: String? = null,
    @ColumnInfo(defaultValue = "0") val retryCount: Int = 0,
    @ColumnInfo(defaultValue = "0") val messagesHydrated: Boolean = false
)

@Entity(
    tableName = "messages",
    foreignKeys = [
        ForeignKey(
            entity = ConversationEntity::class,
            parentColumns = ["id"],
            childColumns = ["conversationId"],
            onDelete = ForeignKey.CASCADE
        )
    ],
    indices = [
        Index(value = ["conversationId"]),
        Index(value = ["conversationId", "remoteId"], unique = true),
        Index(value = ["ownerUid", "syncStatus"])
    ]
)
data class MessageEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0L,
    val conversationId: Long,
    val isUser: Boolean,
    val content: String,
    val languageCode: String,
    val timestamp: Long = System.currentTimeMillis(),
    val isVoiceInput: Boolean = false,
    val engineId: String = "local_demo",
    val remoteId: String? = null,
    @ColumnInfo(defaultValue = "''") val ownerUid: String = "",
    @ColumnInfo(defaultValue = "'LOCAL_ONLY'") val syncStatus: String = SyncStatus.PENDING_CREATE,
    val lastSyncedAt: Long? = null,
    val lastSyncError: String? = null,
    @ColumnInfo(defaultValue = "0") val retryCount: Int = 0
)
