package com.example.data.local

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import androidx.room.Transaction
import androidx.room.Update
import kotlinx.coroutines.flow.Flow

enum class LocalDeleteOutcome {
    NOT_FOUND,
    DELETED_LOCALLY_ONLY,
    QUEUED_CLOUD_DELETE
}

@Dao
interface JarvisDao {
    // -------------------------------------------------------------------------
    // Active-account Conversation queries (strictly isolated by ownerUid)
    // -------------------------------------------------------------------------

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid AND isDeleted = 0
        ORDER BY updatedAt DESC, id DESC
        """
    )
    fun observeConversations(ownerUid: String): Flow<List<ConversationEntity>>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid AND isDeleted = 0
        ORDER BY updatedAt DESC, id DESC
        """
    )
    suspend fun getAllConversations(ownerUid: String): List<ConversationEntity>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid
          AND isDeleted = 0
          AND (LOWER(title) LIKE '%' || LOWER(:query) || '%'
               OR LOWER(lastMessagePreview) LIKE '%' || LOWER(:query) || '%')
        ORDER BY updatedAt DESC, id DESC
        """
    )
    fun searchConversations(ownerUid: String, query: String): Flow<List<ConversationEntity>>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid AND id = :conversationId AND isDeleted = 0
        LIMIT 1
        """
    )
    suspend fun getConversationById(ownerUid: String, conversationId: Long): ConversationEntity?

    /**
     * Includes soft-deleted tombstones (`isDeleted = 1`) so incoming cloud pulls
     * never resurrect a conversation queued for deletion.
     */
    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid AND remoteId = :remoteId
        LIMIT 1
        """
    )
    suspend fun getConversationByRemoteId(ownerUid: String, remoteId: String): ConversationEntity?

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid
          AND isDeleted = 0
          AND syncStatus = 'SYNCED'
          AND remoteId IS NOT NULL
        ORDER BY updatedAt DESC, id DESC
        """
    )
    suspend fun getSyncedConversations(ownerUid: String): List<ConversationEntity>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid
          AND isDeleted = 0
          AND messagesHydrated = 0
          AND remoteId IS NOT NULL
        ORDER BY updatedAt DESC, id DESC
        LIMIT :limit
        """
    )
    suspend fun getConversationsNeedingHydration(ownerUid: String, limit: Int): List<ConversationEntity>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = :ownerUid
          AND isDeleted = 1
          AND syncStatus = 'PENDING_DELETE'
          AND remoteId IS NOT NULL
        ORDER BY updatedAt ASC
        """
    )
    suspend fun getPendingDeleteConversations(ownerUid: String): List<ConversationEntity>

    // -------------------------------------------------------------------------
    // Active-account Message queries (strictly isolated by ownerUid + parent)
    // -------------------------------------------------------------------------

    @Query(
        """
        SELECT m.* FROM messages m
        INNER JOIN conversations c ON c.id = m.conversationId
        WHERE m.ownerUid = :ownerUid
          AND c.ownerUid = :ownerUid
          AND c.isDeleted = 0
          AND m.conversationId = :conversationId
        ORDER BY m.timestamp ASC, m.id ASC
        """
    )
    fun observeMessages(ownerUid: String, conversationId: Long): Flow<List<MessageEntity>>

    @Query(
        """
        SELECT m.* FROM messages m
        INNER JOIN conversations c ON c.id = m.conversationId
        WHERE m.ownerUid = :ownerUid
          AND c.ownerUid = :ownerUid
          AND c.isDeleted = 0
          AND m.conversationId = :conversationId
        ORDER BY m.timestamp ASC, m.id ASC
        """
    )
    suspend fun getMessagesForConversation(ownerUid: String, conversationId: Long): List<MessageEntity>

    @Query(
        """
        SELECT m.* FROM messages m
        INNER JOIN conversations c ON c.id = m.conversationId
        WHERE m.ownerUid = :ownerUid
          AND c.ownerUid = :ownerUid
          AND m.conversationId = :conversationId
          AND m.remoteId = :remoteId
        LIMIT 1
        """
    )
    suspend fun getMessageByRemoteId(
        ownerUid: String,
        conversationId: Long,
        remoteId: String
    ): MessageEntity?

    @Query(
        """
        SELECT m.* FROM messages m
        INNER JOIN conversations c ON c.id = m.conversationId
        WHERE m.ownerUid = :ownerUid
          AND c.ownerUid = :ownerUid
          AND m.id = :messageId
        LIMIT 1
        """
    )
    suspend fun getMessageById(ownerUid: String, messageId: Long): MessageEntity?

    @Query(
        """
        SELECT COUNT(*) FROM messages m
        INNER JOIN conversations c ON c.id = m.conversationId
        WHERE m.ownerUid = :ownerUid
          AND c.ownerUid = :ownerUid
          AND m.conversationId = :conversationId
        """
    )
    suspend fun getMessageCount(ownerUid: String, conversationId: Long): Int

    // -------------------------------------------------------------------------
    // Safe inserts & atomic updates
    // -------------------------------------------------------------------------

    // ABORT prevents SQLite DELETE+INSERT replacement that would trigger ForeignKey.CASCADE on messages.
    @Insert(onConflict = OnConflictStrategy.ABORT)
    suspend fun insertConversation(conversation: ConversationEntity): Long

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertConversationOrIgnore(conversation: ConversationEntity): Long

    @Update
    suspend fun updateConversation(conversation: ConversationEntity): Int

    @Transaction
    suspend fun saveConversationSafely(ownerUid: String, conversation: ConversationEntity): Long {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        require(conversation.ownerUid == ownerUid) { "Conversation ownerUid mismatch." }
        return if (conversation.id == 0L || getConversationById(ownerUid, conversation.id) == null) {
            insertConversation(conversation)
        } else {
            updateConversation(conversation)
            conversation.id
        }
    }

    @Insert(onConflict = OnConflictStrategy.ABORT)
    suspend fun insertMessage(message: MessageEntity): Long

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertMessageOrIgnore(message: MessageEntity): Long

    @Query(
        """
        UPDATE conversations
        SET title = :title,
            updatedAt = :updatedAt,
            lastMessagePreview = :preview,
            messageCount = :count,
            syncStatus = :syncStatus
        WHERE ownerUid = :ownerUid AND id = :conversationId AND isDeleted = 0
        """
    )
    suspend fun updateConversationMetadata(
        ownerUid: String,
        conversationId: Long,
        title: String,
        updatedAt: Long,
        preview: String,
        count: Int,
        syncStatus: String
    )

    @Query(
        """
        UPDATE conversations
        SET remoteId = :remoteId,
            syncStatus = :syncStatus,
            lastSyncedAt = :lastSyncedAt,
            lastSyncError = :lastSyncError,
            retryCount = :retryCount
        WHERE ownerUid = :ownerUid
          AND id = :conversationId
          AND isDeleted = 0
          AND syncStatus != 'PENDING_DELETE'
        """
    )
    suspend fun updateConversationSyncState(
        ownerUid: String,
        conversationId: Long,
        remoteId: String?,
        syncStatus: String,
        lastSyncedAt: Long?,
        lastSyncError: String?,
        retryCount: Int
    )

    @Query(
        """
        UPDATE conversations
        SET messagesHydrated = :hydrated
        WHERE ownerUid = :ownerUid AND id = :conversationId
        """
    )
    suspend fun setConversationMessagesHydrated(
        ownerUid: String,
        conversationId: Long,
        hydrated: Boolean
    )

    @Query(
        """
        UPDATE messages
        SET remoteId = :remoteId,
            syncStatus = :syncStatus,
            lastSyncedAt = :lastSyncedAt,
            lastSyncError = :lastSyncError,
            retryCount = :retryCount
        WHERE ownerUid = :ownerUid AND id = :messageId
        """
    )
    suspend fun updateMessageSyncState(
        ownerUid: String,
        messageId: Long,
        remoteId: String?,
        syncStatus: String,
        lastSyncedAt: Long?,
        lastSyncError: String?,
        retryCount: Int
    )

    @Query(
        """
        UPDATE messages
        SET remoteId = :remoteId,
            syncStatus = 'SYNCED',
            lastSyncedAt = :syncedAt,
            lastSyncError = NULL,
            retryCount = 0
        WHERE ownerUid = :ownerUid AND id = :messageId
        """
    )
    suspend fun markMessageMatchedToRemote(
        ownerUid: String,
        messageId: Long,
        remoteId: String,
        syncedAt: Long
    )

    @Query(
        """
        UPDATE conversations
        SET title = :title,
            languageCode = :languageCode,
            lastMessagePreview = :preview,
            messageCount = :count,
            updatedAt = :updatedAt,
            lastSyncedAt = :syncedAt,
            lastSyncError = NULL,
            retryCount = 0,
            syncStatus = 'SYNCED'
        WHERE ownerUid = :ownerUid
          AND id = :conversationId
          AND isDeleted = 0
          AND syncStatus = 'SYNCED'
        """
    )
    suspend fun refreshSyncedConversationFromCloud(
        ownerUid: String,
        conversationId: Long,
        title: String,
        languageCode: String,
        preview: String,
        count: Int,
        updatedAt: Long,
        syncedAt: Long
    )

    @Query(
        """
        UPDATE conversations
        SET title = :title,
            updatedAt = :updatedAt,
            lastMessagePreview = :preview,
            messageCount = :count
        WHERE ownerUid = :ownerUid AND id = :conversationId AND isDeleted = 0
        """
    )
    suspend fun updateConversationMetadataPreservingStatus(
        ownerUid: String,
        conversationId: Long,
        title: String,
        updatedAt: Long,
        preview: String,
        count: Int
    )

    @Transaction
    suspend fun insertMessageAndUpdateConversation(
        ownerUid: String,
        conversationId: Long,
        isUser: Boolean,
        content: String,
        languageCode: String,
        isVoiceInput: Boolean,
        engineId: String,
        timestamp: Long = System.currentTimeMillis(),
        remoteMessageId: String? = null,
        syncStatus: String = SyncStatus.PENDING_CREATE,
        enqueueSync: Boolean = false
    ): Long {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        val existing = getConversationById(ownerUid, conversationId)
            ?: throw IllegalStateException("Conversation $conversationId not found for active account")

        val messageId = insertMessage(
            MessageEntity(
                conversationId = conversationId,
                isUser = isUser,
                content = content,
                languageCode = languageCode,
                timestamp = timestamp,
                isVoiceInput = isVoiceInput,
                engineId = engineId,
                remoteId = remoteMessageId,
                ownerUid = ownerUid,
                syncStatus = syncStatus
            )
        )
        val count = getMessageCount(ownerUid, conversationId)
        val trimmedContent = content.trim()
        val updatedTitle = if (isUser && existing.messageCount == 0) {
            trimmedContent.take(42).ifBlank { existing.title.ifBlank { "Briefing" } }
        } else {
            existing.title.ifBlank { trimmedContent.take(42).ifBlank { "Briefing" } }
        }
        val preview = trimmedContent.replace(Regex("[\\r\\n]+"), " ").take(96)
        val nextConvStatus = if (existing.syncStatus == SyncStatus.SYNCED) {
            SyncStatus.PENDING_UPDATE
        } else {
            existing.syncStatus
        }
        updateConversationMetadata(
            ownerUid = ownerUid,
            conversationId = conversationId,
            title = updatedTitle,
            updatedAt = timestamp,
            preview = preview,
            count = count,
            syncStatus = nextConvStatus
        )

        if (enqueueSync && !existing.remoteId.isNullOrBlank()) {
            if (!remoteMessageId.isNullOrBlank()) {
                enqueueSyncTaskSafely(
                    ownerUid = ownerUid,
                    entityType = SyncEntityType.MESSAGE,
                    localEntityId = messageId,
                    remoteConversationId = existing.remoteId,
                    remoteMessageId = remoteMessageId,
                    operation = SyncOperation.CREATE_MESSAGE,
                    nowMs = timestamp
                )
            } else {
                enqueueSyncTaskSafely(
                    ownerUid = ownerUid,
                    entityType = SyncEntityType.CONVERSATION,
                    localEntityId = conversationId,
                    remoteConversationId = existing.remoteId,
                    remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
                    operation = SyncOperation.UPSERT_CONV,
                    nowMs = timestamp
                )
            }
        }
        return messageId
    }

    // -------------------------------------------------------------------------
    // Safe Deletion & Tombstones (strictly scoped by ownerUid)
    // -------------------------------------------------------------------------

    @Query(
        """
        UPDATE conversations
        SET isDeleted = 1,
            syncStatus = 'PENDING_DELETE',
            updatedAt = :updatedAt,
            lastSyncError = NULL
        WHERE ownerUid = :ownerUid AND id = :conversationId
        """
    )
    suspend fun markConversationPendingDelete(
        ownerUid: String,
        conversationId: Long,
        updatedAt: Long
    )

    @Query("DELETE FROM conversations WHERE ownerUid = :ownerUid AND id = :conversationId")
    suspend fun hardDeleteConversation(ownerUid: String, conversationId: Long)

    @Query("DELETE FROM conversations WHERE ownerUid = :ownerUid")
    suspend fun hardDeleteAllConversationsForOwner(ownerUid: String)

    @Transaction
    suspend fun deleteConversationSafely(
        ownerUid: String,
        conversationId: Long,
        nowMs: Long = System.currentTimeMillis()
    ): LocalDeleteOutcome {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        val existing = getConversationById(ownerUid, conversationId)
            ?: return LocalDeleteOutcome.NOT_FOUND

        val remoteId = existing.remoteId
        val hasInProgress = if (!remoteId.isNullOrBlank()) {
            hasInProgressTaskForConversation(ownerUid, remoteId)
        } else {
            false
        }
        val neverCreatedInCloud = existing.syncStatus == SyncStatus.LOCAL_ONLY ||
            existing.syncStatus == SyncStatus.PENDING_CREATE

        return if (remoteId.isNullOrBlank() || (neverCreatedInCloud && !hasInProgress)) {
            // Cancel any pending tasks and remove locally WITHOUT queueing a pointless cloud delete.
            if (!remoteId.isNullOrBlank()) {
                deleteAllTasksForConversation(ownerUid, remoteId)
            }
            hardDeleteConversation(ownerUid, conversationId)
            LocalDeleteOutcome.DELETED_LOCALLY_ONLY
        } else {
            // Already synced (or creation currently in flight): keep tombstone and queue cloud delete.
            markConversationPendingDelete(ownerUid, conversationId, nowMs)
            deleteNonDeleteTasksForConversation(ownerUid, remoteId)
            enqueueSyncTaskSafely(
                ownerUid = ownerUid,
                entityType = SyncEntityType.CONVERSATION,
                localEntityId = conversationId,
                remoteConversationId = remoteId,
                remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
                operation = SyncOperation.DELETE_CONV,
                nowMs = nowMs
            )
            LocalDeleteOutcome.QUEUED_CLOUD_DELETE
        }
    }

    @Transaction
    suspend fun clearAllConversationsForOwnerSafely(
        ownerUid: String,
        nowMs: Long = System.currentTimeMillis()
    ): Int {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        val all = getAllConversations(ownerUid)
        var queuedCloudDeletes = 0
        for (conv in all) {
            val outcome = deleteConversationSafely(ownerUid, conv.id, nowMs)
            if (outcome == LocalDeleteOutcome.QUEUED_CLOUD_DELETE) {
                queuedCloudDeletes += 1
            }
        }
        return queuedCloudDeletes
    }

    // -------------------------------------------------------------------------
    // Persistent Sync Queue (strictly scoped by ownerUid, non-null sentinel)
    // -------------------------------------------------------------------------

    @Query("SELECT COUNT(*) FROM sync_queue WHERE ownerUid = :ownerUid AND status != 'FAILED'")
    fun observePendingSyncCount(ownerUid: String): Flow<Int>

    @Query("SELECT COUNT(*) FROM sync_queue WHERE ownerUid = :ownerUid AND status = 'FAILED'")
    fun observeFailedSyncCount(ownerUid: String): Flow<Int>

    @Query(
        """
        SELECT * FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND status IN ('PENDING', 'FAILED')
          AND nextRetryAt <= :nowMs
        ORDER BY CASE operation WHEN 'DELETE_CONV' THEN 0 WHEN 'UPSERT_CONV' THEN 1 ELSE 2 END ASC,
                 nextRetryAt ASC,
                 id ASC
        LIMIT :limit
        """
    )
    suspend fun getDueSyncTasks(
        ownerUid: String,
        nowMs: Long,
        limit: Int = 25
    ): List<SyncQueueEntity>

    @Query(
        """
        SELECT * FROM sync_queue
        WHERE ownerUid = :ownerUid
        ORDER BY id ASC
        """
    )
    suspend fun getAllSyncTasksForOwner(ownerUid: String): List<SyncQueueEntity>

    @Query(
        """
        SELECT * FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND operation = :operation
          AND remoteConversationId = :remoteConversationId
          AND remoteMessageId = :remoteMessageId
        LIMIT 1
        """
    )
    suspend fun getSyncTask(
        ownerUid: String,
        operation: String,
        remoteConversationId: String,
        remoteMessageId: String
    ): SyncQueueEntity?

    @Query(
        """
        SELECT COUNT(*) > 0 FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND remoteConversationId = :remoteConversationId
          AND status = 'IN_PROGRESS'
        """
    )
    suspend fun hasInProgressTaskForConversation(
        ownerUid: String,
        remoteConversationId: String
    ): Boolean

    @Query(
        """
        SELECT COUNT(*) > 0 FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND remoteConversationId = :remoteConversationId
        """
    )
    suspend fun hasAnyTaskForConversation(
        ownerUid: String,
        remoteConversationId: String
    ): Boolean

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertSyncTaskOrIgnore(task: SyncQueueEntity): Long

    @Query(
        """
        UPDATE sync_queue
        SET localEntityId = COALESCE(:localEntityId, localEntityId),
            status = 'PENDING',
            nextRetryAt = :nextRetryAt,
            updatedAt = :updatedAt
        WHERE ownerUid = :ownerUid AND id = :taskId AND status != 'IN_PROGRESS'
        """
    )
    suspend fun refreshQueuedTaskIfNotInProgress(
        ownerUid: String,
        taskId: Long,
        localEntityId: Long?,
        nextRetryAt: Long,
        updatedAt: Long
    )

    @Transaction
    suspend fun enqueueSyncTaskSafely(
        ownerUid: String,
        entityType: String,
        localEntityId: Long?,
        remoteConversationId: String,
        remoteMessageId: String,
        operation: String,
        nowMs: Long = System.currentTimeMillis()
    ): Long {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        require(remoteConversationId.isNotBlank()) { "remoteConversationId must not be blank." }

        val normalizedMsgId = when (operation) {
            SyncOperation.CREATE_MESSAGE -> {
                require(remoteMessageId.isNotBlank()) {
                    "CREATE_MESSAGE task requires a non-blank remoteMessageId."
                }
                remoteMessageId
            }
            SyncOperation.UPSERT_CONV, SyncOperation.DELETE_CONV -> SYNC_QUEUE_NO_MESSAGE_ID
            else -> throw IllegalArgumentException("Unsupported sync operation: $operation")
        }

        if (operation == SyncOperation.DELETE_CONV) {
            deleteNonDeleteTasksForConversation(ownerUid, remoteConversationId)
        }

        val insertedId = insertSyncTaskOrIgnore(
            SyncQueueEntity(
                ownerUid = ownerUid,
                entityType = entityType,
                localEntityId = localEntityId,
                remoteConversationId = remoteConversationId,
                remoteMessageId = normalizedMsgId,
                operation = operation,
                status = SyncQueueStatus.PENDING,
                attemptCount = 0,
                nextRetryAt = nowMs,
                lastError = null,
                createdAt = nowMs,
                updatedAt = nowMs
            )
        )
        if (insertedId != -1L) {
            return insertedId
        }
        val existing = getSyncTask(ownerUid, operation, remoteConversationId, normalizedMsgId)
            ?: return -1L
        refreshQueuedTaskIfNotInProgress(
            ownerUid = ownerUid,
            taskId = existing.id,
            localEntityId = localEntityId,
            nextRetryAt = nowMs,
            updatedAt = nowMs
        )
        return existing.id
    }

    @Query(
        """
        SELECT * FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND status = 'PENDING'
          AND nextRetryAt <= :nowMs
        ORDER BY CASE operation WHEN 'DELETE_CONV' THEN 0 WHEN 'UPSERT_CONV' THEN 1 ELSE 2 END ASC,
                 nextRetryAt ASC,
                 id ASC
        LIMIT :limit
        """
    )
    suspend fun getDuePendingSyncTasks(
        ownerUid: String,
        nowMs: Long,
        limit: Int = 25
    ): List<SyncQueueEntity>

    @Query("SELECT COUNT(*) FROM sync_queue WHERE ownerUid = :ownerUid AND status = 'PENDING'")
    suspend fun countPendingSyncTasks(ownerUid: String): Int

    @Query("SELECT MIN(nextRetryAt) FROM sync_queue WHERE ownerUid = :ownerUid AND status = 'PENDING'")
    suspend fun getNextPendingRetryAt(ownerUid: String): Long?

    @Query("SELECT MIN(updatedAt) FROM sync_queue WHERE ownerUid = :ownerUid AND status = 'IN_PROGRESS'")
    suspend fun getEarliestInProgressUpdatedAt(ownerUid: String): Long?

    @Query(
        """
        UPDATE sync_queue
        SET status = 'IN_PROGRESS',
            updatedAt = :updatedAt
        WHERE ownerUid = :ownerUid
          AND id = :taskId
          AND status = 'PENDING'
        """
    )
    suspend fun claimSyncTaskPendingToInProgress(
        ownerUid: String,
        taskId: Long,
        updatedAt: Long
    ): Int

    @Query(
        """
        UPDATE sync_queue
        SET status = 'PENDING',
            nextRetryAt = :nowMs,
            updatedAt = :nowMs
        WHERE ownerUid = :ownerUid
          AND status = 'IN_PROGRESS'
          AND updatedAt <= :staleBeforeMs
        """
    )
    suspend fun recoverStaleInProgressTasks(
        ownerUid: String,
        staleBeforeMs: Long,
        nowMs: Long
    ): Int

    @Query(
        """
        UPDATE sync_queue
        SET status = 'PENDING',
            nextRetryAt = :nextRetryAt,
            updatedAt = :updatedAt
        WHERE ownerUid = :ownerUid
          AND id = :taskId
          AND status = 'IN_PROGRESS'
        """
    )
    suspend fun revertInProgressTaskToPending(
        ownerUid: String,
        taskId: Long,
        nextRetryAt: Long,
        updatedAt: Long
    ): Int

    @Query(
        """
        UPDATE sync_queue
        SET status = 'PENDING',
            attemptCount = 0,
            nextRetryAt = :nowMs,
            lastError = NULL,
            updatedAt = :nowMs
        WHERE ownerUid = :ownerUid
          AND status = 'FAILED'
        """
    )
    suspend fun resetFailedTasksToPending(ownerUid: String, nowMs: Long): Int

    @Query("DELETE FROM sync_queue WHERE ownerUid = :ownerUid AND status = 'FAILED'")
    suspend fun deleteFailedSyncTasks(ownerUid: String): Int

    @Query(
        """
        UPDATE sync_queue
        SET status = 'IN_PROGRESS',
            updatedAt = :updatedAt
        WHERE ownerUid = :ownerUid AND id = :taskId
        """
    )
    suspend fun markSyncTaskInProgress(ownerUid: String, taskId: Long, updatedAt: Long)

    @Query(
        """
        UPDATE sync_queue
        SET status = :status,
            attemptCount = :attemptCount,
            nextRetryAt = :nextRetryAt,
            lastError = :error,
            updatedAt = :updatedAt
        WHERE ownerUid = :ownerUid AND id = :taskId
        """
    )
    suspend fun updateSyncTaskFailure(
        ownerUid: String,
        taskId: Long,
        status: String,
        attemptCount: Int,
        nextRetryAt: Long,
        error: String?,
        updatedAt: Long
    )

    @Query("DELETE FROM sync_queue WHERE ownerUid = :ownerUid AND id = :taskId")
    suspend fun deleteSyncTask(ownerUid: String, taskId: Long)

    @Query(
        """
        DELETE FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND remoteConversationId = :remoteConversationId
          AND operation != 'DELETE_CONV'
        """
    )
    suspend fun deleteNonDeleteTasksForConversation(ownerUid: String, remoteConversationId: String)

    @Query(
        """
        DELETE FROM sync_queue
        WHERE ownerUid = :ownerUid
          AND remoteConversationId = :remoteConversationId
        """
    )
    suspend fun deleteAllTasksForConversation(ownerUid: String, remoteConversationId: String)

    @Query("DELETE FROM sync_queue WHERE ownerUid = :ownerUid")
    suspend fun deleteAllSyncTasksForOwner(ownerUid: String)

    // -------------------------------------------------------------------------
    // Legacy-only queries (strictly scoped to ownerUid = '' before consent)
    // -------------------------------------------------------------------------

    @Query("SELECT COUNT(*) FROM conversations WHERE ownerUid = '' AND isDeleted = 0")
    fun observeLegacyConversationCount(): Flow<Int>

    @Query(
        """
        SELECT * FROM conversations
        WHERE ownerUid = '' AND isDeleted = 0
        ORDER BY updatedAt DESC, id DESC
        """
    )
    suspend fun getLegacyConversations(): List<ConversationEntity>

    @Query(
        """
        SELECT * FROM messages
        WHERE ownerUid = '' AND conversationId = :conversationId
        ORDER BY timestamp ASC, id ASC
        """
    )
    suspend fun getLegacyMessagesForConversation(conversationId: Long): List<MessageEntity>

    @Query(
        """
        UPDATE conversations
        SET ownerUid = :ownerUid,
            remoteId = :remoteId,
            syncStatus = :syncStatus,
            lastSyncError = NULL
        WHERE id = :conversationId AND ownerUid = ''
        """
    )
    suspend fun assignLegacyConversationOwner(
        conversationId: Long,
        ownerUid: String,
        remoteId: String,
        syncStatus: String
    ): Int

    @Query(
        """
        UPDATE messages
        SET ownerUid = :ownerUid,
            remoteId = :remoteId,
            syncStatus = :syncStatus,
            lastSyncError = NULL
        WHERE id = :messageId AND conversationId = :conversationId AND ownerUid = ''
        """
    )
    suspend fun assignLegacyMessageOwner(
        messageId: Long,
        conversationId: Long,
        ownerUid: String,
        remoteId: String,
        syncStatus: String
    ): Int

    @Transaction
    suspend fun claimLegacyConversationTransaction(
        ownerUid: String,
        conversationId: Long,
        remoteConversationId: String,
        messageRemoteIds: Map<Long, String>,
        remoteConversationAlreadyExists: Boolean,
        nowMs: Long = System.currentTimeMillis()
    ): Boolean {
        require(ownerUid.isNotBlank()) { "ownerUid must not be blank." }
        require(remoteConversationId.isNotBlank()) { "remoteConversationId must not be blank." }

        val targetConvStatus = if (remoteConversationAlreadyExists) {
            SyncStatus.PENDING_UPDATE
        } else {
            SyncStatus.PENDING_CREATE
        }
        val updatedRows = assignLegacyConversationOwner(
            conversationId = conversationId,
            ownerUid = ownerUid,
            remoteId = remoteConversationId,
            syncStatus = targetConvStatus
        )
        if (updatedRows == 0) return false

        val legacyMessages = getLegacyMessagesForConversation(conversationId)
        for (msg in legacyMessages) {
            val msgRemoteId = messageRemoteIds[msg.id] ?: continue
            assignLegacyMessageOwner(
                messageId = msg.id,
                conversationId = conversationId,
                ownerUid = ownerUid,
                remoteId = msgRemoteId,
                syncStatus = SyncStatus.PENDING_CREATE
            )
            enqueueSyncTaskSafely(
                ownerUid = ownerUid,
                entityType = SyncEntityType.MESSAGE,
                localEntityId = msg.id,
                remoteConversationId = remoteConversationId,
                remoteMessageId = msgRemoteId,
                operation = SyncOperation.CREATE_MESSAGE,
                nowMs = nowMs
            )
        }

        if (legacyMessages.isEmpty()) {
            enqueueSyncTaskSafely(
                ownerUid = ownerUid,
                entityType = SyncEntityType.CONVERSATION,
                localEntityId = conversationId,
                remoteConversationId = remoteConversationId,
                remoteMessageId = SYNC_QUEUE_NO_MESSAGE_ID,
                operation = SyncOperation.UPSERT_CONV,
                nowMs = nowMs
            )
        }
        return true
    }
}
