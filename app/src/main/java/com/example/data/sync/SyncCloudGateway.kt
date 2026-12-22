package com.example.data.sync

import com.example.data.cloud.JarvisCloudRepository

/**
 * Minimal abstraction over cloud sync operations so [SyncQueueProcessor] and
 * [SyncQueueWorker] can be unit-tested deterministically without live Firebase calls.
 */
interface SyncCloudGateway {
    suspend fun deleteCloudConversation(remoteConversationId: String): Result<Unit>

    suspend fun syncConversationHeader(
        remoteConversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        languageCode: String
    ): Result<Unit>

    suspend fun syncConversationMessage(
        remoteConversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        isUser: Boolean,
        content: String,
        languageCode: String,
        voiceInput: Boolean,
        engineId: String,
        messageId: String,
        isHistoricalBackfill: Boolean
    ): Result<Unit>
}

class FirestoreSyncCloudGateway(
    private val cloudRepository: JarvisCloudRepository
) : SyncCloudGateway {

    override suspend fun deleteCloudConversation(remoteConversationId: String): Result<Unit> =
        cloudRepository.deleteCloudConversation(remoteConversationId)

    override suspend fun syncConversationHeader(
        remoteConversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        languageCode: String
    ): Result<Unit> = cloudRepository.syncConversationByRemoteId(
        remoteConversationId = remoteConversationId,
        title = title,
        messagePreview = messagePreview,
        messageCount = messageCount,
        isUser = true,
        content = "",
        languageCode = languageCode,
        voiceInput = false,
        engineId = "room_sync",
        isHistoricalBackfill = true
    ).map { Unit }

    override suspend fun syncConversationMessage(
        remoteConversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        isUser: Boolean,
        content: String,
        languageCode: String,
        voiceInput: Boolean,
        engineId: String,
        messageId: String,
        isHistoricalBackfill: Boolean
    ): Result<Unit> = cloudRepository.syncConversationByRemoteId(
        remoteConversationId = remoteConversationId,
        title = title,
        messagePreview = messagePreview,
        messageCount = messageCount,
        isUser = isUser,
        content = content,
        languageCode = languageCode,
        voiceInput = voiceInput,
        engineId = engineId,
        messageId = messageId,
        isHistoricalBackfill = isHistoricalBackfill
    ).map { Unit }
}
