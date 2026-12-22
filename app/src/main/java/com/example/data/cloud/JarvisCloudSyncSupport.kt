package com.example.data.cloud

import java.security.MessageDigest
import java.util.UUID

/**
 * Pure, testable constants and helpers aligned 1:1 with `firestore.rules`.
 *
 * No Firestore or Room schema changes are performed here. All remote IDs and
 * write plans strictly obey the existing field sets and constraints enforced
 * by `firestore.rules`.
 */
object CloudSyncConstraints {
    const val MAX_ID_LENGTH = 128
    const val MAX_MEMORY_LENGTH = 500
    const val MAX_TITLE_LENGTH = 120
    const val MAX_PREVIEW_LENGTH = 200
    const val MAX_LANGUAGE_CODE_LENGTH = 16
    const val MAX_MESSAGE_CONTENT_LENGTH = 16_000
    const val MAX_ENGINE_ID_LENGTH = 48
    const val MAX_MESSAGE_COUNT = 10_000

    const val DEFAULT_MEMORIES_LIMIT = 100L
    const val DEFAULT_CONVERSATIONS_LIMIT = 100L
    const val DEFAULT_MESSAGES_LIMIT = 200L
    const val MAX_QUERY_LIMIT = 500L

    // Below Firestore's 500-operation WriteBatch limit.
    const val DELETE_BATCH_SIZE = 400
    const val MAX_DELETE_BATCH_ITERATIONS = 50

    const val DEFAULT_TITLE = "New Briefing"
    const val DEFAULT_LANGUAGE_CODE = "en-GB"
    const val DEFAULT_ENGINE_ID = "gemini_ai"

    val VALID_ID_REGEX = Regex("^[a-zA-Z0-9_\\-]+$")
    val RAW_NUMERIC_ID_REGEX = Regex("^\\d+$")

    // Exact key sets from firestore.rules
    val CONVERSATION_CREATE_KEYS = setOf(
        "userId",
        "title",
        "languageCode",
        "lastMessagePreview",
        "messageCount",
        "createdAt",
        "updatedAt"
    )
    val CONVERSATION_UPDATE_KEYS = setOf(
        "title",
        "languageCode",
        "lastMessagePreview",
        "messageCount",
        "updatedAt"
    )
    val MESSAGE_CREATE_KEYS = setOf(
        "userId",
        "conversationId",
        "role",
        "content",
        "languageCode",
        "voiceInput",
        "engineId",
        "createdAt"
    )

    fun clampQueryLimit(requested: Long): Long = requested.coerceIn(1L, MAX_QUERY_LIMIT)
}

/**
 * Generates and validates Firestore-safe identifiers without using local Room
 * Long primary keys as global cross-device document IDs.
 */
object CloudSyncIds {
    private const val CONVERSATION_PREFIX = "conv_"
    private const val MESSAGE_PREFIX = "msg_"

    fun isValidFirestoreId(id: String): Boolean {
        return id.length in 1..CloudSyncConstraints.MAX_ID_LENGTH &&
            CloudSyncConstraints.VALID_ID_REGEX.matches(id)
    }

    fun isRawLocalNumericId(id: String): Boolean {
        return CloudSyncConstraints.RAW_NUMERIC_ID_REGEX.matches(id)
    }

    /**
     * Produces a deterministic RFC-4122-shaped UUID derived from SHA-256 over [seed].
     */
    fun deterministicUuid(seed: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(seed.toByteArray(Charsets.UTF_8))
        val bytes = digest.copyOf(16)
        // Set version 5 (name-based) and RFC 4122 variant bits.
        bytes[6] = ((bytes[6].toInt() and 0x0F) or 0x50).toByte()
        bytes[8] = ((bytes[8].toInt() and 0x3F) or 0x80).toByte()
        val hex = bytes.joinToString(separator = "") { "%02x".format(it) }
        return buildString(36) {
            append(hex, 0, 8).append('-')
            append(hex, 8, 12).append('-')
            append(hex, 12, 16).append('-')
            append(hex, 16, 20).append('-')
            append(hex, 20, 32)
        }
    }

    /**
     * Stable, device-scoped UUID remote ID for a local Room conversation.
     *
     * Prevents collisions when two devices signed into the same Google account
     * both create local Room conversation id=1L.
     */
    fun buildRemoteConversationId(
        userUid: String,
        deviceScopeId: String,
        localConversationId: Long
    ): String {
        require(userUid.isNotBlank()) { "User UID must not be blank." }
        require(deviceScopeId.isNotBlank()) { "Device scope ID must not be blank." }
        require(localConversationId > 0L) { "Local conversation ID must be positive." }
        val uuid = deterministicUuid("jarvis-conv|$userUid|$deviceScopeId|$localConversationId")
        return "$CONVERSATION_PREFIX$uuid"
    }

    /**
     * Stable, deterministic UUID remote ID for a local Room message.
     *
     * Ensures repeated pushes of the same local message hit the same Firestore
     * document ID and never create duplicates.
     */
    fun buildRemoteMessageId(
        userUid: String,
        remoteConversationId: String,
        localMessageId: Long
    ): String {
        require(userUid.isNotBlank()) { "User UID must not be blank." }
        require(isValidFirestoreId(remoteConversationId)) {
            "Remote conversation ID is invalid."
        }
        require(localMessageId > 0L) { "Local message ID must be positive." }
        val uuid = deterministicUuid("jarvis-msg|$userUid|$remoteConversationId|$localMessageId")
        return "$MESSAGE_PREFIX$uuid"
    }

    /**
     * Resolves a conversation ID for cloud writes:
     * - Raw numeric strings (local Room Long IDs) are mapped to a stable
     *   device-scoped UUID so they never collide across devices.
     * - Already-scoped UUIDs or valid non-numeric cloud IDs are preserved.
     * - Blank or malformed IDs throw [IllegalArgumentException].
     */
    fun resolveConversationIdForWrite(
        rawConversationId: String,
        userUid: String,
        deviceScopeId: String
    ): String {
        val trimmed = rawConversationId.trim()
        require(trimmed.isNotEmpty()) { "Conversation ID cannot be blank." }
        if (isRawLocalNumericId(trimmed)) {
            val localId = trimmed.toLongOrNull()
                ?: throw IllegalArgumentException("Local conversation ID is out of range.")
            return buildRemoteConversationId(
                userUid = userUid,
                deviceScopeId = deviceScopeId,
                localConversationId = localId
            )
        }
        require(isValidFirestoreId(trimmed)) {
            "Conversation ID contains invalid characters or exceeds 128 characters."
        }
        return trimmed
    }

    /**
     * Validates a persisted Firestore document ID WITHOUT rewriting numeric legacy IDs.
     *
     * Used when continuing an already-restored cloud conversation (e.g. `"1"`, `"2"`,
     * or `"conv_<uuid>"`) so its exact remote document ID is preserved forever.
     */
    fun validateExplicitRemoteId(remoteId: String, label: String = "Conversation ID"): String {
        val trimmed = remoteId.trim()
        require(trimmed.isNotEmpty()) { "$label cannot be blank." }
        require(isValidFirestoreId(trimmed)) {
            "$label contains invalid characters or exceeds 128 characters."
        }
        return trimmed
    }

    fun generateRandomMessageId(): String = "$MESSAGE_PREFIX${UUID.randomUUID()}"
}

/**
 * Lightweight input DTO for pushing a local message without coupling
 * [JarvisCloudRepository] directly to Room entities.
 */
data class LocalMessageSyncInput(
    val localMessageId: Long?,
    val isUser: Boolean,
    val content: String,
    val languageCode: String,
    val voiceInput: Boolean,
    val engineId: String
)

/**
 * Lightweight comparable representation of a local message used by
 * [reconcileMessagesForPull] before Room carries remoteId/ownerUid/syncStatus.
 */
data class MessageSyncComparable(
    val isUser: Boolean,
    val content: String,
    val languageCode: String
)

data class CloudConversationSyncResult(
    val remoteConversationId: String,
    val messageRemoteId: String?,
    val conversationCreated: Boolean,
    val messageCreated: Boolean,
    val skippedDuplicateMessage: Boolean
)

data class ConversationBatchSyncResult(
    val remoteConversationId: String,
    val syncedMessages: Int,
    val skippedDuplicates: Int,
    val failedMessages: Int,
    val firstError: Throwable?
)

data class ExistingConversationSnapshot(
    val title: String,
    val languageCode: String,
    val lastMessagePreview: String,
    val messageCount: Int
)

data class ValidatedConversationInput(
    val title: String,
    val languageCode: String,
    val lastMessagePreview: String,
    val hintedMessageCount: Int,
    val isUser: Boolean,
    val content: String,
    val voiceInput: Boolean,
    val engineId: String
)

sealed interface ConversationWritePlan {
    data class Create(
        val title: String,
        val languageCode: String,
        val lastMessagePreview: String,
        val messageCount: Int
    ) : ConversationWritePlan

    data class Update(
        val title: String,
        val languageCode: String,
        val lastMessagePreview: String,
        val messageCount: Int
    ) : ConversationWritePlan

    data object NoOp : ConversationWritePlan
}

/**
 * Validates and normalizes incoming conversation/message payloads to match
 * `firestore.rules` before starting a Firestore transaction.
 */
fun validateAndNormalizeSyncInput(
    title: String,
    messagePreview: String,
    messageCount: Int,
    isUser: Boolean,
    content: String,
    languageCode: String,
    voiceInput: Boolean,
    engineId: String
): ValidatedConversationInput {
    val safeTitle = title.trim()
        .ifBlank { CloudSyncConstraints.DEFAULT_TITLE }
        .take(CloudSyncConstraints.MAX_TITLE_LENGTH)
    val safeLang = languageCode.trim()
        .ifBlank { CloudSyncConstraints.DEFAULT_LANGUAGE_CODE }
        .take(CloudSyncConstraints.MAX_LANGUAGE_CODE_LENGTH)
    val safeContent = content.trim()
        .take(CloudSyncConstraints.MAX_MESSAGE_CONTENT_LENGTH)
    val safeEngine = engineId.trim()
        .ifBlank { CloudSyncConstraints.DEFAULT_ENGINE_ID }
        .take(CloudSyncConstraints.MAX_ENGINE_ID_LENGTH)
    val rawPreviewSource = messagePreview.trim().ifBlank { safeContent }
    val safePreview = rawPreviewSource
        .replace(Regex("[\\r\\n]+"), " ")
        .take(CloudSyncConstraints.MAX_PREVIEW_LENGTH)
    val safeCount = messageCount.coerceIn(0, CloudSyncConstraints.MAX_MESSAGE_COUNT)

    return ValidatedConversationInput(
        title = safeTitle,
        languageCode = safeLang,
        lastMessagePreview = safePreview,
        hintedMessageCount = safeCount,
        isUser = isUser,
        content = safeContent,
        voiceInput = voiceInput,
        engineId = safeEngine
    )
}

/**
 * Pure transaction decision function for conversation header writes.
 *
 * Guarantees:
 * - `createdAt` and `userId` are NEVER emitted on updates.
 * - Duplicate message IDs trigger [ConversationWritePlan.NoOp] (no count drift,
 *   no preview overwrite).
 * - New messages atomically increment `existing.messageCount + 1`.
 * - Historical backfills never overwrite an existing non-blank preview.
 */
fun planConversationWrite(
    existing: ExistingConversationSnapshot?,
    input: ValidatedConversationInput,
    hasMessageContent: Boolean,
    messageAlreadyExists: Boolean,
    isHistoricalBackfill: Boolean
): ConversationWritePlan {
    if (existing == null) {
        val initialCount = if (hasMessageContent) {
            1
        } else {
            input.hintedMessageCount.coerceIn(0, CloudSyncConstraints.MAX_MESSAGE_COUNT)
        }
        return ConversationWritePlan.Create(
            title = input.title,
            languageCode = input.languageCode,
            lastMessagePreview = input.lastMessagePreview,
            messageCount = initialCount
        )
    }

    if (hasMessageContent && messageAlreadyExists) {
        // Idempotent retry: preserve existing count, preview, and createdAt.
        return ConversationWritePlan.NoOp
    }

    val safeExistingCount = existing.messageCount.coerceIn(0, CloudSyncConstraints.MAX_MESSAGE_COUNT)
    val nextTitle = existing.title.ifBlank { input.title }.let {
        if (!isHistoricalBackfill && input.title.isNotBlank() && input.title != CloudSyncConstraints.DEFAULT_TITLE) {
            input.title
        } else {
            it
        }
    }.take(CloudSyncConstraints.MAX_TITLE_LENGTH)

    val nextLanguage = if (!isHistoricalBackfill && input.languageCode.isNotBlank()) {
        input.languageCode
    } else {
        existing.languageCode.ifBlank { input.languageCode }
    }.take(CloudSyncConstraints.MAX_LANGUAGE_CODE_LENGTH)

    val nextCount: Int
    val nextPreview: String

    if (hasMessageContent) {
        nextCount = (safeExistingCount + 1).coerceIn(0, CloudSyncConstraints.MAX_MESSAGE_COUNT)
        nextPreview = if (isHistoricalBackfill && existing.lastMessagePreview.isNotBlank()) {
            existing.lastMessagePreview
        } else {
            input.lastMessagePreview.ifBlank { existing.lastMessagePreview }
        }
    } else {
        nextCount = maxOf(safeExistingCount, input.hintedMessageCount)
            .coerceIn(0, CloudSyncConstraints.MAX_MESSAGE_COUNT)
        nextPreview = when {
            existing.lastMessagePreview.isBlank() -> input.lastMessagePreview
            input.lastMessagePreview.isBlank() -> existing.lastMessagePreview
            input.hintedMessageCount >= safeExistingCount && !isHistoricalBackfill -> input.lastMessagePreview
            else -> existing.lastMessagePreview
        }
    }

    val changed = nextTitle != existing.title ||
        nextLanguage != existing.languageCode ||
        nextPreview != existing.lastMessagePreview ||
        nextCount != safeExistingCount

    return if (changed) {
        ConversationWritePlan.Update(
            title = nextTitle,
            languageCode = nextLanguage,
            lastMessagePreview = nextPreview,
            messageCount = nextCount
        )
    } else {
        ConversationWritePlan.NoOp
    }
}

/**
 * Deterministic chronological ordering for messages sharing identical server timestamps.
 */
fun sortMessagesDeterministically(messages: List<SyncedMessage>): List<SyncedMessage> {
    return messages.sortedWith(
        compareBy<SyncedMessage>(
            { it.createdAt?.seconds ?: Long.MAX_VALUE },
            { it.createdAt?.nanoseconds ?: Int.MAX_VALUE },
            { it.id }
        )
    )
}

/**
 * Normalized content key for best-effort Room ↔ Firestore reconciliation until
 * Room Entities store `remoteId`, `ownerUid`, and `syncStatus`.
 */
data class MessageDedupKey(
    val role: String,
    val normalizedContent: String,
    val languageCode: String
)

fun MessageSyncComparable.toDedupKey(): MessageDedupKey {
    return MessageDedupKey(
        role = if (isUser) "user" else "assistant",
        normalizedContent = content.trim(),
        languageCode = languageCode.trim().lowercase()
    )
}

fun SyncedMessage.toDedupKey(): MessageDedupKey {
    return MessageDedupKey(
        role = role.trim().lowercase(),
        normalizedContent = content.trim(),
        languageCode = languageCode.trim().lowercase()
    )
}

/**
 * Returns cloud messages missing from [localMessages] while preserving order.
 *
 * Uses multiset occurrence counting so legitimate repeated identical messages
 * (for example, two "Yes" replies) are preserved while already-present copies
 * are skipped without creating duplicates.
 */
fun reconcileMessagesForPull(
    localMessages: List<MessageSyncComparable>,
    cloudMessages: List<SyncedMessage>
): List<SyncedMessage> {
    val remainingLocalCounts = mutableMapOf<MessageDedupKey, Int>()
    for (local in localMessages) {
        val key = local.toDedupKey()
        remainingLocalCounts[key] = (remainingLocalCounts[key] ?: 0) + 1
    }

    val orderedCloud = sortMessagesDeterministically(cloudMessages)
    val missing = mutableListOf<SyncedMessage>()
    for (cloud in orderedCloud) {
        val key = cloud.toDedupKey()
        val count = remainingLocalCounts[key] ?: 0
        if (count > 0) {
            remainingLocalCounts[key] = count - 1
        } else {
            missing.add(cloud)
        }
    }
    return missing
}

/**
 * Splits document IDs into safe Firestore WriteBatch chunks (<= 400 ops).
 */
fun chunkDocumentIdsForDelete(
    ids: List<String>,
    batchSize: Int = CloudSyncConstraints.DELETE_BATCH_SIZE
): List<List<String>> {
    require(batchSize in 1..499) { "Batch size must be between 1 and 499." }
    if (ids.isEmpty()) return emptyList()
    return ids.chunked(batchSize)
}

/**
 * Determines whether a locally `SYNCED` conversation (with NO pending sync tasks)
 * that is absent from the latest bounded Firestore list snapshot should be verified
 * via `docRef.get()` for best-effort cross-device deletion detection.
 *
 * Conversations older than the loaded query window are NEVER deleted.
 */
fun shouldCheckRemoteDeletion(
    localUpdatedAtMs: Long,
    cloudConversationCount: Int,
    queryLimit: Long,
    oldestCloudUpdatedAtMs: Long?
): Boolean {
    if (cloudConversationCount.toLong() < queryLimit) {
        return true
    }
    return oldestCloudUpdatedAtMs != null && localUpdatedAtMs >= oldestCloudUpdatedAtMs
}
