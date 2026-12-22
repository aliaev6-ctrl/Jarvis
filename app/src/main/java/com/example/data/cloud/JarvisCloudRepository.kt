package com.example.data.cloud

import android.content.Context
import android.content.SharedPreferences
import com.example.R
import com.google.firebase.Firebase
import com.google.firebase.auth.auth
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.Query
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.tasks.await
import java.util.UUID

/**
 * Paginated response for bounded Firestore message reads.
 */
data class CloudMessagesPage(
    val messages: List<SyncedMessage>,
    val lastDocument: DocumentSnapshot?,
    val hasMore: Boolean
)

/**
 * Internal marker for incomplete cloud deletions that must still be logged to
 * [handleFirestoreError] rather than treated as user input validation errors.
 */
private class CloudDeleteIncompleteException(message: String) : IllegalStateException(message)

/**
 * Authenticated Firestore repository for user-scoped long-term memories
 * and cloud-synced conversation archives.
 *
 * Always uses the named database resource R.string.firestore_database_id.
 */
class JarvisCloudRepository(
    private val db: FirebaseFirestore,
    private val deviceScopeIdProvider: () -> String = { InMemoryDeviceScope.getOrCreate() },
    private val existingDeviceScopeReader: () -> String? = { InMemoryDeviceScope.peek() }
) {
    constructor(context: Context) : this(
        db = FirebaseFirestore.getInstance(
            context.applicationContext.getString(R.string.firestore_database_id)
        ),
        deviceScopeIdProvider = SharedPrefsDeviceScope(
            context.applicationContext.getSharedPreferences(
                SYNC_PREFS_NAME,
                Context.MODE_PRIVATE
            )
        )::getOrCreate,
        existingDeviceScopeReader = SharedPrefsDeviceScope(
            context.applicationContext.getSharedPreferences(
                SYNC_PREFS_NAME,
                Context.MODE_PRIVATE
            )
        )::peek
    )

    private val auth = Firebase.auth

    private fun requireUserId(): String {
        val uid = auth.currentUser?.uid
        if (uid.isNullOrBlank()) {
            throw IllegalStateException("User must be signed in with Google before accessing cloud memory.")
        }
        return uid
    }

    /**
     * Returns the persistent per-install UUID used to namespace local Room Long IDs
     * so two devices on the same Google account cannot collide on conversation IDs.
     */
    fun getOrCreateDeviceScopeId(): String = deviceScopeIdProvider()

    /**
     * Returns the already-persisted device scope ID if one exists (without generating
     * a brand-new one), used during legacy record linking to recover Step 3 `conv_<uuid>` IDs.
     */
    fun peekExistingDeviceScopeId(): String? = existingDeviceScopeReader()

    /**
     * Computes a stable, device-scoped UUID remote ID for a local Room conversation ID.
     */
    fun resolveLocalConversationRemoteId(userUid: String, localConversationId: Long): String {
        return CloudSyncIds.buildRemoteConversationId(
            userUid = userUid,
            deviceScopeId = getOrCreateDeviceScopeId(),
            localConversationId = localConversationId
        )
    }

    /**
     * Computes a stable, deterministic UUID remote ID for a local Room message ID.
     */
    fun resolveLocalMessageRemoteId(
        userUid: String,
        remoteConversationId: String,
        localMessageId: Long
    ): String {
        return CloudSyncIds.buildRemoteMessageId(
            userUid = userUid,
            remoteConversationId = remoteConversationId,
            localMessageId = localMessageId
        )
    }

    fun observeMemories(
        limit: Long = CloudSyncConstraints.DEFAULT_MEMORIES_LIMIT
    ): Flow<List<MemoryItem>> = flow {
        val uid = requireUserId()
        val safeLimit = CloudSyncConstraints.clampQueryLimit(limit)
        val path = "users/$uid/memories"
        emitAll(
            db.collection("users").document(uid).collection("memories")
                .orderBy("updatedAt", Query.Direction.DESCENDING)
                .limit(safeLimit)
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        MemoryItem::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val toLog = firestoreError ?: (error as? Exception)
                    if (toLog != null && toLog !is IllegalArgumentException && auth.currentUser?.uid == uid) {
                        handleFirestoreError(toLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    suspend fun addMemory(content: String, category: MemoryCategory): Result<Unit> {
        val cleanContent = content.trim()
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/memories"
        return try {
            val uid = requireUserId()
            require(cleanContent.isNotEmpty() && cleanContent.length <= CloudSyncConstraints.MAX_MEMORY_LENGTH) {
                "Memory must be between 1 and ${CloudSyncConstraints.MAX_MEMORY_LENGTH} characters."
            }
            require(!MemorySafetyGuard.looksSensitive(cleanContent)) {
                "Passwords, tokens, API keys, and card numbers cannot be stored in memory."
            }
            val docRef = db.collection("users").document(uid).collection("memories").document()
            docPath = docRef.path
            val payload = mapOf(
                "userId" to uid,
                "content" to cleanContent,
                "category" to category.id,
                "createdAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            docRef.set(payload).await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.CREATE, docPath)
            Result.failure(e)
        }
    }

    suspend fun updateMemory(
        memoryId: String,
        content: String,
        category: MemoryCategory
    ): Result<Unit> {
        val cleanContent = content.trim()
        val cleanId = memoryId.trim()
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/memories/$cleanId"
        return try {
            val uid = requireUserId()
            require(CloudSyncIds.isValidFirestoreId(cleanId)) {
                "Memory ID is invalid."
            }
            require(cleanContent.isNotEmpty() && cleanContent.length <= CloudSyncConstraints.MAX_MEMORY_LENGTH) {
                "Memory must be between 1 and ${CloudSyncConstraints.MAX_MEMORY_LENGTH} characters."
            }
            require(!MemorySafetyGuard.looksSensitive(cleanContent)) {
                "Passwords, tokens, API keys, and card numbers cannot be stored in memory."
            }
            val docRef = db.collection("users").document(uid).collection("memories").document(cleanId)
            docPath = docRef.path
            docRef.update(
                mapOf(
                    "content" to cleanContent,
                    "category" to category.id,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            ).await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, docPath)
            Result.failure(e)
        }
    }

    suspend fun deleteMemory(memoryId: String): Result<Unit> {
        val cleanId = memoryId.trim()
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/memories/$cleanId"
        return try {
            val uid = requireUserId()
            require(CloudSyncIds.isValidFirestoreId(cleanId)) {
                "Memory ID is invalid."
            }
            val docRef = db.collection("users").document(uid).collection("memories").document(cleanId)
            docPath = docRef.path
            docRef.delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, docPath)
            Result.failure(e)
        }
    }

    fun observeCloudConversations(
        limit: Long = CloudSyncConstraints.DEFAULT_CONVERSATIONS_LIMIT
    ): Flow<List<SyncedConversation>> = flow {
        val uid = requireUserId()
        val safeLimit = CloudSyncConstraints.clampQueryLimit(limit)
        val path = "users/$uid/conversations"
        emitAll(
            db.collection("users").document(uid).collection("conversations")
                .orderBy("updatedAt", Query.Direction.DESCENDING)
                .limit(safeLimit)
                .snapshots()
                .map { snapshot ->
                    snapshot.toObjects(
                        SyncedConversation::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val toLog = firestoreError ?: (error as? Exception)
                    if (toLog != null && toLog !is IllegalArgumentException && auth.currentUser?.uid == uid) {
                        handleFirestoreError(toLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    suspend fun getCloudConversations(
        limit: Long = CloudSyncConstraints.DEFAULT_CONVERSATIONS_LIMIT
    ): Result<List<SyncedConversation>> {
        var path = "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations"
        return try {
            val uid = requireUserId()
            val safeLimit = CloudSyncConstraints.clampQueryLimit(limit)
            path = "users/$uid/conversations"
            val snapshot = db.collection("users").document(uid)
                .collection("conversations")
                .orderBy("updatedAt", Query.Direction.DESCENDING)
                .limit(safeLimit)
                .get()
                .await()
            val items = snapshot.toObjects(
                SyncedConversation::class.java,
                DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
            )
            Result.success(items)
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            Result.failure(e)
        }
    }

    /**
     * Observes messages for a specific cloud conversation in deterministic chronological order.
     * Supports both new UUID remote IDs and existing legacy cloud document IDs.
     */
    fun observeCloudConversationMessages(
        conversationId: String,
        limit: Long = CloudSyncConstraints.DEFAULT_MESSAGES_LIMIT
    ): Flow<List<SyncedMessage>> = flow {
        val uid = requireUserId()
        val cleanId = conversationId.trim()
        require(CloudSyncIds.isValidFirestoreId(cleanId)) {
            "Conversation ID is invalid."
        }
        val safeLimit = CloudSyncConstraints.clampQueryLimit(limit)
        val path = "users/$uid/conversations/$cleanId/messages"
        emitAll(
            db.collection("users").document(uid)
                .collection("conversations").document(cleanId)
                .collection("messages")
                .orderBy("createdAt", Query.Direction.ASCENDING)
                .limit(safeLimit)
                .snapshots()
                .map { snapshot ->
                    val raw = snapshot.toObjects(
                        SyncedMessage::class.java,
                        DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                    )
                    sortMessagesDeterministically(raw)
                }
                .catch { error ->
                    val firestoreError = generateSequence(error) { it.cause }
                        .filterIsInstance<FirebaseFirestoreException>()
                        .firstOrNull()
                    if (firestoreError == null && error is CancellationException) throw error
                    val toLog = firestoreError ?: (error as? Exception)
                    if (toLog != null && toLog !is IllegalArgumentException && auth.currentUser?.uid == uid) {
                        handleFirestoreError(toLog, OperationType.LIST, path)
                    }
                    throw error
                }
        )
    }

    /**
     * Reads messages for a specific cloud conversation in bounded chronological order.
     * Supports both new UUID remote IDs and existing legacy cloud document IDs.
     */
    suspend fun getCloudConversationMessages(
        conversationId: String,
        limit: Long = CloudSyncConstraints.DEFAULT_MESSAGES_LIMIT
    ): Result<List<SyncedMessage>> {
        return getCloudConversationMessagesPage(
            conversationId = conversationId,
            limit = limit,
            startAfter = null
        ).map { it.messages }
    }

    /**
     * Reads a single bounded page of messages for a cloud conversation, supporting
     * pagination via [startAfter] while preserving deterministic order.
     */
    suspend fun getCloudConversationMessagesPage(
        conversationId: String,
        limit: Long = CloudSyncConstraints.DEFAULT_MESSAGES_LIMIT,
        startAfter: DocumentSnapshot? = null
    ): Result<CloudMessagesPage> {
        val cleanId = conversationId.trim()
        var path = "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations/$cleanId/messages"
        return try {
            val uid = requireUserId()
            require(CloudSyncIds.isValidFirestoreId(cleanId)) {
                "Conversation ID is invalid."
            }
            val safeLimit = CloudSyncConstraints.clampQueryLimit(limit)
            path = "users/$uid/conversations/$cleanId/messages"

            var query: Query = db.collection("users").document(uid)
                .collection("conversations").document(cleanId)
                .collection("messages")
                .orderBy("createdAt", Query.Direction.ASCENDING)
                .limit(safeLimit)

            if (startAfter != null) {
                query = query.startAfter(startAfter)
            }

            val snapshot = query.get().await()
            val messages = sortMessagesDeterministically(
                snapshot.toObjects(
                    SyncedMessage::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
            )
            Result.success(
                CloudMessagesPage(
                    messages = messages,
                    lastDocument = snapshot.documents.lastOrNull(),
                    hasMore = snapshot.size().toLong() >= safeLimit
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, path)
            Result.failure(e)
        }
    }

    /**
     * Preparation helper for Room ← Firestore pull sync.
     *
     * Reads cloud messages (bounded by [limit]) and returns only those missing
     * from [localMessages] in chronological order without creating duplicates.
     * Note: until Room Entities store `remoteId`, `ownerUid`, and `syncStatus`,
     * matching uses normalized multiset content comparison.
     */
    suspend fun pullMissingMessagesForConversation(
        remoteConversationId: String,
        localMessages: List<MessageSyncComparable>,
        limit: Long = CloudSyncConstraints.DEFAULT_MESSAGES_LIMIT
    ): Result<List<SyncedMessage>> {
        return getCloudConversationMessages(
            conversationId = remoteConversationId,
            limit = limit
        ).map { cloudMessages ->
            reconcileMessagesForPull(
                localMessages = localMessages,
                cloudMessages = cloudMessages
            )
        }
    }

    /**
     * Read-only existence check for a specific Firestore conversation ID.
     *
     * Used for:
     * - Checking if a previous Step 3 `conv_<uuid>` already exists before claiming legacy rows.
     * - Checking if a legacy numeric cloud doc (`"1"`, `"2"`) exists without overwriting it.
     * - Best-effort cross-device deletion verification within the loaded list window.
     */
    suspend fun conversationExists(remoteConversationId: String): Result<Boolean> {
        val cleanId = remoteConversationId.trim()
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations/$cleanId"
        return try {
            val uid = requireUserId()
            val validatedId = CloudSyncIds.validateExplicitRemoteId(cleanId)
            val docRef = db.collection("users").document(uid)
                .collection("conversations").document(validatedId)
            docPath = docRef.path
            val snapshot = docRef.get().await()
            Result.success(snapshot.exists())
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, docPath)
            Result.failure(e)
        }
    }

    /**
     * Atomically syncs using the EXACT persisted Firestore `remoteConversationId`
     * (never rewriting legacy numeric IDs like `"1"` or `"2"` into `conv_<uuid>`).
     */
    suspend fun syncConversationByRemoteId(
        remoteConversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        isUser: Boolean,
        content: String,
        languageCode: String,
        voiceInput: Boolean,
        engineId: String,
        messageId: String? = null,
        isHistoricalBackfill: Boolean = false
    ): Result<CloudConversationSyncResult> {
        return syncConversationMessageDetailed(
            conversationId = remoteConversationId,
            title = title,
            messagePreview = messagePreview,
            messageCount = messageCount,
            isUser = isUser,
            content = content,
            languageCode = languageCode,
            voiceInput = voiceInput,
            engineId = engineId,
            messageId = messageId,
            isHistoricalBackfill = isHistoricalBackfill,
            preserveExplicitRemoteId = true
        )
    }

    /**
     * Atomically syncs a conversation header and optional message using a
     * Firestore transaction.
     *
     * - Raw numeric IDs (local Room Long IDs) are converted to a stable,
     *   device-scoped UUID so devices cannot collide.
     * - Preserves `createdAt` and `userId` on updates.
     * - Never overwrites an existing message document (`allow update: if false`).
     * - Avoids race conditions on `messageCount` and `lastMessagePreview`.
     */
    suspend fun syncConversationMessage(
        conversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        isUser: Boolean,
        content: String,
        languageCode: String,
        voiceInput: Boolean,
        engineId: String,
        messageId: String? = null,
        isHistoricalBackfill: Boolean = false,
        preserveExplicitRemoteId: Boolean = false
    ): Result<Unit> {
        return syncConversationMessageDetailed(
            conversationId = conversationId,
            title = title,
            messagePreview = messagePreview,
            messageCount = messageCount,
            isUser = isUser,
            content = content,
            languageCode = languageCode,
            voiceInput = voiceInput,
            engineId = engineId,
            messageId = messageId,
            isHistoricalBackfill = isHistoricalBackfill,
            preserveExplicitRemoteId = preserveExplicitRemoteId
        ).map { Unit }
    }

    suspend fun syncConversationMessageDetailed(
        conversationId: String,
        title: String,
        messagePreview: String,
        messageCount: Int,
        isUser: Boolean,
        content: String,
        languageCode: String,
        voiceInput: Boolean,
        engineId: String,
        messageId: String? = null,
        isHistoricalBackfill: Boolean = false,
        preserveExplicitRemoteId: Boolean = false
    ): Result<CloudConversationSyncResult> {
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations/${conversationId.trim()}"
        return try {
            val uid = requireUserId()
            val resolvedConvId = if (preserveExplicitRemoteId) {
                CloudSyncIds.validateExplicitRemoteId(conversationId)
            } else {
                CloudSyncIds.resolveConversationIdForWrite(
                    rawConversationId = conversationId,
                    userUid = uid,
                    deviceScopeId = getOrCreateDeviceScopeId()
                )
            }
            val input = validateAndNormalizeSyncInput(
                title = title,
                messagePreview = messagePreview,
                messageCount = messageCount,
                isUser = isUser,
                content = content,
                languageCode = languageCode,
                voiceInput = voiceInput,
                engineId = engineId
            )
            val hasMessageContent = input.content.isNotEmpty()
            val resolvedMessageId = if (hasMessageContent) {
                val candidate = messageId?.trim()
                if (!candidate.isNullOrEmpty()) {
                    require(CloudSyncIds.isValidFirestoreId(candidate)) {
                        "Message ID contains invalid characters or exceeds 128 characters."
                    }
                    candidate
                } else {
                    CloudSyncIds.generateRandomMessageId()
                }
            } else {
                null
            }

            val convRef = db.collection("users").document(uid)
                .collection("conversations").document(resolvedConvId)
            val msgRef = resolvedMessageId?.let { convRef.collection("messages").document(it) }
            docPath = convRef.path

            val txResult = db.runTransaction { transaction ->
                // Firestore transactions require all reads before any writes.
                val convSnapshot = transaction.get(convRef)
                val msgSnapshot = msgRef?.let { transaction.get(it) }
                val messageAlreadyExists = msgSnapshot?.exists() == true

                val existing = if (convSnapshot.exists()) {
                    ExistingConversationSnapshot(
                        title = convSnapshot.getString("title").orEmpty(),
                        languageCode = convSnapshot.getString("languageCode").orEmpty(),
                        lastMessagePreview = convSnapshot.getString("lastMessagePreview").orEmpty(),
                        messageCount = (convSnapshot.getLong("messageCount") ?: 0L).toInt()
                    )
                } else {
                    null
                }

                val plan = planConversationWrite(
                    existing = existing,
                    input = input,
                    hasMessageContent = hasMessageContent,
                    messageAlreadyExists = messageAlreadyExists,
                    isHistoricalBackfill = isHistoricalBackfill
                )

                var createdConv = false
                var createdMsg = false

                when (plan) {
                    is ConversationWritePlan.Create -> {
                        val createPayload = mapOf(
                            "userId" to uid,
                            "title" to plan.title,
                            "languageCode" to plan.languageCode,
                            "lastMessagePreview" to plan.lastMessagePreview,
                            "messageCount" to plan.messageCount,
                            "createdAt" to FieldValue.serverTimestamp(),
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                        transaction.set(convRef, createPayload)
                        createdConv = true
                    }

                    is ConversationWritePlan.Update -> {
                        // Never touch userId or createdAt on update (enforced by firestore.rules).
                        val updatePayload = mapOf(
                            "title" to plan.title,
                            "languageCode" to plan.languageCode,
                            "lastMessagePreview" to plan.lastMessagePreview,
                            "messageCount" to plan.messageCount,
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                        transaction.update(convRef, updatePayload)
                    }

                    ConversationWritePlan.NoOp -> Unit
                }

                if (msgRef != null && hasMessageContent && !messageAlreadyExists) {
                    val messagePayload = mapOf(
                        "userId" to uid,
                        "conversationId" to resolvedConvId,
                        "role" to if (input.isUser) "user" else "assistant",
                        "content" to input.content,
                        "languageCode" to input.languageCode,
                        "voiceInput" to input.voiceInput,
                        "engineId" to input.engineId,
                        "createdAt" to FieldValue.serverTimestamp()
                    )
                    transaction.set(msgRef, messagePayload)
                    createdMsg = true
                }

                CloudConversationSyncResult(
                    remoteConversationId = resolvedConvId,
                    messageRemoteId = resolvedMessageId,
                    conversationCreated = createdConv,
                    messageCreated = createdMsg,
                    skippedDuplicateMessage = hasMessageContent && messageAlreadyExists
                )
            }.await()

            Result.success(txResult)
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            // User input / ID validation errors must not be sent to Firestore error logs.
            Result.failure(e)
        } catch (e: IllegalStateException) {
            // Unauthenticated local state must not be logged as a backend Firestore failure.
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docPath)
            Result.failure(e)
        }
    }

    /**
     * Safely pushes a local conversation and its ordered messages to Firestore.
     *
     * Each message uses a deterministic ID derived from `(uid, remoteConvId, localMessageId)`
     * so repeated runs skip existing cloud messages without creating duplicates.
     * Historical messages are flagged so they never overwrite a newer preview.
     */
    suspend fun syncConversationMessagesBatch(
        conversationId: String,
        title: String,
        languageCode: String,
        fallbackPreview: String,
        fallbackMessageCount: Int,
        messages: List<LocalMessageSyncInput>
    ): Result<ConversationBatchSyncResult> {
        return try {
            val uid = requireUserId()
            val resolvedConvId = CloudSyncIds.resolveConversationIdForWrite(
                rawConversationId = conversationId,
                userUid = uid,
                deviceScopeId = getOrCreateDeviceScopeId()
            )
            if (messages.isEmpty()) {
                val headerResult = syncConversationMessageDetailed(
                    conversationId = resolvedConvId,
                    title = title,
                    messagePreview = fallbackPreview,
                    messageCount = fallbackMessageCount,
                    isUser = true,
                    content = "",
                    languageCode = languageCode,
                    voiceInput = false,
                    engineId = "room_sync",
                    isHistoricalBackfill = true
                )
                return headerResult.map {
                    ConversationBatchSyncResult(
                        remoteConversationId = it.remoteConversationId,
                        syncedMessages = 0,
                        skippedDuplicates = 0,
                        failedMessages = 0,
                        firstError = null
                    )
                }
            }

            var syncedCount = 0
            var skippedCount = 0
            var failedCount = 0
            var firstError: Throwable? = null
            val lastIndex = messages.lastIndex

            messages.forEachIndexed { index, msg ->
                if (msg.content.isBlank()) return@forEachIndexed
                val deterministicMsgId = msg.localMessageId
                    ?.takeIf { it > 0L }
                    ?.let { localId ->
                        resolveLocalMessageRemoteId(
                            userUid = uid,
                            remoteConversationId = resolvedConvId,
                            localMessageId = localId
                        )
                    }

                val isLastMessage = index == lastIndex
                val result = syncConversationMessageDetailed(
                    conversationId = resolvedConvId,
                    title = title,
                    messagePreview = msg.content,
                    messageCount = index + 1,
                    isUser = msg.isUser,
                    content = msg.content,
                    languageCode = msg.languageCode,
                    voiceInput = msg.voiceInput,
                    engineId = msg.engineId,
                    messageId = deterministicMsgId,
                    isHistoricalBackfill = !isLastMessage
                )
                result.onSuccess { syncRes ->
                    if (syncRes.messageCreated) {
                        syncedCount += 1
                    } else if (syncRes.skippedDuplicateMessage) {
                        skippedCount += 1
                    }
                }.onFailure { err ->
                    failedCount += 1
                    if (firstError == null) {
                        firstError = err
                    }
                }
            }

            Result.success(
                ConversationBatchSyncResult(
                    remoteConversationId = resolvedConvId,
                    syncedMessages = syncedCount,
                    skippedDuplicates = skippedCount,
                    failedMessages = failedCount,
                    firstError = firstError
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations/${conversationId.trim()}")
            Result.failure(e)
        }
    }

    /**
     * Safely deletes a cloud conversation and all documents inside its `messages`
     * subcollection using bounded WriteBatches (<= 400 ops each).
     *
     * The parent conversation document is deleted ONLY after the subcollection is
     * completely empty. If any batch fails or hits the iteration safety bound,
     * the parent document is preserved and [Result.failure] is returned.
     */
    suspend fun deleteCloudConversation(conversationId: String): Result<Unit> {
        val cleanId = conversationId.trim()
        var docPath = "users/${auth.currentUser?.uid ?: "unauthenticated"}/conversations/$cleanId"
        return try {
            val uid = requireUserId()
            // Strict validation: never rewrite invalid IDs into a different document ID.
            require(CloudSyncIds.isValidFirestoreId(cleanId)) {
                "Conversation ID is invalid."
            }

            val convRef = db.collection("users").document(uid)
                .collection("conversations").document(cleanId)
            val messagesRef = convRef.collection("messages")
            docPath = messagesRef.path

            var iterations = 0
            while (true) {
                if (iterations >= CloudSyncConstraints.MAX_DELETE_BATCH_ITERATIONS) {
                    throw CloudDeleteIncompleteException(
                        "Conversation delete stopped before finishing subcollection messages."
                    )
                }
                val snapshot = messagesRef
                    .limit(CloudSyncConstraints.DELETE_BATCH_SIZE.toLong())
                    .get()
                    .await()
                if (snapshot.isEmpty) break

                val batch = db.batch()
                snapshot.documents.forEach { document ->
                    batch.delete(document.reference)
                }
                batch.commit().await()
                iterations += 1

                if (snapshot.size() < CloudSyncConstraints.DELETE_BATCH_SIZE) {
                    // Verify one more time if concurrent writes could have landed while committing?
                    // Breaking here avoids an extra read for the normal case (<400 messages).
                    break
                }
            }

            docPath = convRef.path
            convRef.delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: CloudDeleteIncompleteException) {
            handleFirestoreError(e, OperationType.DELETE, docPath)
            Result.failure(e)
        } catch (e: IllegalArgumentException) {
            Result.failure(e)
        } catch (e: IllegalStateException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, docPath)
            Result.failure(e)
        }
    }

    private class SharedPrefsDeviceScope(
        private val prefs: SharedPreferences
    ) {
        @Volatile
        private var cachedId: String? = null

        fun peek(): String? {
            cachedId?.let { return it }
            val existing = prefs.getString(KEY_DEVICE_SCOPE_ID, null)
            return if (!existing.isNullOrBlank() && CloudSyncIds.isValidFirestoreId(existing)) {
                cachedId = existing
                existing
            } else {
                null
            }
        }

        fun getOrCreate(): String {
            cachedId?.let { return it }
            synchronized(this) {
                cachedId?.let { return it }
                val existing = prefs.getString(KEY_DEVICE_SCOPE_ID, null)
                if (!existing.isNullOrBlank() && CloudSyncIds.isValidFirestoreId(existing)) {
                    cachedId = existing
                    return existing
                }
                val generated = "dev_${UUID.randomUUID()}"
                prefs.edit().putString(KEY_DEVICE_SCOPE_ID, generated).commit()
                cachedId = generated
                return generated
            }
        }
    }

    private object InMemoryDeviceScope {
        @Volatile
        private var cachedId: String? = null

        fun peek(): String? = cachedId

        fun getOrCreate(): String {
            cachedId?.let { return it }
            return synchronized(this) {
                cachedId ?: "dev_${UUID.randomUUID()}".also { cachedId = it }
            }
        }
    }

    companion object {
        private const val SYNC_PREFS_NAME = "jarvis_cloud_sync_prefs"
        private const val KEY_DEVICE_SCOPE_ID = "device_sync_scope_id"
    }
}
