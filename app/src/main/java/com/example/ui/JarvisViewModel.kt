package com.example.ui

import android.Manifest
import android.app.Application
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.Network
import android.speech.SpeechRecognizer
import android.util.Log
import androidx.core.content.ContextCompat
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.example.core.ai.AiConversationTurn
import com.example.core.ai.AiEngineProvider
import com.example.core.ai.AiRequest
import com.example.core.ai.AiStreamEvent
import com.example.core.ai.GeminiErrorClassifier
import com.example.core.ai.MAX_LONG_TERM_MEMORIES
import com.example.core.ai.StandaloneAppCheckBootstrap
import com.example.core.localization.AppLanguage
import com.example.core.localization.ConversationLanguage
import com.example.core.localization.MultilingualManager
import com.example.core.localization.stringsFor
import com.example.core.voice.SpeechManager
import com.example.core.voice.SpeechRecognitionState
import com.example.core.voice.TtsManager
import com.example.core.voice.TtsSpeakResult
import com.example.core.voice.TtsState
import com.example.core.voice.TtsSystemActions
import com.example.data.cloud.CloudSyncConstraints
import com.example.data.cloud.CloudSyncIds
import com.example.data.cloud.CloudSyncStatus
import com.example.data.cloud.JarvisCloudRepository
import com.example.data.cloud.MemoryCategory
import com.example.data.cloud.MemoryItem
import com.example.data.cloud.MemorySafetyGuard
import com.example.data.cloud.SyncedConversation
import com.example.data.cloud.formatFriendlyFirestoreError
import com.example.data.cloud.shouldCheckRemoteDeletion
import com.example.data.local.ConversationEntity
import com.example.data.local.JarvisDatabase
import com.example.data.local.LocalDeleteOutcome
import com.example.data.local.MessageEntity
import com.example.data.repository.JarvisRepository
import com.example.data.repository.LegacyClaimPlan
import com.example.data.sync.FirestoreSyncCloudGateway
import com.example.data.sync.QueueSchedulePlan
import com.example.data.sync.SyncQueueProcessor
import com.example.data.sync.SyncStopReason
import com.example.data.sync.SyncWorkScheduler
import com.example.data.sync.computeQueueSchedulePlan
import com.example.data.sync.followUpDelayIfNeeded
import com.example.data.settings.AiBackendMode
import com.example.data.settings.JarvisSettings
import com.example.data.settings.SettingsRepository
import com.google.firebase.Firebase
import com.google.firebase.auth.auth
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FirebaseFirestoreException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch

private const val TAG = "JarvisViewModel"
private const val MAX_HYDRATION_PAGES = 10

enum class JarvisDestination {
    CORE,
    HISTORY,
    MEMORY,
    SETTINGS
}

enum class CoreVisualState {
    IDLE,
    LISTENING,
    PROCESSING,
    SPEAKING
}

sealed interface MemoryUiState {
    data object Loading : MemoryUiState
    data class Success(val items: List<MemoryItem>) : MemoryUiState
    data class Error(val message: String) : MemoryUiState
}

@OptIn(ExperimentalCoroutinesApi::class)
class JarvisViewModel(
    application: Application,
    val ownerUid: String
) : AndroidViewModel(application) {

    init {
        require(ownerUid.isNotBlank()) { "JarvisViewModel requires a non-blank Google ownerUid." }
    }

    private val database = JarvisDatabase.getInstance(application)
    private val repository = JarvisRepository(database.jarvisDao())
    private val cloudRepository = JarvisCloudRepository(application)
    private val settingsRepository = SettingsRepository(application)
    private val engineProvider = AiEngineProvider(application)
    private val speechManager = SpeechManager(application)
    private val ttsManager = TtsManager(application)
    private val syncQueueProcessor = SyncQueueProcessor(
        repository = repository,
        cloudGateway = FirestoreSyncCloudGateway(cloudRepository),
        currentUserUidProvider = {
            try {
                Firebase.auth.currentUser?.uid
            } catch (_: Exception) {
                null
            }
        },
        isCloudSyncEnabledProvider = { isCloudSyncEnabledFresh() },
        onRescheduleRequired = { uid ->
            SyncWorkScheduler.enqueueFollowUpSync(getApplication(), uid)
        }
    )

    private suspend fun readFreshSettings(): JarvisSettings =
        settingsRepository.settingsFlow.first()

    private suspend fun isCloudSyncEnabledFresh(): Boolean =
        settingsRepository.settingsFlow.first().cloudSyncEnabled
    private var connectivityManager: ConnectivityManager? = null
    private var networkCallback: ConnectivityManager.NetworkCallback? = null

    private val _showStartup = MutableStateFlow(true)
    val showStartup: StateFlow<Boolean> = _showStartup.asStateFlow()

    private val _destination = MutableStateFlow(JarvisDestination.CORE)
    val destination: StateFlow<JarvisDestination> = _destination.asStateFlow()

    private val _activeConversationId = MutableStateFlow<Long?>(null)
    val activeConversationId: StateFlow<Long?> = _activeConversationId.asStateFlow()

    private val _isProcessing = MutableStateFlow(false)
    val isProcessing: StateFlow<Boolean> = _isProcessing.asStateFlow()

    private val _streamingText = MutableStateFlow<String?>(null)
    val streamingText: StateFlow<String?> = _streamingText.asStateFlow()

    private val _aiError = MutableStateFlow<String?>(null)
    val aiError: StateFlow<String?> = _aiError.asStateFlow()

    private var lastFailedPrompt: String? = null
    private var lastFailedWasVoice: Boolean = false
    private var activeGenerationJob: Job? = null

    private val _toastEvents = MutableSharedFlow<String>(extraBufferCapacity = 4)
    val toastEvents: SharedFlow<String> = _toastEvents.asSharedFlow()

    val settings: StateFlow<JarvisSettings> = settingsRepository.settingsFlow
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = JarvisSettings()
        )

    val speechState: StateFlow<SpeechRecognitionState> = speechManager.state
    val ttsState: StateFlow<TtsState> = ttsManager.state

    val conversations: StateFlow<List<ConversationEntity>> = repository.observeConversations(ownerUid)
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = emptyList()
        )

    val pendingSyncCount: StateFlow<Int> = repository.observePendingSyncCount(ownerUid)
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = 0
        )

    val failedSyncCount: StateFlow<Int> = repository.observeFailedSyncCount(ownerUid)
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = 0
        )

    val legacyConversationCount: StateFlow<Int> = repository.observeLegacyConversationCount()
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = 0
        )

    private val _isSavingMemory = MutableStateFlow(false)
    val isSavingMemory: StateFlow<Boolean> = _isSavingMemory.asStateFlow()

    private val memoryRetryTrigger = MutableStateFlow(0)
    private val cloudRetryTrigger = MutableStateFlow(0)

    private val _cloudSyncStatus = MutableStateFlow<CloudSyncStatus>(CloudSyncStatus.Idle)
    val cloudSyncStatus: StateFlow<CloudSyncStatus> = _cloudSyncStatus.asStateFlow()

    private val _cloudConversationCount = MutableStateFlow(0)
    val cloudConversationCount: StateFlow<Int> = _cloudConversationCount.asStateFlow()

    val memoryState: StateFlow<MemoryUiState> = memoryRetryTrigger
        .flatMapLatest {
            if (Firebase.auth.currentUser?.uid.isNullOrBlank()) {
                flowOf<MemoryUiState>(
                    MemoryUiState.Error("Sign in with Google to access cloud memory.")
                )
            } else {
                cloudRepository.observeMemories()
                    .map<List<MemoryItem>, MemoryUiState> { MemoryUiState.Success(it) }
                    .catch { error ->
                        val firestoreError = generateSequence(error) { it.cause }
                            .filterIsInstance<FirebaseFirestoreException>()
                            .firstOrNull()
                        if (firestoreError == null && error is CancellationException) throw error
                        val isRu = settings.value.language == AppLanguage.RUSSIAN
                        emit(MemoryUiState.Error(formatFriendlyFirestoreError(error, isRu)))
                    }
            }
        }
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000L),
            initialValue = MemoryUiState.Loading
        )

    val activeMessages: StateFlow<List<MessageEntity>> = _activeConversationId
        .flatMapLatest { id ->
            if (id == null) flowOf(emptyList()) else repository.observeMessages(ownerUid, id)
        }
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5000),
            initialValue = emptyList()
        )

    init {
        registerNetworkCallbackIfPermitted()
        viewModelScope.launch {
            delay(250L)
            ttsManager.ensureInitialized()
            kotlinx.coroutines.withContext(kotlinx.coroutines.Dispatchers.IO) {
                speechManager.refreshAvailability()
            }
        }
        viewModelScope.launch {
            settings.collect { current ->
                val targetTtsLang = resolvePreferredTtsLanguage(current)
                ttsManager.applyVoiceConfig(
                    language = targetTtsLang,
                    rate = current.speechRate,
                    pitch = current.speechPitch
                )
                if (!current.cloudSyncEnabled) {
                    _cloudSyncStatus.value = CloudSyncStatus.Disabled
                    SyncWorkScheduler.cancelForOwner(getApplication(), ownerUid)
                } else if (_cloudSyncStatus.value is CloudSyncStatus.Disabled) {
                    _cloudSyncStatus.value = CloudSyncStatus.Idle
                    scheduleQueueProcessing()
                }
            }
        }
        viewModelScope.launch {
            cloudRetryTrigger
                .flatMapLatest {
                    if (Firebase.auth.currentUser?.uid != ownerUid) {
                        flowOf(emptyList<SyncedConversation>())
                    } else {
                        cloudRepository.observeCloudConversations()
                            .catch { error ->
                                val firestoreError = generateSequence(error) { it.cause }
                                    .filterIsInstance<FirebaseFirestoreException>()
                                    .firstOrNull()
                                if (firestoreError == null && error is CancellationException) throw error
                                if (isCloudSyncEnabledFresh()) {
                                    val isRu = readFreshSettings().language == AppLanguage.RUSSIAN
                                    _cloudSyncStatus.value = CloudSyncStatus.Error(
                                        formatFriendlyFirestoreError(error, isRu)
                                    )
                                }
                                emit(emptyList())
                            }
                    }
                }
                .collect { cloudList ->
                    _cloudConversationCount.value = cloudList.size
                    if (Firebase.auth.currentUser?.uid == ownerUid && isCloudSyncEnabledFresh()) {
                        // Restore/refresh cloud conversations preserving exact Firestore IDs (incl. "1", "2").
                        repository.upsertCloudConversationsSnapshot(ownerUid, cloudList)
                        runBestEffortRemoteDeletionCheck(cloudList)
                        scheduleQueueProcessing()
                        if (_cloudSyncStatus.value is CloudSyncStatus.Idle && cloudList.isNotEmpty()) {
                            _cloudSyncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                        }
                    }
                }
        }
    }

    private fun registerNetworkCallbackIfPermitted() {
        val app = getApplication<Application>()
        val hasPerm = ContextCompat.checkSelfPermission(
            app,
            Manifest.permission.ACCESS_NETWORK_STATE
        ) == PackageManager.PERMISSION_GRANTED
        if (!hasPerm) return
        try {
            val cm = app.getSystemService(ConnectivityManager::class.java) ?: return
            val callback = object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    if (Firebase.auth.currentUser?.uid == ownerUid) {
                        scheduleQueueProcessing()
                    }
                }
            }
            cm.registerDefaultNetworkCallback(callback)
            connectivityManager = cm
            networkCallback = callback
        } catch (e: Exception) {
            Log.w(TAG, "Unable to register NetworkCallback; foreground sync remains active.", e)
        }
    }

    fun onAppResumed() {
        if (Firebase.auth.currentUser?.uid == ownerUid) {
            scheduleQueueProcessing()
        }
    }

    private fun resolvePreferredTtsLanguage(current: JarvisSettings): ConversationLanguage {
        return when (current.voiceLanguage) {
            ConversationLanguage.AUTO -> if (current.language == AppLanguage.RUSSIAN) {
                ConversationLanguage.RUSSIAN
            } else {
                ConversationLanguage.ENGLISH_UK
            }
            else -> current.voiceLanguage
        }
    }

    fun dismissStartup() {
        _showStartup.value = false
    }

    fun replayStartup() {
        ttsManager.stop()
        speechManager.cancel()
        cancelGeneration()
        _showStartup.value = true
    }

    fun navigateTo(destination: JarvisDestination) {
        if (destination != JarvisDestination.CORE && speechState.value.isListening) {
            speechManager.cancel()
        }
        _destination.value = destination
    }

    fun startNewSession() {
        cancelGeneration()
        ttsManager.stop()
        speechManager.cancel()
        _aiError.value = null
        lastFailedPrompt = null
        _activeConversationId.value = null
        _destination.value = JarvisDestination.CORE
    }

    fun openConversation(conversationId: Long) {
        cancelGeneration()
        ttsManager.stop()
        speechManager.cancel()
        _aiError.value = null
        lastFailedPrompt = null
        _activeConversationId.value = conversationId
        _destination.value = JarvisDestination.CORE
        hydrateConversationMessagesIfNeeded(conversationId)
    }

    private fun hydrateConversationMessagesIfNeeded(conversationId: Long) {
        if (Firebase.auth.currentUser?.uid != ownerUid) return
        viewModelScope.launch {
            if (!isCloudSyncEnabledFresh() || Firebase.auth.currentUser?.uid != ownerUid) return@launch
            try {
                val conv = repository.getConversationById(ownerUid, conversationId) ?: return@launch
                if (conv.messagesHydrated || conv.remoteId.isNullOrBlank()) return@launch

                var cursor: DocumentSnapshot? = null
                var pageCount = 0
                while (pageCount < MAX_HYDRATION_PAGES) {
                    val pageResult = cloudRepository.getCloudConversationMessagesPage(
                        conversationId = conv.remoteId,
                        limit = CloudSyncConstraints.DEFAULT_MESSAGES_LIMIT,
                        startAfter = cursor
                    )
                    val page = pageResult.getOrElse { err ->
                        Log.w(TAG, "Failed to hydrate messages for ${conv.remoteId}", err)
                        break
                    }
                    pageCount += 1
                    val done = !page.hasMore || page.lastDocument == null
                    repository.mergeCloudMessages(
                        ownerUid = ownerUid,
                        conversationId = conversationId,
                        cloudMessages = page.messages,
                        markHydrated = done
                    )
                    if (done) break
                    cursor = page.lastDocument
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.w(TAG, "Message hydration interrupted", e)
            }
        }
    }

    fun deleteConversation(conversationId: Long) {
        viewModelScope.launch {
            val outcome = repository.deleteConversationSafely(ownerUid, conversationId)
            if (_activeConversationId.value == conversationId) {
                _activeConversationId.value = null
            }
            if (outcome == LocalDeleteOutcome.QUEUED_CLOUD_DELETE &&
                isCloudSyncEnabledFresh() &&
                Firebase.auth.currentUser?.uid == ownerUid
            ) {
                scheduleQueueProcessing()
            }
        }
    }

    fun clearAllHistory() {
        viewModelScope.launch {
            val queuedCloudDeletes = repository.clearAllForOwnerSafely(ownerUid)
            _activeConversationId.value = null
            if (queuedCloudDeletes > 0 &&
                isCloudSyncEnabledFresh() &&
                Firebase.auth.currentUser?.uid == ownerUid
            ) {
                scheduleQueueProcessing()
            }
        }
    }

    fun setLanguage(language: AppLanguage) {
        viewModelScope.launch {
            settingsRepository.setLanguage(language)
            val targetTts = if (settings.value.voiceLanguage == ConversationLanguage.AUTO) {
                if (language == AppLanguage.RUSSIAN) ConversationLanguage.RUSSIAN else ConversationLanguage.ENGLISH_UK
            } else {
                settings.value.voiceLanguage
            }
            ttsManager.applyVoiceConfig(targetTts, settings.value.speechRate, settings.value.speechPitch)
        }
    }

    fun setVoiceLanguage(language: ConversationLanguage) {
        viewModelScope.launch {
            settingsRepository.setVoiceLanguage(language)
            val target = if (language == ConversationLanguage.AUTO) {
                resolvePreferredTtsLanguage(settings.value)
            } else {
                language
            }
            ttsManager.applyVoiceConfig(target, settings.value.speechRate, settings.value.speechPitch)
        }
    }

    fun toggleLanguage() {
        val next = if (settings.value.language == AppLanguage.ENGLISH) {
            AppLanguage.RUSSIAN
        } else {
            AppLanguage.ENGLISH
        }
        setLanguage(next)
    }

    fun setAutoSpeak(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setAutoSpeak(enabled)
            if (!enabled) ttsManager.stop()
        }
    }

    fun setContinuousVoiceMode(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setContinuousVoiceMode(enabled)
        }
    }

    fun setSpeechRate(rate: Float) {
        viewModelScope.launch {
            settingsRepository.setSpeechRate(rate)
        }
    }

    fun setSpeechPitch(pitch: Float) {
        viewModelScope.launch {
            settingsRepository.setSpeechPitch(pitch)
        }
    }

    fun setHapticFeedback(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setHapticFeedback(enabled)
        }
    }

    fun setEnhancedCoreGlow(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setEnhancedCoreGlow(enabled)
        }
    }

    fun setBackendMode(mode: AiBackendMode) {
        viewModelScope.launch {
            settingsRepository.setBackendMode(mode)
            _aiError.value = null
        }
    }

    fun setCloudSyncEnabled(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setCloudSyncEnabled(enabled)
            _cloudSyncStatus.value = if (enabled) {
                cloudRetryTrigger.value += 1
                CloudSyncStatus.Idle
            } else {
                CloudSyncStatus.Disabled
            }
        }
    }

    fun setUseLongTermMemory(enabled: Boolean) {
        viewModelScope.launch {
            settingsRepository.setUseLongTermMemory(enabled)
        }
    }

    fun retryMemorySync() {
        memoryRetryTrigger.value += 1
    }

    fun retryCloudSync() {
        viewModelScope.launch {
            if (!isCloudSyncEnabledFresh()) {
                _cloudSyncStatus.value = CloudSyncStatus.Disabled
                return@launch
            }
            syncLocalConversationsNow()
        }
    }

    /**
     * Explicitly binds unowned legacy Room conversations (`ownerUid = ''`) to the
     * active Google account after user consent.
     *
     * Reuses Step 3's exact `CloudSyncIds` formula with any previously stored
     * `deviceScopeId` and verifies whether the cloud document already exists
     * before persisting `remoteId` (never inventing a new UUID for an existing doc).
     * Old numeric cloud documents are NEVER overwritten or auto-merged.
     */
    fun claimLegacyConversations() {
        val isRu = settings.value.language == AppLanguage.RUSSIAN
        if (Firebase.auth.currentUser?.uid != ownerUid) return
        viewModelScope.launch {
            try {
                val legacyConvs = repository.getLegacyConversations()
                if (legacyConvs.isEmpty()) return@launch

                val existingScopeId = cloudRepository.peekExistingDeviceScopeId()
                val scopeForCandidates = existingScopeId ?: cloudRepository.getOrCreateDeviceScopeId()
                var claimedCount = 0
                var skippedConflicts = 0

                for (conv in legacyConvs) {
                    val candidateConvId = CloudSyncIds.buildRemoteConversationId(
                        userUid = ownerUid,
                        deviceScopeId = scopeForCandidates,
                        localConversationId = conv.id
                    )
                    val convAlreadyExistsInCloud = if (existingScopeId != null) {
                        cloudRepository.conversationExists(candidateConvId).getOrDefault(false)
                    } else {
                        false
                    }
                    // Read-only diagnostic check for old numeric ID (never overwritten or merged blindly).
                    if (isCloudSyncEnabledFresh()) {
                        val legacyNumericExists = cloudRepository.conversationExists(conv.id.toString())
                            .getOrDefault(false)
                        if (legacyNumericExists) {
                            Log.i(
                                TAG,
                                "Legacy numeric cloud doc '${conv.id}' exists separately; preserving it untouched."
                            )
                        }
                    }

                    val legacyMessages = repository.getLegacyMessages(conv.id)
                    val msgRemoteIds = legacyMessages.associate { msg ->
                        msg.id to CloudSyncIds.buildRemoteMessageId(
                            userUid = ownerUid,
                            remoteConversationId = candidateConvId,
                            localMessageId = msg.id
                        )
                    }

                    val claimed = repository.applyLegacyClaimPlan(
                        ownerUid = ownerUid,
                        plan = LegacyClaimPlan(
                            conversationId = conv.id,
                            remoteConversationId = candidateConvId,
                            remoteConversationAlreadyExists = convAlreadyExistsInCloud,
                            messageRemoteIds = msgRemoteIds
                        )
                    )
                    if (claimed) claimedCount += 1 else skippedConflicts += 1
                }

                emitToast(
                    when {
                        claimedCount > 0 && isRu -> "Привязано локальных диалогов: $claimedCount."
                        claimedCount > 0 -> "Linked $claimedCount local sessions to your account."
                        skippedConflicts > 0 && isRu -> "Часть диалогов уже восстановлена из облака без дублей."
                        skippedConflicts > 0 -> "Some sessions were already restored from the cloud."
                        else -> if (isRu) "Нет локальных записей для привязки." else "No legacy sessions to link."
                    }
                )
                if (isCloudSyncEnabledFresh() && claimedCount > 0) {
                    scheduleQueueProcessing()
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e(TAG, "Failed to claim legacy conversations", e)
                emitToast(
                    if (isRu) "Не удалось привязать старые диалоги."
                    else "Could not link legacy local sessions."
                )
            }
        }
    }

    fun syncLocalConversationsNow() {
        viewModelScope.launch {
            val freshSettings = readFreshSettings()
            val isRu = freshSettings.language == AppLanguage.RUSSIAN
            if (!freshSettings.cloudSyncEnabled) {
                _cloudSyncStatus.value = CloudSyncStatus.Disabled
                emitToast(
                    if (isRu) "Сначала включите синхронизацию диалогов."
                    else "Enable cloud conversation sync first."
                )
                return@launch
            }
            if (Firebase.auth.currentUser?.uid != ownerUid) {
                _cloudSyncStatus.value = CloudSyncStatus.Error(
                    if (isRu) "Войдите через Google для синхронизации."
                    else "Sign in with Google to sync conversations."
                )
                return@launch
            }
            try {
                // Explicit user action: allow FAILED tasks to be retried again.
                val resetCount = repository.resetFailedTasksToPending(ownerUid)
                val enqueuedCount = repository.enqueueUnsyncedLocalConversations(ownerUid)
                val pendingCount = repository.countPendingSyncTasks(ownerUid)
                if (resetCount > 0 || enqueuedCount > 0 || pendingCount > 0) {
                    // Schedule WorkManager defensively BEFORE foreground processing so tasks
                    // survive cancellation/recreation of viewModelScope.
                    SyncWorkScheduler.enqueueImmediateSync(getApplication(), ownerUid)
                }
                cloudRetryTrigger.value += 1
                processSyncQueueInternal(showSummaryToast = true)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val friendly = formatFriendlyFirestoreError(e, isRu)
                _cloudSyncStatus.value = CloudSyncStatus.Error(friendly)
                emitToast(friendly)
            }
        }
    }

    private fun scheduleQueueProcessing() {
        if (Firebase.auth.currentUser?.uid != ownerUid) return
        viewModelScope.launch {
            if (!isCloudSyncEnabledFresh() || Firebase.auth.currentUser?.uid != ownerUid) return@launch
            val plan = computeQueueSchedulePlan(
                pendingCount = repository.countPendingSyncTasks(ownerUid),
                nextPendingRetryAt = repository.getNextPendingRetryAt(ownerUid),
                earliestInProgressUpdatedAt = repository.getEarliestInProgressUpdatedAt(ownerUid),
                nowMs = System.currentTimeMillis()
            )
            when (plan) {
                QueueSchedulePlan.NoWork -> return@launch
                is QueueSchedulePlan.ScheduleDelayed -> {
                    SyncWorkScheduler.enqueueFollowUpSync(
                        context = getApplication(),
                        ownerUid = ownerUid,
                        delayMillis = plan.delayMillis
                    )
                }
                QueueSchedulePlan.RunNow -> {
                    SyncWorkScheduler.enqueueImmediateSync(getApplication(), ownerUid)
                    processSyncQueueInternal(showSummaryToast = false)
                }
            }
        }
    }

    private suspend fun processSyncQueueInternal(showSummaryToast: Boolean) {
        val freshSettings = readFreshSettings()
        if (!freshSettings.cloudSyncEnabled || Firebase.auth.currentUser?.uid != ownerUid) return
        val isRu = freshSettings.language == AppLanguage.RUSSIAN
        try {
            if (showSummaryToast) {
                _cloudSyncStatus.value = CloudSyncStatus.Syncing
            }
            val result = syncQueueProcessor.processQueue(ownerUid)
            when (result.stoppedReason) {
                SyncStopReason.AUTH_MISMATCH,
                SyncStopReason.SYNC_DISABLED -> return

                SyncStopReason.DEFERRED_BUSY -> {
                    // Signal is already recorded in SyncQueueProcessor; ensure a bounded main
                    // WorkManager job exists without creating a chain.
                    SyncWorkScheduler.enqueueFollowUpSync(getApplication(), ownerUid)
                    return
                }

                SyncStopReason.NO_PENDING_TASKS -> {
                    if (showSummaryToast) {
                        if (result.hasPendingDueOrFuture) {
                            _cloudSyncStatus.value = CloudSyncStatus.Idle
                            emitToast(
                                if (isRu) "Есть отложенные задачи синхронизации — повтор запланирован."
                                else "Pending sync tasks are scheduled for retry."
                            )
                        } else {
                            _cloudSyncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                            emitToast(
                                if (isRu) "Очередь синхронизации пуста — все данные актуальны."
                                else "Sync queue is clear — everything is up to date."
                            )
                        }
                    }
                }

                SyncStopReason.COMPLETED -> {
                    if (result.firstError != null) {
                        val friendly = formatFriendlyFirestoreError(result.firstError, isRu)
                        _cloudSyncStatus.value = CloudSyncStatus.Error(friendly)
                        if (showSummaryToast) emitToast(friendly)
                    } else {
                        _cloudSyncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                        if (showSummaryToast) {
                            emitToast(
                                if (isRu) "Синхронизация завершена (${result.succeededCount})."
                                else "Cloud sync complete (${result.succeededCount} tasks)."
                            )
                        }
                    }
                }
            }

            val followUpDelay = followUpDelayIfNeeded(result)
            if (followUpDelay != null) {
                SyncWorkScheduler.enqueueFollowUpSync(
                    context = getApplication(),
                    ownerUid = ownerUid,
                    delayMillis = followUpDelay
                )
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            val friendly = formatFriendlyFirestoreError(e, isRu)
            _cloudSyncStatus.value = CloudSyncStatus.Error(friendly)
            if (showSummaryToast) emitToast(friendly)
        }
    }

    /**
     * Best-effort cross-device deletion check restricted strictly to locally `SYNCED`
     * conversations (with no pending queue tasks) inside the loaded Firestore window.
     *
     * Note: deletions outside `.limit(...)` require a tombstone collection + rules change.
     */
    private suspend fun runBestEffortRemoteDeletionCheck(cloudList: List<SyncedConversation>) {
        if (Firebase.auth.currentUser?.uid != ownerUid) return
        val remoteIdsInSnapshot = cloudList.map { it.id }.toSet()
        val oldestCloudUpdatedAt = cloudList
            .mapNotNull { it.updatedAt?.toDate()?.time }
            .minOrNull()

        val syncedLocals = repository.getSyncedConversations(ownerUid)
        for (conv in syncedLocals) {
            val remoteId = conv.remoteId ?: continue
            if (remoteId in remoteIdsInSnapshot) continue
            if (!shouldCheckRemoteDeletion(
                    localUpdatedAtMs = conv.updatedAt,
                    cloudConversationCount = cloudList.size,
                    queryLimit = CloudSyncConstraints.DEFAULT_CONVERSATIONS_LIMIT,
                    oldestCloudUpdatedAtMs = oldestCloudUpdatedAt
                )
            ) {
                continue
            }
            if (repository.hasPendingTasksForConversation(ownerUid, remoteId)) continue

            val existsResult = cloudRepository.conversationExists(remoteId)
            if (existsResult.getOrNull() == false) {
                repository.removeConfirmedDeletedRemoteConversation(ownerUid, conv.id, remoteId)
            }
        }
    }

    fun addMemory(content: String, category: MemoryCategory) {
        val clean = content.trim()
        val isRu = settings.value.language == AppLanguage.RUSSIAN
        if (clean.isEmpty()) {
            emitToast(if (isRu) "Введите текст памяти." else "Please enter a memory note.")
            return
        }
        if (clean.length > 500) {
            emitToast(if (isRu) "Максимум 500 символов." else "Memory must be 500 characters or fewer.")
            return
        }
        if (MemorySafetyGuard.looksSensitive(clean)) {
            emitToast(
                if (isRu) {
                    "Пароли, токены, API-ключи и номера карт нельзя сохранять в памяти."
                } else {
                    "Passwords, tokens, API keys, and card numbers cannot be stored in memory."
                }
            )
            return
        }
        if (_isSavingMemory.value) return
        viewModelScope.launch {
            _isSavingMemory.value = true
            try {
                val result = cloudRepository.addMemory(clean, category)
                result.onSuccess {
                    emitToast(if (isRu) "Сохранено в долгосрочной памяти." else "Saved to long-term memory.")
                }.onFailure { err ->
                    emitToast(formatFriendlyFirestoreError(err, isRu))
                }
            } finally {
                _isSavingMemory.value = false
            }
        }
    }

    fun updateMemory(memoryId: String, content: String, category: MemoryCategory) {
        val clean = content.trim()
        val isRu = settings.value.language == AppLanguage.RUSSIAN
        if (memoryId.isBlank()) return
        if (clean.isEmpty()) {
            emitToast(if (isRu) "Введите текст памяти." else "Please enter a memory note.")
            return
        }
        if (clean.length > 500) {
            emitToast(if (isRu) "Максимум 500 символов." else "Memory must be 500 characters or fewer.")
            return
        }
        if (MemorySafetyGuard.looksSensitive(clean)) {
            emitToast(
                if (isRu) {
                    "Пароли, токены, API-ключи и номера карт нельзя сохранять в памяти."
                } else {
                    "Passwords, tokens, API keys, and card numbers cannot be stored in memory."
                }
            )
            return
        }
        if (_isSavingMemory.value) return
        viewModelScope.launch {
            _isSavingMemory.value = true
            try {
                val result = cloudRepository.updateMemory(memoryId, clean, category)
                result.onSuccess {
                    emitToast(if (isRu) "Запись памяти обновлена." else "Memory entry updated.")
                }.onFailure { err ->
                    emitToast(formatFriendlyFirestoreError(err, isRu))
                }
            } finally {
                _isSavingMemory.value = false
            }
        }
    }

    fun deleteMemory(memoryId: String) {
        val isRu = settings.value.language == AppLanguage.RUSSIAN
        viewModelScope.launch {
            val result = cloudRepository.deleteMemory(memoryId)
            result.onSuccess {
                emitToast(if (isRu) "Запись удалена из памяти." else "Memory entry removed.")
            }.onFailure { err ->
                emitToast(formatFriendlyFirestoreError(err, isRu))
            }
        }
    }

    fun prepareForSignOut() {
        cancelGeneration()
        ttsManager.stop()
        speechManager.cancel()
        SyncWorkScheduler.cancelForOwner(getApplication(), ownerUid)
    }

    fun refreshTts() {
        val current = settings.value
        ttsManager.refresh(
            language = resolvePreferredTtsLanguage(current),
            rate = current.speechRate,
            pitch = current.speechPitch
        )
    }

    fun testVoiceOutput() {
        val current = settings.value
        val targetLang = resolvePreferredTtsLanguage(current)
        val phrase = when (targetLang) {
            ConversationLanguage.RUSSIAN -> stringsFor(AppLanguage.RUSSIAN).testVoicePhrase
            ConversationLanguage.TAJIK -> "Салом. Санҷиши овозии Ҷарвис бомуваффақият анҷом ёфт."
            ConversationLanguage.UZBEK -> "Salom. Jarvis ovoz sintezi muvaffaqiyatli sozlandi."
            ConversationLanguage.ARABIC -> "مرحباً. اكتملت معايرة نظام الصوت لجارفيس بنجاح."
            ConversationLanguage.SPANISH -> "Buenos días. La calibración de voz de Jarvis se ha completado."
            ConversationLanguage.FRENCH -> "Bonjour. Le calibrage vocal de Jarvis est terminé."
            ConversationLanguage.GERMAN -> "Guten Tag. Die Sprachkalibrierung von Jarvis ist abgeschlossen."
            ConversationLanguage.CHINESE -> "您好。贾维斯语音校准已完成，系统运行正常。"
            ConversationLanguage.HINDI -> "नमस्कार। जार्विस वॉयस कैलिब्रेशन पूरा हो गया है।"
            ConversationLanguage.JAPANESE -> "こんにちは。ジャービスの音声キャリブレーションが完了しました。"
            else -> "Good day. All vocal synthesis parameters are calibrated and ready at your service."
        }
        val result = ttsManager.speak(
            text = phrase,
            language = targetLang,
            rate = current.speechRate,
            pitch = current.speechPitch
        )
        handleSpeakFeedback(result, targetLang, current.language)
    }

    fun toggleSpeakMessage(message: MessageEntity) {
        val currentTts = ttsState.value
        val currentSettings = settings.value

        if (currentTts.isSpeaking && currentTts.speakingMessageId == message.id) {
            ttsManager.stop()
        } else {
            val resolvedLang = MultilingualManager.resolveTtsLanguage(
                text = message.content,
                messageLangCode = message.languageCode,
                voicePreference = currentSettings.voiceLanguage,
                uiLanguage = currentSettings.language
            )
            val result = ttsManager.speak(
                text = message.content,
                language = resolvedLang,
                rate = currentSettings.speechRate,
                pitch = currentSettings.speechPitch,
                messageId = message.id
            )
            handleSpeakFeedback(result, resolvedLang, currentSettings.language)
        }
    }

    private fun handleSpeakFeedback(
        result: TtsSpeakResult,
        targetLang: ConversationLanguage,
        uiLanguage: AppLanguage
    ) {
        val strings = stringsFor(uiLanguage)
        when (result) {
            TtsSpeakResult.STARTED -> {
                if (TtsSystemActions.isMediaVolumeMuted(getApplication())) {
                    emitToast(strings.ttsMutedMsg)
                }
            }
            TtsSpeakResult.NOT_READY -> emitToast(strings.ttsNotReadyMsg)
            TtsSpeakResult.UNAVAILABLE -> emitToast(strings.ttsUnavailableMsg)
            TtsSpeakResult.MISSING_LANGUAGE -> {
                val msg = if (uiLanguage == AppLanguage.RUSSIAN) {
                    "Голосовой пакет для ${targetLang.nativeName} не установлен на устройстве. Установите его в настройках TTS."
                } else {
                    "No device TTS voice pack installed for ${targetLang.displayName}. Install it in TTS settings."
                }
                emitToast(msg)
            }
            TtsSpeakResult.ERROR -> emitToast(strings.ttsErrorMsg)
        }
    }

    fun stopSpeaking() {
        ttsManager.stop()
    }

    fun startVoiceInput() {
        val currentSettings = settings.value
        val strings = stringsFor(currentSettings.language)

        if (!speechManager.isAvailable()) {
            emitToast(strings.micUnavailableMsg)
            return
        }

        // Interrupt TTS immediately so JARVIS never listens to itself
        ttsManager.stop()

        val recognitionBcp47 = MultilingualManager.resolveRecognitionBcp47(
            voicePreference = currentSettings.voiceLanguage,
            uiLanguage = currentSettings.language
        )

        speechManager.startListening(
            bcp47 = recognitionBcp47,
            onFinalResult = { spokenText ->
                sendPrompt(spokenText, isVoiceInput = true)
            },
            onNoMatch = {
                emitToast(strings.micNoMatchMsg)
            },
            onError = { errorCode ->
                val hint = mapSpeechError(errorCode, currentSettings.language)
                emitToast(hint)
            }
        )
    }

    fun stopVoiceInput() {
        speechManager.stopListening()
    }

    fun dismissError() {
        _aiError.value = null
    }

    fun cancelGeneration() {
        activeGenerationJob?.cancel()
        activeGenerationJob = null
        _streamingText.value = null
        _isProcessing.value = false
    }

    fun retryLastPrompt() {
        val prompt = lastFailedPrompt ?: return
        val wasVoice = lastFailedWasVoice
        _aiError.value = null
        sendPrompt(prompt, isVoiceInput = wasVoice, isRetry = true)
    }

    fun sendPrompt(text: String, isVoiceInput: Boolean = false, isRetry: Boolean = false) {
        val trimmed = text.trim()
        if (trimmed.isEmpty() || _isProcessing.value) return

        val currentSettings = settings.value
        val strings = stringsFor(currentSettings.language)
        ttsManager.stop()
        _aiError.value = null

        val userDetectedLang = MultilingualManager.detectLanguage(
            text = trimmed,
            fallback = resolvePreferredTtsLanguage(currentSettings)
        )

        activeGenerationJob?.cancel()
        activeGenerationJob = viewModelScope.launch {
            _isProcessing.value = true
            _streamingText.value = null
            try {
                val freshCloudSyncEnabled = isCloudSyncEnabledFresh()
                val convId = _activeConversationId.value ?: repository.createConversation(
                    ownerUid = ownerUid,
                    title = trimmed.take(42).ifBlank { strings.defaultConversationTitle },
                    language = currentSettings.language,
                    enqueueSync = freshCloudSyncEnabled
                ).also { _activeConversationId.value = it }

                val priorTurns = activeMessages.value
                    .let { list ->
                        // On retry, exclude the dangling user prompt we already saved right before failing
                        if (isRetry && list.lastOrNull()?.isUser == true && list.lastOrNull()?.content == trimmed) {
                            list.dropLast(1)
                        } else {
                            list
                        }
                    }
                    .takeLast(18)
                    .map { AiConversationTurn(isUser = it.isUser, content = it.content) }

                if (!isRetry) {
                    repository.addMessage(
                        ownerUid = ownerUid,
                        conversationId = convId,
                        isUser = true,
                        content = trimmed,
                        languageCode = userDetectedLang.code,
                        isVoiceInput = isVoiceInput,
                        engineId = currentSettings.backendMode.id,
                        enqueueSync = freshCloudSyncEnabled
                    )
                    if (freshCloudSyncEnabled && Firebase.auth.currentUser?.uid == ownerUid) {
                        scheduleQueueProcessing()
                    }
                }

                val longTermMemories = if (currentSettings.useLongTermMemory) {
                    val memState = memoryState.value
                    if (memState is MemoryUiState.Success) {
                        memState.items.take(MAX_LONG_TERM_MEMORIES).map { "[${it.category}] ${it.content}" }
                    } else {
                        emptyList()
                    }
                } else {
                    emptyList()
                }

                val engine = engineProvider.getEngine(currentSettings.backendMode)
                var completedResponseText: String? = null
                var completedEngineId = engine.engineId
                var completedLang = userDetectedLang

                engine.streamReply(
                    AiRequest(
                        prompt = trimmed,
                        language = currentSettings.language,
                        preferredConversationLanguage = currentSettings.voiceLanguage,
                        history = priorTurns,
                        isVoiceInput = isVoiceInput,
                        longTermMemories = longTermMemories
                    )
                ).collect { event ->
                    when (event) {
                        is AiStreamEvent.PartialText -> {
                            _streamingText.value = event.fullText
                        }
                        is AiStreamEvent.FallbackStarted -> {
                            val isRu = currentSettings.language == AppLanguage.RUSSIAN
                            _streamingText.value = if (event.resetPartialText) {
                                if (isRu) {
                                    "Основная модель прервалась — переключаюсь на резервную модель и формирую ответ заново..."
                                } else {
                                    "Primary model interrupted — switching to backup model and regenerating..."
                                }
                            } else {
                                if (isRu) {
                                    "Переключаюсь на резервную модель..."
                                } else {
                                    "Switching to backup model..."
                                }
                            }
                        }
                        is AiStreamEvent.Completed -> {
                            completedResponseText = event.response.text
                            completedEngineId = event.response.engineId
                            completedLang = event.response.detectedLanguage
                            _streamingText.value = null
                        }
                    }
                }

                val finalReply = completedResponseText?.trim().orEmpty()
                if (finalReply.isEmpty()) {
                    throw IllegalStateException("AI engine returned an empty response.")
                }

                lastFailedPrompt = null
                val freshSyncEnabledAfterAi = isCloudSyncEnabledFresh()
                val assistantMsgRecord = repository.addMessage(
                    ownerUid = ownerUid,
                    conversationId = convId,
                    isUser = false,
                    content = finalReply,
                    languageCode = completedLang.code,
                    isVoiceInput = false,
                    engineId = completedEngineId,
                    enqueueSync = freshSyncEnabledAfterAi
                )
                val assistantMsgId = assistantMsgRecord.localMessageId

                if (freshSyncEnabledAfterAi && Firebase.auth.currentUser?.uid == ownerUid) {
                    scheduleQueueProcessing()
                }

                val shouldSpeak = currentSettings.autoSpeakResponses && _destination.value == JarvisDestination.CORE
                if (shouldSpeak) {
                    val ttsLang = MultilingualManager.resolveTtsLanguage(
                        text = finalReply,
                        messageLangCode = completedLang.code,
                        voicePreference = currentSettings.voiceLanguage,
                        uiLanguage = currentSettings.language
                    )
                    val autoListenAfter = currentSettings.continuousVoiceMode && isVoiceInput
                    val result = ttsManager.speak(
                        text = finalReply,
                        language = ttsLang,
                        rate = currentSettings.speechRate,
                        pitch = currentSettings.speechPitch,
                        messageId = assistantMsgId,
                        onDone = if (autoListenAfter) {
                            {
                                viewModelScope.launch {
                                    delay(320L)
                                    if (settings.value.continuousVoiceMode &&
                                        _destination.value == JarvisDestination.CORE &&
                                        !_isProcessing.value &&
                                        !speechState.value.isListening
                                    ) {
                                        startVoiceInput()
                                    }
                                }
                            }
                        } else null
                    )
                    handleSpeakFeedback(result, ttsLang, currentSettings.language)
                }
            } catch (e: TimeoutCancellationException) {
                Log.e(TAG, "AI generation timed out", e)
                lastFailedPrompt = trimmed
                lastFailedWasVoice = isVoiceInput
                _aiError.value = if (currentSettings.language == AppLanguage.RUSSIAN) {
                    "Превышено время ожидания ответа Gemini. Проверьте сеть и попробуйте снова."
                } else {
                    "Gemini request timed out. Please check your connection and try again."
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val appCheckState = StandaloneAppCheckBootstrap.diagnosticState.value
                val classified = GeminiErrorClassifier.classify(
                    error = e,
                    appCheckState = appCheckState,
                    isRu = currentSettings.language == AppLanguage.RUSSIAN
                )
                Log.e(
                    TAG,
                    "AI generation failed [category=${classified.category}, " +
                        "rootCause=${classified.rootCauseType}, " +
                        "appCheckState=${summarizeAppCheckState(appCheckState)}]: " +
                        classified.sanitizedCause
                )
                lastFailedPrompt = trimmed
                lastFailedWasVoice = isVoiceInput
                _aiError.value = classified.userMessage
            } finally {
                _streamingText.value = null
                _isProcessing.value = false
                activeGenerationJob = null
            }
        }
    }

    private fun summarizeAppCheckState(
        state: com.example.core.ai.AppCheckDiagnosticState
    ): String = when (state) {
        com.example.core.ai.AppCheckDiagnosticState.NotInitialized -> "NOT_INITIALIZED"
        is com.example.core.ai.AppCheckDiagnosticState.MissingConfiguration -> "MISSING_CONFIG"
        is com.example.core.ai.AppCheckDiagnosticState.InitializationFailed ->
            "INIT_FAILED(${state.errorType})"
        is com.example.core.ai.AppCheckDiagnosticState.ProviderInstalled -> {
            val tokenSummary = when (val ts = state.tokenStatus) {
                com.example.core.ai.AppCheckTokenStatus.NotChecked -> "NOT_CHECKED"
                com.example.core.ai.AppCheckTokenStatus.Pending -> "PENDING"
                is com.example.core.ai.AppCheckTokenStatus.Valid -> "VALID"
                is com.example.core.ai.AppCheckTokenStatus.Failed -> "FAILED(${ts.errorType})"
            }
            "${state.provider.name}/$tokenSummary"
        }
    }

    private fun formatFriendlyAiError(e: Exception, uiLanguage: AppLanguage): String {
        return GeminiErrorClassifier.classify(
            error = e,
            appCheckState = StandaloneAppCheckBootstrap.diagnosticState.value,
            isRu = uiLanguage == AppLanguage.RUSSIAN
        ).userMessage
    }

    fun emitToast(message: String) {
        _toastEvents.tryEmit(message)
    }

    private fun mapSpeechError(errorCode: Int, language: AppLanguage): String {
        val isRu = language == AppLanguage.RUSSIAN
        return when (errorCode) {
            SpeechRecognizer.ERROR_INSUFFICIENT_PERMISSIONS ->
                if (isRu) "Нет разрешения на использование микрофона."
                else "Microphone permission is required for voice input."

            SpeechRecognizer.ERROR_AUDIO ->
                if (isRu) "Ошибка аудиопотока. Проверьте микрофон."
                else "Audio recording issue. Please check your microphone."

            SpeechRecognizer.ERROR_NETWORK, SpeechRecognizer.ERROR_NETWORK_TIMEOUT ->
                if (isRu) "Распознавание речи требует сети или офлайн-пакета языка."
                else "Speech recognition needs network access or an offline language pack."

            SpeechRecognizer.ERROR_RECOGNIZER_BUSY ->
                if (isRu) "Распознаватель занят. Попробуйте через секунду."
                else "Speech service is busy. Please try again in a moment."

            SpeechRecognizer.ERROR_SERVER ->
                if (isRu) "Сервис распознавания речи временно недоступен."
                else "Speech recognition server is temporarily unavailable."

            else ->
                if (isRu) "Служба распознавания речи недоступна. Используйте ввод текста."
                else "Speech recognition is unavailable here. You can type commands below."
        }
    }

    override fun onCleared() {
        val cm = connectivityManager
        val cb = networkCallback
        if (cm != null && cb != null) {
            try {
                cm.unregisterNetworkCallback(cb)
            } catch (_: Exception) {
            }
        }
        activeGenerationJob?.cancel()
        speechManager.destroy()
        ttsManager.shutdown()
        super.onCleared()
    }
}
