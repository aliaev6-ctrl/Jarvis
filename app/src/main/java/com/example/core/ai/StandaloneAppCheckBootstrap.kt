package com.example.core.ai

import android.content.Context
import android.content.Intent
import android.util.Log
import com.example.BuildConfig
import com.google.firebase.FirebaseApp
import com.google.firebase.appcheck.FirebaseAppCheck
import com.google.firebase.appcheck.debug.DebugAppCheckProviderFactory
import com.google.firebase.appcheck.recaptcha.RecaptchaAppCheckProviderFactory
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

private const val TAG = "AppCheckBootstrap"

private const val DEBUG_TOKEN_EXTRA = "FIREBASE_APPCHECK_DEBUG_TOKEN"
private const val DEBUG_STORE_PREFIX = "com.google.firebase.appcheck.debug.store."
private const val DEBUG_SECRET_KEY = "com.google.firebase.appcheck.debug.DEBUG_SECRET"
private const val APP_CHECK_META_PREFS = "jarvis_app_check_prefs"
private const val KEY_HAS_EXPLICIT_DEBUG_TOKEN = "has_explicit_debug_token"
private const val RECAPTCHA_SITE_KEY_RES = "recaptcha_site_key"

enum class AppCheckProviderKind {
    NONE,
    DEBUG_EXPLICIT_TOKEN,
    RECAPTCHA_ENTERPRISE
}

sealed interface AppCheckTokenStatus {
    data object NotChecked : AppCheckTokenStatus
    data object Pending : AppCheckTokenStatus
    data class Valid(val expiresAtMs: Long) : AppCheckTokenStatus
    data class Failed(val errorType: String, val sanitizedMessage: String) : AppCheckTokenStatus
}

sealed interface AppCheckDiagnosticState {
    data object NotInitialized : AppCheckDiagnosticState
    data class ProviderInstalled(
        val provider: AppCheckProviderKind,
        val tokenStatus: AppCheckTokenStatus
    ) : AppCheckDiagnosticState
    data class MissingConfiguration(val reason: String) : AppCheckDiagnosticState
    data class InitializationFailed(
        val errorType: String,
        val sanitizedMessage: String
    ) : AppCheckDiagnosticState
}

internal sealed interface ProviderDecision {
    data class UseDebugExplicitToken(
        val tokenToPersist: String?
    ) : ProviderDecision

    data class UseRecaptcha(
        val siteKey: String
    ) : ProviderDecision

    data class MissingConfiguration(
        val reason: String
    ) : ProviderDecision
}

/**
 * Single-initialization Firebase App Check bootstrapper for Application and Activity entry points.
 *
 * Guarantees:
 * - Installs an App Check provider once at Application startup (covering WorkManager cold starts).
 * - Never re-installs the provider on MainActivity recreation or configuration changes.
 * - Uses RecaptchaAppCheckProviderFactory for standalone/release APKs.
 * - Permits DebugAppCheckProviderFactory exclusively when an explicit debug token is provided
 *   (or previously persisted from an explicit Intent extra alongside a non-blank stored secret).
 * - Never silently falls back to an unregistered DebugAppCheckProviderFactory.
 * - Never logs debug tokens, App Check tokens, or API keys.
 */
object StandaloneAppCheckBootstrap {

    private val initLock = Any()
    private val apiKeyRegex = Regex("AIza[0-9A-Za-z_\\-]{20,}")
    private val jwtRegex = Regex("eyJ[0-9A-Za-z_\\-]+\\.[0-9A-Za-z_\\-]+\\.[0-9A-Za-z_\\-]+")
    private val uuidRegex = Regex(
        "\\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\b"
    )
    private val sensitiveParamRegex = Regex(
        "(?i)(token|key|secret|password)\\s*[:=]\\s*[^\\s,;\"'}]+"
    )

    @Volatile
    private var installedProvider: AppCheckProviderKind = AppCheckProviderKind.NONE

    @Volatile
    private var missingConfigRecorded: Boolean = false

    @Volatile
    private var tokenCheckDispatchedFor: AppCheckProviderKind = AppCheckProviderKind.NONE

    private val _diagnosticState =
        MutableStateFlow<AppCheckDiagnosticState>(AppCheckDiagnosticState.NotInitialized)
    val diagnosticState: StateFlow<AppCheckDiagnosticState> = _diagnosticState.asStateFlow()

    /**
     * Called once from JarvisApplication.onCreate() before Auth, Firestore, AI Logic, or WorkManager.
     */
    fun initializeForApplication(context: Context) {
        val appContext = context.applicationContext
        synchronized(initLock) {
            if (installedProvider != AppCheckProviderKind.NONE || missingConfigRecorded) {
                return
            }
            try {
                val app = ensureFirebaseApp(appContext)
                val siteKey = readRecaptchaSiteKey(appContext)
                val metaPrefs = appContext.getSharedPreferences(APP_CHECK_META_PREFS, Context.MODE_PRIVATE)
                val hasPersistedFlag = metaPrefs.getBoolean(KEY_HAS_EXPLICIT_DEBUG_TOKEN, false)
                val persistedSecret = if (BuildConfig.DEBUG && hasPersistedFlag) {
                    val debugPrefs = appContext.getSharedPreferences(
                        "$DEBUG_STORE_PREFIX${app.persistenceKey}",
                        Context.MODE_PRIVATE
                    )
                    debugPrefs.getString(DEBUG_SECRET_KEY, null)
                } else {
                    null
                }

                when (
                    val decision = resolveProviderDecision(
                        isDebug = BuildConfig.DEBUG,
                        explicitIntentToken = null,
                        hasPersistedExplicitFlag = hasPersistedFlag,
                        persistedDebugSecret = persistedSecret,
                        recaptchaSiteKey = siteKey
                    )
                ) {
                    is ProviderDecision.UseDebugExplicitToken -> {
                        installProviderLocked(AppCheckProviderKind.DEBUG_EXPLICIT_TOKEN) {
                            DebugAppCheckProviderFactory.getInstance()
                        }
                        Log.i(
                            TAG,
                            "App Check initialized with DebugAppCheckProviderFactory from persisted explicit token."
                        )
                        dispatchTokenVerificationOnceLocked(AppCheckProviderKind.DEBUG_EXPLICIT_TOKEN)
                    }

                    is ProviderDecision.UseRecaptcha -> {
                        installProviderLocked(AppCheckProviderKind.RECAPTCHA_ENTERPRISE) {
                            RecaptchaAppCheckProviderFactory.getInstance(decision.siteKey)
                        }
                        Log.i(
                            TAG,
                            "App Check initialized with RecaptchaAppCheckProviderFactory for ${appContext.packageName}."
                        )
                        dispatchTokenVerificationOnceLocked(AppCheckProviderKind.RECAPTCHA_ENTERPRISE)
                    }

                    is ProviderDecision.MissingConfiguration -> {
                        missingConfigRecorded = true
                        _diagnosticState.value =
                            AppCheckDiagnosticState.MissingConfiguration(decision.reason)
                        Log.e(
                            TAG,
                            "App Check configuration error for ${appContext.packageName}: ${decision.reason}"
                        )
                    }
                }
            } catch (e: Exception) {
                val safeMsg = sanitizeDiagnosticMessage(e.message)
                _diagnosticState.value = AppCheckDiagnosticState.InitializationFailed(
                    errorType = e.javaClass.simpleName,
                    sanitizedMessage = safeMsg
                )
                Log.e(
                    TAG,
                    "Failed to initialize Firebase App Check (${e.javaClass.simpleName}): $safeMsg"
                )
            }
        }
    }

    /**
     * Called from MainActivity.onCreate().
     *
     * On standalone launches and Activity recreations (no explicit debug token extra),
     * this ensures Application initialization happened and never re-installs the provider.
     * In DEBUG builds, if AI Studio launches cold with FIREBASE_APPCHECK_DEBUG_TOKEN,
     * persists it and switches to DebugAppCheckProviderFactory once.
     */
    fun handleActivityIntent(context: Context, intent: Intent?) {
        val explicitToken = if (BuildConfig.DEBUG) {
            intent?.getStringExtra(DEBUG_TOKEN_EXTRA)?.trim()?.takeIf { it.isNotEmpty() }
        } else {
            null
        }

        if (explicitToken == null) {
            initializeForApplication(context)
            return
        }

        val appContext = context.applicationContext
        synchronized(initLock) {
            try {
                val app = ensureFirebaseApp(appContext)
                val debugPrefs = appContext.getSharedPreferences(
                    "$DEBUG_STORE_PREFIX${app.persistenceKey}",
                    Context.MODE_PRIVATE
                )
                val metaPrefs = appContext.getSharedPreferences(APP_CHECK_META_PREFS, Context.MODE_PRIVATE)
                // Synchronous commit() avoids a race before DebugAppCheckProviderFactory reads the secret.
                debugPrefs.edit()
                    .putString(DEBUG_SECRET_KEY, explicitToken)
                    .commit()
                metaPrefs.edit()
                    .putBoolean(KEY_HAS_EXPLICIT_DEBUG_TOKEN, true)
                    .commit()

                if (installedProvider == AppCheckProviderKind.DEBUG_EXPLICIT_TOKEN) {
                    Log.d(TAG, "Explicit debug token already active; skipping provider reinstall.")
                    return
                }

                missingConfigRecorded = false
                installProviderLocked(AppCheckProviderKind.DEBUG_EXPLICIT_TOKEN) {
                    DebugAppCheckProviderFactory.getInstance()
                }
                Log.i(
                    TAG,
                    "Explicit debug token supplied via launch Intent; DebugAppCheckProviderFactory installed."
                )
                dispatchTokenVerificationOnceLocked(AppCheckProviderKind.DEBUG_EXPLICIT_TOKEN)
            } catch (e: Exception) {
                val safeMsg = sanitizeDiagnosticMessage(e.message)
                _diagnosticState.value = AppCheckDiagnosticState.InitializationFailed(
                    errorType = e.javaClass.simpleName,
                    sanitizedMessage = safeMsg
                )
                Log.e(
                    TAG,
                    "Failed to apply explicit App Check debug token (${e.javaClass.simpleName}): $safeMsg"
                )
            }
        }
    }

    private fun installProviderLocked(
        kind: AppCheckProviderKind,
        factoryProvider: () -> com.google.firebase.appcheck.AppCheckProviderFactory
    ) {
        FirebaseAppCheck.getInstance().installAppCheckProviderFactory(factoryProvider())
        installedProvider = kind
        _diagnosticState.value = AppCheckDiagnosticState.ProviderInstalled(
            provider = kind,
            tokenStatus = AppCheckTokenStatus.NotChecked
        )
    }

    private fun dispatchTokenVerificationOnceLocked(provider: AppCheckProviderKind) {
        if (tokenCheckDispatchedFor == provider) {
            return
        }
        tokenCheckDispatchedFor = provider
        _diagnosticState.value = AppCheckDiagnosticState.ProviderInstalled(
            provider = provider,
            tokenStatus = AppCheckTokenStatus.Pending
        )

        try {
            FirebaseAppCheck.getInstance()
                .getAppCheckToken(false)
                .addOnSuccessListener { result ->
                    // Never log result.token.
                    if (installedProvider == provider) {
                        _diagnosticState.value = AppCheckDiagnosticState.ProviderInstalled(
                            provider = provider,
                            tokenStatus = AppCheckTokenStatus.Valid(result.expireTimeMillis)
                        )
                    }
                    Log.i(
                        TAG,
                        "App Check token verified (provider=$provider, expiresAtMs=${result.expireTimeMillis})."
                    )
                }
                .addOnFailureListener { e ->
                    val safeMsg = sanitizeDiagnosticMessage(e.message)
                    if (installedProvider == provider) {
                        _diagnosticState.value = AppCheckDiagnosticState.ProviderInstalled(
                            provider = provider,
                            tokenStatus = AppCheckTokenStatus.Failed(
                                errorType = e.javaClass.simpleName,
                                sanitizedMessage = safeMsg
                            )
                        )
                    }
                    Log.e(
                        TAG,
                        "App Check token acquisition failed (provider=$provider, error=${e.javaClass.simpleName}): $safeMsg"
                    )
                }
        } catch (e: Exception) {
            val safeMsg = sanitizeDiagnosticMessage(e.message)
            _diagnosticState.value = AppCheckDiagnosticState.ProviderInstalled(
                provider = provider,
                tokenStatus = AppCheckTokenStatus.Failed(
                    errorType = e.javaClass.simpleName,
                    sanitizedMessage = safeMsg
                )
            )
            Log.e(
                TAG,
                "App Check token check threw synchronously (provider=$provider, error=${e.javaClass.simpleName}): $safeMsg"
            )
        }
    }

    private fun ensureFirebaseApp(context: Context): FirebaseApp {
        if (FirebaseApp.getApps(context).isEmpty()) {
            FirebaseApp.initializeApp(context)
        }
        return FirebaseApp.getInstance()
    }

    private fun readRecaptchaSiteKey(context: Context): String? {
        val resId = context.resources.getIdentifier(
            RECAPTCHA_SITE_KEY_RES,
            "string",
            context.packageName
        )
        if (resId == 0) {
            return null
        }
        return context.getString(resId).trim().takeIf { it.isNotEmpty() }
    }

    internal fun resolveProviderDecision(
        isDebug: Boolean,
        explicitIntentToken: String?,
        hasPersistedExplicitFlag: Boolean,
        persistedDebugSecret: String?,
        recaptchaSiteKey: String?
    ): ProviderDecision {
        if (isDebug) {
            val cleanIntentToken = explicitIntentToken?.trim()?.takeIf { it.isNotEmpty() }
            if (cleanIntentToken != null) {
                return ProviderDecision.UseDebugExplicitToken(tokenToPersist = cleanIntentToken)
            }
            if (hasPersistedExplicitFlag && !persistedDebugSecret.isNullOrBlank()) {
                return ProviderDecision.UseDebugExplicitToken(tokenToPersist = null)
            }
        }

        val cleanSiteKey = recaptchaSiteKey?.trim()?.takeIf { it.isNotEmpty() }
        if (cleanSiteKey != null) {
            return ProviderDecision.UseRecaptcha(siteKey = cleanSiteKey)
        }

        val reason = if (isDebug) {
            "Missing valid recaptcha_site_key and no explicit FIREBASE_APPCHECK_DEBUG_TOKEN was provided. Automatic Debug provider fallback is disabled."
        } else {
            "Missing or blank recaptcha_site_key resource in release build."
        }
        return ProviderDecision.MissingConfiguration(reason = reason)
    }

    fun sanitizeDiagnosticMessage(raw: String?): String {
        val text = raw?.trim().orEmpty()
        if (text.isEmpty()) return "No details provided."
        return text
            .replace(apiKeyRegex, "[REDACTED_API_KEY]")
            .replace(jwtRegex, "[REDACTED_TOKEN]")
            .replace(uuidRegex, "[REDACTED_ID]")
            .replace(sensitiveParamRegex) { match -> "${match.groupValues[1]}=[REDACTED]" }
            .replace(Regex("\\s+"), " ")
            .take(280)
    }

    internal fun currentProviderForTesting(): AppCheckProviderKind = installedProvider

    internal fun resetForTesting() {
        synchronized(initLock) {
            installedProvider = AppCheckProviderKind.NONE
            missingConfigRecorded = false
            tokenCheckDispatchedFor = AppCheckProviderKind.NONE
            _diagnosticState.value = AppCheckDiagnosticState.NotInitialized
        }
    }
}
