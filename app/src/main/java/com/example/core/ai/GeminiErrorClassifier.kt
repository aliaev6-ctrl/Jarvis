package com.example.core.ai

import com.google.firebase.ai.type.QuotaExceededException
import com.google.firebase.ai.type.RequestTimeoutException
import kotlinx.coroutines.TimeoutCancellationException

enum class GeminiErrorCategory {
    APP_CHECK_INVALID_TOKEN,
    RECAPTCHA_CONFIG,
    FIREBASE_AI_PERMISSION,
    API_KEY_OR_ACCESS,
    NETWORK_OR_TIMEOUT,
    RATE_LIMIT,
    UNKNOWN
}

data class ClassifiedGeminiError(
    val category: GeminiErrorCategory,
    val userMessage: String,
    val rootCauseType: String,
    val sanitizedCause: String
)

/**
 * Classifies Gemini / Firebase AI Logic failures without masking non-App-Check HTTP 403 errors
 * and without exposing API keys, debug tokens, App Check tokens, or raw credentials.
 */
object GeminiErrorClassifier {

    private val apiKeySignals = listOf(
        "api_key_invalid",
        "api key not valid",
        "invalid api key",
        "api_key_service_blocked",
        "api_key_android_app_blocked",
        "api_key_http_referrer_blocked",
        "api_key_ip_address_blocked",
        "unregistered callers",
        "requests to this api",
        "blocked"
    )

    private val recaptchaSignals = listOf(
        "recaptcha",
        "site key",
        "sitekey",
        "invalid_site_key",
        "package name mismatch"
    )

    private val appCheckTokenSignals = listOf(
        "app check",
        "appcheck",
        "firebaseappcheck",
        "attestation",
        "invalid app check token",
        "missing app check token",
        "x-firebase-appcheck"
    )

    private val networkSignals = listOf(
        "unable to resolve host",
        "failed to connect",
        "network is unreachable",
        "no address associated with hostname",
        "connection reset",
        "connection aborted",
        "sockettimeoutexception",
        "unknownhostexception",
        "timeout",
        "timed out",
        "network error",
        "offline"
    )

    private val rateLimitSignals = listOf(
        "429",
        "quota",
        "resource_exhausted",
        "rate limit",
        "too many requests"
    )

    private val permissionSignals = listOf(
        "permission_denied",
        "permission denied",
        "firebasevertexai",
        "firebase ai logic",
        "caller does not have permission",
        "forbidden",
        "403"
    )

    fun classify(
        error: Throwable,
        appCheckState: AppCheckDiagnosticState,
        isRu: Boolean
    ): ClassifiedGeminiError {
        val chain = generateSequence(error) { it.cause }.toList()
        val combinedRaw = chain.mapNotNull { t ->
            t.localizedMessage?.takeIf { it.isNotBlank() } ?: t.message?.takeIf { it.isNotBlank() }
        }.joinToString(" | ")
        val lower = combinedRaw.lowercase()
        val rootCause = chain.lastOrNull() ?: error
        val rootCauseType = rootCause.javaClass.simpleName
        val sanitizedCause = StandaloneAppCheckBootstrap.sanitizeDiagnosticMessage(
            chain.firstNotNullOfOrNull { it.message?.takeIf { m -> m.isNotBlank() } }
                ?: error.localizedMessage
        )

        val tokenFailure = (appCheckState as? AppCheckDiagnosticState.ProviderInstalled)
            ?.tokenStatus as? AppCheckTokenStatus.Failed
        val tokenFailureLower = tokenFailure?.sanitizedMessage.orEmpty().lowercase()

        val category = when {
            error is TimeoutCancellationException ||
                error is RequestTimeoutException ||
                chain.any { it is TimeoutCancellationException || it is RequestTimeoutException } ->
                GeminiErrorCategory.NETWORK_OR_TIMEOUT

            error is QuotaExceededException ||
                chain.any { it is QuotaExceededException } ||
                rateLimitSignals.any { it in lower } ->
                GeminiErrorCategory.RATE_LIMIT

            recaptchaSignals.any { it in lower } ||
                (appCheckState is AppCheckDiagnosticState.MissingConfiguration &&
                    permissionSignals.any { it in lower }) ||
                (recaptchaSignals.any { it in tokenFailureLower } &&
                    permissionSignals.any { it in lower }) ->
                GeminiErrorCategory.RECAPTCHA_CONFIG

            apiKeySignals.any { it in lower } ||
                Regex("\\b401\\b").containsMatchIn(lower) ->
                GeminiErrorCategory.API_KEY_OR_ACCESS

            appCheckTokenSignals.any { it in lower } ||
                (tokenFailure != null && permissionSignals.any { it in lower }) ->
                GeminiErrorCategory.APP_CHECK_INVALID_TOKEN

            permissionSignals.any { it in lower } ->
                GeminiErrorCategory.FIREBASE_AI_PERMISSION

            networkSignals.any { it in lower } ->
                GeminiErrorCategory.NETWORK_OR_TIMEOUT

            else ->
                GeminiErrorCategory.UNKNOWN
        }

        val userMessage = buildUserMessage(
            category = category,
            appCheckState = appCheckState,
            sanitizedCause = sanitizedCause,
            isRu = isRu
        )

        return ClassifiedGeminiError(
            category = category,
            userMessage = userMessage,
            rootCauseType = rootCauseType,
            sanitizedCause = sanitizedCause
        )
    }

    private fun buildUserMessage(
        category: GeminiErrorCategory,
        appCheckState: AppCheckDiagnosticState,
        sanitizedCause: String,
        isRu: Boolean
    ): String = when (category) {
        GeminiErrorCategory.APP_CHECK_INVALID_TOKEN -> {
            val providerHint = when (appCheckState) {
                is AppCheckDiagnosticState.ProviderInstalled -> appCheckState.provider.name
                is AppCheckDiagnosticState.MissingConfiguration -> "MISSING_CONFIG"
                is AppCheckDiagnosticState.InitializationFailed -> "INIT_FAILED"
                AppCheckDiagnosticState.NotInitialized -> "NOT_INITIALIZED"
            }
            if (isRu) {
                "Токен безопасности App Check отклонён (провайдер: $providerHint). Проверьте регистрацию приложения или debug token в Firebase Console → App Check."
            } else {
                "App Check token was rejected (provider: $providerHint). Verify app registration or debug token in Firebase Console → App Check."
            }
        }

        GeminiErrorCategory.RECAPTCHA_CONFIG -> if (isRu) {
            "Ошибка конфигурации reCAPTCHA Enterprise для App Check. Проверьте, что Android score-based ключ задан и зарегистрирован для этого пакета в Firebase Console."
        } else {
            "reCAPTCHA Enterprise configuration error for App Check. Verify the Android score-based site key is set and registered for this package in Firebase Console."
        }

        GeminiErrorCategory.FIREBASE_AI_PERMISSION -> if (isRu) {
            "Отказано в доступе Firebase AI Logic (HTTP 403 / PERMISSION_DENIED). Проверьте включение Firebase AI Logic API, права проекта и статус App Check Enforcement. Детали: $sanitizedCause"
        } else {
            "Firebase AI Logic permission denied (HTTP 403 / PERMISSION_DENIED). Check Firebase AI Logic API enablement, project permissions, and App Check enforcement. Details: $sanitizedCause"
        }

        GeminiErrorCategory.API_KEY_OR_ACCESS -> if (isRu) {
            "Доступ отклонён проверкой API-ключа или ограничений API. Проверьте разрешения для firebasevertexai.googleapis.com и отпечаток подписи в Google Cloud Console."
        } else {
            "Request rejected by API key or API access restrictions. Check firebasevertexai.googleapis.com allowlist and signing fingerprint in Google Cloud Console."
        }

        GeminiErrorCategory.NETWORK_OR_TIMEOUT -> if (isRu) {
            "Нет подключения к сети или превышено время ожидания ответа Gemini. Проверьте интернет или переключитесь на локальный режим в настройках."
        } else {
            "Network unavailable or Gemini request timed out. Check your connection or switch to Local Offline Engine in Settings."
        }

        GeminiErrorCategory.RATE_LIMIT -> if (isRu) {
            "Превышен лимит запросов к Gemini (HTTP 429). Повторите попытку через несколько секунд."
        } else {
            "Gemini rate limit reached (HTTP 429). Please retry in a few seconds."
        }

        GeminiErrorCategory.UNKNOWN -> if (isRu) {
            if (sanitizedCause.isNotBlank() && sanitizedCause != "No details provided.") {
                "Ошибка Gemini: $sanitizedCause"
            } else {
                "Не удалось получить ответ от Gemini."
            }
        } else {
            if (sanitizedCause.isNotBlank() && sanitizedCause != "No details provided.") {
                "Gemini error: $sanitizedCause"
            } else {
                "Failed to receive a response from Gemini."
            }
        }
    }
}
