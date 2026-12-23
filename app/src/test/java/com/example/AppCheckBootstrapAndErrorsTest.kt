package com.example

import com.example.core.ai.AppCheckDiagnosticState
import com.example.core.ai.AppCheckProviderKind
import com.example.core.ai.AppCheckTokenStatus
import com.example.core.ai.GeminiErrorCategory
import com.example.core.ai.GeminiErrorClassifier
import com.example.core.ai.ProviderDecision
import com.example.core.ai.StandaloneAppCheckBootstrap
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.UnknownHostException

class AppCheckBootstrapAndErrorsTest {

    @Test
    fun releaseBuild_usesRecaptchaWhenSiteKeyPresent_evenIfDebugTokenProvided() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = false,
            explicitIntentToken = "11111111-2222-3333-4444-555555555555",
            hasPersistedExplicitFlag = true,
            persistedDebugSecret = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            recaptchaSiteKey = "test-site-key"
        )
        assertEquals(ProviderDecision.UseRecaptcha("test-site-key"), decision)
    }

    @Test
    fun releaseBuild_returnsMissingConfiguration_whenSiteKeyBlank() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = false,
            explicitIntentToken = "11111111-2222-3333-4444-555555555555",
            hasPersistedExplicitFlag = true,
            persistedDebugSecret = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            recaptchaSiteKey = "   "
        )
        assertTrue(decision is ProviderDecision.MissingConfiguration)
    }

    @Test
    fun debugBuild_withoutExplicitToken_usesRecaptchaWhenConfigured() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = true,
            explicitIntentToken = null,
            hasPersistedExplicitFlag = false,
            persistedDebugSecret = null,
            recaptchaSiteKey = "test-android-enterprise-key"
        )
        assertEquals(ProviderDecision.UseRecaptcha("test-android-enterprise-key"), decision)
    }

    @Test
    fun debugBuild_withoutExplicitTokenAndWithoutSiteKey_neverFallsBackToDebugProvider() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = true,
            explicitIntentToken = null,
            hasPersistedExplicitFlag = false,
            persistedDebugSecret = null,
            recaptchaSiteKey = null
        )
        assertTrue(decision is ProviderDecision.MissingConfiguration)
        val reason = (decision as ProviderDecision.MissingConfiguration).reason
        assertTrue(reason.contains("Automatic Debug provider fallback is disabled"))
    }

    @Test
    fun debugBuild_persistedFlagWithBlankSecret_doesNotUseDebugProvider() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = true,
            explicitIntentToken = null,
            hasPersistedExplicitFlag = true,
            persistedDebugSecret = "   ",
            recaptchaSiteKey = "test-android-enterprise-key"
        )
        assertEquals(ProviderDecision.UseRecaptcha("test-android-enterprise-key"), decision)
    }

    @Test
    fun debugBuild_withExplicitIntentToken_usesAndPersistsDebugProvider() {
        val decision = StandaloneAppCheckBootstrap.resolveProviderDecision(
            isDebug = true,
            explicitIntentToken = "  12345678-1234-1234-1234-1234567890ab  ",
            hasPersistedExplicitFlag = false,
            persistedDebugSecret = null,
            recaptchaSiteKey = "test-android-enterprise-key"
        )
        assertEquals(
            ProviderDecision.UseDebugExplicitToken("12345678-1234-1234-1234-1234567890ab"),
            decision
        )
    }

    @Test
    fun sanitizeDiagnosticMessage_redactsApiKeyJwtUuidAndParams() {
        val raw =
            "Error API_KEY=AIzaSyDummyKey12345678901234567890 " +
                "token=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.signaturePart " +
                "debug=12345678-1234-1234-1234-1234567890ab secret=supersecret"
        val clean = StandaloneAppCheckBootstrap.sanitizeDiagnosticMessage(raw)
        assertFalse(clean.contains("AIzaSy"))
        assertFalse(clean.contains("eyJhbGciOiJIUzI1NiJ9"))
        assertFalse(clean.contains("12345678-1234-1234-1234-1234567890ab"))
        assertFalse(clean.contains("supersecret"))
        assertTrue(clean.contains("[REDACTED"))
    }

    @Test
    fun classifier_apiKeyServiceBlocked403_notMaskedAsAppCheck() {
        val state = AppCheckDiagnosticState.ProviderInstalled(
            provider = AppCheckProviderKind.RECAPTCHA_ENTERPRISE,
            tokenStatus = AppCheckTokenStatus.Valid(1_000_000L)
        )
        val result = GeminiErrorClassifier.classify(
            error = RuntimeException("HTTP 403 API_KEY_SERVICE_BLOCKED: Requests to this API firebasevertexai.googleapis.com are blocked."),
            appCheckState = state,
            isRu = true
        )
        assertEquals(GeminiErrorCategory.API_KEY_OR_ACCESS, result.category)
        assertTrue(result.userMessage.contains("API-ключа"))
    }

    @Test
    fun classifier_recaptchaFailureWith403_reportsRecaptchaConfig() {
        val state = AppCheckDiagnosticState.ProviderInstalled(
            provider = AppCheckProviderKind.RECAPTCHA_ENTERPRISE,
            tokenStatus = AppCheckTokenStatus.Failed("RecaptchaException", "Invalid site key")
        )
        val result = GeminiErrorClassifier.classify(
            error = RuntimeException("HTTP 403 PERMISSION_DENIED"),
            appCheckState = state,
            isRu = true
        )
        assertEquals(GeminiErrorCategory.RECAPTCHA_CONFIG, result.category)
    }

    @Test
    fun classifier_explicitAppCheckRejection_reportsAppCheckInvalidToken() {
        val state = AppCheckDiagnosticState.ProviderInstalled(
            provider = AppCheckProviderKind.RECAPTCHA_ENTERPRISE,
            tokenStatus = AppCheckTokenStatus.Valid(1_000_000L)
        )
        val result = GeminiErrorClassifier.classify(
            error = RuntimeException("HTTP 403: App Check token is invalid."),
            appCheckState = state,
            isRu = false
        )
        assertEquals(GeminiErrorCategory.APP_CHECK_INVALID_TOKEN, result.category)
        assertTrue(result.userMessage.contains("RECAPTCHA_ENTERPRISE"))
    }

    @Test
    fun classifier_genericFirebasePermissionDenied_withValidToken_notMaskedAsAppCheck() {
        val state = AppCheckDiagnosticState.ProviderInstalled(
            provider = AppCheckProviderKind.RECAPTCHA_ENTERPRISE,
            tokenStatus = AppCheckTokenStatus.Valid(1_000_000L)
        )
        val result = GeminiErrorClassifier.classify(
            error = RuntimeException("HTTP 403 PERMISSION_DENIED on firebasevertexai.googleapis.com"),
            appCheckState = state,
            isRu = true
        )
        assertEquals(GeminiErrorCategory.FIREBASE_AI_PERMISSION, result.category)
        assertTrue(result.userMessage.contains("Firebase AI Logic"))
    }

    @Test
    fun classifier_networkError_andRateLimit_classifiedAccurately() {
        val net = GeminiErrorClassifier.classify(
            error = UnknownHostException("Unable to resolve host"),
            appCheckState = AppCheckDiagnosticState.NotInitialized,
            isRu = false
        )
        assertEquals(GeminiErrorCategory.NETWORK_OR_TIMEOUT, net.category)

        val rate = GeminiErrorClassifier.classify(
            error = RuntimeException("HTTP 429 RESOURCE_EXHAUSTED quota exceeded"),
            appCheckState = AppCheckDiagnosticState.NotInitialized,
            isRu = true
        )
        assertEquals(GeminiErrorCategory.RATE_LIMIT, rate.category)
    }

    @Test
    fun classifier_unknownError_redactsSecretsInSanitizedCause() {
        val result = GeminiErrorClassifier.classify(
            error = RuntimeException("Unexpected failure with key=AIzaSyDummyKey12345678901234567890"),
            appCheckState = AppCheckDiagnosticState.NotInitialized,
            isRu = true
        )
        assertEquals(GeminiErrorCategory.UNKNOWN, result.category)
        assertFalse(result.sanitizedCause.contains("AIzaSy"))
        assertFalse(result.userMessage.contains("AIzaSy"))
    }
}
