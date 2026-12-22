package com.example.data.sync

import com.google.firebase.firestore.FirebaseFirestoreException
import java.io.IOException
import java.net.SocketTimeoutException
import java.net.UnknownHostException

/**
 * Classifies synchronization errors so permanent failures stop retrying immediately
 * while auth mismatches preserve tasks untouched until re-authentication.
 */
enum class SyncErrorDisposition {
    AUTH_REQUIRED,
    PERMANENT,
    TRANSIENT
}

object SyncErrorClassifier {

    private val AUTH_MESSAGE_HINTS = listOf(
        "unauthenticated",
        "must be signed in",
        "not signed in",
        "requires authentication",
        "auth token expired"
    )

    private val PERMANENT_MESSAGE_HINTS = listOf(
        "permission_denied",
        "permission denied",
        "insufficient permissions",
        "invalid_argument",
        "invalid argument",
        "invalid characters",
        "exceeds 128 characters",
        "failed_precondition",
        "failed precondition",
        "not_found",
        "already_exists",
        "out_of_range",
        "unimplemented",
        "data_loss",
        "app check"
    )

    private val TRANSIENT_MESSAGE_HINTS = listOf(
        "unavailable",
        "deadline_exceeded",
        "deadline exceeded",
        "resource_exhausted",
        "resource exhausted",
        "quota",
        "rate limit",
        "timeout",
        "timed out",
        "unable to resolve host",
        "network",
        "offline",
        "connection reset",
        "connection aborted",
        "failed to connect",
        "aborted"
    )

    fun classify(error: Throwable): SyncErrorDisposition {
        val causes = generateSequence(error) { it.cause }.toList()

        val firestoreError = causes.filterIsInstance<FirebaseFirestoreException>().firstOrNull()
        if (firestoreError != null) {
            return when (firestoreError.code) {
                FirebaseFirestoreException.Code.UNAUTHENTICATED ->
                    SyncErrorDisposition.AUTH_REQUIRED

                FirebaseFirestoreException.Code.PERMISSION_DENIED,
                FirebaseFirestoreException.Code.INVALID_ARGUMENT,
                FirebaseFirestoreException.Code.NOT_FOUND,
                FirebaseFirestoreException.Code.FAILED_PRECONDITION,
                FirebaseFirestoreException.Code.OUT_OF_RANGE,
                FirebaseFirestoreException.Code.UNIMPLEMENTED,
                FirebaseFirestoreException.Code.DATA_LOSS,
                FirebaseFirestoreException.Code.ALREADY_EXISTS ->
                    SyncErrorDisposition.PERMANENT

                FirebaseFirestoreException.Code.UNAVAILABLE,
                FirebaseFirestoreException.Code.DEADLINE_EXCEEDED,
                FirebaseFirestoreException.Code.RESOURCE_EXHAUSTED,
                FirebaseFirestoreException.Code.ABORTED,
                FirebaseFirestoreException.Code.INTERNAL,
                FirebaseFirestoreException.Code.UNKNOWN,
                FirebaseFirestoreException.Code.CANCELLED ->
                    SyncErrorDisposition.TRANSIENT

                else -> SyncErrorDisposition.TRANSIENT
            }
        }

        if (causes.any { it is UnknownHostException || it is SocketTimeoutException || it is IOException }) {
            return SyncErrorDisposition.TRANSIENT
        }

        val combinedMessage = causes
            .mapNotNull { it.message?.trim() }
            .filter { it.isNotEmpty() }
            .joinToString(" | ")
            .lowercase()

        if (AUTH_MESSAGE_HINTS.any { it in combinedMessage }) {
            return SyncErrorDisposition.AUTH_REQUIRED
        }

        if (causes.any { it is IllegalArgumentException }) {
            return SyncErrorDisposition.PERMANENT
        }

        if (causes.any { it is IllegalStateException } &&
            PERMANENT_MESSAGE_HINTS.any { it in combinedMessage }
        ) {
            return SyncErrorDisposition.PERMANENT
        }

        if (PERMANENT_MESSAGE_HINTS.any { it in combinedMessage }) {
            return SyncErrorDisposition.PERMANENT
        }

        if (TRANSIENT_MESSAGE_HINTS.any { it in combinedMessage }) {
            return SyncErrorDisposition.TRANSIENT
        }

        // Default unknown errors to TRANSIENT; MAX_SYNC_ATTEMPTS strictly bounds retries.
        return SyncErrorDisposition.TRANSIENT
    }
}
