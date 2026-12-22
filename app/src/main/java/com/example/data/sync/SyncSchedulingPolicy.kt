package com.example.data.sync

/**
 * Pure scheduling decision helpers for the persistent sync queue.
 *
 * Kept separate from Android/Firebase runtime classes so every scheduling edge case
 * (empty queues, future backoff, stale IN_PROGRESS recovery, NO_PENDING_TASKS follow-ups)
 * can be verified deterministically in JVM/Robolectric tests.
 */
sealed interface QueueSchedulePlan {
    /** Neither PENDING nor IN_PROGRESS tasks exist; skip WorkManager completely. */
    data object NoWork : QueueSchedulePlan

    /** At least one due PENDING or stale IN_PROGRESS task needs immediate execution. */
    data object RunNow : QueueSchedulePlan

    /** Only future-backoff PENDING or fresh IN_PROGRESS tasks exist; schedule once with delay. */
    data class ScheduleDelayed(val delayMillis: Long) : QueueSchedulePlan
}

private const val MIN_STALE_CHECK_DELAY_MS = 5_000L

fun computeQueueSchedulePlan(
    pendingCount: Int,
    nextPendingRetryAt: Long?,
    earliestInProgressUpdatedAt: Long?,
    nowMs: Long,
    staleTimeoutMs: Long = SyncQueueProcessor.DEFAULT_STALE_IN_PROGRESS_TIMEOUT_MS
): QueueSchedulePlan {
    if (pendingCount <= 0 && earliestInProgressUpdatedAt == null) {
        return QueueSchedulePlan.NoWork
    }

    val pendingDelayMs = if (pendingCount > 0) {
        if (nextPendingRetryAt == null) 0L else (nextPendingRetryAt - nowMs).coerceAtLeast(0L)
    } else {
        null
    }
    val staleRecoveryDelayMs = earliestInProgressUpdatedAt?.let { updatedAt ->
        val recoverAt = updatedAt + staleTimeoutMs
        if (recoverAt <= nowMs) 0L else (recoverAt - nowMs).coerceAtLeast(MIN_STALE_CHECK_DELAY_MS)
    }

    val earliestDelay = listOfNotNull(pendingDelayMs, staleRecoveryDelayMs).minOrNull()
        ?: return QueueSchedulePlan.NoWork

    return if (earliestDelay <= 0L) {
        QueueSchedulePlan.RunNow
    } else {
        QueueSchedulePlan.ScheduleDelayed(earliestDelay)
    }
}

/**
 * Returns the follow-up delay in milliseconds when WorkManager should be scheduled after a
 * `SyncQueueProcessor.processQueue(...)` pass, including `NO_PENDING_TASKS` when future-backoff
 * PENDING or fresh IN_PROGRESS tasks remain.
 */
fun followUpDelayIfNeeded(result: SyncProcessResult): Long? {
    val eligibleStopReason =
        result.stoppedReason == SyncStopReason.COMPLETED ||
            result.stoppedReason == SyncStopReason.NO_PENDING_TASKS
    return if (eligibleStopReason && result.shouldRetryWork && result.hasPendingDueOrFuture) {
        (result.nextDelayMillis ?: 0L).coerceAtLeast(0L)
    } else {
        null
    }
}
