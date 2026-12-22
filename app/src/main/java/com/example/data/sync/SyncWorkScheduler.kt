package com.example.data.sync

import android.content.Context
import android.util.Log
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.Data
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import java.security.MessageDigest
import java.util.concurrent.TimeUnit

/**
 * Schedules and cancels per-account WorkManager jobs for the persistent sync queue.
 *
 * Work names are scoped per `ownerUid` (SHA-256 hash suffix) so multiple Google accounts
 * never collide or overwrite each other's scheduled sync work.
 */
object SyncWorkScheduler {

    private const val TAG = "SyncWorkScheduler"
    private const val UNIQUE_WORK_PREFIX = "jarvis_sync_queue_"
    private const val UNIQUE_FOLLOWUP_WORK_PREFIX = "jarvis_sync_queue_followup_"
    private const val INITIAL_BACKOFF_SECONDS = 15L

    const val SLOT_MAIN = "main"
    const val SLOT_FOLLOWUP = "followup"

    data class FollowUpTarget(
        val uniqueWorkName: String,
        val slot: String,
        val policy: ExistingWorkPolicy
    )

    private fun ownerHash(ownerUid: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(ownerUid.toByteArray(Charsets.UTF_8))
        return digest.take(12).joinToString("") { "%02x".format(it) }
    }

    fun uniqueWorkNameForOwner(ownerUid: String): String =
        "$UNIQUE_WORK_PREFIX${ownerHash(ownerUid)}"

    fun uniqueFollowUpWorkNameForOwner(ownerUid: String): String =
        "$UNIQUE_FOLLOWUP_WORK_PREFIX${ownerHash(ownerUid)}"

    /**
     * Resolves a bounded, chain-free WorkManager target for follow-up runs:
     * - External immediate follow-up (`delayMillis == 0`, no running slot): `KEEP` on `main`.
     * - External delayed follow-up (`delayMillis > 0`, no running slot): `REPLACE` on `followup`.
     * - Inside a running worker (`runningWorkSlot` = `main` or `followup`): `REPLACE` on the
     *   opposite slot so the running worker never cancels itself and never builds a chain.
     */
    internal fun resolveFollowUpTarget(
        ownerUid: String,
        delayMillis: Long,
        runningWorkSlot: String? = null
    ): FollowUpTarget {
        val safeDelay = delayMillis.coerceAtLeast(0L)
        return when (runningWorkSlot) {
            SLOT_MAIN -> FollowUpTarget(
                uniqueWorkName = uniqueFollowUpWorkNameForOwner(ownerUid),
                slot = SLOT_FOLLOWUP,
                policy = ExistingWorkPolicy.REPLACE
            )
            SLOT_FOLLOWUP -> FollowUpTarget(
                uniqueWorkName = uniqueWorkNameForOwner(ownerUid),
                slot = SLOT_MAIN,
                policy = ExistingWorkPolicy.REPLACE
            )
            else -> if (safeDelay <= 0L) {
                FollowUpTarget(
                    uniqueWorkName = uniqueWorkNameForOwner(ownerUid),
                    slot = SLOT_MAIN,
                    policy = ExistingWorkPolicy.KEEP
                )
            } else {
                FollowUpTarget(
                    uniqueWorkName = uniqueFollowUpWorkNameForOwner(ownerUid),
                    slot = SLOT_FOLLOWUP,
                    policy = ExistingWorkPolicy.REPLACE
                )
            }
        }
    }

    fun enqueueImmediateSync(
        context: Context,
        ownerUid: String,
        replaceExisting: Boolean = false
    ) {
        val uid = ownerUid.trim()
        if (uid.isEmpty()) return
        try {
            val request = buildOneTimeRequest(uid, initialDelayMs = 0L, slot = SLOT_MAIN)
            val policy = if (replaceExisting) {
                ExistingWorkPolicy.REPLACE
            } else {
                ExistingWorkPolicy.KEEP
            }
            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(uniqueWorkNameForOwner(uid), policy, request)
        } catch (e: Exception) {
            Log.w(TAG, "Unable to enqueue WorkManager sync for account", e)
        }
    }

    fun enqueueFollowUpSync(
        context: Context,
        ownerUid: String,
        delayMillis: Long = 0L,
        runningWorkSlot: String? = null
    ) {
        val uid = ownerUid.trim()
        if (uid.isEmpty()) return
        try {
            val safeDelay = delayMillis.coerceAtLeast(0L)
            val target = resolveFollowUpTarget(uid, safeDelay, runningWorkSlot)
            val request = buildOneTimeRequest(uid, initialDelayMs = safeDelay, slot = target.slot)
            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(target.uniqueWorkName, target.policy, request)
        } catch (e: Exception) {
            Log.w(TAG, "Unable to enqueue follow-up WorkManager sync for account", e)
        }
    }

    /**
     * Cancels both main and follow-up WorkManager jobs for [ownerUid] (e.g., on sign-out
     * or when cloud sync is disabled) without touching or deleting any Room records.
     */
    fun cancelForOwner(context: Context, ownerUid: String) {
        val uid = ownerUid.trim()
        if (uid.isEmpty()) return
        try {
            val workManager = WorkManager.getInstance(context.applicationContext)
            workManager.cancelUniqueWork(uniqueWorkNameForOwner(uid))
            workManager.cancelUniqueWork(uniqueFollowUpWorkNameForOwner(uid))
        } catch (e: Exception) {
            Log.w(TAG, "Unable to cancel WorkManager sync for account", e)
        }
    }

    private fun buildOneTimeRequest(ownerUid: String, initialDelayMs: Long, slot: String) =
        OneTimeWorkRequestBuilder<SyncQueueWorker>()
            .setInputData(
                Data.Builder()
                    .putString(SyncQueueWorker.KEY_OWNER_UID, ownerUid)
                    .putString(SyncQueueWorker.KEY_WORK_SLOT, slot)
                    .build()
            )
            .setConstraints(
                Constraints.Builder()
                    .setRequiredNetworkType(NetworkType.CONNECTED)
                    .build()
            )
            .setBackoffCriteria(
                BackoffPolicy.EXPONENTIAL,
                INITIAL_BACKOFF_SECONDS,
                TimeUnit.SECONDS
            )
            .apply {
                if (initialDelayMs > 0L) {
                    setInitialDelay(initialDelayMs, TimeUnit.MILLISECONDS)
                }
            }
            .addTag(WORK_TAG_SYNC_QUEUE)
            .build()

    const val WORK_TAG_SYNC_QUEUE = "jarvis_sync_queue"
}
