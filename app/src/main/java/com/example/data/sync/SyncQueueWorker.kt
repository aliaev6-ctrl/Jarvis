package com.example.data.sync

import android.content.Context
import android.util.Log
import androidx.annotation.VisibleForTesting
import androidx.work.CoroutineWorker
import androidx.work.WorkerParameters
import com.example.data.cloud.JarvisCloudRepository
import com.example.data.local.JarvisDatabase
import com.example.data.repository.JarvisRepository
import com.example.data.settings.SettingsRepository
import com.google.firebase.Firebase
import com.google.firebase.auth.auth
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.first
import java.util.concurrent.atomic.AtomicBoolean

data class SyncWorkerDependencies(
    val processor: SyncQueueProcessor,
    val currentUserUidProvider: () -> String?,
    val isCloudSyncEnabledProvider: suspend () -> Boolean,
    val onFollowUpRequested: (ownerUid: String, delayMs: Long) -> Unit = { _, _ -> },
    val unlockRescheduleFlag: AtomicBoolean? = null
)

/**
 * WorkManager [CoroutineWorker] that drains the persistent Room `sync_queue`
 * strictly for the account UID supplied in `inputData`.
 *
 * Strictly guarantees:
 * - Stops immediately with `Result.success()` if signed out, account switched,
 *   or cloud sync disabled — leaving all tasks untouched in Room.
 * - Returns `Result.retry()` when the shared Mutex is busy so no sync signal is lost.
 * - Never causes infinite `Result.retry()` on permanent errors or after
 *   `MAX_SYNC_ATTEMPTS` is reached (those tasks remain saved in Room as `FAILED`).
 */
class SyncQueueWorker(
    appContext: Context,
    workerParams: WorkerParameters
) : CoroutineWorker(appContext, workerParams) {

    override suspend fun doWork(): Result {
        val targetOwnerUid = inputData.getString(KEY_OWNER_UID)?.trim().orEmpty()
        if (targetOwnerUid.isEmpty()) {
            Log.w(TAG, "Skipping sync worker run: missing ownerUid.")
            return Result.success()
        }

        val currentSlot = inputData.getString(KEY_WORK_SLOT) ?: SyncWorkScheduler.SLOT_MAIN
        val deps = resolveDependencies(applicationContext, currentSlot)

        val activeUid = try {
            deps.currentUserUidProvider()
        } catch (e: Exception) {
            Log.w(TAG, "Unable to verify current auth UID; preserving queue untouched.", e)
            return Result.success()
        }

        if (activeUid.isNullOrBlank() || activeUid != targetOwnerUid) {
            Log.i(TAG, "Stopping sync worker: active account does not match task ownerUid.")
            return Result.success()
        }

        val syncEnabled = try {
            deps.isCloudSyncEnabledProvider()
        } catch (e: Exception) {
            Log.w(TAG, "Unable to read cloud sync setting; stopping safely.", e)
            return Result.success()
        }

        if (!syncEnabled) {
            return Result.success()
        }

        return try {
            val outcome = deps.processor.processQueue(targetOwnerUid)
            when (outcome.stoppedReason) {
                SyncStopReason.AUTH_MISMATCH,
                SyncStopReason.SYNC_DISABLED -> Result.success()

                SyncStopReason.DEFERRED_BUSY -> Result.retry()

                SyncStopReason.NO_PENDING_TASKS,
                SyncStopReason.COMPLETED -> {
                    if (deps.unlockRescheduleFlag?.get() == true) {
                        val stillValid = try {
                            deps.currentUserUidProvider() == targetOwnerUid &&
                                deps.isCloudSyncEnabledProvider()
                        } catch (_: Exception) {
                            false
                        }
                        if (stillValid) return Result.retry() else return Result.success()
                    }
                    when {
                        outcome.transientFailureCount > 0 && outcome.hasPendingDueOrFuture -> {
                            Result.retry()
                        }
                        else -> {
                            val followUpDelay = followUpDelayIfNeeded(outcome)
                            when {
                                followUpDelay == null -> Result.success()
                                followUpDelay > 0L -> {
                                    deps.onFollowUpRequested(targetOwnerUid, followUpDelay)
                                    Result.success()
                                }
                                else -> Result.retry()
                            }
                        }
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.e(TAG, "Unexpected error during background sync worker execution.", e)
            val disposition = SyncErrorClassifier.classify(e)
            if (disposition != SyncErrorDisposition.TRANSIENT) {
                return Result.success()
            }
            val stillSameUser = try {
                deps.currentUserUidProvider() == targetOwnerUid
            } catch (_: Exception) {
                false
            }
            if (stillSameUser) Result.retry() else Result.success()
        }
    }

    private fun resolveDependencies(context: Context, currentSlot: String): SyncWorkerDependencies {
        dependenciesProvider?.invoke(context)?.let { return it }

        val appContext = context.applicationContext
        val database = JarvisDatabase.getInstance(appContext)
        val repository = JarvisRepository(database.jarvisDao())
        val cloudRepository = JarvisCloudRepository(appContext)
        val settingsRepository = SettingsRepository(appContext)
        val unlockRescheduleFlag = AtomicBoolean(false)

        val currentUidProvider: () -> String? = {
            try {
                Firebase.auth.currentUser?.uid
            } catch (_: Exception) {
                null
            }
        }
        val syncEnabledProvider: suspend () -> Boolean = {
            settingsRepository.settingsFlow.first().cloudSyncEnabled
        }

        val processor = SyncQueueProcessor(
            repository = repository,
            cloudGateway = FirestoreSyncCloudGateway(cloudRepository),
            currentUserUidProvider = currentUidProvider,
            isCloudSyncEnabledProvider = syncEnabledProvider,
            onRescheduleRequired = { _ ->
                unlockRescheduleFlag.set(true)
            }
        )

        return SyncWorkerDependencies(
            processor = processor,
            currentUserUidProvider = currentUidProvider,
            isCloudSyncEnabledProvider = syncEnabledProvider,
            onFollowUpRequested = { uid, delayMs ->
                SyncWorkScheduler.enqueueFollowUpSync(
                    context = appContext,
                    ownerUid = uid,
                    delayMillis = delayMs,
                    runningWorkSlot = currentSlot
                )
            },
            unlockRescheduleFlag = unlockRescheduleFlag
        )
    }

    companion object {
        private const val TAG = "SyncQueueWorker"
        const val KEY_OWNER_UID = "sync_owner_uid"
        const val KEY_WORK_SLOT = "sync_work_slot"

        @VisibleForTesting
        internal var dependenciesProvider: ((Context) -> SyncWorkerDependencies)? = null
    }
}
