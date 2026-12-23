package com.example

import android.app.Application
import com.example.core.ai.StandaloneAppCheckBootstrap

/**
 * Custom Application entry point ensuring Firebase App Check is configured once
 * before MainActivity UI, Auth, Firestore, Firebase AI Logic, or cold WorkManager jobs run.
 */
class JarvisApplication : Application() {

    override fun onCreate() {
        super.onCreate()
        StandaloneAppCheckBootstrap.initializeForApplication(this)
    }
}
