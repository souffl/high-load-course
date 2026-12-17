package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import java.time.Duration
import java.util.concurrent.TimeUnit

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
    smoothStarts: Boolean = false,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val starts = ArrayDeque<Long>()
    private val waiters = Mutex()

    init {
        require(rate > 0 && windowNanos > 0)
    }

    private val spacingNanos = if (smoothStarts) windowNanos / rate else 0L

    override fun tick(): Boolean {
        if (!waiters.tryLock()) return false
        try {
            return tryAcquire() == 0L
        } finally {
            waiters.unlock()
        }
    }

    suspend fun acquireBefore(deadline: Long): Boolean {
        waiters.lock()
        try {
            while (true) {
                val remainingMillis = deadline - System.currentTimeMillis()
                if (remainingMillis <= 0) return false
                val waitNanos = tryAcquire()
                if (waitNanos == 0L) return true
                val waitMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos - 1) + 1
                if (waitMillis >= remainingMillis) return false
                delay(waitMillis)
            }
        } finally {
            waiters.unlock()
        }
    }

    private fun tryAcquire(): Long {
        val now = System.nanoTime()
        while (starts.isNotEmpty() && now - starts.first() >= windowNanos) {
            starts.removeFirst()
        }
        if (starts.size >= rate) {
            return windowNanos - (now - starts.first())
        }
        val lastStart = starts.lastOrNull()
        if (lastStart != null && now - lastStart < spacingNanos) {
            return spacingNanos - (now - lastStart)
        }
        starts.addLast(now)
        return 0
    }
}
