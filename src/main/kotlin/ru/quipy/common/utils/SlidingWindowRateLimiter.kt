package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Duration
import java.util.concurrent.TimeUnit

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
    smoothStarts: Boolean = false,
    dispatchRatePerSecond: Int? = null,
    private val nanoTime: () -> Long = System::nanoTime,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val starts = ArrayDeque<Long>()
    private val mutex = Mutex()

    init {
        require(rate > 0 && windowNanos > 0)
    }

    private val spacingNanos = if (smoothStarts) windowNanos / rate else 0L

    private val pacer = dispatchRatePerSecond?.let {
        TokenBucketRateLimiter(it, maxOf(1, it / 100), 1, TimeUnit.SECONDS, nanoTime)
    }

    override fun tick(): Boolean {
        if (!mutex.tryLock()) return false
        try {
            return tryAcquire() == 0L
        } finally {
            mutex.unlock()
        }
    }

    suspend fun acquireBefore(deadline: Long): Boolean {
        mutex.withLock {
            while (true) {
                val remainingMillis = deadline - System.currentTimeMillis()
                if (remainingMillis <= 0) return false
                val waitNanos = tryAcquire()
                if (waitNanos == 0L) return true
                val waitMillis = TimeUnit.NANOSECONDS.toMillis(waitNanos - 1) + 1
                if (waitMillis >= remainingMillis) return false
                delay(waitMillis)
            }
        }
    }

    private fun tryAcquire(): Long {
        val now = nanoTime()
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
        if (pacer != null && !pacer.tick()) {
            return TimeUnit.MILLISECONDS.toNanos(pacer.estimateDelayMillis(1).coerceAtLeast(1))
        }
        starts.addLast(now)
        return 0
    }
}
