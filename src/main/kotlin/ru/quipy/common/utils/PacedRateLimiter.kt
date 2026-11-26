package ru.quipy.common.utils

import java.util.concurrent.TimeUnit

class PacedRateLimiter(
    rate: Double,
    safetyFactor: Double = 1.05,
    private val timeUnit: TimeUnit = TimeUnit.SECONDS,
) {
    private val intervalNanos = kotlin.math.ceil(timeUnit.toNanos(1) / rate * safetyFactor).toLong()
    private var nextSlotNanos = System.nanoTime()

    init {
        require(rate.isFinite() && rate > 0)
    }

    @Synchronized
    fun tick(): Boolean {
        val now = System.nanoTime()
        if (now < nextSlotNanos) {
            return false
        }
        nextSlotNanos = now + intervalNanos
        return true
    }

    @Synchronized
    fun nanosUntilNextSlot(): Long {
        val remaining = nextSlotNanos - System.nanoTime()
        return if (remaining > 0) remaining else 0L
    }
}
