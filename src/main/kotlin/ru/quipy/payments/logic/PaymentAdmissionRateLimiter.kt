package ru.quipy.payments.logic

import java.util.concurrent.TimeUnit
import kotlin.math.ceil

internal class PaymentAdmissionRateLimiter(
    rate: Double,
    private val clock: () -> Long = System::nanoTime,
) {
    private val intervalNanos = ceil(TimeUnit.SECONDS.toNanos(1) / rate).toLong()
    private var nextSlotNanos = clock()

    fun tryAcquire(waitBudgetMs: Long): Boolean {
        val now = clock()
        val slot = maxOf(now, nextSlotNanos)
        if (slot - now >= TimeUnit.MILLISECONDS.toNanos(waitBudgetMs)) return false
        nextSlotNanos = slot + intervalNanos
        return true
    }
}
