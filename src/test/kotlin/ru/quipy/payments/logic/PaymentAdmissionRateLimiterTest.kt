package ru.quipy.payments.logic

import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit

class PaymentAdmissionRateLimiterTest {
    @Test
    fun `a short deadline limits burst depth and the allowance recovers at account rate`() {
        var nanos = 0L
        val limiter = PaymentAdmissionRateLimiter(11.0) { nanos }
        repeat(17) { assertTrue(limiter.tryAcquire(1_500)) }
        assertFalse(limiter.tryAcquire(1_500))
        nanos += TimeUnit.MILLISECONDS.toNanos(91)
        assertTrue(limiter.tryAcquire(1_500))
        assertFalse(limiter.tryAcquire(1_500))
    }

    @Test
    fun `a batch of 270 fits the long deadline of profile three`() {
        val limiter = PaymentAdmissionRateLimiter(11.0) { 0L }
        repeat(270) { assertTrue(limiter.tryAcquire(25_000)) }
        repeat(5) { assertTrue(limiter.tryAcquire(25_000)) }
        assertFalse(limiter.tryAcquire(25_000))
    }
}
