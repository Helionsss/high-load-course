package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.util.UUID
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class PaymentSystemImplTest {
    @Test
    fun `a full queue returns back pressure and resumes when the account frees up`() {
        val account = Account()
        val registry = SimpleMeterRegistry()
        val payments = PaymentSystemImpl(listOf(account), registry, 1, 5)
        try {
            assertEquals(5.0, account.capacityPerSecond(), 0.00001)
            val deadline = now() + 10_000
            val first = UUID.randomUUID()
            submit(payments, first, deadline)
            val started = account.calls.poll(2, TimeUnit.SECONDS)!!
            assertEquals(first, started.first)

            val second = UUID.randomUUID()
            submit(payments, second, deadline)
            assertEquals(1.0, registry.get("payment_queue_size").gauge().value())
            assertFalse(account.calls.isNotEmpty())
            val rejected = assertThrows<PaymentRejected> { submit(payments, UUID.randomUUID(), deadline) }
            assertEquals(1L, rejected.retryAfter)
            assertEquals(1.0, registry.get("payment_ingress").tag("outcome", "capacity").counter().count())

            started.second(null)
            val next = account.calls.poll(2, TimeUnit.SECONDS)!!
            assertEquals(second, next.first)
            next.second(null)
            assertEquals(0.0, registry.get("payment_queue_size").gauge().value())
        } finally {
            payments.close()
        }
    }

    @Test
    fun `a deadline that cannot fit the average service time is rejected before submission`() {
        val account = Account()
        val registry = SimpleMeterRegistry()
        val payments = PaymentSystemImpl(listOf(account), registry, 2, 5)
        try {
            assertThrows<PaymentRejected> { submit(payments, UUID.randomUUID(), now() + 100) }
            assertTrue(account.calls.isEmpty())
            assertEquals(1.0, registry.get("payment_ingress").tag("outcome", "deadline").counter().count())
        } finally {
            payments.close()
        }
    }

    @Test
    fun `retry waits and reuses the original payment until the attempt limit`() {
        val account = Account()
        val payments = PaymentSystemImpl(listOf(account), SimpleMeterRegistry(), 4, 2)
        try {
            val id = UUID.randomUUID()
            val created = AtomicInteger()
            payments.submitPaymentRequest(id, 100, now(), now() + 5_000) { created.incrementAndGet() }
            val first = account.calls.poll(2, TimeUnit.SECONDS)!!
            first.second(250)
            assertNull(account.calls.poll(80, TimeUnit.MILLISECONDS))
            val retry = account.calls.poll(2, TimeUnit.SECONDS)!!
            assertEquals(id, retry.first)
            assertEquals(1, created.get())
            retry.second(0)
            assertNull(account.calls.poll(150, TimeUnit.MILLISECONDS))
        } finally {
            payments.close()
        }
    }

    @Test
    fun `retry is skipped if provider backoff exceeds the original deadline`() {
        val account = Account()
        val payments = PaymentSystemImpl(listOf(account), SimpleMeterRegistry(), 4, 5)
        try {
            submit(payments, UUID.randomUUID(), now() + 1_000)
            val first = account.calls.poll(2, TimeUnit.SECONDS)!!
            first.second(1_000)
            assertNull(account.calls.poll(150, TimeUnit.MILLISECONDS))
        } finally {
            payments.close()
        }
    }

    private fun submit(payments: PaymentSystemImpl, id: UUID, deadline: Long) {
        payments.submitPaymentRequest(id, 100, now(), deadline) {}
    }

    private class Account : PaymentExternalSystemAdapter {
        private val occupied = AtomicBoolean()
        val calls = LinkedBlockingQueue<Pair<UUID, (Long?) -> Unit>>()

        override fun name() = "test"
        override fun price() = 1
        override fun isEnabled() = true
        override fun processingTime(retry: Boolean): Duration = Duration.ofMillis(200)
        override fun ratePerSecond() = 10
        override fun parallelism() = 1
        override fun tryReserve(deadline: Long, retry: Boolean) = occupied.compareAndSet(false, true)
        override fun release() = occupied.set(false)

        override fun submitPayment(
            paymentId: UUID,
            amount: Int,
            paymentStartedAt: Long,
            deadline: Long,
            onFinished: (Long?) -> Unit,
        ) {
            calls.add(paymentId to { delay ->
                release()
                onFinished(delay)
            })
        }
    }
}
