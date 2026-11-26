package ru.quipy.payments.logic

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID

class OrderPayerTest {
    @Test
    fun `admission honors account throughput and records rejections`() {
        val account = Mockito.mock(PaymentExternalSystemAdapter::class.java)
        Mockito.`when`(account.isEnabled()).thenReturn(true)
        Mockito.`when`(account.parallelism()).thenReturn(5)
        Mockito.`when`(account.ratePerSecond()).thenReturn(3)
        Mockito.`when`(account.processingTime()).thenReturn(Duration.ofMillis(4_900))
        assertEquals(5 / 4.9, account.capacityPerSecond(), 0.00001)
        val registry = SimpleMeterRegistry()
        val events = Mockito.mock<EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>>()
        val payer = OrderPayer(events, Mockito.mock(PaymentService::class.java), listOf(account), registry)
        try {
            val order = UUID.randomUUID()
            assertThrows<PaymentRejected> {
                payer.processPayment(order, 100, UUID.randomUUID(), now() + 1_000)
            }
            payer.processPayment(order, 100, UUID.randomUUID(), now() + 60_000)
            val rejection = assertThrows<PaymentRejected> {
                payer.processPayment(order, 100, UUID.randomUUID(), now() + 60_000)
            }
            assertEquals(1L, rejection.retryAfter)
            for (outcome in listOf("deadline", "accepted", "rate")) {
                assertEquals(1.0, registry.get("payment_ingress").tag("outcome", outcome).counter().count())
            }
        } finally {
            payer.close()
        }
    }
}
