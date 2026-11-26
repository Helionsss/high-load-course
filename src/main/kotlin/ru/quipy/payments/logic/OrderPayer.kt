package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.PacedRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

class PaymentRejected(val retryAfter: Long) : RuntimeException()

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    accounts: List<PaymentExternalSystemAdapter>,
    metrics: MeterRegistry,
) {
    private val fastest = accounts.filter { it.isEnabled() }.maxBy { it.capacityPerSecond() }
    private val limiter = PacedRateLimiter(fastest.capacityPerSecond(), safetyFactor = 1.0)
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val rateLimited = metrics.counter("payment_ingress", "outcome", "rate")
    private val expired = metrics.counter("payment_ingress", "outcome", "deadline")
    private val saturated = metrics.counter("payment_ingress", "outcome", "capacity")
    private val paymentExecutor = ThreadPoolExecutor(
        16,
        16,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(16),
        NamedThreadFactory("payment-submission-executor"),
        ThreadPoolExecutor.AbortPolicy()
    )

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = now()
        val retryAfter = kotlin.math.ceil(1.0 / fastest.capacityPerSecond()).toLong()
        if (deadline - createdAt <= fastest.processingTime().toMillis()) {
            expired.increment()
            throw PaymentRejected(retryAfter)
        }
        if (!limiter.tick()) {
            rateLimited.increment()
            throw PaymentRejected(retryAfter)
        }
        try {
            paymentExecutor.execute {
                paymentESService.create { it.create(paymentId, orderId, amount) }
                paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
            }
        } catch (_: RejectedExecutionException) {
            saturated.increment()
            throw PaymentRejected(retryAfter)
        }
        accepted.increment()
        return createdAt
    }

    @PreDestroy
    fun close() {
        paymentExecutor.shutdown()
    }
}
