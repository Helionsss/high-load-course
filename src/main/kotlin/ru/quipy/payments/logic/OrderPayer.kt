package ru.quipy.payments.logic

import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID

class PaymentRejected(val retryAfter: Long) : RuntimeException()

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
) {
    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = now()
        paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline) {
            paymentESService.create { it.create(paymentId, orderId, amount) }
        }
        return createdAt
    }
}
