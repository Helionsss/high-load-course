package ru.quipy.payments.logic

import java.time.Duration
import java.util.*

interface PaymentService {
    fun submitPaymentRequest(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, prepare: () -> Unit)
}

/**
 * Adapter for external payment system. Represents the account in the external system.
 *
 * !!! You can extend the interface with additional methods if needed. !!!

 */
interface PaymentExternalSystemAdapter {
    fun name(): String

    fun price(): Int

    fun isEnabled(): Boolean

    fun processingTime(retry: Boolean = false): Duration

    fun ratePerSecond(): Int

    fun parallelism(): Int

    fun tryReserve(deadline: Long, retry: Boolean = false): Boolean

    fun release()

    fun submitPayment(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        onFinished: (Long?) -> Unit,
    )
}

fun PaymentExternalSystemAdapter.capacityPerSecond(): Double =
    minOf(ratePerSecond().toDouble(), parallelism() * 1_000.0 / processingTime().toMillis())

/**
 * Describes properties of payment-provider accounts.
 */
data class PaymentAccountProperties(
    val serviceName: String,
    val accountName: String,
    val parallelRequests: Int,
    val rateLimitPerSec: Int,
    val price: Int,
    val averageProcessingTime: Duration = Duration.ofSeconds(11),
    val enabled: Boolean,
)

/**
 * Describes response from external service.
 */
class ExternalSysResponse(
    val transactionId: String,
    val paymentId: String,
    val result: Boolean,
    val message: String? = null,
)
