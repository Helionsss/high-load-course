package ru.quipy.payments.logic

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Dispatcher
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NonBlockingOngoingWindow
import ru.quipy.common.utils.PacedRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.IOException
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.DateTimeParseException
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport
import kotlin.math.ceil

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    paymentProviderHostPort: String,
    private val token: String,
    retryTimeFactor: Double,
) : PaymentExternalSystemAdapter {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val endpoint = "http://$paymentProviderHostPort/external/process".toHttpUrl()
    private val retryProcessingTime = Duration.ofMillis(ceil(properties.averageProcessingTime.toMillis() * retryTimeFactor).toLong())
    private val window = NonBlockingOngoingWindow(properties.parallelRequests)
    private val rateLimiter = PacedRateLimiter(properties.rateLimitPerSec.toDouble(), safetyFactor = 1.005)

    init {
        require(retryTimeFactor.isFinite() && retryTimeFactor > 0)
    }

    private val client = OkHttpClient.Builder()
        .dispatcher(Dispatcher().apply {
            maxRequests = properties.parallelRequests
            maxRequestsPerHost = properties.parallelRequests
        })
        .retryOnConnectionFailure(false)
        .followRedirects(false)
        .addNetworkInterceptor { chain ->
            val response = chain.proceed(chain.request())
            if (response.code == 503 && retryAfterMillis(response.header("Retry-After")) == 0L) {
                response.use { throw ExplicitRetry(readOutcome(it)) }
            }
            response
        }
        .build()

    override fun name() = properties.accountName
    override fun price() = properties.price
    override fun isEnabled() = properties.enabled
    override fun processingTime(retry: Boolean) = if (retry) retryProcessingTime else properties.averageProcessingTime
    override fun ratePerSecond() = properties.rateLimitPerSec
    override fun parallelism() = properties.parallelRequests

    override fun tryReserve(deadline: Long, retry: Boolean): Boolean =
        deadline - now() > processingTime(retry).toMillis() &&
            window.putIntoWindow() is NonBlockingOngoingWindow.WindowResponse.Success

    override fun release() {
        window.releaseWindow()
    }

    override fun submitPayment(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        onFinished: (Long?) -> Unit,
    ) {
        val transactionId = UUID.randomUUID()
        val startedAt = now()
        paymentESService.update(paymentId) {
            it.logSubmission(true, transactionId, startedAt, Duration.ofMillis(startedAt - paymentStartedAt))
        }

        val remainingMs = if (awaitRatePermit(deadline)) deadline - now() else 0
        if (remainingMs <= 0) {
            complete(paymentId, transactionId, Outcome(false, "Deadline exceeded before submission"), onFinished)
            return
        }

        val request = Request.Builder()
            .url(endpoint.newBuilder()
                .addQueryParameter("serviceName", properties.serviceName)
                .addQueryParameter("token", token)
                .addQueryParameter("accountName", properties.accountName)
                .addQueryParameter("transactionId", transactionId.toString())
                .addQueryParameter("paymentId", paymentId.toString())
                .addQueryParameter("amount", amount.toString())
                .addQueryParameter("timeout", Duration.ofMillis(remainingMs).toString())
                .build())
            .post(emptyBody)
            .build()

        val call = client.newCall(request)
        call.timeout().timeout(remainingMs, TimeUnit.MILLISECONDS)
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                val outcome = (e as? ExplicitRetry)?.outcome ?: unknownOutcome(e)
                complete(paymentId, transactionId, outcome, onFinished)
            }

            override fun onResponse(call: Call, response: Response) {
                val outcome = try {
                    response.use(::readOutcome)
                } catch (e: IOException) {
                    unknownOutcome(e)
                }
                complete(paymentId, transactionId, outcome, onFinished)
            }
        })
    }

    private fun awaitRatePermit(deadline: Long): Boolean {
        while (!Thread.currentThread().isInterrupted) {
            val waitNanos = rateLimiter.nanosUntilNextSlot()
            if (waitNanos >= TimeUnit.MILLISECONDS.toNanos(deadline - now())) return false
            if (rateLimiter.tick()) return true
            LockSupport.parkNanos(waitNanos)
        }
        return false
    }

    private fun readOutcome(response: Response): Outcome {
        val body = response.body?.string()?.let {
            try {
                mapper.readValue(it, ExternalSysResponse::class.java)
            } catch (_: JsonProcessingException) {
                null
            }
        }
        val retryable = if (response.isSuccessful) {
            body?.result == false && body.message == "Temporary error"
        } else {
            response.code in retryableStatuses
        }
        val success = response.isSuccessful && body?.result == true
        val reason = when {
            !response.isSuccessful -> body?.message ?: "HTTP ${response.code}"
            body == null -> "Invalid provider response"
            else -> body.message
        }
        val retryDelay = if (retryable) retryAfterMillis(response.header("Retry-After")) ?: 0L else null
        return Outcome(success, reason, retryDelay)
    }

    private fun retryAfterMillis(header: String?): Long? {
        val value = header?.trim() ?: return null
        if (value.isNotEmpty() && value.all { it in '0'..'9' }) {
            return TimeUnit.SECONDS.toMillis(value.toLongOrNull() ?: Long.MAX_VALUE)
        }
        return try {
            val at = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
            (at.toInstant().toEpochMilli() - now()).coerceAtLeast(0)
        } catch (_: DateTimeParseException) {
            null
        }
    }

    private fun unknownOutcome(error: IOException) = Outcome(false, "Unknown payment outcome: ${error.javaClass.simpleName}")

    private fun complete(paymentId: UUID, transactionId: UUID, outcome: Outcome, onFinished: (Long?) -> Unit) {
        var retryDelay = outcome.retryDelayMs
        try {
            paymentESService.update(paymentId) {
                it.logProcessing(outcome.success, now(), transactionId, reason = outcome.reason)
            }
        } catch (e: Exception) {
            retryDelay = null
            logger.error("Failed to record payment attempt {}", transactionId, e)
        } finally {
            release()
            onFinished(retryDelay)
        }
    }

    private data class Outcome(val success: Boolean, val reason: String?, val retryDelayMs: Long? = null)

    private class ExplicitRetry(val outcome: Outcome) : IOException()

    companion object {
        private val retryableStatuses = setOf(429, 500, 502, 503, 504)
        private val emptyBody = ByteArray(0).toRequestBody(null)
        private val mapper = ObjectMapper().registerKotlinModule()
    }
}

fun now() = System.currentTimeMillis()
