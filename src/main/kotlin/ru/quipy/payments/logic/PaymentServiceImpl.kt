package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.math.ceil

@Service
class PaymentSystemImpl(
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    metrics: MeterRegistry,
    @Value("\${payment.queue.max-size:512}") private val maxQueueSize: Int,
    @Value("\${payment.retry.max-attempts:5}") private val maxAttempts: Int,
) : PaymentService {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val accounts = paymentAccounts.filter { it.isEnabled() }.sortedBy { it.price() }
    private val capacity = accounts.sumOf { it.capacityPerSecond() }
    private val averageMs = accounts.minOf { it.processingTime().toMillis() }
    private val retryMs = accounts.minOf { it.processingTime(retry = true).toMillis() }
    private val reserveMs = averageMs + 350
    private val ingress = PaymentAdmissionRateLimiter(capacity)
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val pending = mutableListOf<PaymentTask>()
    private val order = compareBy<PaymentTask>({ it.deadline }, { it.sequence })
    private var sequence = 0L
    private var closed = false
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val expired = metrics.counter("payment_ingress", "outcome", "deadline")
    private val saturated = metrics.counter("payment_ingress", "outcome", "capacity")
    private val rateLimited = metrics.counter("payment_ingress", "outcome", "rate")
    private val dropped = metrics.counter("payment_queue_expired")
    private val dispatcher = NamedThreadFactory("payment-dispatcher").newThread(::dispatchLoop)

    init {
        require(maxQueueSize > 0 && maxAttempts > 0)
        metrics.gauge("payment_queue_size", this) { lock.withLock { pending.size.toDouble() } }
        dispatcher.start()
    }

    override fun submitPaymentRequest(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        prepare: () -> Unit,
    ) {
        lock.withLock {
            val waitMs = estimatedWaitMs()
            val retryAfter = ceil(waitMs / 1_000.0).toLong().coerceAtLeast(1)
            if (closed || pending.size >= maxQueueSize) {
                saturated.increment()
                throw PaymentRejected(retryAfter)
            }
            val waitBudgetMs = deadline - now() - reserveMs
            if (waitBudgetMs <= waitMs) {
                expired.increment()
                throw PaymentRejected(retryAfter)
            }
            if (!ingress.tryAcquire(waitBudgetMs)) {
                rateLimited.increment()
                throw PaymentRejected(retryAfter)
            }
            pending.add(PaymentTask(paymentId, amount, paymentStartedAt, deadline, sequence++, prepare))
            accepted.increment()
            changed.signal()
        }
    }

    private fun estimatedWaitMs() = ceil(pending.size * 1_000.0 / capacity).toLong()

    private fun dispatchLoop() {
        try {
            while (true) {
                val (task, account) = lock.withLock { awaitAssignment() } ?: return
                try {
                    if (task.attempt == 1) task.prepare()
                    account.submitPayment(task.id, task.amount, task.startedAt, task.deadline) { delayMs ->
                        finishAttempt(task, delayMs)
                    }
                } catch (e: Exception) {
                    account.release()
                    logger.error("Could not submit payment {}", task.id, e)
                }
            }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    private fun awaitAssignment(): Pair<PaymentTask, PaymentExternalSystemAdapter>? {
        while (!closed) {
            val time = now()
            var nextWakeMs = Long.MAX_VALUE
            var ready: PaymentTask? = null
            val iterator = pending.iterator()
            while (iterator.hasNext()) {
                val task = iterator.next()
                val untilTooLateMs = task.deadline - time - if (task.attempt == 1) averageMs else retryMs
                if (untilTooLateMs <= 0) {
                    iterator.remove()
                    dropped.increment()
                    continue
                }
                nextWakeMs = minOf(nextWakeMs, untilTooLateMs)
                val untilReadyMs = task.readyAt - time
                if (untilReadyMs > 0) {
                    nextWakeMs = minOf(nextWakeMs, untilReadyMs)
                } else if (ready == null || order.compare(task, ready) < 0) {
                    ready = task
                }
            }

            if (ready != null) {
                val account = availableAccount(ready)
                if (account != null) {
                    pending.remove(ready)
                    return ready to account
                }
            }
            if (nextWakeMs == Long.MAX_VALUE) changed.await()
            else changed.awaitNanos(TimeUnit.MILLISECONDS.toNanos(nextWakeMs))
        }
        return null
    }

    private fun finishAttempt(task: PaymentTask, delayMs: Long?) {
        lock.withLock {
            val time = now()
            if (delayMs != null && !closed && task.attempt < maxAttempts &&
                pending.size < maxQueueSize && task.deadline - time - retryMs > maxOf(delayMs, estimatedWaitMs())
            ) {
                pending.add(task.copy(sequence = sequence++, attempt = task.attempt + 1, readyAt = time + delayMs))
            }
            changed.signal()
        }
    }

    private fun availableAccount(task: PaymentTask): PaymentExternalSystemAdapter? {
        val retry = task.attempt > 1
        val cheapest = accounts.first()
        if (cheapest.tryReserve(task.deadline, retry)) return cheapest
        val cheapestWaitMs = ceil(pending.size * 1_000.0 / cheapest.capacityPerSecond()).toLong()
        if (task.deadline - now() > cheapestWaitMs + cheapest.processingTime(retry).toMillis()) return null
        return accounts.asSequence().drop(1).firstOrNull { it.tryReserve(task.deadline, retry) }
    }

    @PreDestroy
    fun close() {
        lock.withLock {
            closed = true
            pending.clear()
            changed.signalAll()
        }
    }

    private data class PaymentTask(
        val id: UUID,
        val amount: Int,
        val startedAt: Long,
        val deadline: Long,
        val sequence: Long,
        val prepare: () -> Unit,
        val attempt: Int = 1,
        val readyAt: Long = 0,
    )
}
