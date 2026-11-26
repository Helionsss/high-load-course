package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import java.util.PriorityQueue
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
) : PaymentService {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val accounts = paymentAccounts.filter { it.isEnabled() }.sortedBy { it.price() }
    private val capacity = accounts.sumOf { it.capacityPerSecond() }
    private val averageMs = accounts.minOf { it.processingTime().toMillis() }
    private val reserveMs = averageMs + 350
    private val ingress = PaymentAdmissionRateLimiter(capacity)
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val pending = PriorityQueue<PaymentTask>(compareBy({ it.deadline }, { it.sequence }))
    private var sequence = 0L
    private var closed = false
    private val accepted = metrics.counter("payment_ingress", "outcome", "accepted")
    private val expired = metrics.counter("payment_ingress", "outcome", "deadline")
    private val saturated = metrics.counter("payment_ingress", "outcome", "capacity")
    private val rateLimited = metrics.counter("payment_ingress", "outcome", "rate")
    private val dropped = metrics.counter("payment_queue_expired")
    private val dispatcher = NamedThreadFactory("payment-dispatcher").newThread(::dispatchLoop)

    init {
        require(maxQueueSize > 0)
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
                    task.prepare()
                    account.submitPayment(task.id, task.amount, task.startedAt, task.deadline) {
                        lock.withLock { changed.signal() }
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
            val task = pending.peek()
            if (task == null) {
                changed.await()
                continue
            }

            val remainingMs = task.deadline - now()
            if (remainingMs <= averageMs) {
                pending.remove()
                dropped.increment()
                continue
            }

            val account = availableAccount(task)
            if (account != null) {
                pending.remove()
                return task to account
            }

            changed.awaitNanos(TimeUnit.MILLISECONDS.toNanos(remainingMs - averageMs))
        }
        return null
    }

    private fun availableAccount(task: PaymentTask): PaymentExternalSystemAdapter? {
        val cheapest = accounts.first()
        if (cheapest.tryReserve(task.deadline)) return cheapest
        val cheapestWaitMs = ceil(pending.size * 1_000.0 / cheapest.capacityPerSecond()).toLong()
        if (task.deadline - now() > cheapestWaitMs + cheapest.processingTime().toMillis()) return null
        return accounts.asSequence().drop(1).firstOrNull { it.tryReserve(task.deadline) }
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
    )
}
