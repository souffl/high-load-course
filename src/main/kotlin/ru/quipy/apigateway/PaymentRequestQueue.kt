package ru.quipy.apigateway

import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import ru.quipy.payments.logic.PaymentExternalSystemAdapter
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

@Component
class PaymentRequestQueue(
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    meterRegistry: MeterRegistry,
    @Value("\${payment.queue.max-pending:0}")
    configuredMaxPending: Int,
    @Value("\${payment.queue.deadline-admission-enabled:true}")
    private val deadlineAdmissionEnabled: Boolean,
    @Value("\${payment.queue.deadline-admission-processing-budget-millis:0}")
    configuredAdmissionProcessingBudgetMillis: Long,
    @Value("\${payment.deadline-safety-margin-millis:200}")
    private val deadlineSafetyMarginMillis: Long,
) {
    init {
        require(paymentAccounts.isNotEmpty()) { "At least one payment account is required." }
        require(paymentAccounts.all { it.rateLimitPerSecond() > 0 && it.parallelism() > 0 })
        require(configuredAdmissionProcessingBudgetMillis >= 0 && deadlineSafetyMarginMillis >= 0)
    }

    private val accountRatePerSecond = paymentAccounts.minOf { it.rateLimitPerSecond() }
    private val processingBudgetMillis = configuredAdmissionProcessingBudgetMillis.takeIf { it > 0 }
        ?: paymentAccounts.minOf { it.averageProcessingTime().toMillis() }
    private val maxPending = configuredMaxPending.takeIf { it > 0 } ?: DEFAULT_MAX_PENDING
    private val maxActive = paymentAccounts.minOf { it.parallelism() }.toLong() + maxPending

    private val logger = LoggerFactory.getLogger(PaymentRequestQueue::class.java)
    private val admissionState = AtomicReference(AdmissionState(accepting = true, pendingStarts = 0, activePayments = 0))
    private val jobs = SupervisorJob()
    private val scope = CoroutineScope(Dispatchers.Default + jobs + CoroutineExceptionHandler { _, error ->
        logger.error("Payment processing failed", error)
    })

    init {
        meterRegistry.gauge("payment.queue.pending.starts", admissionState) { it.get().pendingStarts.toDouble() }
        meterRegistry.gauge("payment.queue.active", admissionState) { it.get().activePayments.toDouble() }
        logger.info(
            "Payment scheduler: accountRateLimitPerSecond={}, maxActive={}, maxPending={}, deadlineAdmissionEnabled={}, admissionProcessingBudgetMillis={}",
            accountRatePerSecond, maxActive, maxPending, deadlineAdmissionEnabled, processingBudgetMillis,
        )
    }

    fun submit(deadline: Long, action: suspend (Long, () -> Unit) -> Unit): Admission {
        val receivedAt = System.currentTimeMillis()
        if (!reservePayment(deadline)) {
            return rejected(receivedAt, deadline)
        }

        val pending = AtomicBoolean(true)
        val leavePending: () -> Unit = {
            if (pending.getAndSet(false)) {
                admissionState.updateAndGet { it.copy(pendingStarts = it.pendingStarts - 1) }
            }
        }
        scope.launch { action(receivedAt, leavePending) }.invokeOnCompletion {
            val pendingToRelease = if (pending.getAndSet(false)) 1 else 0
            val state = admissionState.updateAndGet {
                it.copy(pendingStarts = it.pendingStarts - pendingToRelease, activePayments = it.activePayments - 1)
            }
            completeIfDrained(state)
        }
        return Admission.Accepted(receivedAt)
    }

    private fun reservePayment(deadline: Long): Boolean {
        while (true) {
            val state = admissionState.get()
            if (!state.accepting || state.activePayments >= maxActive || state.pendingStarts >= maxPending ||
                !canStartBeforeDeadline(System.currentTimeMillis(), deadline, state.pendingStarts)
            ) {
                return false
            }
            val reserved = state.copy(pendingStarts = state.pendingStarts + 1, activePayments = state.activePayments + 1)
            if (admissionState.compareAndSet(state, reserved)) return true
        }
    }

    private fun rejected(receivedAt: Long, deadline: Long): Admission.Rejected {
        logger.info(
            "Payment admission rejected: pendingStarts={}, deadlineInMillis={}",
            admissionState.get().pendingStarts, deadline - receivedAt,
        )
        return Admission.Rejected
    }

    private fun canStartBeforeDeadline(receivedAt: Long, deadline: Long, startsAhead: Int): Boolean {
        if (!deadlineAdmissionEnabled) return true
        val queuedStartDelayMillis = (startsAhead * 1_000L + accountRatePerSecond - 1) / accountRatePerSecond
        return queuedStartDelayMillis + processingBudgetMillis + deadlineSafetyMarginMillis < deadline - receivedAt
    }

    @PreDestroy
    fun shutdown() {
        completeIfDrained(admissionState.updateAndGet { it.copy(accepting = false) })
    }

    private fun completeIfDrained(state: AdmissionState) {
        if (!state.accepting && state.activePayments == 0L) jobs.complete()
    }

    sealed interface Admission {
        data class Accepted(val receivedAt: Long) : Admission
        data object Rejected : Admission
    }

    private data class AdmissionState(val accepting: Boolean, val pendingStarts: Int, val activePayments: Long)

    private companion object {
        const val DEFAULT_MAX_PENDING = 10_000
    }
}
