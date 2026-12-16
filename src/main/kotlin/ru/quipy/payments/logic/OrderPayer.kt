package ru.quipy.payments.logic

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    suspend fun processPayment(
        orderId: UUID, amount: Int, paymentId: UUID, deadline: Long, createdAt: Long, onFirstAttempt: () -> Unit,
    ) {
        val createdEvent = withContext(Dispatchers.IO) {
            paymentESService.create { it.create(paymentId, orderId, amount) }
        }
        logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
        paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline, onFirstAttempt)
    }
}
