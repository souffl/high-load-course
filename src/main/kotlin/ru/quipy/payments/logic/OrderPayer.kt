package ru.quipy.payments.logic

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*

@Service
class OrderPayer {

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    suspend fun processPayment(
        orderId: UUID, amount: Int, paymentId: UUID, deadline: Long, createdAt: Long, onFirstAttempt: () -> Unit,
    ) {
        withContext(Dispatchers.IO) {
            paymentESService.create { it.create(paymentId, orderId, amount) }
        }
        paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline, onFirstAttempt)
    }
}
