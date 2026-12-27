package com.saga.payment.service;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.payment.domain.Payment;
import com.saga.payment.domain.ProcessedEvent;
import com.saga.payment.dto.PaymentResponse;
import com.saga.payment.exception.PaymentNotFoundException;
import com.saga.payment.messaging.PaymentEventPublisher;
import com.saga.payment.repository.PaymentRepository;
import com.saga.payment.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final String INVENTORY_RESERVED_EVENT_TYPE = "InventoryReservedEvent";

    private final PaymentRepository paymentRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final PaymentEventPublisher paymentEventPublisher;
    private final BigDecimal maxAmount;

    public PaymentService(PaymentRepository paymentRepository,
                          ProcessedEventRepository processedEventRepository,
                          PaymentEventPublisher paymentEventPublisher,
                          @Value("${payment.simulation.max-amount:10000.00}") BigDecimal maxAmount) {
        this.paymentRepository = paymentRepository;
        this.processedEventRepository = processedEventRepository;
        this.paymentEventPublisher = paymentEventPublisher;
        this.maxAmount = maxAmount;
    }

    public static String inventoryReservedEventId(InventoryReservedEvent event) {
        return "INVENTORY_RESERVED:" + event.orderId();
    }

    @Transactional
    public boolean processPayment(InventoryReservedEvent event) {
        String eventId = inventoryReservedEventId(event);
        if (processedEventRepository.existsById(eventId)) {
            log.info("Event {} already processed; ignoring duplicate payment request", eventId);
            return false;
        }

        Instant now = Instant.now();
        ProcessedEvent processedEvent = new ProcessedEvent(eventId, INVENTORY_RESERVED_EVENT_TYPE, event.orderId(), now);
        processedEventRepository.saveAndFlush(processedEvent);

        BigDecimal amount = event.totalAmount();
        if (amount.compareTo(maxAmount) > 0) {
            String reason = "Payment declined: amount " + amount.setScale(2, RoundingMode.HALF_UP).toPlainString()
                    + " exceeds simulated limit " + maxAmount.setScale(2, RoundingMode.HALF_UP).toPlainString();
            Payment failedPayment = Payment.failed(event.orderId(), amount, reason, now);
            paymentRepository.save(failedPayment);

            PaymentFailedEvent failedEvent = new PaymentFailedEvent(
                    event.orderId(),
                    event.productId(),
                    event.quantity(),
                    amount,
                    reason,
                    now
            );
            paymentEventPublisher.publishPaymentFailed(failedEvent);
            return true;
        }

        Payment succeededPayment = Payment.succeeded(event.orderId(), amount, now);
        paymentRepository.save(succeededPayment);

        PaymentSuccessEvent successEvent = new PaymentSuccessEvent(
                event.orderId(),
                succeededPayment.getId(),
                amount,
                now
        );
        paymentEventPublisher.publishPaymentSuccess(successEvent);
        return true;
    }

    @Transactional(readOnly = true)
    public PaymentResponse getPaymentByOrderId(UUID orderId) {
        Payment payment = paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new PaymentNotFoundException(orderId));
        return PaymentResponse.from(payment);
    }

    @Transactional(readOnly = true)
    public List<PaymentResponse> getAllPayments() {
        return paymentRepository.findAll().stream()
                .map(PaymentResponse::from)
                .toList();
    }
}
