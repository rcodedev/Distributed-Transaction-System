package com.saga.payment.messaging;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.SagaTopics;
import com.saga.payment.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryReservedConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryReservedConsumer.class);

    private final PaymentService paymentService;

    public InventoryReservedConsumer(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = SagaTopics.INVENTORY_RESERVED, groupId = "${spring.kafka.consumer.group-id}")
    public void onInventoryReserved(InventoryReservedEvent event) {
        log.info("Received InventoryReservedEvent for orderId={} productId={} qty={} amount={}",
                event.orderId(), event.productId(), event.quantity(), event.totalAmount());
        try {
            boolean processed = paymentService.processPayment(event);
            if (!processed) {
                log.info("Skipped duplicate InventoryReservedEvent for orderId={}", event.orderId());
            }
        } catch (DataIntegrityViolationException ex) {
            log.warn("Duplicate event detected concurrently for orderId={}; skipping", event.orderId(), ex);
        }
    }
}
