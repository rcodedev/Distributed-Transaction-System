package com.saga.inventory.messaging;

import com.saga.events.PaymentFailedEvent;
import com.saga.events.SagaTopics;
import com.saga.inventory.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentFailedConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentFailedConsumer.class);

    private final InventoryService inventoryService;

    public PaymentFailedConsumer(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(topics = SagaTopics.PAYMENT_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentFailed(PaymentFailedEvent event) {
        log.warn("Received PaymentFailedEvent for orderId={} productId={} qty={} reason='{}'",
                event.orderId(), event.productId(), event.quantity(), event.reason());
        try {
            boolean released = inventoryService.releaseStock(event);
            if (!released) {
                log.info("Skipped duplicate PaymentFailedEvent compensation for orderId={}", event.orderId());
            }
        } catch (DataIntegrityViolationException ex) {
            log.warn("Duplicate compensation event detected concurrently for orderId={}; skipping",
                    event.orderId(), ex);
        }
    }
}
