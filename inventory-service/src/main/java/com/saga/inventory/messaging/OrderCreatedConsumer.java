package com.saga.inventory.messaging;

import com.saga.events.OrderCreatedEvent;
import com.saga.events.SagaTopics;
import com.saga.inventory.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedConsumer.class);

    private final InventoryService inventoryService;

    public OrderCreatedConsumer(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(topics = SagaTopics.ORDER_CREATED, groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderCreated(OrderCreatedEvent event) {
        log.info("Received OrderCreatedEvent for orderId={} productId={} qty={}",
                event.orderId(), event.productId(), event.quantity());
        try {
            boolean reserved = inventoryService.reserveStock(event);
            if (!reserved) {
                log.info("Skipped duplicate OrderCreatedEvent for orderId={}", event.orderId());
            }
        } catch (DataIntegrityViolationException ex) {
            log.warn("Duplicate event detected concurrently for orderId={}; skipping", event.orderId(), ex);
        }
    }
}
