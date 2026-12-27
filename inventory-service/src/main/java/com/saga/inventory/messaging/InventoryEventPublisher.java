package com.saga.inventory.messaging;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.SagaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class InventoryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventPublisher.class);

    private final KafkaTemplate<String, InventoryReservedEvent> kafkaTemplate;

    public InventoryEventPublisher(KafkaTemplate<String, InventoryReservedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishInventoryReserved(InventoryReservedEvent event) {
        String key = event.orderId().toString();
        kafkaTemplate.send(SagaTopics.INVENTORY_RESERVED, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish InventoryReservedEvent for orderId={}", key, ex);
                    } else {
                        log.info("Published InventoryReservedEvent for orderId={} productId={} qty={} to topic={} partition={} offset={}",
                                key,
                                event.productId(),
                                event.quantity(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
