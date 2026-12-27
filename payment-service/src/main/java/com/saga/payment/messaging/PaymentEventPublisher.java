package com.saga.payment.messaging;

import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.events.SagaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PaymentEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishPaymentSuccess(PaymentSuccessEvent event) {
        String key = event.orderId().toString();
        kafkaTemplate.send(SagaTopics.PAYMENT_SUCCESS, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish PaymentSuccessEvent for orderId={}", key, ex);
                    } else {
                        log.info("Published PaymentSuccessEvent for orderId={} paymentId={} to topic={} partition={} offset={}",
                                key,
                                event.paymentId(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }

    public void publishPaymentFailed(PaymentFailedEvent event) {
        String key = event.orderId().toString();
        kafkaTemplate.send(SagaTopics.PAYMENT_FAILED, key, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish PaymentFailedEvent for orderId={}", key, ex);
                    } else {
                        log.warn("Published PaymentFailedEvent for orderId={} reason='{}' to topic={} partition={} offset={}",
                                key,
                                event.reason(),
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
