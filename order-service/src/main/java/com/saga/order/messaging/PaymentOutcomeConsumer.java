package com.saga.order.messaging;

import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.events.SagaTopics;
import com.saga.order.service.OrderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentOutcomeConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentOutcomeConsumer.class);

    private final OrderService orderService;

    public PaymentOutcomeConsumer(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = SagaTopics.PAYMENT_SUCCESS, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentSuccess(PaymentSuccessEvent event) {
        log.info("Received PaymentSuccessEvent for orderId={} paymentId={}", event.orderId(), event.paymentId());
        orderService.confirmOrder(event);
    }

    @KafkaListener(topics = SagaTopics.PAYMENT_FAILED, groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentFailed(PaymentFailedEvent event) {
        log.warn("Received PaymentFailedEvent for orderId={} reason='{}'", event.orderId(), event.reason());
        orderService.cancelOrder(event);
    }
}
