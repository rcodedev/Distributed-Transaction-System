package com.saga.order.service;

import com.saga.events.OrderCreatedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.order.domain.Order;
import com.saga.order.domain.OrderStatus;
import com.saga.order.dto.CreateOrderRequest;
import com.saga.order.dto.OrderResponse;
import com.saga.order.exception.OrderNotFoundException;
import com.saga.order.messaging.OrderEventPublisher;
import com.saga.order.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OrderEventPublisher orderEventPublisher;

    public OrderService(OrderRepository orderRepository, OrderEventPublisher orderEventPublisher) {
        this.orderRepository = orderRepository;
        this.orderEventPublisher = orderEventPublisher;
    }

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        Order order = Order.createPending(
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.totalAmount()
        );

        Order saved = orderRepository.save(order);

        OrderCreatedEvent event = new OrderCreatedEvent(
                saved.getId(),
                saved.getCustomerId(),
                saved.getProductId(),
                saved.getQuantity(),
                saved.getTotalAmount(),
                saved.getCreatedAt()
        );
        orderEventPublisher.publishOrderCreated(event);

        return OrderResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return OrderResponse.from(order);
    }

    @Transactional
    public void confirmOrder(PaymentSuccessEvent event) {
        Order order = orderRepository.findById(event.orderId())
                .orElseThrow(() -> new OrderNotFoundException(event.orderId()));
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order {} already in terminal state {}; ignoring PaymentSuccessEvent",
                    order.getId(), order.getStatus());
            return;
        }
        order.confirm();
        orderRepository.save(order);
        log.info("Order {} updated to CONFIRMED (paymentId={})", order.getId(), event.paymentId());
    }

    @Transactional
    public void cancelOrder(PaymentFailedEvent event) {
        Order order = orderRepository.findById(event.orderId())
                .orElseThrow(() -> new OrderNotFoundException(event.orderId()));
        if (order.getStatus() != OrderStatus.PENDING) {
            log.info("Order {} already in terminal state {}; ignoring PaymentFailedEvent",
                    order.getId(), order.getStatus());
            return;
        }
        order.cancel(event.reason());
        orderRepository.save(order);
        log.warn("Order {} updated to CANCELLED (reason='{}')", order.getId(), event.reason());
    }
}
