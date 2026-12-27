package com.saga.order.service;

import com.saga.events.OrderCreatedEvent;
import com.saga.order.domain.Order;
import com.saga.order.dto.CreateOrderRequest;
import com.saga.order.dto.OrderResponse;
import com.saga.order.exception.OrderNotFoundException;
import com.saga.order.messaging.OrderEventPublisher;
import com.saga.order.repository.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OrderService {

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
}
