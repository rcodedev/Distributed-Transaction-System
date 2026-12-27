package com.saga.order.controller;

import com.saga.order.dto.CreateOrderRequest;
import com.saga.order.dto.InventoryCheckResponse;
import com.saga.order.dto.OrderResponse;
import com.saga.order.service.InventoryLookupService;
import com.saga.order.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderService orderService;
    private final InventoryLookupService inventoryLookupService;

    public OrderController(OrderService orderService, InventoryLookupService inventoryLookupService) {
        this.orderService = orderService;
        this.inventoryLookupService = inventoryLookupService;
    }

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(@Valid @RequestBody CreateOrderRequest request) {
        OrderResponse response = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable UUID orderId) {
        return ResponseEntity.ok(orderService.getOrder(orderId));
    }

    @GetMapping("/inventory/{productId}")
    public ResponseEntity<InventoryCheckResponse> checkInventory(@PathVariable String productId) {
        return ResponseEntity.ok(inventoryLookupService.checkInventory(productId));
    }
}
