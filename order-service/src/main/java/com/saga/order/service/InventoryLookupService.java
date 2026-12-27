package com.saga.order.service;

import com.saga.order.client.InventoryClient;
import com.saga.order.dto.InventoryCheckResponse;
import com.saga.order.dto.InventoryClientResponse;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class InventoryLookupService {

    private static final Logger log = LoggerFactory.getLogger(InventoryLookupService.class);

    private final InventoryClient inventoryClient;

    public InventoryLookupService(InventoryClient inventoryClient) {
        this.inventoryClient = inventoryClient;
    }

    @CircuitBreaker(name = "inventoryService", fallbackMethod = "getInventoryFallback")
    public InventoryCheckResponse checkInventory(String productId) {
        InventoryClientResponse response = inventoryClient.getInventory(productId);
        return InventoryCheckResponse.available(response);
    }

    public InventoryCheckResponse getInventoryFallback(String productId, Throwable ex) {
        log.warn("Circuit breaker fallback triggered for INVENTORY-SERVICE productId={}: {}",
                productId, ex.getMessage());
        return InventoryCheckResponse.fallback(
                productId,
                "Inventory service is temporarily unavailable; please retry later"
        );
    }
}
