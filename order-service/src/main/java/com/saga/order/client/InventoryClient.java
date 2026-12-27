package com.saga.order.client;

import com.saga.order.dto.InventoryClientResponse;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

@FeignClient(name = "INVENTORY-SERVICE")
public interface InventoryClient {

    @GetMapping("/inventory/{productId}")
    InventoryClientResponse getInventory(@PathVariable("productId") String productId);
}
