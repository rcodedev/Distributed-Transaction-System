package com.saga.inventory.dto;

import com.saga.inventory.domain.InventoryItem;

import java.time.Instant;
import java.util.UUID;

public record InventoryResponse(
        UUID id,
        String productId,
        int availableQuantity,
        int reservedQuantity,
        Instant updatedAt
) {
    public static InventoryResponse from(InventoryItem item) {
        return new InventoryResponse(
                item.getId(),
                item.getProductId(),
                item.getAvailableQuantity(),
                item.getReservedQuantity(),
                item.getUpdatedAt()
        );
    }
}
