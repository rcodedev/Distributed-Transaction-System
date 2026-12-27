package com.saga.order.dto;

import java.time.Instant;
import java.util.UUID;

public record InventoryClientResponse(
        UUID id,
        String productId,
        int availableQuantity,
        int reservedQuantity,
        Instant updatedAt
) {
}
