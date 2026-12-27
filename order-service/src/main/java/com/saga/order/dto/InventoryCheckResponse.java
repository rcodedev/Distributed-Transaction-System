package com.saga.order.dto;

import java.time.Instant;
import java.util.UUID;

public record InventoryCheckResponse(
        UUID id,
        String productId,
        Integer availableQuantity,
        Integer reservedQuantity,
        Instant updatedAt,
        boolean degraded,
        String message
) {
    public static InventoryCheckResponse available(InventoryClientResponse response) {
        return new InventoryCheckResponse(
                response.id(),
                response.productId(),
                response.availableQuantity(),
                response.reservedQuantity(),
                response.updatedAt(),
                false,
                null
        );
    }

    public static InventoryCheckResponse fallback(String productId, String message) {
        return new InventoryCheckResponse(
                null,
                productId,
                null,
                null,
                null,
                true,
                message
        );
    }
}
