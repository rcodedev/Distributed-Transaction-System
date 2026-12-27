package com.saga.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record InventoryReservedEvent(
        UUID orderId,
        String productId,
        int quantity,
        BigDecimal totalAmount,
        Instant reservedAt
) {
}
