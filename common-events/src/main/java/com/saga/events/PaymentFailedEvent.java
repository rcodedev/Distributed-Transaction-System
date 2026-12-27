package com.saga.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentFailedEvent(
        UUID orderId,
        String productId,
        int quantity,
        BigDecimal amount,
        String reason,
        Instant failedAt
) {
}
