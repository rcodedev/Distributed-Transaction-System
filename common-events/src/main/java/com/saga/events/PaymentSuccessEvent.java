package com.saga.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentSuccessEvent(
        UUID orderId,
        UUID paymentId,
        BigDecimal amount,
        Instant paidAt
) {
}
