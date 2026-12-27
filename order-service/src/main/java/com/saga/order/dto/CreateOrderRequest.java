package com.saga.order.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank(message = "customerId is required")
        @Size(max = 100, message = "customerId must not exceed 100 characters")
        String customerId,

        @NotBlank(message = "productId is required")
        @Size(max = 100, message = "productId must not exceed 100 characters")
        String productId,

        @Min(value = 1, message = "quantity must be at least 1")
        int quantity,

        @NotNull(message = "totalAmount is required")
        @DecimalMin(value = "0.01", message = "totalAmount must be greater than 0")
        BigDecimal totalAmount
) {
}
