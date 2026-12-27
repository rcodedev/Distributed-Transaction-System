package com.saga.inventory.exception;

public class InsufficientStockException extends RuntimeException {

    public InsufficientStockException(String productId, int requested, int available) {
        super("Insufficient stock for productId=" + productId + ": requested=" + requested + ", available=" + available);
    }
}
