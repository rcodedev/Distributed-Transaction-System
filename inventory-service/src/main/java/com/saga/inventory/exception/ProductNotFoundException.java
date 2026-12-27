package com.saga.inventory.exception;

public class ProductNotFoundException extends RuntimeException {

    public ProductNotFoundException(String productId) {
        super("Inventory not found for productId: " + productId);
    }
}
