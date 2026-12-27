CREATE TABLE inventory (
    id VARCHAR(36) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    available_quantity INT NOT NULL,
    reserved_quantity INT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_inventory PRIMARY KEY (id),
    CONSTRAINT uk_inventory_product_id UNIQUE (product_id),
    CONSTRAINT chk_inventory_available_qty CHECK (available_quantity >= 0),
    CONSTRAINT chk_inventory_reserved_qty CHECK (reserved_quantity >= 0)
);
