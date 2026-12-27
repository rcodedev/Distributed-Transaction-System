CREATE TABLE processed_events (
    event_id VARCHAR(100) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    order_id VARCHAR(36) NOT NULL,
    processed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT pk_processed_events PRIMARY KEY (event_id)
);

CREATE INDEX idx_processed_events_order_id ON processed_events (order_id);
