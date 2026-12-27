package com.saga.inventory.service;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.OrderCreatedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.inventory.domain.InventoryItem;
import com.saga.inventory.domain.ProcessedEvent;
import com.saga.inventory.dto.InventoryResponse;
import com.saga.inventory.exception.ProductNotFoundException;
import com.saga.inventory.messaging.InventoryEventPublisher;
import com.saga.inventory.repository.InventoryRepository;
import com.saga.inventory.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);
    private static final String ORDER_CREATED_EVENT_TYPE = "OrderCreatedEvent";
    private static final String PAYMENT_FAILED_EVENT_TYPE = "PaymentFailedEvent";

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final InventoryEventPublisher inventoryEventPublisher;

    public InventoryService(InventoryRepository inventoryRepository,
                            ProcessedEventRepository processedEventRepository,
                            InventoryEventPublisher inventoryEventPublisher) {
        this.inventoryRepository = inventoryRepository;
        this.processedEventRepository = processedEventRepository;
        this.inventoryEventPublisher = inventoryEventPublisher;
    }

    public static String orderCreatedEventId(OrderCreatedEvent event) {
        return "ORDER_CREATED:" + event.orderId();
    }

    public static String paymentFailedEventId(PaymentFailedEvent event) {
        return "PAYMENT_FAILED:" + event.orderId();
    }

    @Transactional
    public boolean reserveStock(OrderCreatedEvent event) {
        String eventId = orderCreatedEventId(event);
        if (processedEventRepository.existsById(eventId)) {
            log.info("Event {} already processed; ignoring duplicate deduction", eventId);
            return false;
        }

        InventoryItem item = inventoryRepository.findByProductId(event.productId())
                .orElseThrow(() -> new ProductNotFoundException(event.productId()));

        item.reserve(event.quantity());

        Instant now = Instant.now();
        ProcessedEvent processedEvent = new ProcessedEvent(eventId, ORDER_CREATED_EVENT_TYPE, event.orderId(), now);
        processedEventRepository.saveAndFlush(processedEvent);
        inventoryRepository.save(item);

        InventoryReservedEvent reservedEvent = new InventoryReservedEvent(
                event.orderId(),
                event.productId(),
                event.quantity(),
                event.totalAmount(),
                now
        );
        inventoryEventPublisher.publishInventoryReserved(reservedEvent);
        return true;
    }

    @Transactional
    public boolean releaseStock(PaymentFailedEvent event) {
        String eventId = paymentFailedEventId(event);
        if (processedEventRepository.existsById(eventId)) {
            log.info("Compensation event {} already processed; ignoring duplicate release", eventId);
            return false;
        }

        InventoryItem item = inventoryRepository.findByProductId(event.productId())
                .orElseThrow(() -> new ProductNotFoundException(event.productId()));

        item.release(event.quantity());

        Instant now = Instant.now();
        ProcessedEvent processedEvent = new ProcessedEvent(eventId, PAYMENT_FAILED_EVENT_TYPE, event.orderId(), now);
        processedEventRepository.saveAndFlush(processedEvent);
        inventoryRepository.save(item);

        log.info("Compensated inventory for orderId={} productId={} releasedQty={} availableQty={} reservedQty={}",
                event.orderId(), event.productId(), event.quantity(),
                item.getAvailableQuantity(), item.getReservedQuantity());
        return true;
    }

    @Transactional(readOnly = true)
    public InventoryResponse getInventory(String productId) {
        InventoryItem item = inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new ProductNotFoundException(productId));
        return InventoryResponse.from(item);
    }

    @Transactional(readOnly = true)
    public List<InventoryResponse> getAllInventory() {
        return inventoryRepository.findAll().stream()
                .map(InventoryResponse::from)
                .toList();
    }
}
