package com.saga.inventory;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.OrderCreatedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.events.SagaTopics;
import com.saga.inventory.domain.InventoryItem;
import com.saga.inventory.exception.InsufficientStockException;
import com.saga.inventory.exception.ProductNotFoundException;
import com.saga.inventory.messaging.OrderCreatedConsumer;
import com.saga.inventory.messaging.PaymentFailedConsumer;
import com.saga.inventory.repository.InventoryRepository;
import com.saga.inventory.repository.ProcessedEventRepository;
import com.saga.inventory.service.InventoryService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class InventoryServiceIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderCreatedConsumer orderCreatedConsumer;

    @Autowired
    private PaymentFailedConsumer paymentFailedConsumer;

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private InventoryRepository inventoryRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @MockitoBean
    private KafkaTemplate<String, InventoryReservedEvent> kafkaTemplate;

    @BeforeEach
    void setUp() {
        processedEventRepository.deleteAll();
        inventoryRepository.deleteAll();
        inventoryRepository.save(new InventoryItem(
                UUID.randomUUID(), "prod-202", 50, 0, Instant.now()
        ));

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition(SagaTopics.INVENTORY_RESERVED, 0), 0L, 0, 0L, 0, 0
        );
        when(kafkaTemplate.send(anyString(), anyString(), any(InventoryReservedEvent.class)))
                .thenAnswer(invocation -> {
                    String topic = invocation.getArgument(0);
                    String key = invocation.getArgument(1);
                    InventoryReservedEvent payload = invocation.getArgument(2);
                    SendResult<String, InventoryReservedEvent> sendResult = new SendResult<>(
                            new ProducerRecord<>(topic, key, payload), metadata
                    );
                    return CompletableFuture.completedFuture(sendResult);
                });
    }

    @Test
    void reserveStockDeductsInventoryRecordsProcessedEventAndPublishesReservedEvent() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, "cust-1", "prod-202", 5, new BigDecimal("250.00"), Instant.now()
        );

        orderCreatedConsumer.onOrderCreated(event);

        InventoryItem updated = inventoryRepository.findByProductId("prod-202").orElseThrow();
        assertThat(updated.getAvailableQuantity()).isEqualTo(45);
        assertThat(updated.getReservedQuantity()).isEqualTo(5);

        String eventId = InventoryService.orderCreatedEventId(event);
        assertThat(processedEventRepository.existsById(eventId)).isTrue();

        ArgumentCaptor<InventoryReservedEvent> captor = ArgumentCaptor.forClass(InventoryReservedEvent.class);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.INVENTORY_RESERVED), eq(orderId.toString()), captor.capture());

        InventoryReservedEvent published = captor.getValue();
        assertThat(published.orderId()).isEqualTo(orderId);
        assertThat(published.productId()).isEqualTo("prod-202");
        assertThat(published.quantity()).isEqualTo(5);
        assertThat(published.totalAmount()).isEqualByComparingTo("250.00");
        assertThat(published.reservedAt()).isNotNull();
    }

    @Test
    void duplicateOrderCreatedEventIsIgnoredIdempotently() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, "cust-1", "prod-202", 7, new BigDecimal("350.00"), Instant.now()
        );

        orderCreatedConsumer.onOrderCreated(event);
        orderCreatedConsumer.onOrderCreated(event);

        InventoryItem updated = inventoryRepository.findByProductId("prod-202").orElseThrow();
        assertThat(updated.getAvailableQuantity()).isEqualTo(43);
        assertThat(updated.getReservedQuantity()).isEqualTo(7);
        assertThat(processedEventRepository.count()).isEqualTo(1);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.INVENTORY_RESERVED), eq(orderId.toString()), any(InventoryReservedEvent.class));
    }

    @Test
    void insufficientStockRollsBackAndDoesNotPublishEvent() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, "cust-1", "prod-202", 99, new BigDecimal("990.00"), Instant.now()
        );

        assertThatThrownBy(() -> inventoryService.reserveStock(event))
                .isInstanceOf(InsufficientStockException.class);

        InventoryItem unchanged = inventoryRepository.findByProductId("prod-202").orElseThrow();
        assertThat(unchanged.getAvailableQuantity()).isEqualTo(50);
        assertThat(unchanged.getReservedQuantity()).isZero();
        assertThat(processedEventRepository.existsById(InventoryService.orderCreatedEventId(event))).isFalse();
        verify(kafkaTemplate, never()).send(anyString(), anyString(), any(InventoryReservedEvent.class));
    }

    @Test
    void unknownProductThrowsNotFoundAndDoesNotRecordEvent() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, "cust-1", "prod-missing", 1, new BigDecimal("10.00"), Instant.now()
        );

        assertThatThrownBy(() -> inventoryService.reserveStock(event))
                .isInstanceOf(ProductNotFoundException.class);

        assertThat(processedEventRepository.existsById(InventoryService.orderCreatedEventId(event))).isFalse();
        verify(kafkaTemplate, never()).send(anyString(), anyString(), any(InventoryReservedEvent.class));
    }

    @Test
    void getInventoryEndpointReturnsStockOrNotFound() throws Exception {
        mockMvc.perform(get("/inventory/prod-202"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value("prod-202"))
                .andExpect(jsonPath("$.availableQuantity").value(50))
                .andExpect(jsonPath("$.reservedQuantity").value(0));

        mockMvc.perform(get("/inventory/prod-missing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"));
    }

    @Test
    void paymentFailedEventCompensatesReservedStockIdempotently() {
        UUID orderId = UUID.randomUUID();
        orderCreatedConsumer.onOrderCreated(new OrderCreatedEvent(
                orderId, "cust-1", "prod-202", 6, new BigDecimal("15000.00"), Instant.now()
        ));

        InventoryItem afterReserve = inventoryRepository.findByProductId("prod-202").orElseThrow();
        assertThat(afterReserve.getAvailableQuantity()).isEqualTo(44);
        assertThat(afterReserve.getReservedQuantity()).isEqualTo(6);

        PaymentFailedEvent failedEvent = new PaymentFailedEvent(
                orderId, "prod-202", 6, new BigDecimal("15000.00"),
                "Payment declined: exceeds limit", Instant.now()
        );
        paymentFailedConsumer.onPaymentFailed(failedEvent);
        paymentFailedConsumer.onPaymentFailed(failedEvent);

        InventoryItem afterCompensation = inventoryRepository.findByProductId("prod-202").orElseThrow();
        assertThat(afterCompensation.getAvailableQuantity()).isEqualTo(50);
        assertThat(afterCompensation.getReservedQuantity()).isZero();
        assertThat(processedEventRepository.existsById(InventoryService.paymentFailedEventId(failedEvent))).isTrue();
    }

    @Test
    void paymentFailedEventForUnknownProductDoesNotRecordProcessedEvent() {
        PaymentFailedEvent failedEvent = new PaymentFailedEvent(
                UUID.randomUUID(), "prod-missing", 2, new BigDecimal("200.00"),
                "Payment declined", Instant.now()
        );

        assertThatThrownBy(() -> inventoryService.releaseStock(failedEvent))
                .isInstanceOf(ProductNotFoundException.class);
        assertThat(processedEventRepository.existsById(InventoryService.paymentFailedEventId(failedEvent))).isFalse();
    }
}
