package com.saga.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.saga.events.OrderCreatedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.events.SagaTopics;
import com.saga.order.client.InventoryClient;
import com.saga.order.domain.Order;
import com.saga.order.domain.OrderStatus;
import com.saga.order.dto.CreateOrderRequest;
import com.saga.order.dto.InventoryClientResponse;
import com.saga.order.messaging.PaymentOutcomeConsumer;
import com.saga.order.repository.OrderRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OrderControllerIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private PaymentOutcomeConsumer paymentOutcomeConsumer;

    @MockitoBean
    private KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    @MockitoBean
    private InventoryClient inventoryClient;

    @BeforeEach
    void setUp() {
        orderRepository.deleteAll();
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition(SagaTopics.ORDER_CREATED, 0), 0L, 0, 0L, 0, 0
        );
        when(kafkaTemplate.send(anyString(), anyString(), any(OrderCreatedEvent.class)))
                .thenAnswer(invocation -> {
                    String topic = invocation.getArgument(0);
                    String key = invocation.getArgument(1);
                    OrderCreatedEvent payload = invocation.getArgument(2);
                    SendResult<String, OrderCreatedEvent> sendResult = new SendResult<>(
                            new ProducerRecord<>(topic, key, payload), metadata
                    );
                    return CompletableFuture.completedFuture(sendResult);
                });
    }

    @Test
    void createOrderSavesAsPendingAndPublishesOrderCreatedEvent() throws Exception {
        CreateOrderRequest request = new CreateOrderRequest(
                "cust-101",
                "prod-202",
                3,
                new BigDecimal("149.99")
        );

        MvcResult result = mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.customerId").value("cust-101"))
                .andExpect(jsonPath("$.productId").value("prod-202"))
                .andExpect(jsonPath("$.quantity").value(3))
                .andExpect(jsonPath("$.totalAmount").value(149.99))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();

        UUID createdId = UUID.fromString(
                objectMapper.readTree(result.getResponse().getContentAsString()).get("id").asText()
        );

        Order saved = orderRepository.findById(createdId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(saved.getCustomerId()).isEqualTo("cust-101");
        assertThat(saved.getProductId()).isEqualTo("prod-202");
        assertThat(saved.getQuantity()).isEqualTo(3);
        assertThat(saved.getTotalAmount()).isEqualByComparingTo("149.99");

        ArgumentCaptor<OrderCreatedEvent> eventCaptor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(kafkaTemplate).send(eq(SagaTopics.ORDER_CREATED), eq(createdId.toString()), eventCaptor.capture());
        OrderCreatedEvent event = eventCaptor.getValue();
        assertThat(event.orderId()).isEqualTo(createdId);
        assertThat(event.customerId()).isEqualTo("cust-101");
        assertThat(event.productId()).isEqualTo("prod-202");
        assertThat(event.quantity()).isEqualTo(3);
        assertThat(event.totalAmount()).isEqualByComparingTo("149.99");
        assertThat(event.createdAt()).isNotNull();

        mockMvc.perform(get("/orders/{orderId}", createdId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(createdId.toString()))
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void createOrderWithInvalidPayloadReturnsBadRequestWithFieldErrors() throws Exception {
        CreateOrderRequest invalidRequest = new CreateOrderRequest(
                "",
                "",
                0,
                new BigDecimal("-5.00")
        );

        mockMvc.perform(post("/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalidRequest)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.message").value("Validation failed"))
                .andExpect(jsonPath("$.fieldErrors.customerId").exists())
                .andExpect(jsonPath("$.fieldErrors.productId").exists())
                .andExpect(jsonPath("$.fieldErrors.quantity").exists())
                .andExpect(jsonPath("$.fieldErrors.totalAmount").exists());
    }

    @Test
    void getMissingOrderReturnsNotFound() throws Exception {
        UUID missingId = UUID.randomUUID();

        mockMvc.perform(get("/orders/{orderId}", missingId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.error").value("Not Found"))
                .andExpect(jsonPath("$.message").value("Order not found with id: " + missingId));
    }

    @Test
    void getOrderWithMalformedUuidReturnsBadRequest() throws Exception {
        mockMvc.perform(get("/orders/not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.error").value("Bad Request"));
    }

    @Test
    void paymentSuccessEventConfirmsOrderAndIgnoresSubsequentFailure() {
        Order order = orderRepository.save(Order.createPending(
                "cust-201", "prod-202", 2, new BigDecimal("100.00")
        ));

        paymentOutcomeConsumer.onPaymentSuccess(new PaymentSuccessEvent(
                order.getId(), UUID.randomUUID(), new BigDecimal("100.00"), Instant.now()
        ));

        Order confirmed = orderRepository.findById(order.getId()).orElseThrow();
        assertThat(confirmed.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(confirmed.getFailureReason()).isNull();

        paymentOutcomeConsumer.onPaymentFailed(new PaymentFailedEvent(
                order.getId(), "prod-202", 2, new BigDecimal("100.00"), "Late failure", Instant.now()
        ));

        Order stillConfirmed = orderRepository.findById(order.getId()).orElseThrow();
        assertThat(stillConfirmed.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(stillConfirmed.getFailureReason()).isNull();
    }

    @Test
    void paymentFailedEventCancelsOrderWithReason() {
        Order order = orderRepository.save(Order.createPending(
                "cust-202", "prod-laptop", 5, new BigDecimal("15000.00")
        ));

        paymentOutcomeConsumer.onPaymentFailed(new PaymentFailedEvent(
                order.getId(), "prod-laptop", 5, new BigDecimal("15000.00"),
                "Payment declined: amount 15000.00 exceeds simulated limit 10000.00", Instant.now()
        ));

        Order cancelled = orderRepository.findById(order.getId()).orElseThrow();
        assertThat(cancelled.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(cancelled.getFailureReason()).contains("15000.00");
    }

    @Test
    void checkInventoryReturnsLiveResponseFromFeignClient() throws Exception {
        UUID inventoryId = UUID.randomUUID();
        when(inventoryClient.getInventory("prod-202")).thenReturn(new InventoryClientResponse(
                inventoryId, "prod-202", 42, 8, Instant.now()
        ));

        mockMvc.perform(get("/orders/inventory/prod-202"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value("prod-202"))
                .andExpect(jsonPath("$.availableQuantity").value(42))
                .andExpect(jsonPath("$.reservedQuantity").value(8))
                .andExpect(jsonPath("$.degraded").value(false));
    }

    @Test
    void checkInventoryTriggersCircuitBreakerFallbackWhenInventoryServiceFails() throws Exception {
        when(inventoryClient.getInventory("prod-down"))
                .thenThrow(new RuntimeException("INVENTORY-SERVICE unavailable"));

        mockMvc.perform(get("/orders/inventory/prod-down"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value("prod-down"))
                .andExpect(jsonPath("$.degraded").value(true))
                .andExpect(jsonPath("$.availableQuantity").doesNotExist())
                .andExpect(jsonPath("$.message").value("Inventory service is temporarily unavailable; please retry later"));
    }
}
