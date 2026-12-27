package com.saga.payment;

import com.saga.events.InventoryReservedEvent;
import com.saga.events.PaymentFailedEvent;
import com.saga.events.PaymentSuccessEvent;
import com.saga.events.SagaTopics;
import com.saga.payment.domain.Payment;
import com.saga.payment.domain.PaymentStatus;
import com.saga.payment.messaging.InventoryReservedConsumer;
import com.saga.payment.repository.PaymentRepository;
import com.saga.payment.repository.ProcessedEventRepository;
import com.saga.payment.service.PaymentService;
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
class PaymentServiceIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InventoryReservedConsumer inventoryReservedConsumer;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @MockitoBean
    private KafkaTemplate<String, Object> kafkaTemplate;

    @BeforeEach
    void setUp() {
        paymentRepository.deleteAll();
        processedEventRepository.deleteAll();

        when(kafkaTemplate.send(anyString(), anyString(), any()))
                .thenAnswer(invocation -> {
                    String topic = invocation.getArgument(0);
                    String key = invocation.getArgument(1);
                    Object payload = invocation.getArgument(2);
                    RecordMetadata metadata = new RecordMetadata(
                            new TopicPartition(topic, 0), 0L, 0, 0L, 0, 0
                    );
                    SendResult<String, Object> sendResult = new SendResult<>(
                            new ProducerRecord<>(topic, key, payload), metadata
                    );
                    return CompletableFuture.completedFuture(sendResult);
                });
    }

    @Test
    void paymentWithinLimitSavesSucceededAndPublishesPaymentSuccessEvent() {
        UUID orderId = UUID.randomUUID();
        InventoryReservedEvent event = new InventoryReservedEvent(
                orderId, "prod-202", 2, new BigDecimal("500.00"), Instant.now()
        );

        inventoryReservedConsumer.onInventoryReserved(event);

        Payment saved = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(saved.getAmount()).isEqualByComparingTo("500.00");
        assertThat(saved.getFailureReason()).isNull();
        assertThat(processedEventRepository.existsById(PaymentService.inventoryReservedEventId(event))).isTrue();

        ArgumentCaptor<PaymentSuccessEvent> captor = ArgumentCaptor.forClass(PaymentSuccessEvent.class);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.PAYMENT_SUCCESS), eq(orderId.toString()), captor.capture());
        verify(kafkaTemplate, never()).send(eq(SagaTopics.PAYMENT_FAILED), anyString(), any());

        PaymentSuccessEvent published = captor.getValue();
        assertThat(published.orderId()).isEqualTo(orderId);
        assertThat(published.paymentId()).isEqualTo(saved.getId());
        assertThat(published.amount()).isEqualByComparingTo("500.00");
        assertThat(published.paidAt()).isNotNull();
    }

    @Test
    void paymentAtExactLimitSucceeds() {
        UUID orderId = UUID.randomUUID();
        InventoryReservedEvent event = new InventoryReservedEvent(
                orderId, "prod-laptop", 1, new BigDecimal("10000.00"), Instant.now()
        );

        inventoryReservedConsumer.onInventoryReserved(event);

        Payment saved = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.PAYMENT_SUCCESS), eq(orderId.toString()), any(PaymentSuccessEvent.class));
        verify(kafkaTemplate, never()).send(eq(SagaTopics.PAYMENT_FAILED), anyString(), any());
    }

    @Test
    void paymentExceedingLimitSavesFailedAndPublishesPaymentFailedEvent() {
        UUID orderId = UUID.randomUUID();
        InventoryReservedEvent event = new InventoryReservedEvent(
                orderId, "prod-laptop", 5, new BigDecimal("15000.00"), Instant.now()
        );

        inventoryReservedConsumer.onInventoryReserved(event);

        Payment saved = paymentRepository.findByOrderId(orderId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(saved.getFailureReason()).contains("15000.00").contains("10000.00");
        assertThat(processedEventRepository.existsById(PaymentService.inventoryReservedEventId(event))).isTrue();

        ArgumentCaptor<PaymentFailedEvent> captor = ArgumentCaptor.forClass(PaymentFailedEvent.class);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.PAYMENT_FAILED), eq(orderId.toString()), captor.capture());
        verify(kafkaTemplate, never()).send(eq(SagaTopics.PAYMENT_SUCCESS), anyString(), any());

        PaymentFailedEvent published = captor.getValue();
        assertThat(published.orderId()).isEqualTo(orderId);
        assertThat(published.productId()).isEqualTo("prod-laptop");
        assertThat(published.quantity()).isEqualTo(5);
        assertThat(published.amount()).isEqualByComparingTo("15000.00");
        assertThat(published.reason()).contains("exceeds simulated limit");
        assertThat(published.failedAt()).isNotNull();
    }

    @Test
    void duplicateInventoryReservedEventIsIgnoredIdempotently() {
        UUID orderId = UUID.randomUUID();
        InventoryReservedEvent event = new InventoryReservedEvent(
                orderId, "prod-phone", 1, new BigDecimal("799.00"), Instant.now()
        );

        inventoryReservedConsumer.onInventoryReserved(event);
        inventoryReservedConsumer.onInventoryReserved(event);

        assertThat(paymentRepository.count()).isEqualTo(1);
        assertThat(processedEventRepository.count()).isEqualTo(1);
        verify(kafkaTemplate, times(1))
                .send(eq(SagaTopics.PAYMENT_SUCCESS), eq(orderId.toString()), any(PaymentSuccessEvent.class));
    }

    @Test
    void getPaymentByOrderIdHandlesFoundMissingAndMalformedUuid() throws Exception {
        UUID orderId = UUID.randomUUID();
        inventoryReservedConsumer.onInventoryReserved(new InventoryReservedEvent(
                orderId, "prod-202", 1, new BigDecimal("199.99"), Instant.now()
        ));

        mockMvc.perform(get("/payments/order/{orderId}", orderId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderId").value(orderId.toString()))
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.amount").value(199.99));

        UUID missingId = UUID.randomUUID();
        mockMvc.perform(get("/payments/order/{orderId}", missingId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));

        mockMvc.perform(get("/payments/order/not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }
}
