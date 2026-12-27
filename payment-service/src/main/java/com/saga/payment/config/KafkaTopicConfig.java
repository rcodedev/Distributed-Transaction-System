package com.saga.payment.config;

import com.saga.events.SagaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic paymentSuccessTopic() {
        return TopicBuilder.name(SagaTopics.PAYMENT_SUCCESS)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentFailedTopic() {
        return TopicBuilder.name(SagaTopics.PAYMENT_FAILED)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
