package com.saga.order.config;

import com.saga.events.SagaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder.name(SagaTopics.ORDER_CREATED)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
