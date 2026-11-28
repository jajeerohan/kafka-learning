package com.learning.kafkacdc;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic customerCdcTopic() {
        return TopicBuilder.name("customer-cdc")
                .partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic traditionalOutputTopic() {
        return TopicBuilder.name("low-balance-alerts-traditional")
                .partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic streamsOutputTopic() {
        return TopicBuilder.name("low-balance-alerts-streams")
                .partitions(3).replicas(1).build();
    }
}
