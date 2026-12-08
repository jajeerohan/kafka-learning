package com.learning.kafkacdc;

import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class TraditionalConsumer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final CdcFilter cdcFilter;

    public TraditionalConsumer(KafkaTemplate<String, String> kafkaTemplate,
                               CdcFilter cdcFilter) {
        this.kafkaTemplate = kafkaTemplate;
        this.cdcFilter = cdcFilter;
    }

    @KafkaListener(topics = "banking.public.customer", groupId = "customer-cdc-traditional")
    public void consume(ConsumerRecord<String, String> record)
            throws ExecutionException, InterruptedException {

        if (cdcFilter.isLowBalanceUpdate(record.key(), record.value())) {
            // Wait for Kafka acknowledgement before returning successfully.
            // With RECORD ack mode, Spring can then commit the input offset.
            kafkaTemplate.send("low-balance-alerts-traditional",
                    record.key(), record.value()).get();

            System.out.printf("Traditional: forwarded partition=%d, offset=%d%n",
                    record.partition(), record.offset());
        }
    }
}
