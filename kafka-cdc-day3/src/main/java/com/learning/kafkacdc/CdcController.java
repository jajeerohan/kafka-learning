package com.learning.kafkacdc;

import java.util.concurrent.CompletableFuture;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/cdc")
public class CdcController {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public CdcController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // Mock Debezium: publish the raw JSON with the customer ID as key.
    @PostMapping(value = "/customer/{id}", consumes = "application/json")
    public CompletableFuture<String> publish(@PathVariable("id") String id,
                                             @RequestBody String event) {
        return kafkaTemplate.send("customer-cdc", id, event)
                .thenApply(result -> {
                    var metadata = result.getRecordMetadata();
                    return "Published: topic=" + metadata.topic()
                            + ", partition=" + metadata.partition()
                            + ", offset=" + metadata.offset();
                });
    }

    // Only for experimenting with a real Kafka null value (tombstone).
    @PostMapping("/customer/{id}/tombstone")
    public CompletableFuture<String> publishTombstone(@PathVariable("id") String id) {
        return kafkaTemplate.send("customer-cdc", id, null)
                .thenApply(result -> "Tombstone published at offset "
                        + result.getRecordMetadata().offset());
    }
}
