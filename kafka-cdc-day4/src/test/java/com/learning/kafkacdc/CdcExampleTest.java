package com.learning.kafkacdc;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class CdcExampleTest {

    private static final String LOW = """
            {"before":{"id":101,"balance":50000},
             "after":{"id":101,"balance":5000},"op":"u"}
            """;
    private static final String HIGH = LOW.replace("\"balance\":5000}", "\"balance\":25000}");
    private static final String BOUNDARY = LOW.replace("\"balance\":5000}", "\"balance\":10000}");
    private static final String INSERT = LOW.replace("\"op\":\"u\"", "\"op\":\"c\"");
    private static final String DELETE = "{\"before\":{\"id\":101},\"after\":null,\"op\":\"d\"}";
    private static final String SNAPSHOT = LOW.replace("\"op\":\"u\"", "\"op\":\"r\"");
    private final CdcFilter filter = new CdcFilter(new ObjectMapper());

    @Test
    void filterUsesSameRuleForBothImplementations() {
        assertTrue(filter.isLowBalanceUpdate("{\"id\":101}", LOW));
        assertTrue(filter.isLowBalanceUpdate("{\"id\":101}", "{\"payload\":" + LOW + "}"));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", HIGH));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", BOUNDARY));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", INSERT));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", DELETE));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", SNAPSHOT));
        assertFalse(filter.isLowBalanceUpdate("{\"id\":101}", null));
        assertFalse(filter.isLowBalanceUpdate(null, LOW));
        assertThrows(IllegalArgumentException.class,
                () -> filter.isLowBalanceUpdate("{\"id\":101}", "{not-json"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void traditionalConsumerPublishesOnlyMatchingEvent() throws Exception {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send("low-balance-alerts-traditional", "{\"id\":101}", LOW))
                .thenReturn(CompletableFuture.completedFuture(null));
        TraditionalConsumer consumer = new TraditionalConsumer(template, filter);

        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 0, "{\"id\":101}", LOW));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 1, "{\"id\":101}", HIGH));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 2, "{\"id\":101}", BOUNDARY));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 3, "{\"id\":101}", INSERT));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 4, "{\"id\":101}", DELETE));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 5, "{\"id\":101}", SNAPSHOT));
        consumer.consume(new ConsumerRecord<>("banking.public.customer", 0, 6, "{\"id\":101}", null));

        verify(template).send("low-balance-alerts-traditional", "{\"id\":101}", LOW);
        verifyNoMoreInteractions(template);
    }

    @Test
    void streamsTopologyPublishesSameMatchingEvent() {
        StreamsBuilder builder = new StreamsBuilder();
        new CustomerStreamsConfig(filter).customerStream(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "cdc-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), props)) {
            var input = driver.createInputTopic("banking.public.customer",
                    new StringSerializer(), new StringSerializer());
            var output = driver.createOutputTopic("low-balance-alerts-streams",
                    new StringDeserializer(), new StringDeserializer());

            input.pipeInput("{\"id\":101}", LOW);
            input.pipeInput("{\"id\":101}", HIGH);
            input.pipeInput("{\"id\":101}", BOUNDARY);
            input.pipeInput("{\"id\":101}", INSERT);
            input.pipeInput("{\"id\":101}", DELETE);
            input.pipeInput("{\"id\":101}", SNAPSHOT);
            input.pipeInput("{\"id\":101}", null);

            var result = output.readKeyValue();
            assertEquals("{\"id\":101}", result.key);
            assertEquals(LOW, result.value);
            assertTrue(output.isEmpty());
        }
    }
}
