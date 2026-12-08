package com.learning.kafkacdc;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration
@EnableKafkaStreams
public class CustomerStreamsConfig {

    private final CdcFilter cdcFilter;

    public CustomerStreamsConfig(CdcFilter cdcFilter) {
        this.cdcFilter = cdcFilter;
    }

    @Bean
    public KStream<String, String> customerStream(StreamsBuilder builder) {
        KStream<String, String> stream = builder.stream("banking.public.customer",
                Consumed.with(Serdes.String(), Serdes.String()));

        stream.filter(cdcFilter::isLowBalanceUpdate)
                .peek((key, value) -> System.out.println("Streams: forwarding matching event"))
                .to("low-balance-alerts-streams",
                        Produced.with(Serdes.String(), Serdes.String()));

        return stream;
    }
}
