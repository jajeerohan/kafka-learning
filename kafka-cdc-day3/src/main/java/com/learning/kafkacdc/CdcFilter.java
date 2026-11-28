package com.learning.kafkacdc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.springframework.stereotype.Component;

@Component
public class CdcFilter {

    private final ObjectMapper objectMapper;

    public CdcFilter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    // Both implementations use exactly the same business rule.
    public boolean isLowBalanceUpdate(String key, String json) {
        if (key == null || json == null) {
            return false; // Ignore missing keys and tombstones for this alert use case.
        }

        try {
            JsonNode root = objectMapper.readTree(json);
            if (root == null || !root.isObject()) {
                throw new IllegalArgumentException("Expected a CDC JSON object");
            }
            // Support both schema-less JSON and the schema/payload wrapper.
            JsonNode event = root.has("payload") ? root.path("payload") : root;
            if (!event.isObject() || !event.path("op").isTextual()) {
                throw new IllegalArgumentException("Missing CDC operation");
            }
            JsonNode balance = event.path("after").path("balance");

            return "u".equals(event.path("op").asText())
                    && balance.isNumber()
                    && balance.decimalValue().compareTo(new BigDecimal("10000")) < 0;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid CDC JSON", e);
        }
    }
}
