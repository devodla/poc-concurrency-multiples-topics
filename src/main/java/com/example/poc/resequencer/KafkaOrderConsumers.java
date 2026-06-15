package com.example.poc.resequencer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class KafkaOrderConsumers {
    private final OrderResequencerService resequencerService;
    private final ObjectMapper objectMapper;

    public KafkaOrderConsumers(OrderResequencerService resequencerService, ObjectMapper objectMapper) {
        this.resequencerService = resequencerService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "topic-a", concurrency = "2")
    public void consumeTopicA(@Payload String message) throws Exception {
        resequencerService.processKafkaMessage(objectMapper.readValue(message, OrderPayload.class));
    }

    @KafkaListener(topics = "topic-b", concurrency = "2")
    public void consumeTopicB(@Payload String message) throws Exception {
        resequencerService.processKafkaMessage(objectMapper.readValue(message, OrderPayload.class));
    }

    @KafkaListener(topics = "topic-c", concurrency = "2")
    public void consumeTopicC(@Payload String message) throws Exception {
        resequencerService.processKafkaMessage(objectMapper.readValue(message, OrderPayload.class));
    }
}
