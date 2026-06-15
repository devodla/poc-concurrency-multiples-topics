package com.example.poc.resequencer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class OrderResequencerService {
    private final StringRedisTemplate redisTemplate;
    private final SqsAsyncClient sqsAsyncClient;
    private final ObjectMapper objectMapper;
    
    @Value("${app.resequencer.window-duration-ms}")
    private long windowDurationMs;
    
    @Value("${sqs.queue-url}")
    private String sqsQueueUrl;

    public OrderResequencerService(StringRedisTemplate redisTemplate, SqsAsyncClient sqsAsyncClient, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.sqsAsyncClient = sqsAsyncClient;
        this.objectMapper = objectMapper;
    }

    public void processKafkaMessage(OrderPayload payload) {
        String bufferKey = "order:buffer:" + payload.orderId();
        String timelineKey = "order:active-windows";
        try {
            String jsonPayload = objectMapper.writeValueAsString(payload);
            redisTemplate.opsForZSet().add(bufferKey, jsonPayload, payload.eventTimestamp());
            long expireAt = System.currentTimeMillis() + windowDurationMs;
            redisTemplate.opsForZSet().add(timelineKey, payload.orderId(), expireAt);
        } catch (Exception e) {
            throw new RuntimeException("Error persistiendo buffer en Redis", e);
        }
    }

    @Scheduled(cron = "${app.resequencer.sweeper-cron}")
    public void sweepExpiredWindows() {
        String timelineKey = "order:active-windows";
        long now = System.currentTimeMillis();
        Set<String> expiredOrders = redisTemplate.opsForZSet().rangeByScore(timelineKey, 0, now);
        
        if (expiredOrders == null || expiredOrders.isEmpty()) return;

        for (String orderId : expiredOrders) {
            String lockKey = "order:lock:" + orderId;
            String bufferKey = "order:buffer:" + orderId;
            String lockValue = UUID.randomUUID().toString();
            
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(lockKey, lockValue, 10, TimeUnit.SECONDS);
            
            if (Boolean.TRUE.equals(acquired)) {
                try {
                    Double currentScore = redisTemplate.opsForZSet().score(timelineKey, orderId);
                    if (currentScore == null || currentScore > now) continue;

                    Set<String> sortedMessages = redisTemplate.opsForZSet().range(bufferKey, 0, -1);
                    
                    if (sortedMessages != null) {
                        for (String jsonMessage : sortedMessages) {
                            SendMessageRequest sendRequest = SendMessageRequest.builder()
                                    .queueUrl(sqsQueueUrl)
                                    .messageBody(jsonMessage)
                                    .messageGroupId(orderId)
                                    .messageDeduplicationId(UUID.randomUUID().toString())
                                    .build();
                            sqsAsyncClient.sendMessage(sendRequest).get(5, TimeUnit.SECONDS);
                        }
                    }
                    redisTemplate.delete(bufferKey);
                    redisTemplate.opsForZSet().remove(timelineKey, orderId);
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    if (lockValue.equals(redisTemplate.opsForValue().get(lockKey))) {
                        redisTemplate.delete(lockKey);
                    }
                }
            }
        }
    }
}
