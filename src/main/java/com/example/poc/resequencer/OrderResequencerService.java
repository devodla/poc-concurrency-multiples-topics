package com.example.poc.resequencer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    private static final Logger log = LoggerFactory.getLogger(OrderResequencerService.class);

    private final StringRedisTemplate redisTemplate;
    private final SqsAsyncClient sqsAsyncClient;
    private final ObjectMapper objectMapper;

    @Value("${app.resequencer.window-duration-ms}")
    private long windowDurationMs;

    @Value("${sqs.queue-url}")
    private String sqsQueueUrl;

    public OrderResequencerService(StringRedisTemplate redisTemplate, SqsAsyncClient sqsAsyncClient,
            ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.sqsAsyncClient = sqsAsyncClient;
        this.objectMapper = objectMapper;
    }

    // Paso 1: Registro e ingesta en el buffer de Redis
    public void processKafkaMessage(OrderPayload payload) {
        String bufferKey = "order:buffer:" + payload.orderId();
        String timelineKey = "order:active-windows";

        try {
            String jsonPayload = objectMapper.writeValueAsString(payload);

            // Log de recepción en Kafka
            log.info(
                    "[KAFKA CONSUMER] Mensaje recibido de [{}] para Orden [{}]. Timestamp Lógico: {}. Guardando en Redis...",
                    payload.topicSource(), payload.orderId(), payload.eventTimestamp());

            redisTemplate.opsForZSet().add(bufferKey, jsonPayload, payload.eventTimestamp());

            long expireAt = System.currentTimeMillis() + windowDurationMs;
            redisTemplate.opsForZSet().add(timelineKey, payload.orderId(), expireAt);

        } catch (Exception e) {
            log.error("[CRITICAL] Error procesando mensaje de Kafka para orden: " + payload.orderId(), e);
            throw new RuntimeException(e);
        }
    }

    // Paso 2: Evaluación cronometrada y vaciado exclusivo hacia SQS FIFO
    @Scheduled(cron = "${app.resequencer.sweeper-cron}")
    public void sweepExpiredWindows() {
        String timelineKey = "order:active-windows";
        long now = System.currentTimeMillis();

        Set<String> expiredOrders = redisTemplate.opsForZSet().rangeByScore(timelineKey, 0, now);

        if (expiredOrders == null || expiredOrders.isEmpty()) {
            return; // No hay ventanas de tiempo vencidas que procesar
        }

        for (String orderId : expiredOrders) {
            String lockKey = "order:lock:" + orderId;
            String bufferKey = "order:buffer:" + orderId;
            String lockValue = UUID.randomUUID().toString();

            // Intentar adquirir el Lock Distribuido
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(lockKey, lockValue, 10, TimeUnit.SECONDS);

            if (Boolean.TRUE.equals(acquired)) {
                log.info(
                        "[SWEEPER] -> !!! ÉXITO !!! Esta instancia ha ganado el LOCK DISTRIBUIDO para la Orden [{}]. Iniciando secuenciación...",
                        orderId);

                try {
                    // Doble verificación (Pattern Double-Checked Locking distribuido)
                    Double currentScore = redisTemplate.opsForZSet().score(timelineKey, orderId);
                    if (currentScore == null || currentScore > now) {
                        log.info("[SWEEPER] La orden [{}] ya fue procesada por otra instancia. Liberando hilos.",
                                orderId);
                        continue;
                    }

                    // Extraer los mensajes garantizadamente ORDENADOS de Redis por su score
                    Set<String> sortedMessages = redisTemplate.opsForZSet().range(bufferKey, 0, -1);

                    if (sortedMessages != null && !sortedMessages.isEmpty()) {
                        log.info(
                                "[SWEEPER] Extrayendo {} mensajes ordenados crononológicamente desde Redis para la orden [{}]",
                                sortedMessages.size(), orderId);

                        int contadorSequence = 1;
                        for (String jsonMessage : sortedMessages) {
                            OrderPayload msg = objectMapper.readValue(jsonMessage, OrderPayload.class);

                            // LOG CRÍTICO: Demuestra el orden real de salida hacia SQS FIFO
                            log.info(
                                    "[SQS FIFO PRODUCER] Despachando mensaje #{}/{} de la orden [{}] -> Proveniente de: [{}], TS Lógico: {}",
                                    contadorSequence++, sortedMessages.size(), orderId, msg.topicSource(),
                                    msg.eventTimestamp());

                            SendMessageRequest sendRequest = SendMessageRequest.builder()
                                    .queueUrl(sqsQueueUrl)
                                    .messageBody(jsonMessage)
                                    .messageGroupId(orderId) // Mantiene la afinidad de secuencia en AWS
                                    .messageDeduplicationId(UUID.randomUUID().toString())
                                    .build();

                            // Bloqueo síncrono por mensaje para garantizar el orden físico de la petición
                            // de red
                            sqsAsyncClient.sendMessage(sendRequest).get(5, TimeUnit.SECONDS);
                        }
                    }

                    // Limpieza del estado atómico en Redis
                    redisTemplate.delete(bufferKey);
                    redisTemplate.opsForZSet().remove(timelineKey, orderId);
                    log.info("[SWEEPER] Vaciado y limpieza completada con éxito en Redis para la orden [{}].", orderId);

                } catch (Exception e) {
                    log.error("[CRITICAL] Fallo catastrófico durante el vaciado de la orden [" + orderId
                            + "] hacia SQS FIFO", e);
                } finally {
                    // Liberación segura del Lock
                    if (lockValue.equals(redisTemplate.opsForValue().get(lockKey))) {
                        redisTemplate.delete(lockKey);
                        log.info("[SWEEPER] Lock distribuido liberado para la orden [{}]", orderId);
                    }
                }
            } else {
                // Trazabilidad de concurrencia: otra instancia está trabajando esta orden en
                // este milisegundo
                log.debug("[SWEEPER] Lock denegado para orden [{}]. Otra instancia de ECS la está procesando.",
                        orderId);
            }
        }
    }
}