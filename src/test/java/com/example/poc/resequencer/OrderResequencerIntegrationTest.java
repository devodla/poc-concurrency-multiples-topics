package com.example.poc.resequencer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
public class OrderResequencerIntegrationTest {

    @Container
    public static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @Container
    public static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7.2-alpine"))
            .withExposedPorts(6379);

    @Container
    public static LocalStackContainer localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:4.2"))
            .withServices(LocalStackContainer.Service.SQS);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private SqsAsyncClient sqsAsyncClient;

    @Autowired
    private ObjectMapper objectMapper;

    private static String queueUrl;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("spring.cloud.aws.sqs.endpoint", () -> localstack.getEndpoint().toString());
        registry.add("spring.cloud.aws.credentials.access-key", localstack::getAccessKey);
        registry.add("spring.cloud.aws.credentials.secret-key", localstack::getSecretKey);
        registry.add("spring.cloud.aws.region.static", localstack::getRegion);
    }

    @BeforeAll
    static void setupAwsInfrastructure() throws Exception {
        localstack.execInContainer("awslocal", "sqs", "create-queue", 
                "--queue-name", "orders-delivery-queue.fifo", 
                "--attributes", "FifoQueue=true,ContentBasedDeduplication=true");
        queueUrl = localstack.getEndpoint().toString() + "/000000000000/orders-delivery-queue.fifo";
        System.setProperty("sqs.queue-url", queueUrl);
    }

    @Test
    public void verificarOrdenamientoCronologicoEstricto() throws Exception {
        String orderId = "PEDIDO-9999";

        OrderPayload msg1 = new OrderPayload(orderId, "topic-a", 172829210L, "Paso Inicial: Creacion");
        OrderPayload msg2 = new OrderPayload(orderId, "topic-b", 172829215L, "Paso Intermedio: Pago");
        OrderPayload msg3 = new OrderPayload(orderId, "topic-c", 172829220L, "Paso Final: Despacho");

        // ENVIO DESORDENADO
        kafkaTemplate.send("topic-c", objectMapper.writeValueAsString(msg3)).get();
        TimeUnit.MILLISECONDS.sleep(100);
        kafkaTemplate.send("topic-a", objectMapper.writeValueAsString(msg1)).get();
        TimeUnit.MILLISECONDS.sleep(100);
        kafkaTemplate.send("topic-b", objectMapper.writeValueAsString(msg2)).get();

        // Esperar a que la ventana expire
        TimeUnit.SECONDS.sleep(6);

        ReceiveMessageRequest receiveRequest = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(5)
                .waitTimeSeconds(5)
                .build();

        ReceiveMessageResponse response = sqsAsyncClient.receiveMessage(receiveRequest).get();
        List<Message> sqsMessages = response.messages();

        assertThat(sqsMessages).hasSize(3);

        List<OrderPayload> finalOrderedList = new ArrayList<>();
        for (Message message : sqsMessages) {
            finalOrderedList.add(objectMapper.readValue(message.body(), OrderPayload.class));
        }

        assertThat(finalOrderedList.get(0).topicSource()).isEqualTo("topic-a");
        assertThat(finalOrderedList.get(1).topicSource()).isEqualTo("topic-b");
        assertThat(finalOrderedList.get(2).topicSource()).isEqualTo("topic-c");
    }
}
