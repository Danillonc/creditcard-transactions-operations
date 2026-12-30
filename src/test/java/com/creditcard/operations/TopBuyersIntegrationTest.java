package com.creditcard.operations;

import com.creditcard.operations.adapter.in.web.TopBuyersResponse;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.client.RestClient;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TopBuyersIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private KafkaContainer kafkaContainer;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private StreamsBuilderFactoryBean streamsBuilderFactoryBean;

    @Value("${app.ranking.topic}")
    private String inputTopic;

    @Value("${app.ranking.dlt-topic}")
    private String dltTopic;

    @Value("${app.ranking.redis-key}")
    private String rankingKey;

    private RestClient restClient;

    @BeforeEach
    void setUp() {
        restClient = RestClient.builder()
                .baseUrl("http://localhost:" + port)
                .build();
        redisTemplate.delete(rankingKey);
    }

    @Test
    void shouldAggregateStreamIntoRedisAndServeTopBuyersAndRoutePoisonPillToDlt() throws Exception {
        waitUntilStreamsRunning();

        Instant now = Instant.now();
        UUID duplicateId = UUID.randomUUID();

        try (KafkaProducer<String, byte[]> producer = createProducer()) {
            // cli-alpha: 200.50 + 350.25 = 550.75 (plus duplicate 200.50 ignored)
            producer.send(record("cli-alpha", json(duplicateId, "cli-alpha", "mrc-1", "200.50", now))).get();
            producer.send(record("cli-alpha", json(duplicateId, "cli-alpha", "mrc-1", "200.50", now))).get();
            producer.send(record("cli-alpha", json(UUID.randomUUID(), "cli-alpha", "mrc-2", "350.25", now))).get();

            // cli-beta: 1200.00
            producer.send(record("cli-beta", json(UUID.randomUUID(), "cli-beta", "mrc-3", "1200.00", now))).get();

            // poison pill -> must arrive in transacoes-credito.DLT
            producer.send(record("cli-bad", "{broken-json".getBytes(StandardCharsets.UTF_8))).get();
            producer.flush();
        }

        TopBuyersResponse response = awaitRankingWithTwoBuyers();

        assertThat(response.windowMinutes()).isEqualTo(60);
        assertThat(response.totalReturned()).isEqualTo(2);
        assertThat(response.buyers()).hasSize(2);

        assertThat(response.buyers().get(0).rank()).isEqualTo(1);
        assertThat(response.buyers().get(0).clientId()).isEqualTo("cli-beta");
        assertThat(response.buyers().get(0).totalAmount()).isEqualTo(1200.00d);

        assertThat(response.buyers().get(1).rank()).isEqualTo(2);
        assertThat(response.buyers().get(1).clientId()).isEqualTo("cli-alpha");
        assertThat(response.buyers().get(1).totalAmount()).isEqualTo(550.75d);

        // Verify limit parameter works end-to-end
        TopBuyersResponse topOne = restClient.get()
                .uri("/top-compradores?limit=1")
                .retrieve()
                .body(TopBuyersResponse.class);
        assertThat(topOne).isNotNull();
        assertThat(topOne.totalReturned()).isEqualTo(1);
        assertThat(topOne.buyers().get(0).clientId()).isEqualTo("cli-beta");

        // Verify poison pill landed on DLT
        ConsumerRecord<String, byte[]> dltRecord = pollOneDltRecord();
        assertThat(dltRecord).isNotNull();
        assertThat(new String(dltRecord.value(), StandardCharsets.UTF_8)).isEqualTo("{broken-json");
        assertThat(dltRecord.headers().lastHeader("x-dlt-reason")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("x-dlt-reason").value(), StandardCharsets.UTF_8))
                .isEqualTo("poison_pill");
    }

    private void waitUntilStreamsRunning() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000L;
        while (System.currentTimeMillis() < deadline) {
            if (streamsBuilderFactoryBean.getKafkaStreams() != null
                    && streamsBuilderFactoryBean.getKafkaStreams().state().isRunningOrRebalancing()) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Kafka Streams did not reach RUNNING state within timeout");
    }

    private TopBuyersResponse awaitRankingWithTwoBuyers() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20_000L;
        TopBuyersResponse last = null;
        while (System.currentTimeMillis() < deadline) {
            last = restClient.get()
                    .uri("/top-compradores")
                    .retrieve()
                    .body(TopBuyersResponse.class);
            if (last != null
                    && last.totalReturned() == 2
                    && Double.compare(last.buyers().get(0).totalAmount(), 1200.00d) == 0
                    && Double.compare(last.buyers().get(1).totalAmount(), 550.75d) == 0) {
                return last;
            }
            Thread.sleep(250);
        }
        throw new AssertionError("Expected 2 aggregated buyers in Redis ranking, last response=" + last);
    }

    private ConsumerRecord<String, byte[]> pollOneDltRecord() {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class
        );
        try (Consumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(dltTopic));
            long deadline = System.currentTimeMillis() + 15_000L;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(500));
                if (!records.isEmpty()) {
                    return records.iterator().next();
                }
            }
        }
        return null;
    }

    private KafkaProducer<String, byte[]> createProducer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        ));
    }

    private ProducerRecord<String, byte[]> record(String key, byte[] payload) {
        return new ProducerRecord<>(inputTopic, key, payload);
    }

    private byte[] json(UUID id, String clientId, String merchantId, String amount, Instant timestamp) {
        String body = """
                {
                  "id": "%s",
                  "clientId": "%s",
                  "merchantId": "%s",
                  "amount": %s,
                  "timestamp": "%s"
                }
                """.formatted(id, clientId, merchantId, amount, timestamp);
        return body.getBytes(StandardCharsets.UTF_8);
    }
}
