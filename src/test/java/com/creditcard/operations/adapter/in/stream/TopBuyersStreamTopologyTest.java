package com.creditcard.operations.adapter.in.stream;

import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import com.creditcard.operations.domain.model.RollingWindowPolicy;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TopBuyersStreamTopologyTest {

    private static final String INPUT_TOPIC = "transacoes-credito";
    private static final String DLT_TOPIC = "transacoes-credito.DLT";
    private static final Instant BASE_TIME = Instant.parse("2026-12-30T10:00:00Z");

    private TopologyTestDriver testDriver;
    private TestInputTopic<String, byte[]> inputTopic;
    private TestOutputTopic<String, byte[]> dltTopic;
    private InMemoryRankingUseCase rankingUseCase;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = JsonMapper.builder().build();
        meterRegistry = new SimpleMeterRegistry();
        rankingUseCase = new InMemoryRankingUseCase();

        TopBuyersStreamTopology topologyFactory = new TopBuyersStreamTopology(
                INPUT_TOPIC,
                DLT_TOPIC,
                new TransactionEventParser(objectMapper),
                new TransactionTimestampExtractor(objectMapper),
                new RollingWindowPolicy(60, 5),
                rankingUseCase,
                new RankingMetrics(meterRegistry),
                Duration.ofMinutes(1)
        );

        StreamsBuilder builder = new StreamsBuilder();
        topologyFactory.build(builder);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-top-buyers-" + UUID.randomUUID());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");

        testDriver = new TopologyTestDriver(builder.build(), props, BASE_TIME);
        inputTopic = testDriver.createInputTopic(INPUT_TOPIC, Serdes.String().serializer(), Serdes.ByteArray().serializer());
        dltTopic = testDriver.createOutputTopic(DLT_TOPIC, Serdes.String().deserializer(), Serdes.ByteArray().deserializer());
    }

    @AfterEach
    void tearDown() {
        if (testDriver != null) {
            testDriver.close();
        }
    }

    @Test
    void shouldAggregateMultipleBucketsAndEvictPartiallyAndFullyAfter60Minutes() {
        // 10:00 -> cli-1 spends 100.10, cli-2 spends 500.00
        sendEvent("cli-1", UUID.randomUUID(), "mrc-1", "100.10", BASE_TIME);
        sendEvent("cli-2", UUID.randomUUID(), "mrc-2", "500.00", BASE_TIME);

        // Advance 20 minutes -> 10:20 -> cli-1 spends 200.20 (no new tx for cli-2)
        testDriver.advanceWallClockTime(Duration.ofMinutes(20));
        sendEvent("cli-1", UUID.randomUUID(), "mrc-3", "200.20", BASE_TIME.plus(Duration.ofMinutes(20)));

        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("300.30")));
        assertThat(rankingUseCase.scores.get("cli-2")).isEqualTo(Money.positive(new BigDecimal("500.00")));
        assertThat(dltTopic.isEmpty()).isTrue();

        // Advance 40 minutes -> 11:00 -> 10:00 bucket expires!
        // cli-1 drops from 300.30 -> 200.20; cli-2 drops to 0 and is evicted (ZREM)!
        testDriver.advanceWallClockTime(Duration.ofMinutes(40));

        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("200.20")));
        assertThat(rankingUseCase.scores).doesNotContainKey("cli-2");
        assertThat(meterRegistry.counter(RankingMetrics.CLIENTS_EVICTED).count()).isEqualTo(1.0d);

        // Advance another 20 minutes -> 11:20 -> 10:20 bucket expires -> cli-1 evicted!
        testDriver.advanceWallClockTime(Duration.ofMinutes(20));

        assertThat(rankingUseCase.scores).doesNotContainKey("cli-1");
        assertThat(meterRegistry.counter(RankingMetrics.CLIENTS_EVICTED).count()).isEqualTo(2.0d);
    }

    @Test
    void shouldDeduplicateEventsByTransactionId() {
        UUID txId = UUID.randomUUID();

        sendEvent("cli-1", txId, "mrc-1", "150.00", BASE_TIME);
        sendEvent("cli-1", txId, "mrc-1", "150.00", BASE_TIME);

        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("150.00")));
        assertThat(meterRegistry.counter(RankingMetrics.EVENTS_PROCESSED).count()).isEqualTo(1.0d);
        assertThat(meterRegistry.counter(RankingMetrics.EVENTS_DUPLICATE).count()).isEqualTo(1.0d);
        assertThat(dltTopic.isEmpty()).isTrue();
    }

    @Test
    void shouldDiscardLateEventsOlderThan60MinutesWithoutSendingToDlt() {
        Instant lateTimestamp = BASE_TIME.minus(Duration.ofMinutes(61));
        sendEvent("cli-late", UUID.randomUUID(), "mrc-1", "999.00", lateTimestamp);

        assertThat(rankingUseCase.scores).doesNotContainKey("cli-late");
        assertThat(dltTopic.isEmpty()).isTrue();
        assertThat(meterRegistry.counter(RankingMetrics.EVENTS_LATE_DISCARDED).count()).isEqualTo(1.0d);
    }

    @Test
    void shouldRoutePoisonPillsAndFutureSkewViolationsToDltWithDiagnosticHeaders() {
        // 1. Malformed JSON
        inputTopic.pipeInput("cli-bad", "{not-valid-json".getBytes(StandardCharsets.UTF_8));
        // 2. Non-positive amount
        sendEvent("cli-zero", UUID.randomUUID(), "mrc-1", "0.00", BASE_TIME);
        // 3. Future timestamp > 5 minutes skew
        sendEvent("cli-future", UUID.randomUUID(), "mrc-1", "50.00", BASE_TIME.plus(Duration.ofMinutes(6)));

        assertThat(rankingUseCase.scores).isEmpty();

        for (int i = 0; i < 3; i++) {
            TestRecord<String, byte[]> dltRecord = dltTopic.readRecord();
            assertThat(headerValue(dltRecord, TopBuyersWindowProcessor.HEADER_DLT_REASON))
                    .isEqualTo(TopBuyersWindowProcessor.DLT_REASON_POISON_PILL);
            assertThat(headerValue(dltRecord, TopBuyersWindowProcessor.HEADER_ORIGINAL_TOPIC))
                    .isEqualTo(INPUT_TOPIC);
            assertThat(headerValue(dltRecord, TopBuyersWindowProcessor.HEADER_DLT_TIMESTAMP)).isNotBlank();
        }
        assertThat(dltTopic.isEmpty()).isTrue();
        assertThat(meterRegistry.counter(RankingMetrics.EVENTS_DLT, "reason", "poison_pill").count()).isEqualTo(3.0d);
    }

    @Test
    void shouldRollbackRocksDbAndReleaseDedupKeyOnPersistentRedisFailureAndAllowReplay() {
        UUID txId = UUID.randomUUID();
        rankingUseCase.failSync = true;

        sendEvent("cli-1", txId, "mrc-1", "300.00", BASE_TIME);

        assertThat(rankingUseCase.scores).doesNotContainKey("cli-1");
        assertThat(rankingUseCase.claimedIds).doesNotContain(txId);

        TestRecord<String, byte[]> dltRecord = dltTopic.readRecord();
        assertThat(headerValue(dltRecord, TopBuyersWindowProcessor.HEADER_DLT_REASON))
                .isEqualTo(TopBuyersWindowProcessor.DLT_REASON_REDIS_UNAVAILABLE);
        assertThat(meterRegistry.counter(RankingMetrics.EVENTS_DLT, "reason", "redis_unavailable").count()).isEqualTo(1.0d);

        // Redis recovers -> replay exact same event id -> succeeds with exact 300.00 (no double count!)
        rankingUseCase.failSync = false;
        inputTopic.pipeInput(dltRecord.key(), dltRecord.value());

        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("300.00")));
        assertThat(dltTopic.isEmpty()).isTrue();
    }

    @Test
    void shouldRetainExpiredBucketsDuringPunctuatorRedisOutageAndEvictOnNextTick() {
        sendEvent("cli-1", UUID.randomUUID(), "mrc-1", "450.00", BASE_TIME);
        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("450.00")));

        // Redis goes down right before expiration
        rankingUseCase.failSync = true;
        testDriver.advanceWallClockTime(Duration.ofMinutes(60));
        assertThat(rankingUseCase.scores.get("cli-1")).isEqualTo(Money.positive(new BigDecimal("450.00")));

        // Redis recovers -> next 1-minute tick successfully evicts cli-1
        rankingUseCase.failSync = false;
        testDriver.advanceWallClockTime(Duration.ofMinutes(1));
        assertThat(rankingUseCase.scores).doesNotContainKey("cli-1");
        assertThat(meterRegistry.counter(RankingMetrics.CLIENTS_EVICTED).count()).isEqualTo(1.0d);
    }

    @Test
    void shouldAcceptBrazilOffsetTimestampAndExtractEventTime() {
        // BASE_TIME = 2026-12-30T10:00:00Z == 2026-12-30T07:00:00-03:00 (America/Sao_Paulo)
        String json = """
                {
                  "id": "%s",
                  "clientId": "cli-br",
                  "merchantId": "mrc-10",
                  "amount": 125.50,
                  "timestamp": "2026-12-30T07:00:00-03:00"
                }
                """.formatted(UUID.randomUUID());

        ObjectMapper objectMapper = JsonMapper.builder().build();
        TransactionTimestampExtractor extractor = new TransactionTimestampExtractor(objectMapper);
        org.apache.kafka.clients.consumer.ConsumerRecord<Object, Object> consumerRecord =
                new org.apache.kafka.clients.consumer.ConsumerRecord<>(
                        INPUT_TOPIC, 0, 0L, "cli-br", json.getBytes(StandardCharsets.UTF_8)
                );
        assertThat(extractor.extract(consumerRecord, 0L)).isEqualTo(BASE_TIME.toEpochMilli());

        inputTopic.pipeInput("cli-br", json.getBytes(StandardCharsets.UTF_8), BASE_TIME);
        assertThat(rankingUseCase.scores.get("cli-br")).isEqualTo(Money.positive(new BigDecimal("125.50")));
        assertThat(dltTopic.isEmpty()).isTrue();
    }

    private void sendEvent(String clientId, UUID id, String merchantId, String amount, Instant timestamp) {
        String json = """
                {
                  "id": "%s",
                  "clientId": "%s",
                  "merchantId": "%s",
                  "amount": %s,
                  "timestamp": "%s"
                }
                """.formatted(id, clientId, merchantId, amount, timestamp);
        inputTopic.pipeInput(clientId, json.getBytes(StandardCharsets.UTF_8), timestamp);
    }

    private String headerValue(TestRecord<String, byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static class InMemoryRankingUseCase implements UpdateBuyerRankingUseCase {
        final Map<String, Money> scores = new HashMap<>();
        final Set<UUID> claimedIds = new HashSet<>();
        boolean failSync = false;

        @Override
        public boolean claimEventIfUnprocessed(UUID eventId) {
            return claimedIds.add(eventId);
        }

        @Override
        public void releaseClaimedEvent(UUID eventId) {
            claimedIds.remove(eventId);
        }

        @Override
        public void syncBuyerTotal(ClientId clientId, Money rollingTotal) {
            if (failSync) {
                throw new RankingStoreUnavailableException("Simulated Redis outage");
            }
            if (rollingTotal.isPositive()) {
                scores.put(clientId.value(), rollingTotal);
            } else {
                scores.remove(clientId.value());
            }
        }
    }
}
