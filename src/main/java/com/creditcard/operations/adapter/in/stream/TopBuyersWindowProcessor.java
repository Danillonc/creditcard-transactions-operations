package com.creditcard.operations.adapter.in.stream;

import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.domain.exception.InvalidTransactionException;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.CreditCardTransaction;
import com.creditcard.operations.domain.model.Money;
import com.creditcard.operations.domain.model.RollingWindowPolicy;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class TopBuyersWindowProcessor implements Processor<String, byte[], String, byte[]> {

    private static final Logger log = LoggerFactory.getLogger(TopBuyersWindowProcessor.class);

    public static final String CLIENT_MINUTE_BUCKETS_STORE = "client-minute-buckets";
    public static final String MINUTE_EXPIRATION_INDEX_STORE = "minute-expiration-index";

    public static final String DLT_REASON_POISON_PILL = "poison_pill";
    public static final String DLT_REASON_REDIS_UNAVAILABLE = "redis_unavailable";

    public static final String HEADER_DLT_REASON = "x-dlt-reason";
    public static final String HEADER_ORIGINAL_TOPIC = "x-dlt-original-topic";
    public static final String HEADER_ORIGINAL_PARTITION = "x-dlt-original-partition";
    public static final String HEADER_ORIGINAL_OFFSET = "x-dlt-original-offset";
    public static final String HEADER_DLT_TIMESTAMP = "x-dlt-timestamp";

    private final TransactionEventParser parser;
    private final RollingWindowPolicy windowPolicy;
    private final UpdateBuyerRankingUseCase updateBuyerRankingUseCase;
    private final RankingMetrics metrics;
    private final Duration punctuationInterval;

    private ProcessorContext<String, byte[]> context;
    private KeyValueStore<String, String> clientBucketsStore;
    private KeyValueStore<String, String> expirationIndexStore;

    public TopBuyersWindowProcessor(
            TransactionEventParser parser,
            RollingWindowPolicy windowPolicy,
            UpdateBuyerRankingUseCase updateBuyerRankingUseCase,
            RankingMetrics metrics,
            Duration punctuationInterval
    ) {
        this.parser = Objects.requireNonNull(parser, "parser must not be null");
        this.windowPolicy = Objects.requireNonNull(windowPolicy, "windowPolicy must not be null");
        this.updateBuyerRankingUseCase = Objects.requireNonNull(updateBuyerRankingUseCase, "updateBuyerRankingUseCase must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.punctuationInterval = Objects.requireNonNull(punctuationInterval, "punctuationInterval must not be null");
    }

    @Override
    public void init(ProcessorContext<String, byte[]> context) {
        this.context = context;
        this.clientBucketsStore = context.getStateStore(CLIENT_MINUTE_BUCKETS_STORE);
        this.expirationIndexStore = context.getStateStore(MINUTE_EXPIRATION_INDEX_STORE);
        context.schedule(punctuationInterval, PunctuationType.WALL_CLOCK_TIME, this::evictExpiredBuckets);
    }

    @Override
    public void process(Record<String, byte[]> record) {
        Instant now = Instant.ofEpochMilli(context.currentSystemTimeMs());

        CreditCardTransaction tx;
        try {
            tx = parser.parse(record.value());
        } catch (InvalidTransactionException ex) {
            logPoisonPill("schema_or_domain_validation_failed");
            forwardToDlt(record, DLT_REASON_POISON_PILL, now);
            return;
        }

        if (windowPolicy.isBeyondFutureSkew(tx.timestamp(), now)) {
            log.warn("Routing event to DLT due to future clock skew violation: eventId={}", tx.id());
            forwardToDlt(record, DLT_REASON_POISON_PILL, now);
            return;
        }

        if (windowPolicy.isExpired(tx.timestamp(), now)) {
            metrics.incrementLateDiscarded();
            return;
        }

        boolean claimed;
        try {
            claimed = updateBuyerRankingUseCase.claimEventIfUnprocessed(tx.id());
        } catch (RankingStoreUnavailableException ex) {
            log.warn("Ranking store unavailable during deduplication: eventId={}", tx.id());
            forwardToDlt(record, DLT_REASON_REDIS_UNAVAILABLE, now);
            return;
        }

        if (!claimed) {
            metrics.incrementDuplicate();
            return;
        }

        long bucketMinute = tx.epochMinute();
        String clientIdValue = tx.clientId().value();
        String bucketKey = BucketStoreKeys.clientBucketKey(clientIdValue, bucketMinute);
        String expKey = BucketStoreKeys.expirationIndexKey(bucketMinute, clientIdValue);

        String previousRaw = clientBucketsStore.get(bucketKey);
        Money previousBucket = previousRaw == null ? Money.zero() : Money.of(new BigDecimal(previousRaw));
        Money updatedBucket = previousBucket.add(tx.amount());

        clientBucketsStore.put(bucketKey, updatedBucket.toPlainString());
        if (previousRaw == null) {
            expirationIndexStore.put(expKey, "1");
        }

        long cutoffMinute = windowPolicy.cutoffEpochMinute(now);
        Money rollingTotal = sumActiveBuckets(clientIdValue, cutoffMinute);

        try {
            updateBuyerRankingUseCase.syncBuyerTotal(tx.clientId(), rollingTotal);
            metrics.incrementProcessed();
        } catch (RankingStoreUnavailableException ex) {
            rollbackBucketMutation(bucketKey, expKey, previousRaw);
            updateBuyerRankingUseCase.releaseClaimedEvent(tx.id());
            log.warn("Ranking store unavailable during materialization; rolled back state and routed to DLT: eventId={}", tx.id());
            forwardToDlt(record, DLT_REASON_REDIS_UNAVAILABLE, now);
        }
    }

    void evictExpiredBuckets(long punctuationTimestamp) {
        Instant now = Instant.ofEpochMilli(context.currentSystemTimeMs());
        long cutoffMinute = windowPolicy.cutoffEpochMinute(now);
        if (cutoffMinute <= 0) {
            return;
        }

        Map<String, List<ExpiredBucketRef>> expiredByClient = new LinkedHashMap<>();
        try (KeyValueIterator<String, String> iterator = expirationIndexStore.range(
                BucketStoreKeys.MIN_MINUTE_PREFIX,
                BucketStoreKeys.formatMinute(cutoffMinute)
        )) {
            while (iterator.hasNext()) {
                KeyValue<String, String> entry = iterator.next();
                long minute = BucketStoreKeys.parseMinuteFromExpirationKey(entry.key);
                if (minute >= cutoffMinute) {
                    break;
                }
                String clientId = BucketStoreKeys.parseClientIdFromExpirationKey(entry.key);
                expiredByClient.computeIfAbsent(clientId, ignored -> new ArrayList<>())
                        .add(new ExpiredBucketRef(entry.key, BucketStoreKeys.clientBucketKey(clientId, minute)));
            }
        }

        for (Map.Entry<String, List<ExpiredBucketRef>> clientEntry : expiredByClient.entrySet()) {
            String clientIdValue = clientEntry.getKey();
            Money remainingTotal = sumActiveBuckets(clientIdValue, cutoffMinute);
            try {
                updateBuyerRankingUseCase.syncBuyerTotal(new ClientId(clientIdValue), remainingTotal);
                for (ExpiredBucketRef ref : clientEntry.getValue()) {
                    clientBucketsStore.delete(ref.bucketKey());
                    expirationIndexStore.delete(ref.expirationIndexKey());
                }
                if (remainingTotal.isZero()) {
                    metrics.incrementClientsEvicted();
                }
            } catch (RankingStoreUnavailableException ex) {
                log.warn("Ranking store unavailable during periodic eviction; expired buckets retained for next tick");
            }
        }
    }

    private Money sumActiveBuckets(String clientIdValue, long cutoffMinute) {
        long lowerBound = Math.max(0L, cutoffMinute);
        String startKey = BucketStoreKeys.clientBucketKey(clientIdValue, lowerBound);
        String endKey = BucketStoreKeys.clientBucketMaxKey(clientIdValue);

        Money total = Money.zero();
        try (KeyValueIterator<String, String> iterator = clientBucketsStore.range(startKey, endKey)) {
            while (iterator.hasNext()) {
                KeyValue<String, String> entry = iterator.next();
                if (entry.value != null) {
                    total = total.add(Money.of(new BigDecimal(entry.value)));
                }
            }
        }
        return total;
    }

    private void rollbackBucketMutation(String bucketKey, String expKey, String previousRaw) {
        if (previousRaw == null) {
            clientBucketsStore.delete(bucketKey);
            expirationIndexStore.delete(expKey);
        } else {
            clientBucketsStore.put(bucketKey, previousRaw);
        }
    }

    private void forwardToDlt(Record<String, byte[]> originalRecord, String reason, Instant now) {
        metrics.incrementDlt(reason);
        Headers headers = new RecordHeaders(originalRecord.headers());
        replaceHeader(headers, HEADER_DLT_REASON, reason);
        replaceHeader(headers, HEADER_DLT_TIMESTAMP, now.toString());

        context.recordMetadata().ifPresent(metadata -> attachOriginMetadata(headers, metadata));

        Record<String, byte[]> dltRecord = new Record<>(
                originalRecord.key(),
                originalRecord.value(),
                originalRecord.timestamp(),
                headers
        );
        context.forward(dltRecord);
    }

    private void attachOriginMetadata(Headers headers, RecordMetadata metadata) {
        replaceHeader(headers, HEADER_ORIGINAL_TOPIC, metadata.topic());
        replaceHeader(headers, HEADER_ORIGINAL_PARTITION, Integer.toString(metadata.partition()));
        replaceHeader(headers, HEADER_ORIGINAL_OFFSET, Long.toString(metadata.offset()));
    }

    private void replaceHeader(Headers headers, String key, String value) {
        headers.remove(key);
        headers.add(key, value.getBytes(StandardCharsets.UTF_8));
    }

    private void logPoisonPill(String category) {
        context.recordMetadata().ifPresentOrElse(
                meta -> log.warn(
                        "Poison pill routed to DLT: category={}, topic={}, partition={}, offset={}",
                        category, meta.topic(), meta.partition(), meta.offset()
                ),
                () -> log.warn("Poison pill routed to DLT: category={}", category)
        );
    }

    private record ExpiredBucketRef(String expirationIndexKey, String bucketKey) {
    }
}
