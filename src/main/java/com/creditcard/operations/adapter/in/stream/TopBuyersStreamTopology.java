package com.creditcard.operations.adapter.in.stream;

import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.domain.model.RollingWindowPolicy;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.Objects;

public class TopBuyersStreamTopology {

    private final String inputTopic;
    private final String dltTopic;
    private final TransactionEventParser parser;
    private final TransactionTimestampExtractor timestampExtractor;
    private final RollingWindowPolicy windowPolicy;
    private final UpdateBuyerRankingUseCase updateBuyerRankingUseCase;
    private final RankingMetrics metrics;
    private final Duration punctuationInterval;

    public TopBuyersStreamTopology(
            String inputTopic,
            String dltTopic,
            TransactionEventParser parser,
            TransactionTimestampExtractor timestampExtractor,
            RollingWindowPolicy windowPolicy,
            UpdateBuyerRankingUseCase updateBuyerRankingUseCase,
            RankingMetrics metrics,
            Duration punctuationInterval
    ) {
        this.inputTopic = Objects.requireNonNull(inputTopic, "inputTopic must not be null");
        this.dltTopic = Objects.requireNonNull(dltTopic, "dltTopic must not be null");
        this.parser = Objects.requireNonNull(parser, "parser must not be null");
        this.timestampExtractor = Objects.requireNonNull(timestampExtractor, "timestampExtractor must not be null");
        this.windowPolicy = Objects.requireNonNull(windowPolicy, "windowPolicy must not be null");
        this.updateBuyerRankingUseCase = Objects.requireNonNull(updateBuyerRankingUseCase, "updateBuyerRankingUseCase must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.punctuationInterval = Objects.requireNonNull(punctuationInterval, "punctuationInterval must not be null");
    }

    public KStream<String, byte[]> build(StreamsBuilder streamsBuilder) {
        streamsBuilder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(TopBuyersWindowProcessor.CLIENT_MINUTE_BUCKETS_STORE),
                        Serdes.String(),
                        Serdes.String()
                )
        );
        streamsBuilder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(TopBuyersWindowProcessor.MINUTE_EXPIRATION_INDEX_STORE),
                        Serdes.String(),
                        Serdes.String()
                )
        );

        KStream<String, byte[]> dltStream = streamsBuilder
                .stream(
                        inputTopic,
                        Consumed.with(Serdes.String(), Serdes.ByteArray())
                                .withTimestampExtractor(timestampExtractor)
                )
                .process(
                        () -> new TopBuyersWindowProcessor(
                                parser,
                                windowPolicy,
                                updateBuyerRankingUseCase,
                                metrics,
                                punctuationInterval
                        ),
                        TopBuyersWindowProcessor.CLIENT_MINUTE_BUCKETS_STORE,
                        TopBuyersWindowProcessor.MINUTE_EXPIRATION_INDEX_STORE
                );

        dltStream.to(dltTopic, Produced.with(Serdes.String(), Serdes.ByteArray()));
        return dltStream;
    }
}
