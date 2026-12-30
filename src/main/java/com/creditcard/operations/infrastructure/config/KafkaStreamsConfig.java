package com.creditcard.operations.infrastructure.config;

import com.creditcard.operations.adapter.in.stream.RankingMetrics;
import com.creditcard.operations.adapter.in.stream.TopBuyersStreamTopology;
import com.creditcard.operations.adapter.in.stream.TransactionEventParser;
import com.creditcard.operations.adapter.in.stream.TransactionTimestampExtractor;
import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.domain.model.RollingWindowPolicy;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.config.TopicBuilder;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;

@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaStreamsConfig.class);

    @Bean
    public TransactionEventParser transactionEventParser(ObjectMapper objectMapper) {
        return new TransactionEventParser(objectMapper);
    }

    @Bean
    public TransactionTimestampExtractor transactionTimestampExtractor(ObjectMapper objectMapper) {
        return new TransactionTimestampExtractor(objectMapper);
    }

    @Bean
    public TopBuyersStreamTopology topBuyersStreamTopology(
            RankingProperties properties,
            TransactionEventParser parser,
            TransactionTimestampExtractor timestampExtractor,
            RollingWindowPolicy windowPolicy,
            UpdateBuyerRankingUseCase updateBuyerRankingUseCase,
            RankingMetrics rankingMetrics
    ) {
        return new TopBuyersStreamTopology(
                properties.topic(),
                properties.dltTopic(),
                parser,
                timestampExtractor,
                windowPolicy,
                updateBuyerRankingUseCase,
                rankingMetrics,
                Duration.ofSeconds(properties.punctuationIntervalSeconds())
        );
    }

    @Bean
    public KStream<String, byte[]> topBuyersKStream(
            StreamsBuilder streamsBuilder,
            TopBuyersStreamTopology topBuyersStreamTopology
    ) {
        return topBuyersStreamTopology.build(streamsBuilder);
    }

    @Bean
    public StreamsBuilderFactoryBeanConfigurer kafkaStreamsUncaughtExceptionCustomizer() {
        return factoryBean -> factoryBean.setStreamsUncaughtExceptionHandler(exception -> {
            log.error("Uncaught exception in Kafka Streams thread; replacing stream thread", exception);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
    }

    @Bean
    public NewTopic transactionsInputTopic(RankingProperties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transactionsDltTopic(RankingProperties properties) {
        return TopicBuilder.name(properties.dltTopic())
                .partitions(3)
                .replicas(1)
                .build();
    }
}
