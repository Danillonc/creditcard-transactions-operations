package com.creditcard.operations.infrastructure.config;

import com.creditcard.operations.adapter.in.stream.RankingMetrics;
import com.creditcard.operations.adapter.out.redis.RedisBuyerRankingAdapter;
import com.creditcard.operations.adapter.out.redis.RedisProcessedEventAdapter;
import com.creditcard.operations.application.port.in.GetTopBuyersUseCase;
import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.application.port.out.ProcessedEventStorePort;
import com.creditcard.operations.application.service.GetTopBuyersService;
import com.creditcard.operations.application.service.UpdateBuyerRankingService;
import com.creditcard.operations.domain.model.RollingWindowPolicy;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Clock;
import java.time.Duration;

@Configuration
@EnableConfigurationProperties(RankingProperties.class)
public class ApplicationWiringConfig {

    @Bean
    public Clock utcClock() {
        return Clock.systemUTC();
    }

    @Bean
    public RollingWindowPolicy rollingWindowPolicy(RankingProperties properties) {
        return new RollingWindowPolicy(properties.windowMinutes(), properties.maxFutureSkewMinutes());
    }

    @Bean
    public BuyerRankingStorePort buyerRankingStorePort(
            StringRedisTemplate redisTemplate,
            RankingProperties properties,
            CircuitBreaker redisReadCircuitBreaker,
            Retry redisWriteRetry
    ) {
        return new RedisBuyerRankingAdapter(
                redisTemplate,
                properties.redisKey(),
                redisReadCircuitBreaker,
                redisWriteRetry
        );
    }

    @Bean
    public ProcessedEventStorePort processedEventStorePort(
            StringRedisTemplate redisTemplate,
            Retry redisWriteRetry
    ) {
        return new RedisProcessedEventAdapter(redisTemplate, redisWriteRetry);
    }

    @Bean
    public GetTopBuyersUseCase getTopBuyersUseCase(
            BuyerRankingStorePort buyerRankingStorePort,
            Clock utcClock,
            RankingProperties properties
    ) {
        return new GetTopBuyersService(
                buyerRankingStorePort,
                utcClock,
                properties.windowMinutes(),
                properties.maxResults()
        );
    }

    @Bean
    public UpdateBuyerRankingUseCase updateBuyerRankingUseCase(
            BuyerRankingStorePort buyerRankingStorePort,
            ProcessedEventStorePort processedEventStorePort,
            RankingProperties properties
    ) {
        return new UpdateBuyerRankingService(
                buyerRankingStorePort,
                processedEventStorePort,
                Duration.ofMinutes(properties.dedupTtlMinutes())
        );
    }

    @Bean
    public RankingMetrics rankingMetrics(MeterRegistry meterRegistry) {
        return new RankingMetrics(meterRegistry);
    }
}
