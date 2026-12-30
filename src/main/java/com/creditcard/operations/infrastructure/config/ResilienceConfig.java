package com.creditcard.operations.infrastructure.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;

import java.time.Duration;

@Configuration
public class ResilienceConfig {

    public static final String REDIS_READ_CIRCUIT_BREAKER = "redis-ranking-read";
    public static final String REDIS_WRITE_RETRY = "redis-ranking-write";

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50.0f)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .permittedNumberOfCallsInHalfOpenState(3)
                .recordExceptions(DataAccessException.class)
                .build();
        return CircuitBreakerRegistry.of(config);
    }

    @Bean
    public CircuitBreaker redisReadCircuitBreaker(CircuitBreakerRegistry registry) {
        return registry.circuitBreaker(REDIS_READ_CIRCUIT_BREAKER);
    }

    @Bean
    public RetryRegistry retryRegistry() {
        RetryConfig config = RetryConfig.custom()
                .maxAttempts(3)
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(
                        Duration.ofMillis(200),
                        2.0,
                        0.2
                ))
                .retryExceptions(DataAccessException.class)
                .build();
        return RetryRegistry.of(config);
    }

    @Bean
    public Retry redisWriteRetry(RetryRegistry registry) {
        return registry.retry(REDIS_WRITE_RETRY);
    }
}
