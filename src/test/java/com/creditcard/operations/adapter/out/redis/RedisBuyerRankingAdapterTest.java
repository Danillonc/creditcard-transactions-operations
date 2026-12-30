package com.creditcard.operations.adapter.out.redis;

import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.DefaultTypedTuple;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisBuyerRankingAdapterTest {

    private static final String RANKING_KEY = "ranking:top-buyers:60m";

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ZSetOperations<String, String> zSetOperations;

    private CircuitBreaker readCircuitBreaker;
    private Retry writeRetry;
    private RedisBuyerRankingAdapter adapter;

    @BeforeEach
    void setUp() {
        when(redisTemplate.opsForZSet()).thenReturn(zSetOperations);

        readCircuitBreaker = CircuitBreaker.of("test-read-cb", CircuitBreakerConfig.custom()
                .slidingWindowSize(4)
                .minimumNumberOfCalls(2)
                .failureRateThreshold(50.0f)
                .waitDurationInOpenState(Duration.ofSeconds(30))
                .recordExceptions(DataAccessException.class)
                .build());

        writeRetry = Retry.of("test-write-retry", RetryConfig.custom()
                .maxAttempts(3)
                .waitDuration(Duration.ofMillis(1))
                .retryExceptions(DataAccessException.class)
                .build());

        adapter = new RedisBuyerRankingAdapter(redisTemplate, RANKING_KEY, readCircuitBreaker, writeRetry);
    }

    @Test
    void shouldReturnOrderedBuyerEntriesFromRedisZSet() {
        Set<ZSetOperations.TypedTuple<String>> tuples = new LinkedHashSet<>();
        tuples.add(new DefaultTypedTuple<>("cli-top", 1500.50d));
        tuples.add(new DefaultTypedTuple<>("cli-second", 820.25d));
        when(zSetOperations.reverseRangeWithScores(RANKING_KEY, 0L, 9L)).thenReturn(tuples);

        List<BuyerRankingEntry> result = adapter.findTopBuyers(10);

        assertThat(result).containsExactly(
                new BuyerRankingEntry(1, new ClientId("cli-top"), Money.positive(new BigDecimal("1500.50"))),
                new BuyerRankingEntry(2, new ClientId("cli-second"), Money.positive(new BigDecimal("820.25")))
        );
    }

    @Test
    void shouldOpenCircuitBreakerAfterThresholdAndFailFastWithoutCallingRedis() {
        when(zSetOperations.reverseRangeWithScores(RANKING_KEY, 0L, 9L))
                .thenThrow(new QueryTimeoutException("Redis timeout"));

        assertThatThrownBy(() -> adapter.findTopBuyers(10))
                .isInstanceOf(RankingStoreUnavailableException.class);
        assertThatThrownBy(() -> adapter.findTopBuyers(10))
                .isInstanceOf(RankingStoreUnavailableException.class);

        assertThat(readCircuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        assertThatThrownBy(() -> adapter.findTopBuyers(10))
                .isInstanceOf(RankingStoreUnavailableException.class)
                .hasMessageContaining("circuit breaker is open");

        verify(zSetOperations, times(2)).reverseRangeWithScores(RANKING_KEY, 0L, 9L);
    }

    @Test
    void shouldRetryThreeTimesOnWriteFailureThenThrowRankingStoreUnavailableException() {
        when(zSetOperations.add(RANKING_KEY, "cli-1", 500.00d))
                .thenThrow(new QueryTimeoutException("Transient timeout"));

        assertThatThrownBy(() -> adapter.upsertScore(new ClientId("cli-1"), Money.positive(new BigDecimal("500.00"))))
                .isInstanceOf(RankingStoreUnavailableException.class);

        verify(zSetOperations, times(3)).add(RANKING_KEY, "cli-1", 500.00d);
    }

    @Test
    void shouldSucceedOnRetryWhenTransientRedisFailureRecovers() {
        when(zSetOperations.remove(RANKING_KEY, "cli-1"))
                .thenThrow(new QueryTimeoutException("Transient timeout"))
                .thenReturn(1L);

        adapter.removeBuyer(new ClientId("cli-1"));

        verify(zSetOperations, times(2)).remove(RANKING_KEY, "cli-1");
    }
}
