package com.creditcard.operations.adapter.out.redis;

import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisProcessedEventAdapterTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private RedisProcessedEventAdapter adapter;

    @BeforeEach
    void setUp() {
        Retry writeRetry = Retry.of("test-dedup-retry", RetryConfig.custom()
                .maxAttempts(3)
                .waitDuration(Duration.ofMillis(1))
                .retryExceptions(DataAccessException.class)
                .build());
        adapter = new RedisProcessedEventAdapter(redisTemplate, writeRetry);
    }

    @Test
    void shouldClaimNewEventAndRejectDuplicate() {
        UUID eventId = UUID.randomUUID();
        String key = RedisProcessedEventAdapter.dedupKey(eventId);
        Duration ttl = Duration.ofMinutes(65);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(key, "1", ttl)).thenReturn(true, false);

        assertThat(adapter.tryClaim(eventId, ttl)).isTrue();
        assertThat(adapter.tryClaim(eventId, ttl)).isFalse();
    }

    @Test
    void shouldRetryThreeTimesOnDedupFailureThenThrowRankingStoreUnavailableException() {
        UUID eventId = UUID.randomUUID();
        String key = RedisProcessedEventAdapter.dedupKey(eventId);
        Duration ttl = Duration.ofMinutes(65);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent(key, "1", ttl))
                .thenThrow(new QueryTimeoutException("Redis down"));

        assertThatThrownBy(() -> adapter.tryClaim(eventId, ttl))
                .isInstanceOf(RankingStoreUnavailableException.class);

        verify(valueOperations, times(3)).setIfAbsent(key, "1", ttl);
    }

    @Test
    void shouldSwallowErrorsDuringBestEffortRelease() {
        UUID eventId = UUID.randomUUID();
        when(redisTemplate.delete(RedisProcessedEventAdapter.dedupKey(eventId)))
                .thenThrow(new QueryTimeoutException("Redis still down"));

        assertThatCode(() -> adapter.release(eventId)).doesNotThrowAnyException();
    }
}
