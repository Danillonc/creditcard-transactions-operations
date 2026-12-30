package com.creditcard.operations.adapter.out.redis;

import com.creditcard.operations.application.port.out.ProcessedEventStorePort;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import io.github.resilience4j.retry.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

public class RedisProcessedEventAdapter implements ProcessedEventStorePort {

    private static final Logger log = LoggerFactory.getLogger(RedisProcessedEventAdapter.class);
    private static final String KEY_PREFIX = "ranking:dedup:event:";

    private final StringRedisTemplate redisTemplate;
    private final Retry writeRetry;

    public RedisProcessedEventAdapter(StringRedisTemplate redisTemplate, Retry writeRetry) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.writeRetry = Objects.requireNonNull(writeRetry, "writeRetry must not be null");
    }

    @Override
    public boolean tryClaim(UUID eventId, Duration ttl) {
        String key = dedupKey(eventId);
        Supplier<Boolean> decorated = Retry.decorateSupplier(
                writeRetry,
                () -> Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(key, "1", ttl))
        );
        try {
            return decorated.get();
        } catch (DataAccessException ex) {
            throw new RankingStoreUnavailableException("Failed to claim deduplication key in ranking store", ex);
        }
    }

    @Override
    public void release(UUID eventId) {
        try {
            redisTemplate.delete(dedupKey(eventId));
        } catch (DataAccessException ex) {
            log.warn("Best-effort deduplication key release failed for eventId={}", eventId);
        }
    }

    static String dedupKey(UUID eventId) {
        return KEY_PREFIX + eventId;
    }
}
