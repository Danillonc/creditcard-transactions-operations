package com.creditcard.operations.adapter.out.redis;

import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

public class RedisBuyerRankingAdapter implements BuyerRankingStorePort {

    private final StringRedisTemplate redisTemplate;
    private final String rankingKey;
    private final CircuitBreaker readCircuitBreaker;
    private final Retry writeRetry;

    public RedisBuyerRankingAdapter(
            StringRedisTemplate redisTemplate,
            String rankingKey,
            CircuitBreaker readCircuitBreaker,
            Retry writeRetry
    ) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "redisTemplate must not be null");
        this.rankingKey = Objects.requireNonNull(rankingKey, "rankingKey must not be null");
        this.readCircuitBreaker = Objects.requireNonNull(readCircuitBreaker, "readCircuitBreaker must not be null");
        this.writeRetry = Objects.requireNonNull(writeRetry, "writeRetry must not be null");
    }

    @Override
    public List<BuyerRankingEntry> findTopBuyers(int limit) {
        Supplier<List<BuyerRankingEntry>> decorated = CircuitBreaker.decorateSupplier(
                readCircuitBreaker,
                () -> queryTopBuyers(limit)
        );
        try {
            return decorated.get();
        } catch (CallNotPermittedException ex) {
            throw new RankingStoreUnavailableException("Ranking store circuit breaker is open", ex);
        } catch (DataAccessException ex) {
            throw new RankingStoreUnavailableException("Failed to read top buyers from ranking store", ex);
        }
    }

    @Override
    public void upsertScore(ClientId clientId, Money totalAmount) {
        Runnable decorated = Retry.decorateRunnable(
                writeRetry,
                () -> redisTemplate.opsForZSet().add(rankingKey, clientId.value(), totalAmount.toDouble())
        );
        try {
            decorated.run();
        } catch (DataAccessException ex) {
            throw new RankingStoreUnavailableException("Failed to update buyer score in ranking store", ex);
        }
    }

    @Override
    public void removeBuyer(ClientId clientId) {
        Runnable decorated = Retry.decorateRunnable(
                writeRetry,
                () -> redisTemplate.opsForZSet().remove(rankingKey, clientId.value())
        );
        try {
            decorated.run();
        } catch (DataAccessException ex) {
            throw new RankingStoreUnavailableException("Failed to evict buyer from ranking store", ex);
        }
    }

    private List<BuyerRankingEntry> queryTopBuyers(int limit) {
        Set<ZSetOperations.TypedTuple<String>> tuples =
                redisTemplate.opsForZSet().reverseRangeWithScores(rankingKey, 0L, limit - 1L);
        if (tuples == null || tuples.isEmpty()) {
            return List.of();
        }

        List<BuyerRankingEntry> entries = new ArrayList<>(tuples.size());
        int rank = 1;
        for (ZSetOperations.TypedTuple<String> tuple : tuples) {
            if (tuple.getValue() == null || tuple.getScore() == null || tuple.getScore() <= 0.0d) {
                continue;
            }
            entries.add(new BuyerRankingEntry(
                    rank++,
                    new ClientId(tuple.getValue()),
                    Money.of(BigDecimal.valueOf(tuple.getScore()))
            ));
        }
        return entries;
    }
}
