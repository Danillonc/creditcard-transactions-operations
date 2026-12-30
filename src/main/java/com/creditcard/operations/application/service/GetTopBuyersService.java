package com.creditcard.operations.application.service;

import com.creditcard.operations.application.port.in.GetTopBuyersUseCase;
import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.domain.exception.InvalidRankingQueryException;
import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.TopBuyersSnapshot;

import java.time.Clock;
import java.util.List;
import java.util.Objects;

public class GetTopBuyersService implements GetTopBuyersUseCase {

    private final BuyerRankingStorePort rankingStorePort;
    private final Clock clock;
    private final int windowMinutes;
    private final int maxResults;

    public GetTopBuyersService(
            BuyerRankingStorePort rankingStorePort,
            Clock clock,
            int windowMinutes,
            int maxResults
    ) {
        this.rankingStorePort = Objects.requireNonNull(rankingStorePort, "rankingStorePort must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        if (windowMinutes <= 0) {
            throw new IllegalArgumentException("windowMinutes must be positive");
        }
        if (maxResults <= 0) {
            throw new IllegalArgumentException("maxResults must be positive");
        }
        this.windowMinutes = windowMinutes;
        this.maxResults = maxResults;
    }

    @Override
    public TopBuyersSnapshot getTopBuyers(int limit) {
        if (limit < 1 || limit > maxResults) {
            throw new InvalidRankingQueryException(
                    "Parameter 'limit' must be between 1 and " + maxResults
            );
        }
        List<BuyerRankingEntry> buyers = rankingStorePort.findTopBuyers(limit);
        return new TopBuyersSnapshot(windowMinutes, clock.instant(), buyers);
    }
}
