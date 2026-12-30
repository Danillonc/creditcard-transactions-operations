package com.creditcard.operations.domain.model;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

public record TopBuyersSnapshot(
        int windowMinutes,
        Instant generatedAt,
        List<BuyerRankingEntry> buyers
) {

    public TopBuyersSnapshot {
        if (windowMinutes <= 0) {
            throw new IllegalArgumentException("windowMinutes must be positive");
        }
        Objects.requireNonNull(generatedAt, "generatedAt must not be null");
        Objects.requireNonNull(buyers, "buyers must not be null");
        buyers = List.copyOf(buyers);
    }

    public int totalReturned() {
        return buyers.size();
    }
}
