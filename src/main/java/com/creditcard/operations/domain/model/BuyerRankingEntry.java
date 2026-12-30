package com.creditcard.operations.domain.model;

import java.util.Objects;

public record BuyerRankingEntry(int rank, ClientId clientId, Money totalAmount) {

    public BuyerRankingEntry {
        if (rank < 1) {
            throw new IllegalArgumentException("Rank must be >= 1");
        }
        Objects.requireNonNull(clientId, "clientId must not be null");
        Objects.requireNonNull(totalAmount, "totalAmount must not be null");
    }
}
