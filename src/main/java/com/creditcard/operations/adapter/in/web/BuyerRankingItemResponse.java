package com.creditcard.operations.adapter.in.web;

public record BuyerRankingItemResponse(
        int rank,
        String clientId,
        double totalAmount
) {
}
