package com.creditcard.operations.adapter.in.web;

import java.time.Instant;
import java.util.List;

public record TopBuyersResponse(
        int windowMinutes,
        Instant generatedAt,
        int totalReturned,
        List<BuyerRankingItemResponse> buyers
) {
}
