package com.creditcard.operations.application.service;

import com.creditcard.operations.application.port.in.UpdateBuyerRankingUseCase;
import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.application.port.out.ProcessedEventStorePort;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

public class UpdateBuyerRankingService implements UpdateBuyerRankingUseCase {

    private final BuyerRankingStorePort rankingStorePort;
    private final ProcessedEventStorePort processedEventStorePort;
    private final Duration dedupTtl;

    public UpdateBuyerRankingService(
            BuyerRankingStorePort rankingStorePort,
            ProcessedEventStorePort processedEventStorePort,
            Duration dedupTtl
    ) {
        this.rankingStorePort = Objects.requireNonNull(rankingStorePort, "rankingStorePort must not be null");
        this.processedEventStorePort = Objects.requireNonNull(processedEventStorePort, "processedEventStorePort must not be null");
        this.dedupTtl = Objects.requireNonNull(dedupTtl, "dedupTtl must not be null");
    }

    @Override
    public boolean claimEventIfUnprocessed(UUID eventId) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        return processedEventStorePort.tryClaim(eventId, dedupTtl);
    }

    @Override
    public void releaseClaimedEvent(UUID eventId) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        processedEventStorePort.release(eventId);
    }

    @Override
    public void syncBuyerTotal(ClientId clientId, Money rollingTotal) {
        Objects.requireNonNull(clientId, "clientId must not be null");
        Objects.requireNonNull(rollingTotal, "rollingTotal must not be null");
        if (rollingTotal.isPositive()) {
            rankingStorePort.upsertScore(clientId, rollingTotal);
        } else {
            rankingStorePort.removeBuyer(clientId);
        }
    }
}
