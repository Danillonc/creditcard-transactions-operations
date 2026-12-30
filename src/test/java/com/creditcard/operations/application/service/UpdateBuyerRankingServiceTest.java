package com.creditcard.operations.application.service;

import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.application.port.out.ProcessedEventStorePort;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class UpdateBuyerRankingServiceTest {

    @Mock
    private BuyerRankingStorePort rankingStorePort;

    @Mock
    private ProcessedEventStorePort processedEventStorePort;

    private final Duration dedupTtl = Duration.ofMinutes(65);

    @Test
    void shouldClaimAndReleaseEventViaProcessedEventStorePort() {
        UpdateBuyerRankingService service = new UpdateBuyerRankingService(rankingStorePort, processedEventStorePort, dedupTtl);
        UUID eventId = UUID.randomUUID();
        when(processedEventStorePort.tryClaim(eventId, dedupTtl)).thenReturn(true);

        assertThat(service.claimEventIfUnprocessed(eventId)).isTrue();
        service.releaseClaimedEvent(eventId);

        verify(processedEventStorePort).tryClaim(eventId, dedupTtl);
        verify(processedEventStorePort).release(eventId);
    }

    @Test
    void shouldUpsertPositiveScoreAndEvictZeroScore() {
        UpdateBuyerRankingService service = new UpdateBuyerRankingService(rankingStorePort, processedEventStorePort, dedupTtl);
        ClientId clientId = new ClientId("cli-99");
        Money positiveTotal = Money.positive(new BigDecimal("420.00"));

        service.syncBuyerTotal(clientId, positiveTotal);
        service.syncBuyerTotal(clientId, Money.zero());

        verify(rankingStorePort).upsertScore(clientId, positiveTotal);
        verify(rankingStorePort).removeBuyer(clientId);
    }
}
