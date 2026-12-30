package com.creditcard.operations.application.service;

import com.creditcard.operations.application.port.out.BuyerRankingStorePort;
import com.creditcard.operations.domain.exception.InvalidRankingQueryException;
import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import com.creditcard.operations.domain.model.TopBuyersSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class GetTopBuyersServiceTest {

    @Mock
    private BuyerRankingStorePort rankingStorePort;

    private final Clock fixedClock = Clock.fixed(Instant.parse("2026-12-30T18:45:00Z"), ZoneOffset.UTC);

    @Test
    void shouldReturnSnapshotWithEntriesAndGeneratedTimestamp() {
        GetTopBuyersService service = new GetTopBuyersService(rankingStorePort, fixedClock, 60, 1000);
        List<BuyerRankingEntry> entries = List.of(
                new BuyerRankingEntry(1, new ClientId("cli-1"), Money.positive(new BigDecimal("1500.50"))),
                new BuyerRankingEntry(2, new ClientId("cli-2"), Money.positive(new BigDecimal("980.00")))
        );
        when(rankingStorePort.findTopBuyers(10)).thenReturn(entries);

        TopBuyersSnapshot snapshot = service.getTopBuyers(10);

        assertThat(snapshot.windowMinutes()).isEqualTo(60);
        assertThat(snapshot.generatedAt()).isEqualTo(Instant.parse("2026-12-30T18:45:00Z"));
        assertThat(snapshot.totalReturned()).isEqualTo(2);
        assertThat(snapshot.buyers()).containsExactlyElementsOf(entries);
    }

    @Test
    void shouldRejectOutOfBoundsLimitWithoutCallingStore() {
        GetTopBuyersService service = new GetTopBuyersService(rankingStorePort, fixedClock, 60, 1000);

        assertThatThrownBy(() -> service.getTopBuyers(0))
                .isInstanceOf(InvalidRankingQueryException.class);
        assertThatThrownBy(() -> service.getTopBuyers(1001))
                .isInstanceOf(InvalidRankingQueryException.class);

        verifyNoInteractions(rankingStorePort);
    }
}
