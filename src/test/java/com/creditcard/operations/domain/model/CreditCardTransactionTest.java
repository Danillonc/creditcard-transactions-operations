package com.creditcard.operations.domain.model;

import com.creditcard.operations.domain.exception.InvalidTransactionException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreditCardTransactionTest {

    @Test
    void shouldCreateValidTransactionAndComputeEpochMinute() {
        Instant ts = Instant.parse("2026-12-30T15:30:45Z");
        CreditCardTransaction tx = new CreditCardTransaction(
                UUID.randomUUID(),
                new ClientId("cli-123"),
                "mrc-456",
                Money.positive(new BigDecimal("199.90")),
                ts
        );

        assertThat(tx.epochMinute()).isEqualTo(ts.getEpochSecond() / 60L);
    }

    @Test
    void shouldRejectBlankMerchantIdOrZeroAmountOrControlCharClientId() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-30T15:30:00Z");

        assertThatThrownBy(() -> new ClientId("cli\u0000bad"))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> new CreditCardTransaction(id, new ClientId("cli-1"), " ", Money.positive(BigDecimal.TEN), now))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> new CreditCardTransaction(id, new ClientId("cli-1"), "mrc-1", Money.zero(), now))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> new CreditCardTransaction(null, new ClientId("cli-1"), "mrc-1", Money.positive(BigDecimal.TEN), now))
                .isInstanceOf(InvalidTransactionException.class);
    }
}
