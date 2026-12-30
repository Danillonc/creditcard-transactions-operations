package com.creditcard.operations.domain.model;

import com.creditcard.operations.domain.exception.InvalidTransactionException;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MoneyTest {

    @Test
    void shouldMaintainExactTwoDecimalScaleWithoutFloatingPointDrift() {
        Money first = Money.positive(new BigDecimal("0.1"));
        Money second = Money.positive(new BigDecimal("0.2"));

        Money sum = first.add(second);

        assertThat(sum.amount()).isEqualByComparingTo("0.30");
        assertThat(sum.toPlainString()).isEqualTo("0.30");
        assertThat(sum.toDouble()).isEqualTo(0.30d);
    }

    @Test
    void shouldRoundHalfUpToTwoDecimalPlaces() {
        Money money = Money.positive(new BigDecimal("10.555"));
        assertThat(money.amount()).isEqualByComparingTo("10.56");
    }

    @Test
    void shouldRejectNullZeroAndNegativeAmountsForPositiveFactory() {
        assertThatThrownBy(() -> Money.positive(null))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> Money.positive(BigDecimal.ZERO))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> Money.positive(new BigDecimal("-0.01")))
                .isInstanceOf(InvalidTransactionException.class);
        assertThatThrownBy(() -> Money.positive(new BigDecimal("0.001")))
                .isInstanceOf(InvalidTransactionException.class);
    }

    @Test
    void shouldClampSubtractOrZeroAtZero() {
        Money result = Money.of(new BigDecimal("5.00")).subtractOrZero(Money.of(new BigDecimal("10.00")));
        assertThat(result.isZero()).isTrue();
    }
}
