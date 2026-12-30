package com.creditcard.operations.domain.model;

import com.creditcard.operations.domain.exception.InvalidTransactionException;

import java.math.BigDecimal;
import java.math.RoundingMode;

public record Money(BigDecimal amount) {

    private static final int SCALE = 2;
    private static final Money ZERO = new Money(BigDecimal.ZERO.setScale(SCALE, RoundingMode.HALF_UP));

    public Money {
        if (amount == null) {
            throw new InvalidTransactionException("Amount must not be null");
        }
        if (amount.compareTo(BigDecimal.ZERO) < 0) {
            throw new InvalidTransactionException("Amount must not be negative");
        }
        amount = amount.setScale(SCALE, RoundingMode.HALF_UP);
    }

    public static Money zero() {
        return ZERO;
    }

    public static Money of(BigDecimal amount) {
        return new Money(amount);
    }

    public static Money positive(BigDecimal amount) {
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new InvalidTransactionException("Transaction amount must be strictly greater than zero");
        }
        Money money = new Money(amount);
        if (!money.isPositive()) {
            throw new InvalidTransactionException("Transaction amount must be strictly greater than zero after rounding");
        }
        return money;
    }

    public Money add(Money other) {
        if (other == null) {
            throw new InvalidTransactionException("Operand must not be null");
        }
        return new Money(this.amount.add(other.amount));
    }

    public Money subtractOrZero(Money other) {
        if (other == null) {
            throw new InvalidTransactionException("Operand must not be null");
        }
        BigDecimal result = this.amount.subtract(other.amount);
        if (result.compareTo(BigDecimal.ZERO) <= 0) {
            return ZERO;
        }
        return new Money(result);
    }

    public boolean isPositive() {
        return this.amount.compareTo(BigDecimal.ZERO) > 0;
    }

    public boolean isZero() {
        return this.amount.compareTo(BigDecimal.ZERO) == 0;
    }

    public double toDouble() {
        return this.amount.doubleValue();
    }

    public String toPlainString() {
        return this.amount.toPlainString();
    }
}
