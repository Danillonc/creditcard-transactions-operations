package com.creditcard.operations.domain.model;

import com.creditcard.operations.domain.exception.InvalidTransactionException;

import java.time.Instant;
import java.util.UUID;

public record CreditCardTransaction(
        UUID id,
        ClientId clientId,
        String merchantId,
        Money amount,
        Instant timestamp
) {

    public CreditCardTransaction {
        if (id == null) {
            throw new InvalidTransactionException("Transaction id must not be null");
        }
        if (clientId == null) {
            throw new InvalidTransactionException("Transaction clientId must not be null");
        }
        if (merchantId == null || merchantId.isBlank()) {
            throw new InvalidTransactionException("Transaction merchantId must not be null or blank");
        }
        if (amount == null || !amount.isPositive()) {
            throw new InvalidTransactionException("Transaction amount must be strictly greater than zero");
        }
        if (timestamp == null) {
            throw new InvalidTransactionException("Transaction timestamp must not be null");
        }
    }

    public long epochMinute() {
        return Math.floorDiv(timestamp.getEpochSecond(), 60L);
    }
}
