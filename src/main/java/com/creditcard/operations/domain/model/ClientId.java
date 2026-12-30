package com.creditcard.operations.domain.model;

import com.creditcard.operations.domain.exception.InvalidTransactionException;

public record ClientId(String value) {

    public ClientId {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0) {
            throw new InvalidTransactionException("clientId must not be null, blank, or contain control characters");
        }
    }
}
