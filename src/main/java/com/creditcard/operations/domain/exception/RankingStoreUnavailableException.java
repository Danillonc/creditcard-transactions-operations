package com.creditcard.operations.domain.exception;

public class RankingStoreUnavailableException extends RuntimeException {

    public RankingStoreUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }

    public RankingStoreUnavailableException(String message) {
        super(message);
    }
}
