package com.creditcard.operations.domain.model;

import java.time.Duration;
import java.time.Instant;

public record RollingWindowPolicy(int windowMinutes, int maxFutureSkewMinutes) {

    public RollingWindowPolicy {
        if (windowMinutes <= 0) {
            throw new IllegalArgumentException("windowMinutes must be positive");
        }
        if (maxFutureSkewMinutes < 0) {
            throw new IllegalArgumentException("maxFutureSkewMinutes must not be negative");
        }
    }

    public long cutoffEpochMinute(Instant referenceNow) {
        long currentMinute = Math.floorDiv(referenceNow.getEpochSecond(), 60L);
        return currentMinute - (windowMinutes - 1L);
    }

    public boolean isExpired(Instant eventTimestamp, Instant referenceNow) {
        long eventMinute = Math.floorDiv(eventTimestamp.getEpochSecond(), 60L);
        return eventMinute < cutoffEpochMinute(referenceNow);
    }

    public boolean isBeyondFutureSkew(Instant eventTimestamp, Instant referenceNow) {
        Instant maxAllowed = referenceNow.plus(Duration.ofMinutes(maxFutureSkewMinutes));
        return eventTimestamp.isAfter(maxAllowed);
    }
}
