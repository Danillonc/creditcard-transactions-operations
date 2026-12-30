package com.creditcard.operations.application.port.out;

import java.time.Duration;
import java.util.UUID;

public interface ProcessedEventStorePort {

    boolean tryClaim(UUID eventId, Duration ttl);

    void release(UUID eventId);
}
