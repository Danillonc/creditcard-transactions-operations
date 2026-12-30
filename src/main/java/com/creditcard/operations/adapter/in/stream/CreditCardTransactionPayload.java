package com.creditcard.operations.adapter.in.stream;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record CreditCardTransactionPayload(
        UUID id,
        String clientId,
        String merchantId,
        BigDecimal amount,
        Instant timestamp
) {
}
