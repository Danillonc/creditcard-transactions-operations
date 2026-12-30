package com.creditcard.operations.adapter.in.stream;

import com.creditcard.operations.domain.exception.InvalidTransactionException;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.CreditCardTransaction;
import com.creditcard.operations.domain.model.Money;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.Objects;

public class TransactionEventParser {

    private final ObjectMapper objectMapper;

    public TransactionEventParser(ObjectMapper objectMapper) {
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    public CreditCardTransaction parse(byte[] rawPayload) {
        if (rawPayload == null || rawPayload.length == 0) {
            throw new InvalidTransactionException("Transaction payload must not be null or empty");
        }
        CreditCardTransactionPayload payload;
        try {
            payload = objectMapper.readValue(rawPayload, CreditCardTransactionPayload.class);
        } catch (JacksonException ex) {
            throw new InvalidTransactionException("Malformed transaction JSON payload", ex);
        }
        if (payload == null) {
            throw new InvalidTransactionException("Transaction payload must not deserialize to null");
        }
        return new CreditCardTransaction(
                payload.id(),
                new ClientId(payload.clientId()),
                payload.merchantId(),
                Money.positive(payload.amount()),
                payload.timestamp()
        );
    }
}
