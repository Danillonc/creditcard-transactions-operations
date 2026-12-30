package com.creditcard.operations.application.port.in;

import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;

import java.util.UUID;

public interface UpdateBuyerRankingUseCase {

    boolean claimEventIfUnprocessed(UUID eventId);

    void releaseClaimedEvent(UUID eventId);

    void syncBuyerTotal(ClientId clientId, Money rollingTotal);
}
