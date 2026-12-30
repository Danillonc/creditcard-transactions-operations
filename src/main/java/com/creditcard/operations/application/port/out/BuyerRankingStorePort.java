package com.creditcard.operations.application.port.out;

import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;

import java.util.List;

public interface BuyerRankingStorePort {

    List<BuyerRankingEntry> findTopBuyers(int limit);

    void upsertScore(ClientId clientId, Money totalAmount);

    void removeBuyer(ClientId clientId);
}
