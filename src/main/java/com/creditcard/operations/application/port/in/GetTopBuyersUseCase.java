package com.creditcard.operations.application.port.in;

import com.creditcard.operations.domain.model.TopBuyersSnapshot;

public interface GetTopBuyersUseCase {

    TopBuyersSnapshot getTopBuyers(int limit);
}
