package com.creditcard.operations.adapter.in.web;

import com.creditcard.operations.application.port.in.GetTopBuyersUseCase;
import com.creditcard.operations.domain.model.TopBuyersSnapshot;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@Validated
@RestController
public class TopBuyersController {

    private final GetTopBuyersUseCase getTopBuyersUseCase;

    public TopBuyersController(GetTopBuyersUseCase getTopBuyersUseCase) {
        this.getTopBuyersUseCase = getTopBuyersUseCase;
    }

    @GetMapping("/top-compradores")
    public TopBuyersResponse getTopBuyers(
            @RequestParam(name = "limit", defaultValue = "1000")
            @Min(value = 1, message = "limit must be at least 1")
            @Max(value = 1000, message = "limit must be at most 1000")
            Integer limit
    ) {
        TopBuyersSnapshot snapshot = getTopBuyersUseCase.getTopBuyers(limit);
        List<BuyerRankingItemResponse> items = snapshot.buyers().stream()
                .map(entry -> new BuyerRankingItemResponse(
                        entry.rank(),
                        entry.clientId().value(),
                        entry.totalAmount().toDouble()
                ))
                .toList();

        return new TopBuyersResponse(
                snapshot.windowMinutes(),
                snapshot.generatedAt(),
                snapshot.totalReturned(),
                items
        );
    }
}
