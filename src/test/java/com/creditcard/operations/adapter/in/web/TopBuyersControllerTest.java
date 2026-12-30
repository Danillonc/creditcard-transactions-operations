package com.creditcard.operations.adapter.in.web;

import com.creditcard.operations.application.port.in.GetTopBuyersUseCase;
import com.creditcard.operations.domain.exception.RankingStoreUnavailableException;
import com.creditcard.operations.domain.model.BuyerRankingEntry;
import com.creditcard.operations.domain.model.ClientId;
import com.creditcard.operations.domain.model.Money;
import com.creditcard.operations.domain.model.TopBuyersSnapshot;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = TopBuyersController.class)
@Import(GlobalExceptionHandler.class)
class TopBuyersControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private GetTopBuyersUseCase getTopBuyersUseCase;

    @Test
    void shouldReturnTopBuyersWithDefaultLimit1000() throws Exception {
        Instant generatedAt = Instant.parse("2026-12-30T18:45:00Z");
        TopBuyersSnapshot snapshot = new TopBuyersSnapshot(
                60,
                generatedAt,
                List.of(
                        new BuyerRankingEntry(1, new ClientId("cli-9f8e7d6c"), Money.positive(new BigDecimal("15420.50"))),
                        new BuyerRankingEntry(2, new ClientId("cli-1a2b3c4d"), Money.positive(new BigDecimal("9800.00")))
                )
        );
        when(getTopBuyersUseCase.getTopBuyers(1000)).thenReturn(snapshot);

        mockMvc.perform(get("/top-compradores"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.windowMinutes").value(60))
                .andExpect(jsonPath("$.generatedAt").value("2026-12-30T18:45:00Z"))
                .andExpect(jsonPath("$.totalReturned").value(2))
                .andExpect(jsonPath("$.buyers[0].rank").value(1))
                .andExpect(jsonPath("$.buyers[0].clientId").value("cli-9f8e7d6c"))
                .andExpect(jsonPath("$.buyers[0].totalAmount").value(15420.50))
                .andExpect(jsonPath("$.buyers[1].rank").value(2))
                .andExpect(jsonPath("$.buyers[1].clientId").value("cli-1a2b3c4d"))
                .andExpect(jsonPath("$.buyers[1].totalAmount").value(9800.0));

        verify(getTopBuyersUseCase).getTopBuyers(1000);
    }

    @Test
    void shouldReturnEmptyRankingWith200Ok() throws Exception {
        TopBuyersSnapshot emptySnapshot = new TopBuyersSnapshot(
                60,
                Instant.parse("2026-12-30T18:45:00Z"),
                List.of()
        );
        when(getTopBuyersUseCase.getTopBuyers(5)).thenReturn(emptySnapshot);

        mockMvc.perform(get("/top-compradores").param("limit", "5"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReturned").value(0))
                .andExpect(jsonPath("$.buyers").isEmpty());
    }

    @Test
    void shouldReturnRfc7807BadRequestWhenLimitIsInvalid() throws Exception {
        mockMvc.perform(get("/top-compradores").param("limit", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("urn:problem-type:invalid-query-parameter"))
                .andExpect(jsonPath("$.title").value("Invalid query parameter"))
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.instance").value("/top-compradores"));

        mockMvc.perform(get("/top-compradores").param("limit", "1001"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400));

        mockMvc.perform(get("/top-compradores").param("limit", "abc"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void shouldReturnRfc7807ServiceUnavailableWhenRankingStoreIsDown() throws Exception {
        when(getTopBuyersUseCase.getTopBuyers(1000))
                .thenThrow(new RankingStoreUnavailableException("Redis unreachable"));

        mockMvc.perform(get("/top-compradores"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("urn:problem-type:ranking-store-unavailable"))
                .andExpect(jsonPath("$.title").value("Ranking store unavailable"))
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.instance").value("/top-compradores"));
    }

    @Test
    void shouldReturnRfc7807InternalServerErrorWithoutLeakingInternalDetails() throws Exception {
        when(getTopBuyersUseCase.getTopBuyers(1000))
                .thenThrow(new IllegalStateException("SensitiveInternalClassName: secret SQL leak"));

        mockMvc.perform(get("/top-compradores"))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value("urn:problem-type:internal-server-error"))
                .andExpect(jsonPath("$.title").value("Internal server error"))
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(content().string(not(containsString("SensitiveInternalClassName"))))
                .andExpect(content().string(not(containsString("secret SQL leak"))));
    }
}
