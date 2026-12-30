package com.creditcard.operations.domain.model;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class RollingWindowPolicyTest {

    private final RollingWindowPolicy policy = new RollingWindowPolicy(60, 5);

    @Test
    void shouldKeepEventActiveAt59Minutes59SecondsAndExpireAt60Minutes() {
        Instant eventTime = Instant.parse("2026-12-30T10:00:00Z");

        Instant at59m59s = Instant.parse("2026-12-30T10:59:59Z");
        Instant at60m00s = Instant.parse("2026-12-30T11:00:00Z");

        assertThat(policy.isExpired(eventTime, at59m59s)).isFalse();
        assertThat(policy.isExpired(eventTime, at60m00s)).isTrue();
    }

    @Test
    void shouldDetectFutureClockSkewBeyondThreshold() {
        Instant now = Instant.parse("2026-12-30T10:00:00Z");

        assertThat(policy.isBeyondFutureSkew(Instant.parse("2026-12-30T10:05:00Z"), now)).isFalse();
        assertThat(policy.isBeyondFutureSkew(Instant.parse("2026-12-30T10:05:01Z"), now)).isTrue();
    }
}
