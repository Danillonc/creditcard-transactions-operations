package com.creditcard.operations.adapter.in.stream;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.Objects;

public class RankingMetrics {

    public static final String EVENTS_PROCESSED = "ranking.events.processed";
    public static final String EVENTS_DUPLICATE = "ranking.events.duplicate";
    public static final String EVENTS_LATE_DISCARDED = "ranking.events.late.discarded";
    public static final String EVENTS_DLT = "ranking.events.dlt";
    public static final String CLIENTS_EVICTED = "ranking.clients.evicted";

    private final MeterRegistry meterRegistry;
    private final Counter processedCounter;
    private final Counter duplicateCounter;
    private final Counter lateDiscardedCounter;
    private final Counter clientsEvictedCounter;

    public RankingMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.processedCounter = Counter.builder(EVENTS_PROCESSED)
                .description("Credit card transaction events successfully aggregated and materialized")
                .register(meterRegistry);
        this.duplicateCounter = Counter.builder(EVENTS_DUPLICATE)
                .description("Duplicate credit card transaction events skipped by idempotency check")
                .register(meterRegistry);
        this.lateDiscardedCounter = Counter.builder(EVENTS_LATE_DISCARDED)
                .description("Late transaction events outside the 60-minute window discarded without DLT")
                .register(meterRegistry);
        this.clientsEvictedCounter = Counter.builder(CLIENTS_EVICTED)
                .description("Inactive buyers evicted from the materialized ranking store")
                .register(meterRegistry);
    }

    public void incrementProcessed() {
        processedCounter.increment();
    }

    public void incrementDuplicate() {
        duplicateCounter.increment();
    }

    public void incrementLateDiscarded() {
        lateDiscardedCounter.increment();
    }

    public void incrementDlt(String reason) {
        Counter.builder(EVENTS_DLT)
                .description("Events routed to the dead-letter topic")
                .tag("reason", reason)
                .register(meterRegistry)
                .increment();
    }

    public void incrementClientsEvicted() {
        clientsEvictedCounter.increment();
    }
}
