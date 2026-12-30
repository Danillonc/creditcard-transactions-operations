# Feature Specification: Real-Time Top 1000 Credit Card Buyers Ranking (60-Minute Window)

- **Feature Slug:** `top-buyers-ranking`
- **Status:** Pending Approval (SDD Gate 1)
- **Contracts:** `specs/openapi.yaml` (`1.0.0` proposed), `specs/asyncapi.yaml` (`1.0.0` proposed)
- **Architecture Reference:** `docs/architecture.md` (Hexagonal — Ports & Adapters)

---

## 1. Goal & Non-Goals

### Goal
Implement Modules 2, 3, and 4 of the credit card transactions operations service:
1. **Stream Aggregation (Kafka Streams + RocksDB):** Consume credit card transaction events from `transacoes-credito`, validate and deduplicate by `id`, aggregate `SUM(amount)` per `clientId` over a rolling 60-minute window using 1-minute buckets persisted in RocksDB state stores, and run a 1-minute `WALL_CLOCK_TIME` punctuator to expire stale buckets.
2. **Materialization (Redis ZSET):** Continuously materialize consolidated `clientId -> total_60min` scores into a Redis Sorted Set (`ranking:top-buyers:60m`), automatically evicting (`ZREM`) inactive clients whose 60-minute total drops to zero.
3. **Low-Latency Query API (`GET /top-compradores`):** Expose a low-latency HTTP endpoint returning up to the Top 1000 buyers ordered descending by total spend over the last 60 minutes, with RFC 7807 Problem Details error handling and resilient fail-fast Redis access.

### Non-Goals
- Module 1: Purchase ingestion API, transactional authorization, and historical relational database persistence.
- Authentication / Authorization layer on `GET /top-compradores` (read-only internal endpoint deployed behind an API Gateway).
- Multi-currency conversion (all transaction `amount` values are assumed to be in a single uniform currency).
- Reversals, chargebacks, or refunds (only positive purchase amounts `amount > 0` are defined in `specs/asyncapi.yaml`).

---

## 2. Proposed Contract Updates (Draft -> 1.0.0)

No paths, parameters, topics, or payload schemas are added, removed, or altered. Only contract versions and draft notices are promoted to `1.0.0`:

### `specs/openapi.yaml`
```diff
 info:
   title: Credit Card Top Buyers Ranking API
-  version: 0.1.0-draft
+  version: 1.0.0
   description: >
-    DRAFT CONTRACT (SDD Gate 1 pending approval).
     Low-latency query API exposing the Top 1000 credit card buyers
     aggregated over the last 60 minutes from materialized Redis ZSET data.
```

### `specs/asyncapi.yaml`
```diff
 info:
   title: Credit Card Transactions Stream Contract
-  version: 0.1.0-draft
+  version: 1.0.0
   description: >
-    DRAFT CONTRACT (SDD Gate 1 pending approval).
     Event contract consumed by the Kafka Streams topology to compute
     60-minute rolling spend per client.
```

---

## 3. Functional Requirements (Acceptance Criteria)

### FR-1: Rolling 60-Minute Aggregation (1-Minute Buckets in RocksDB)
- **Given** valid transaction events for `clientId = "cli-1"` arrive on `transacoes-credito` within the last 60 minutes (e.g., `100.50` at `T-20m` and `250.25` at `T-5m`),
- **When** the Kafka Streams topology processes those events,
- **Then** each event is aggregated into its corresponding 1-minute bucket (`epochMinute = timestamp.epochSecond / 60`) in RocksDB using exact `BigDecimal` arithmetic (scale 2, `HALF_UP`),
- **And** the client's 60-minute rolling total (`350.75`) is materialized into Redis `ZSET` (`ranking:top-buyers:60m`) via `ZADD`.

### FR-2: Automatic Eviction of Expired Buckets & Inactive Clients
- **Given** `clientId = "cli-1"` had a transaction of `500.00` at `T-60m` and no subsequent transactions,
- **When** wall-clock time advances past `T+1m` and the 1-minute Kafka Streams `Punctuator` executes,
- **Then** the expired 1-minute bucket is deleted from RocksDB,
- **And** if the remaining active 60-minute total is `> 0`, Redis `ZSET` is updated via `ZADD` with the reduced total,
- **And** if the remaining active 60-minute total is `0` (all buckets expired), `clientId` is evicted from Redis `ZSET` via `ZREM` and its client index entry is cleaned from RocksDB.

### FR-3: Late Events & Clock Skew Handling
- **Given** a valid transaction event arrives with `timestamp` strictly older than `now - 60 minutes` (i.e., its minute bucket is already outside `[currentMinute - 59, currentMinute]`),
- **When** the topology evaluates the event,
- **Then** the event is discarded without updating RocksDB or Redis,
- **And** it is NOT sent to `transacoes-credito.DLT`,
- **And** Micrometer counter `ranking.events.late.discarded` is incremented.
- **Given** an event arrives with `timestamp` more than 5 minutes in the future (`timestamp > now + 5 minutes`),
- **When** the topology validates the event,
- **Then** it is treated as a non-retryable validation failure (poison pill) and routed to `transacoes-credito.DLT`.

### FR-4: Idempotent Consumption (Deduplication by `id`)
- **Given** a transaction event with `id = "550e8400-e29b-41d4-a716-446655440000"` has already been processed within the last 65 minutes,
- **When** a duplicate event with the same `id` arrives on `transacoes-credito`,
- **Then** `ProcessedEventStorePort` (backed by Redis `SET NX` with TTL = 65 minutes) reports it as already processed,
- **And** the duplicate is skipped without mutating RocksDB or Redis `ZSET`,
- **And** Micrometer counter `ranking.events.duplicate` is incremented.

### FR-5: Poison Pill Handling (Non-Retryable Errors)
- **Given** a Kafka record on `transacoes-credito` contains malformed JSON, missing required fields (`id`, `clientId`, `merchantId`, `amount`, `timestamp`), invalid UUID/ISO-8601 format, blank `clientId`/`merchantId`, or `amount <= 0`,
- **When** the topology attempts to deserialize or validate the record,
- **Then** the record is NOT retried,
- **And** the raw payload is published immediately to `transacoes-credito.DLT` with non-PII diagnostic headers (`x-dlt-reason`, `x-dlt-original-topic`, `x-dlt-original-partition`, `x-dlt-original-offset`, `x-dlt-timestamp`),
- **And** a structured warning/error log is emitted without raw payload or PII, and Micrometer counter `ranking.events.dlt{reason="poison_pill"}` is incremented.

### FR-6: Transient Redis Failure Handling During Stream Processing
- **Given** Redis is temporarily unavailable or times out during deduplication (`SET NX`) or ranking materialization (`ZADD`/`ZREM`),
- **When** the stream adapter invokes Redis,
- **Then** it retries with exponential backoff + jitter (max 3 attempts; initial wait 200ms, multiplier 2.0, jitter factor 0.2),
- **And** if all attempts fail during event processing:
  - Any local RocksDB bucket mutation applied for that event is rolled back,
  - Any dedup key claimed in Redis for that event is best-effort deleted so later DLT replay succeeds,
  - The original event is published to `transacoes-credito.DLT` with `x-dlt-reason="redis_unavailable"` and `ranking.events.dlt{reason="redis_unavailable"}` is incremented.
- **And** if Redis fails during periodic `Punctuator` eviction, expired buckets remain pending in RocksDB and will be retried on the next 1-minute punctuation cycle (no state loss).

### FR-7: Low-Latency Query API (`GET /top-compradores`)
- **Given** Redis `ZSET` (`ranking:top-buyers:60m`) contains materialized buyer totals,
- **When** a client sends `GET /top-compradores` (or `GET /top-compradores?limit=N` where `1 <= N <= 1000`),
- **Then** the API returns `200 OK` with `application/json` matching `TopBuyersResponse`:
  - `windowMinutes`: `60`
  - `generatedAt`: current UTC ISO-8601 timestamp
  - `totalReturned`: number of items returned (`0 <= totalReturned <= N`)
  - `buyers`: ordered descending by `totalAmount` (with deterministic Redis tie-breaking for equal scores), each with 1-based contiguous `rank`, `clientId`, and `totalAmount` rounded to 2 decimal places (`double`).
- **Given** no active buyers exist in the 60-minute window,
- **When** a client sends `GET /top-compradores`,
- **Then** the API returns `200 OK` with `totalReturned: 0` and `buyers: []`.
- **Given** a client sends an invalid `limit` (e.g., `limit=0`, `limit=-5`, `limit=1001`, `limit=abc`),
- **When** the API validates query parameters,
- **Then** the API returns `400 Bad Request` with `Content-Type: application/problem+json` conforming to RFC 7807 (`type`, `title`, `status`, `detail`, `instance`).
- **Given** Redis is unavailable, times out (`2000ms`), or the Redis read Circuit Breaker is open,
- **When** a client sends `GET /top-compradores`,
- **Then** the API fails fast and returns `503 Service Unavailable` with `Content-Type: application/problem+json` conforming to RFC 7807, without leaking internal classes or stack traces.

---

## 4. Contract Mapping

### REST API (`specs/openapi.yaml`)
| Element | Spec Definition | Implementation Mapping |
| :--- | :--- | :--- |
| Endpoint | `GET /top-compradores` | `TopBuyersController.getTopBuyers(@RequestParam(defaultValue = "1000") @Min(1) @Max(1000) Integer limit)` |
| 200 Body | `TopBuyersResponse` (`windowMinutes`, `generatedAt`, `totalReturned`, `buyers`) | Java `record TopBuyersResponse(int windowMinutes, Instant generatedAt, int totalReturned, List<BuyerRankingItemResponse> buyers)` |
| Item | `BuyerRankingItem` (`rank`, `clientId`, `totalAmount`) | Java `record BuyerRankingItemResponse(int rank, String clientId, double totalAmount)` |
| 400 / 500 / 503 | `ProblemDetail` (`application/problem+json`) | Spring `ProblemDetail` via `@RestControllerAdvice` (`GlobalExceptionHandler`) |

### AsyncAPI / Kafka (`specs/asyncapi.yaml`)
| Element | Spec Definition | Implementation Mapping |
| :--- | :--- | :--- |
| Input Topic | `transacoes-credito` (key: `clientId`, value: JSON) | Configured via `app.ranking.topic` |
| DLT Topic | `transacoes-credito.DLT` | Configured via `app.ranking.dlt-topic` |
| Payload | `CreditCardTransactionPayload` (`id`, `clientId`, `merchantId`, `amount`, `timestamp`) | Java `record CreditCardTransactionEvent(UUID id, String clientId, String merchantId, BigDecimal amount, Instant timestamp)` |

### Redis Key Schema
| Key Pattern | Type | Purpose | TTL / Eviction |
| :--- | :--- | :--- | :--- |
| `ranking:top-buyers:60m` | `ZSET` | Materialized buyer ranking (`member = clientId`, `score = totalAmount` as `double`) | Evicted per-member via `ZREM` when 60m sum reaches `0` |
| `ranking:dedup:event:{eventId}` | `STRING` (`"1"`) | Event idempotency lock (`SET NX`) | `65 minutes` (`PT65M`) |

---

## 5. Non-Functional Requirements

- **Monetary Accuracy:** All domain and RocksDB aggregations use `BigDecimal` (scale 2, `HALF_UP`). Conversion to `double` happens exclusively at the Redis `ZSET` and REST JSON boundary.
- **Latency:** `GET /top-compradores` executes a single `ZREVRANGE WITHSCORES` (`O(log(N) + M)`) against Redis with a strict `2000ms` client timeout.
- **Resilience (Redis):**
  - Read path (`GET /top-compradores`): Resilience4j Circuit Breaker (`slidingWindowSize=10`, `failureRateThreshold=50`, `waitDurationInOpenState=10s`, `permittedNumberOfCallsInHalfOpenState=3`) + fallback raising `RankingStoreUnavailableException` -> HTTP `503 ProblemDetail`.
  - Write / Dedup path (Kafka Streams): Resilience4j Retry (`maxAttempts=3`, `waitDuration=200ms`, `enableExponentialBackoff=true`, `exponentialBackoffMultiplier=2.0`, `enableRandomizedWait=true`, `randomizedWaitFactor=0.2`) on transient Redis/timeout errors, followed by RocksDB rollback + DLT publication.
- **Privacy & LGPD:**
  - `clientId` and `merchantId` are opaque non-PII identifiers.
  - Never log raw JSON payloads, cardholder data, or full request parameters. Log only `eventId`, Kafka topic/partition/offset, and structured error reasons.
- **Observability:**
  - Actuator exposes `health`, `info`, `metrics`, `prometheus`.
  - Custom Micrometer metrics:
    - `ranking.events.processed` (counter)
    - `ranking.events.duplicate` (counter)
    - `ranking.events.late.discarded` (counter)
    - `ranking.events.dlt` (counter, tag `reason`)
    - `ranking.clients.evicted` (counter)
- **Architectural Compliance:**
  - Strict Hexagonal boundaries verified by `ArchitectureTest` (zero Spring/Kafka/Redis imports in `..domain..`, zero adapter/infra imports in `..application..`, zero field injection, zero cycles).
