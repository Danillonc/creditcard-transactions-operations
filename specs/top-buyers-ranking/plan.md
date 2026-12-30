# Technical Implementation Plan: Real-Time Top 1000 Credit Card Buyers Ranking

- **Feature Slug:** `top-buyers-ranking`
- **Spec Reference:** `specs/top-buyers-ranking/spec.md` (Approved — SDD Gate 1)
- **Architecture Reference:** `docs/architecture.md` (Hexagonal — Ports & Adapters)
- **Status:** Pending Approval (SDD Gate 2)

---

## 1. Dependency Additions (`pom.xml`)

Spring Boot `4.2.1` ships Jackson 3 (`tools.jackson.databind`) and Kafka Streams `4.4.0`. To enforce Resilience4j Circuit Breaker and Exponential Backoff + Jitter without Spring Boot 3 AOP starter incompatibilities, we add the pure Java Resilience4j core modules and wire them programmatically in `infrastructure/config/`:

- `io.github.resilience4j:resilience4j-circuitbreaker:2.3.0`
- `io.github.resilience4j:resilience4j-retry:2.3.0`

No database or ORM dependencies are added (state lives exclusively in Kafka Streams RocksDB and Redis).

---

## 2. Affected Components & Exact Package Layout

All production code lives under `com.creditcard.operations`:

### 2.1 Domain Layer (`domain/` — Pure Java, ZERO framework/infra imports)
- `domain/model/Money.java` (`record Money(BigDecimal amount)`)
  - Enforces non-null, non-negative, scale 2 (`RoundingMode.HALF_UP`).
  - Factory methods: `Money.zero()`, `Money.of(BigDecimal)`, `Money.positive(BigDecimal)` (rejects `<= 0`).
  - Arithmetic: `add(Money)`, `subtractOrZero(Money)`, `isPositive()`, `isZero()`, `toDouble()`.
- `domain/model/ClientId.java` (`record ClientId(String value)`)
  - Enforces non-null, non-blank opaque client identifier.
- `domain/model/CreditCardTransaction.java` (`record CreditCardTransaction(UUID id, ClientId clientId, String merchantId, Money amount, Instant timestamp)`)
  - Enforces non-null fields, non-blank `merchantId`, strictly positive `amount`.
  - Exposes `epochMinute()`.
- `domain/model/RollingWindowPolicy.java` (`record RollingWindowPolicy(int windowMinutes, int maxFutureSkewMinutes)`)
  - Encapsulates 60-minute rolling window invariants:
    - `cutoffEpochMinute(Instant referenceNow)` = `(referenceNow.getEpochSecond() / 60) - (windowMinutes - 1)` (60 inclusive 1-minute buckets).
    - `isExpired(Instant eventTimestamp, Instant referenceNow)` (`eventEpochMinute < cutoffEpochMinute`).
    - `isBeyondFutureSkew(Instant eventTimestamp, Instant referenceNow)` (`eventTimestamp.isAfter(referenceNow.plusMinutes(maxFutureSkewMinutes))`).
- `domain/model/BuyerRankingEntry.java` (`record BuyerRankingEntry(int rank, ClientId clientId, Money totalAmount)`)
- `domain/model/TopBuyersSnapshot.java` (`record TopBuyersSnapshot(int windowMinutes, Instant generatedAt, List<BuyerRankingEntry> buyers)`)
- `domain/exception/InvalidTransactionException.java`
- `domain/exception/InvalidRankingQueryException.java`
- `domain/exception/RankingStoreUnavailableException.java`

### 2.2 Application Layer (`application/` — Depends ONLY on `domain/`)
- `application/port/in/GetTopBuyersUseCase.java`
  - `TopBuyersSnapshot getTopBuyers(int limit)`
- `application/port/in/UpdateBuyerRankingUseCase.java`
  - `boolean claimEventIfUnprocessed(UUID eventId)`
  - `void releaseClaimedEvent(UUID eventId)`
  - `void syncBuyerTotal(ClientId clientId, Money rollingTotal)`
- `application/port/out/BuyerRankingStorePort.java`
  - `List<BuyerRankingEntry> findTopBuyers(int limit)`
  - `void upsertScore(ClientId clientId, Money totalAmount)`
  - `void removeBuyer(ClientId clientId)`
- `application/port/out/ProcessedEventStorePort.java`
  - `boolean tryClaim(UUID eventId, Duration ttl)`
  - `void release(UUID eventId)`
- `application/service/GetTopBuyersService.java`
  - Validates `1 <= limit <= maxResults` (throws `InvalidRankingQueryException`), queries `BuyerRankingStorePort`, builds `TopBuyersSnapshot` using injected `Clock`.
- `application/service/UpdateBuyerRankingService.java`
  - Orchestrates dedup claim/release via `ProcessedEventStorePort` (TTL = 65 min) and materialization (`upsertScore` when `> 0`, `removeBuyer` when `0`) via `BuyerRankingStorePort`.

### 2.3 Inbound Web Adapter (`adapter/in/web/` — Depends ONLY on `domain/` and `application/port/in/`)
- `adapter/in/web/TopBuyersController.java`
  - `GET /top-compradores` with `@RequestParam(name = "limit", defaultValue = "1000") @Min(1) @Max(1000) Integer limit`.
  - Delegates to `GetTopBuyersUseCase` and maps `TopBuyersSnapshot` to `TopBuyersResponse`.
- `adapter/in/web/TopBuyersResponse.java` (`record`)
  - Exact 1:1 mapping to `specs/openapi.yaml#/components/schemas/TopBuyersResponse`.
- `adapter/in/web/BuyerRankingItemResponse.java` (`record`)
  - Exact 1:1 mapping to `specs/openapi.yaml#/components/schemas/BuyerRankingItem`.
- `adapter/in/web/GlobalExceptionHandler.java` (`@RestControllerAdvice`)
  - Maps validation/parameter errors (`ConstraintViolationException`, `HandlerMethodValidationException`, `MethodArgumentTypeMismatchException`, `InvalidRankingQueryException`) -> HTTP `400` RFC 7807 `ProblemDetail`.
  - Maps `RankingStoreUnavailableException` -> HTTP `503` RFC 7807 `ProblemDetail`.
  - Maps unexpected `Exception` -> HTTP `500` RFC 7807 `ProblemDetail` without leaking stack traces, SQL, or internal classes.

### 2.4 Inbound Stream Adapter (`adapter/in/stream/` — Depends ONLY on `domain/` and `application/port/in/`)
- `adapter/in/stream/CreditCardTransactionPayload.java` (`record`)
  - Exact 1:1 mapping to `specs/asyncapi.yaml#/components/schemas/CreditCardTransactionPayload`.
- `adapter/in/stream/TransactionEventParser.java`
  - Uses Jackson 3 `ObjectMapper` (`tools.jackson.databind.ObjectMapper`) to parse raw `byte[]` into `CreditCardTransaction`, validating required fields and domain invariants; throws `InvalidTransactionException` on malformed JSON or invalid values.
- `adapter/in/stream/TransactionTimestampExtractor.java` (`TimestampExtractor`)
  - Extracts `timestamp` from raw JSON `byte[]` as Kafka Streams event-time; falls back to record timestamp if unparseable so poison pills reach the processor for DLT routing.
- `adapter/in/stream/RankingMetrics.java`
  - Encapsulates Micrometer counters:
    - `ranking.events.processed`
    - `ranking.events.duplicate`
    - `ranking.events.late.discarded`
    - `ranking.events.dlt` (tag `reason`: `poison_pill`, `redis_unavailable`)
    - `ranking.clients.evicted`
- `adapter/in/stream/BucketStoreKeys.java`
  - Deterministic lexicographical RocksDB key encoder/decoder for two persistent `KeyValueStore<String, String>` stores:
    1. `client-minute-buckets`: `<clientId>\u0000<12-digit-epochMinute>` -> `<BigDecimal plain string>` (enables O(60) per-client range scans).
    2. `minute-expiration-index`: `<12-digit-epochMinute>\u0000<clientId>` -> `"1"` (enables O(expired) punctuator sweeps without full-store scans).
- `adapter/in/stream/TopBuyersWindowProcessor.java` (`Processor<String, byte[], String, byte[]>`)
  - On `process(Record<String, byte[]>)`:
    1. Parses & validates payload via `TransactionEventParser` + checks future clock skew (`> now + 5m`) -> on failure, forwards raw payload with non-PII diagnostic headers (`x-dlt-reason="poison_pill"`, original topic/partition/offset/timestamp) to DLT sink.
    2. Checks late event (`isExpired`) against `context.currentSystemTimeMs()` -> if expired, increments `ranking.events.late.discarded` and returns (no DLT).
    3. Claims idempotency key via `UpdateBuyerRankingUseCase.claimEventIfUnprocessed(id)` -> if already processed, increments `ranking.events.duplicate` and returns; if Redis unavailable, forwards to DLT (`x-dlt-reason="redis_unavailable"`).
    4. Updates `client-minute-buckets` (exact `BigDecimal` addition) and `minute-expiration-index`, computes exact active 60-minute total across buckets `>= cutoffMinute`, and calls `UpdateBuyerRankingUseCase.syncBuyerTotal(clientId, rollingTotal)`.
    5. On `RankingStoreUnavailableException`: rolls back the RocksDB bucket delta (cleaning zeroed bucket + index entry), best-effort calls `releaseClaimedEvent(id)`, and forwards raw payload to DLT (`x-dlt-reason="redis_unavailable"`).
    6. Increments `ranking.events.processed`.
  - Scheduled `WALL_CLOCK_TIME` `Punctuator` (every 60s):
    1. Scans `minute-expiration-index` strictly below `cutoffMinute`.
    2. Collects impacted `clientId`s, recalculates each client's active 60-minute total (`>= cutoffMinute`).
    3. Calls `UpdateBuyerRankingUseCase.syncBuyerTotal(clientId, remainingTotal)` (`ZADD` if `> 0`, `ZREM` + `ranking.clients.evicted` counter if `0`).
    4. Deletes expired entries from both RocksDB stores ONLY after Redis sync succeeds (if Redis fails, entries stay in RocksDB and retry cleanly on the next 60s tick).
- `adapter/in/stream/TopBuyersStreamTopology.java`
  - Builds the Kafka Streams `Topology` on `StreamsBuilder`: registers the two persistent RocksDB stores, consumes `app.ranking.topic` with `Serdes.String()` / `Serdes.ByteArray()` and `TransactionTimestampExtractor`, attaches `TopBuyersWindowProcessor`, and sinks forwarded failure records to `app.ranking.dlt-topic`.

### 2.5 Outbound Redis Adapter (`adapter/out/redis/` — Depends ONLY on `domain/` and `application/port/out/`)
- `adapter/out/redis/RedisBuyerRankingAdapter.java` (implements `BuyerRankingStorePort`)
  - Read (`findTopBuyers`): `StringRedisTemplate.opsForZSet().reverseRangeWithScores(redisKey, 0, limit - 1)` wrapped with Resilience4j `CircuitBreaker` (`redis-ranking-read`). Translates `DataAccessException` and `CallNotPermittedException` to `RankingStoreUnavailableException`.
  - Write (`upsertScore`, `removeBuyer`): `opsForZSet().add(...)` / `opsForZSet().remove(...)` wrapped with Resilience4j `Retry` (`redis-ranking-write`). Translates exhausted failures to `RankingStoreUnavailableException`.
- `adapter/out/redis/RedisProcessedEventAdapter.java` (implements `ProcessedEventStorePort`)
  - `tryClaim`: `opsForValue().setIfAbsent("ranking:dedup:event:" + eventId, "1", ttl)` wrapped with Resilience4j `Retry` (`redis-ranking-write`).
  - `release`: best-effort `delete(...)` catching transient Redis errors so rollback never hides the root error.

### 2.6 Infrastructure & Configuration (`infrastructure/config/`)
- `infrastructure/config/RankingProperties.java` (`@ConfigurationProperties(prefix = "app.ranking")`)
- `infrastructure/config/ResilienceConfig.java`
  - Configures `CircuitBreaker` (`redis-ranking-read`: `slidingWindowSize=10`, `failureRateThreshold=50`, `waitDurationInOpenState=10s`, `permittedNumberOfCallsInHalfOpenState=3`).
  - Configures `Retry` (`redis-ranking-write`: `maxAttempts=3`, exponential backoff `200ms * 2^n` with `0.2` randomized jitter, retrying only transient `DataAccessException` / `RedisConnectionFailureException` / `QueryTimeoutException`).
- `infrastructure/config/ApplicationWiringConfig.java`
  - Wires `Clock`, `RollingWindowPolicy`, `GetTopBuyersUseCase`, `UpdateBuyerRankingUseCase`, Redis adapters, and `RankingMetrics`.
- `infrastructure/config/KafkaStreamsConfig.java`
  - Enables Kafka Streams (`@EnableKafkaStreams`), configures `StreamsBuilder` with `TopBuyersStreamTopology` and `DeserializationExceptionHandler` / `StreamsUncaughtExceptionHandler` (logging without PII).
- `src/main/resources/application.yml`
  - Keeps `app.ranking.*` defaults (`window-minutes: 60`, `max-results: 1000`, `redis-key: ranking:top-buyers:60m`, `dedup-ttl-minutes: 65`, `max-future-skew-minutes: 5`, `punctuation-interval-seconds: 60`) and `spring.kafka.streams.auto-startup: ${KAFKA_STREAMS_AUTO_STARTUP:true}` (overridden to `false` in unit/slice tests where needed).

---

## 3. Architectural Compliance Check

| Rule (`docs/architecture.md` & `ArchitectureTest`) | Verification |
| :--- | :--- |
| Domain framework-agnostic (`..domain..`) | Pure Java 21 `record`s, `BigDecimal`, `Instant`, `UUID`. Zero Spring/Kafka/Redis/Jakarta imports. |
| Application isolation (`..application..`) | Depends strictly on `..domain..` and JDK. Zero imports from `..adapter..` or `..infrastructure..`. |
| Inbound / Outbound segregation (`..adapter.in..` vs `..adapter.out..`) | Web & Stream adapters invoke ONLY `application/port/in/` interfaces; never reference `adapter/out/redis/`. |
| Zero cyclic dependencies (`com.creditcard.operations.(*)..`) | Strict DAG: `infrastructure -> adapter -> application -> domain` (and `infrastructure -> application`, `infrastructure -> domain`). |
| Constructor injection only | Every Spring bean and adapter uses constructor injection (`@Autowired` on fields forbidden). |
| LGPD / PII & RFC 7807 | Logs emit only `eventId`, topic/partition/offset, and error codes; never raw payloads. All HTTP errors return RFC 7807 `ProblemDetail`. |

---

## 4. Test Strategy

1. **Domain & Application Unit Tests (JUnit 5 + Mockito):**
   - `MoneyTest`, `CreditCardTransactionTest`, `RollingWindowPolicyTest` (scale 2 rounding, `<= 0` rejection, 59m59s vs 60m00s window cutoff, future skew > 5m).
   - `GetTopBuyersServiceTest`, `UpdateBuyerRankingServiceTest` (limit bounds, upsert vs eviction on zero, dedup claim/release).
2. **Resilience Adapter Unit Tests:**
   - `RedisBuyerRankingAdapterTest`, `RedisProcessedEventAdapterTest` (Circuit Breaker opens after threshold and returns `RankingStoreUnavailableException` without hitting Redis; Retry executes 3 attempts with backoff before throwing `RankingStoreUnavailableException`).
3. **Web Contract & RFC 7807 Tests (`@WebMvcTest`):**
   - `TopBuyersControllerTest`: `200 OK` (default limit, custom limit, empty ranking), `400 Bad Request` (`limit=0`, `limit=1001`, non-numeric), `503 Service Unavailable`, `500 Internal Server Error` (no stack trace leakage).
4. **Kafka Streams Topology Tests (`TopologyTestDriver`):**
   - `TopBuyersStreamTopologyTest`:
     - Exact 60-min `BigDecimal` aggregation across multiple buckets and clients.
     - Wall-clock `Punctuator` partial bucket expiry (`ZADD` reduced total) and full inactivity eviction (`ZREM` + `ranking.clients.evicted`).
     - Duplicate `id` ignored (`ranking.events.duplicate`).
     - Late event (`> 60m`) discarded without DLT (`ranking.events.late.discarded`).
     - Poison pills (malformed JSON, missing field, `amount <= 0`, future > 5m) -> `transacoes-credito.DLT` with `x-dlt-reason="poison_pill"`.
     - Persistent Redis failure -> RocksDB rollback + dedup key release + DLT (`x-dlt-reason="redis_unavailable"`) + successful replay after recovery.
     - Redis failure during `Punctuator` -> buckets preserved and evicted on next tick.
5. **Architecture Tests (`ArchUnit`):**
   - `ArchitectureTest` passes all 5 architectural rules.
6. **End-to-End Integration Test (Testcontainers Kafka + Redis):**
   - `TopBuyersIntegrationTest`: starts Kafka + Redis Testcontainers, produces real transaction events and poison pills to `transacoes-credito`, verifies Redis `ZSET` materialization, `GET /top-compradores` ordering/totals, deduplication, and `transacoes-credito.DLT` consumption.
7. **Verification Harness:**
   - `./mvnw test` (unit, topology, web slice, ArchUnit)
   - `./mvnw verify` (full suite including Testcontainers Kafka + Redis)
