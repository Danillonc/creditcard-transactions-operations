# Atomic Task Checklist: Real-Time Top 1000 Credit Card Buyers Ranking

- **Feature Slug:** `top-buyers-ranking`
- **Plan Reference:** `specs/top-buyers-ranking/plan.md`

## 1. Contracts, Dependencies & Configuration
- [x] Promote `specs/openapi.yaml` and `specs/asyncapi.yaml` from `0.1.0-draft` to `1.0.0`
- [x] Add `resilience4j-circuitbreaker` and `resilience4j-retry` to `pom.xml`
- [x] Update `src/main/resources/application.yml` with `app.ranking.*` properties and `auto-startup`

## 2. Domain Layer (`com.creditcard.operations.domain`)
- [x] Implement domain exceptions (`InvalidTransactionException`, `InvalidRankingQueryException`, `RankingStoreUnavailableException`)
- [x] Implement value objects and domain models (`Money`, `ClientId`, `CreditCardTransaction`, `RollingWindowPolicy`, `BuyerRankingEntry`, `TopBuyersSnapshot`)
- [x] Add domain unit tests (`MoneyTest`, `CreditCardTransactionTest`, `RollingWindowPolicyTest`)

## 3. Application Layer (`com.creditcard.operations.application`)
- [x] Define inbound ports (`GetTopBuyersUseCase`, `UpdateBuyerRankingUseCase`)
- [x] Define outbound ports (`BuyerRankingStorePort`, `ProcessedEventStorePort`)
- [x] Implement use case services (`GetTopBuyersService`, `UpdateBuyerRankingService`)
- [x] Add application service unit tests (`GetTopBuyersServiceTest`, `UpdateBuyerRankingServiceTest`)

## 4. Outbound Redis Adapter (`com.creditcard.operations.adapter.out.redis`)
- [x] Implement `RedisBuyerRankingAdapter` with Resilience4j CircuitBreaker (read) and Retry (write)
- [x] Implement `RedisProcessedEventAdapter` with Resilience4j Retry (claim) and best-effort release
- [x] Add Redis adapter resilience unit tests (`RedisBuyerRankingAdapterTest`, `RedisProcessedEventAdapterTest`)

## 5. Inbound Web Adapter (`com.creditcard.operations.adapter.in.web`)
- [x] Implement response DTO `record`s (`TopBuyersResponse`, `BuyerRankingItemResponse`)
- [x] Implement `TopBuyersController` (`GET /top-compradores`)
- [x] Implement `GlobalExceptionHandler` returning RFC 7807 `ProblemDetail` (`400`, `500`, `503`)
- [x] Add `@WebMvcTest` contract & RFC 7807 tests (`TopBuyersControllerTest`)

## 6. Inbound Kafka Streams Adapter (`com.creditcard.operations.adapter.in.stream`)
- [x] Implement `CreditCardTransactionPayload`, `TransactionEventParser`, `TransactionTimestampExtractor`, `RankingMetrics`, `BucketStoreKeys`
- [x] Implement `TopBuyersWindowProcessor` (1-min RocksDB buckets, 1-min `WALL_CLOCK_TIME` punctuator, dedup, rollback, DLT routing)
- [x] Implement `TopBuyersStreamTopology`
- [x] Add `TopologyTestDriver` tests (`TopBuyersStreamTopologyTest`)

## 7. Infrastructure Wiring & End-to-End Verification
- [x] Implement `RankingProperties`, `ResilienceConfig`, `ApplicationWiringConfig`, `KafkaStreamsConfig`
- [x] Add Testcontainers Kafka + Redis end-to-end integration test (`TopBuyersIntegrationTest`)
- [x] Run `./mvnw test` and `./mvnw verify` (including `ArchitectureTest`) and verify all tests pass
