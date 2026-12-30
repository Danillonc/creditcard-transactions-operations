# Architecture Decision Record — creditcard-transactions-operations

> **Agent Directive:** Read this file before proposing structural changes. Treat these decisions as active law unless explicitly overridden by the Principal Architect.

## 1. Runtime & Core Stack
- **Java Version:** 21 LTS
- **Framework:** Spring Boot 4.2.1 (WebMVC, Kafka, Kafka Streams, Data Redis, Validation, Actuator)
- **Build Tool:** Maven (`./mvnw`)
- **Stream Processing:** Apache Kafka Streams (60-minute Sliding/Hopping Window, local RocksDB state store)
- **Materialized Read Store:** Redis (`ZSET` sorted set storing `client_id` -> `total_60min`)
- **Observability:** Spring Boot Actuator + Micrometer Prometheus
- **Testing & Harness:** JUnit, `kafka-streams-test-utils` (`TopologyTestDriver`), Testcontainers (Kafka + Redis), ArchUnit (`ArchitectureTest`)

## 2. Service Scope & Domain Metric
- **Scope:** Implements Modules 2, 3, and 4 of the System Design:
  - **2. Stream Aggregation (Kafka Streams):** Consumes `transacoes-credito`, groups by `clientId`, aggregates `SUM(amount)` over a 60-minute sliding/hopping window backed by RocksDB.
  - **3. Materialization:** Continuously writes/updates consolidated `clientId` + `total_60min` scores into a Redis `ZSET` (handling expiration/eviction of entries outside the 60-minute window).
  - **4. Low-Latency Query API:** Exposes `GET /top-compradores` returning the Top 1000 buyers ordered descending by total spend in the last 60 minutes in low milliseconds.
- **Out of Scope:** Module 1 (Purchase Application ingestion API and raw transactional/historical database).

## 3. Chosen Architectural Pattern
- **Pattern:** `[x] Hexagonal (Ports & Adapters)` | `[ ] Clean Architecture` | `[ ] Layered Architecture`
- **Rationale (Trade-off):** Event-driven streaming + materialized read model + low-latency REST query combine multiple infrastructure technologies (Kafka Streams/RocksDB, Redis ZSET, HTTP). Hexagonal isolates domain models, ranking invariants, and window aggregation semantics from framework and serialization details, keeping core logic fast to unit-test and resilient to infrastructure changes (e.g., swapping Redis ZSET for an indexed table).
- **Package Structure (`com.creditcard.operations`):**
  - `domain/model/` — Pure Java domain entities, value objects (`record`s), invariants (ZERO Spring/Kafka/Redis imports)
  - `domain/exception/` — Domain-specific exceptions
  - `application/port/in/` — Inbound use case interfaces (e.g., `GetTopBuyersUseCase`, `UpdateBuyerRankingUseCase`)
  - `application/port/out/` — Outbound port interfaces (e.g., `BuyerRankingStorePort`, `ProcessedEventStorePort`)
  - `application/service/` — Application use case implementations
  - `adapter/in/web/` — REST controllers, request/response DTO `record`s, RFC 7807 global exception handler
  - `adapter/in/stream/` — Kafka Streams topology, Serdes, event payload DTO `record`s
  - `adapter/out/redis/` — Redis `ZSET` adapter & deduplication/idempotency adapter
  - `infrastructure/config/` — Spring wiring, bean assembly, Kafka/Redis/Actuator configuration

## 4. Contracts & Specs Location
- **REST OpenAPI:** `specs/openapi.yaml`
- **AsyncAPI / Kafka Schemas:** `specs/asyncapi.yaml`
- **Feature Specs (SDD):** `specs/<feature-slug>/` (`spec.md`, `plan.md`, `tasks.md`)

## 5. Verification Harness (Definition of Done)
Every code change must pass:
- **Unit, Topology & Architecture Tests:** `./mvnw test` (includes `ArchitectureTest` and Kafka Streams `TopologyTestDriver` tests)
- **Integration Tests (Testcontainers Kafka + Redis):** `./mvnw verify`
