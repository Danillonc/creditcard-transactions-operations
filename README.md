# creditcard-transactions-operations

Serviço backend de baixa latência para cálculo e consulta em tempo real do **ranking dos Top 1000 maiores compradores no cartão de crédito nos últimos 60 minutos**.

Construído em **Java 21**, **Spring Boot 4.2.1**, **Apache Kafka Streams 4.4.0 (RocksDB)**, **Redis (`ZSET`)** e **Resilience4j**, seguindo **Arquitetura Hexagonal (Ports & Adapters)** e **Spec-Driven Development (SDD)**.

---

## 1. Visão Geral e Escopo (System Design)

O serviço implementa os **Módulos 2, 3 e 4** do desenho de arquitetura do sistema:

```mermaid
flowchart LR
    subgraph M1["1. Ingestão (Upstream - Fora de Escopo)"]
        APP["Aplicação de Compras"]
        KAFKA[("Apache Kafka\ntransacoes-credito (6 partições)")]
        APP --> KAFKA
    end

    subgraph M2["2. Agregação no Fluxo (Kafka Streams)"]
        PROC["TopBuyersWindowProcessor\nBuckets 1 min + Punctuator 60s"]
        ROCKS[("RocksDB Local State\n- client-minute-buckets\n- minute-expiration-index\n(backed by Changelog Topics)")]
        DLT[("Apache Kafka DLT\ntransacoes-credito.DLT")]
        PROC <--> ROCKS
        PROC -. "Poison Pill /\nRedis indisponível" .-> DLT
    end

    subgraph M3["3. Materialização (Redis)"]
        ZSET[("Redis ZSET\nranking:top-buyers:60m")]
        DEDUP[("Redis STRING (SET NX, TTL 65m)\nranking:dedup:event:{id}")]
    end

    subgraph M4["4. Consulta (Baixa Latência)"]
        CLIENT["Cliente / App"]
        API["Ranking API\nGET /top-compradores"]
        CLIENT --> API
    end

    KAFKA -->|"Consume byte[] (key = clientId)"| PROC
    PROC -->|"Dedup SET NX"| DEDUP
    PROC -->|"ZADD / ZREM (Retry 3x)"| ZSET
    API -->|"ZREVRANGE WITHSCORES\n(Circuit Breaker)"| ZSET
```

- **Módulo 2 — Agregação no Fluxo (Kafka Streams + RocksDB):** Consome eventos de compras do tópico `transacoes-credito`, valida contrato/domínio, aplica deduplicação por `id`, agrega `SUM(amount)` por `clientId` em uma janela móvel de 60 minutos (buckets de 1 minuto em RocksDB) e executa evicção automática de buckets expirados.
- **Módulo 3 — Materialização (Redis `ZSET`):** Mantém continuamente o total consolidado dos últimos 60 minutos de cada comprador em um Sorted Set (`ranking:top-buyers:60m`), removendo (`ZREM`) clientes inativos quando o saldo na janela chega a zero.
- **Módulo 4 — Consulta de Baixa Latência (Ranking API):** Expõe `GET /top-compradores` lendo diretamente do `ZSET` ordenado (`O(log(N) + M)`), retornando até 1000 compradores em poucos milissegundos.
- **Fora de Escopo:** Módulo 1 (API de ingestão de compras e banco transacional/histórico).

---

## 2. Como o Processamento em Kafka Streams Funciona

### Quem é o consumidor?
Não há `@KafkaListener`. O consumidor é a própria engine do **Apache Kafka Streams**, inicializada pelo Spring via `@EnableKafkaStreams` (`KafkaStreamsConfig`).
- O `spring.kafka.streams.application-id` (`creditcard-top-buyers-streams`) atua como **Consumer Group ID** no cluster Kafka.
- Internamente, o Kafka Streams gerencia `StreamThread`(s) contendo `KafkaConsumer`, `KafkaProducer`, `StreamTask`(s) e instâncias locais de RocksDB.

### Particionamento, Escala e Recuperação de Falhas
- **Partições → Tasks (1:1):** O tópico `transacoes-credito` possui 6 partições. O Kafka Streams instancia 6 Tasks independentes, cada uma dona do seu estado RocksDB local.
- **Afinidade por `clientId`:** Os eventos são particionados pela chave `clientId`. Todas as compras do mesmo cliente caem sempre na mesma partição e na mesma Task, garantindo agregação local sem locks distribuídos nem race conditions.
- **Escala Horizontal:** Ao subir múltiplas réplicas com o mesmo `application-id`, o protocolo de Consumer Group redistribui as Tasks entre as instâncias (escala linear até o número de partições).
- **Durabilidade via Changelog Topics:** Os dois stores RocksDB persistentes criam automaticamente tópicos compactados de changelog no Kafka (`*-changelog`). Em caso de queda ou rebalanceamento para um pod sem disco local, o Kafka Streams reconstrói o RocksDB a partir do changelog antes de retomar o consumo.
- **Recuperação de Thread:** Falhas não tratadas em threads de stream acionam `StreamsUncaughtExceptionHandler` com `REPLACE_THREAD`, substituindo a thread sem derrubar a aplicação.

### Janela Móvel de 60 Minutos e Evicção (2 Stores RocksDB)
Para evitar amplificação de escrita (como ocorreria em janelas hopping de 60m com avanço de 1m) e evitar varreduras completas no estado local, a topologia utiliza dois `KeyValueStore<String, String>` persistentes no RocksDB:

1. **`client-minute-buckets`**
   - **Chave:** `<clientId>\u0000<epochMinute em 12 dígitos>`
   - **Valor:** soma exata em `BigDecimal` (escala 2, `HALF_UP`) das transações do cliente naquele minuto.
   - **Custo de cálculo:** range scan de no máximo 60 registros por cliente (`O(60) = O(1)`), sem colisão de prefixo entre `clientId`s graças ao separador `\u0000`.
2. **`minute-expiration-index`**
   - **Chave:** `<epochMinute em 12 dígitos>\u0000<clientId>`
   - **Valor:** `"1"`
   - **Evicção via Punctuator (`WALL_CLOCK_TIME`, a cada 60s):** Executa um range scan exclusivamente nas chaves com `epochMinute < cutoffMinute` (`O(expirados)`), recalcula o total ativo dos clientes afetados e sincroniza o Redis (`ZADD` se ainda houver saldo > 0, ou `ZREM` se o saldo zerar — removendo clientes inativos mesmo sem novos eventos no tópico).

---

## 3. Idempotência, Resiliência e Tratamento de Erros

### Fluxo por Evento (`TopBuyersWindowProcessor`)
1. **Event-Time Extraction (`TransactionTimestampExtractor`):** Extrai `timestamp` do payload JSON como timestamp de evento do Kafka Streams, com fallback seguro para o timestamp do record em caso de JSON inválido (permitindo encaminhamento para DLT).
2. **Validação & Poison Pills:** O stream consome `byte[]` brutos e valida JSON + invariantes de domínio (`id` UUID, `clientId` e `merchantId` não vazios, `amount > 0`, `timestamp` válido e `<= now + 5 min`). Falhas de validação não são retentadas: o payload original é encaminhado imediatamente para `transacoes-credito.DLT` com headers diagnósticos sem PII (`x-dlt-reason`, `x-dlt-original-topic`, `x-dlt-original-partition`, `x-dlt-original-offset`, `x-dlt-timestamp`).
3. **Eventos Atrasados (Late Events):** Eventos válidos com `timestamp` anterior à janela ativa de 60 minutos são descartados silenciosamente (sem envio para DLT), incrementando a métrica `ranking.events.late.discarded`.
4. **Deduplicação (`ProcessedEventStorePort`):** Antes de mutar o estado, tenta reservar a chave `ranking:dedup:event:{eventId}` no Redis via `SET NX` com TTL de **65 minutos**. Duplicatas são ignoradas e contabilizadas em `ranking.events.duplicate`.
5. **Consistência em Falha do Redis (Escrita):**
   - Operações de escrita/dedup no Redis usam **Resilience4j Retry** (máximo 3 tentativas, backoff exponencial iniciando em `200ms`, multiplicador `2.0`, jitter `0.2`).
   - Se o Redis permanecer indisponível na materialização (`ZADD`): o delta no RocksDB é **revertido (rollback)**, a chave de deduplicação no Redis sofre **release best-effort** (viabilizando replay futuro da DLT) e o evento é enviado para `transacoes-credito.DLT` com `x-dlt-reason=redis_unavailable`.
   - Se o Redis falhar durante a rotina de evicção do `Punctuator`, os buckets expirados permanecem no RocksDB e são reprocessados automaticamente no ciclo seguinte (60s).
6. **Resiliência na Leitura (`GET /top-compradores`):**
   - Timeout de cliente Redis configurado em `2000ms`.
   - Protegido por **Resilience4j Circuit Breaker** (`slidingWindowSize=10`, `minimumNumberOfCalls=5`, `failureRateThreshold=50%`, `waitDurationInOpenState=10s`, `permittedNumberOfCallsInHalfOpenState=3`).
   - Quando o Redis falha ou o circuito abre, a API responde fail-fast com **HTTP 503** em formato **RFC 7807 (`application/problem+json`)**.
7. **Precisão Monetária & Privacidade (LGPD):**
   - Cálculos internos e persistência em RocksDB usam `BigDecimal` (escala 2, `RoundingMode.HALF_UP`), eliminando erros de ponto flutuante. Conversão para `double` ocorre apenas na borda do Redis `ZSET` e serialização JSON.
   - `clientId` e `merchantId` são identificadores opacos (nunca CPF/email/PAN). Logs estruturados nunca imprimem payloads brutos ou dados sensíveis.

---

## 4. Arquitetura Hexagonal e Estrutura do Projeto

As fronteiras arquiteturais são validadas automaticamente em todo build pelo `ArchitectureTest` (**ArchUnit**): zero dependências de Spring/Kafka/Redis em `domain`, zero dependências de `adapter`/`infrastructure` em `application`, segregação estrita entre `adapter.in` e `adapter.out`, zero field injection e zero dependências cíclicas.

```text
├── docs/
│   └── architecture.md                     # ADR com decisões arquiteturais e harness
├── specs/
│   ├── openapi.yaml                        # Contrato REST OpenAPI 3.1 (v1.0.0)
│   ├── asyncapi.yaml                       # Contrato Kafka AsyncAPI 3.0 (v1.0.0)
│   └── top-buyers-ranking/
│       ├── spec.md                         # Especificação funcional/NFR (SDD Gate 1)
│       ├── plan.md                         # Plano técnico (SDD Gate 2)
│       └── tasks.md                        # Checklist atômico de implementação
├── docker-compose.yml                      # Kafka (KRaft), kafka-init, Kafka UI e Redis
└── src/main/java/com/creditcard/operations/
    ├── domain/
    │   ├── model/                          # Money, ClientId, CreditCardTransaction, RollingWindowPolicy, BuyerRankingEntry, TopBuyersSnapshot
    │   └── exception/                      # InvalidTransactionException, InvalidRankingQueryException, RankingStoreUnavailableException
    ├── application/
    │   ├── port/in/                        # GetTopBuyersUseCase, UpdateBuyerRankingUseCase
    │   ├── port/out/                       # BuyerRankingStorePort, ProcessedEventStorePort
    │   └── service/                        # GetTopBuyersService, UpdateBuyerRankingService
    ├── adapter/
    │   ├── in/web/                         # TopBuyersController, DTO records, GlobalExceptionHandler (RFC 7807)
    │   ├── in/stream/                      # TopBuyersStreamTopology, TopBuyersWindowProcessor, Parser, TimestampExtractor, Metrics
    │   └── out/redis/                      # RedisBuyerRankingAdapter, RedisProcessedEventAdapter
    └── infrastructure/config/              # RankingProperties, ResilienceConfig, ApplicationWiringConfig, KafkaStreamsConfig
```

---

## 5. Contratos de Interface

### 5.1 Evento Kafka (`specs/asyncapi.yaml`)
- **Tópico de entrada:** `transacoes-credito` (chave da mensagem: `clientId`)
- **Tópico de erro (DLT):** `transacoes-credito.DLT`

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "clientId": "cli-9f8e7d6c",
  "merchantId": "mrc-12345",
  "amount": 1542.50,
  "timestamp": "2026-12-30T18:40:00Z"
}
```

### 5.2 API REST (`specs/openapi.yaml`)
- **Endpoint:** `GET /top-compradores`
- **Query Param:** `limit` (opcional, inteiro entre `1` e `1000`, padrão `1000`)

**Resposta `200 OK` (`application/json`):**
```json
{
  "windowMinutes": 60,
  "generatedAt": "2026-12-30T18:45:00Z",
  "totalReturned": 2,
  "buyers": [
    {
      "rank": 1,
      "clientId": "cli-9f8e7d6c",
      "totalAmount": 15420.5
    },
    {
      "rank": 2,
      "clientId": "cli-1a2b3c4d",
      "totalAmount": 9800.0
    }
  ]
}
```

**Erros (`400`, `500`, `503` — RFC 7807 `application/problem+json`):**
```json
{
  "type": "urn:problem-type:ranking-store-unavailable",
  "title": "Ranking store unavailable",
  "status": 503,
  "detail": "Materialized ranking store is temporarily unavailable. Please retry shortly.",
  "instance": "/top-compradores"
}
```

---

## 6. Configuração e Variáveis de Ambiente

Definidas em `src/main/resources/application.yml`:

| Variável / Propriedade | Padrão | Descrição |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | Endereço do broker Kafka |
| `KAFKA_STREAMS_APP_ID` | `creditcard-top-buyers-streams` | `application.id` / Consumer Group ID do Kafka Streams |
| `KAFKA_STREAMS_AUTO_STARTUP` | `true` | Inicialização automática da topologia Kafka Streams |
| `APP_TRANSACTIONS_TOPIC` | `transacoes-credito` | Tópico de entrada de transações |
| `APP_TRANSACTIONS_DLT_TOPIC` | `transacoes-credito.DLT` | Tópico Dead-Letter |
| `REDIS_HOST` | `localhost` | Host do Redis |
| `REDIS_PORT` | `6379` | Porta do Redis (timeout `2000ms`) |
| `app.ranking.window-minutes` | `60` | Tamanho da janela móvel em minutos |
| `app.ranking.max-results` | `1000` | Limite máximo retornado pelo ranking |
| `app.ranking.redis-key` | `ranking:top-buyers:60m` | Chave do Redis `ZSET` |
| `app.ranking.dedup-ttl-minutes` | `65` | TTL das chaves de deduplicação no Redis |
| `app.ranking.max-future-skew-minutes` | `5` | Tolerância máxima de clock skew futuro |
| `app.ranking.punctuation-interval-seconds` | `60` | Periodicidade do `Punctuator` de evicção |

---

## 7. Como Executar Localmente

### Pré-requisitos
- Java 21+
- Docker e Docker Compose

### Passo 1: Subir infraestrutura local (Kafka, tópicos, Kafka UI e Redis)
```bash
docker compose up -d
```
Serviços disponíveis:
- **Kafka (host):** `localhost:9094` (`kafka-init` cria automaticamente `transacoes-credito` e `transacoes-credito.DLT`)
- **Kafka UI:** `http://localhost:8085`
- **Redis:** `localhost:6379`

### Passo 2: Iniciar a aplicação
```bash
./mvnw spring-boot:run
```

### Passo 3: Publicar uma transação de teste no Kafka
```bash
NOW=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
UUID=$(cat /proc/sys/kernel/random/uuid)
echo "cli-001:{\"id\":\"${UUID}\",\"clientId\":\"cli-001\",\"merchantId\":\"mrc-10\",\"amount\":250.75,\"timestamp\":\"${NOW}\"}" \
  | docker exec -i creditcard_kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 \
      --topic transacoes-credito \
      --property parse.key=true \
      --property key.separator=:
```

### Passo 4: Consultar o ranking na API
```bash
curl -s "http://localhost:8080/top-compradores?limit=10" | jq
```

Para inspecionar diretamente o `ZSET` no Redis:
```bash
docker exec -it creditcard_redis redis-cli ZREVRANGE ranking:top-buyers:60m 0 9 WITHSCORES
```

---

## 8. Observabilidade

Endpoints Actuator expostos:
- `GET /actuator/health`
- `GET /actuator/info`
- `GET /actuator/metrics`
- `GET /actuator/prometheus`

Métricas customizadas Micrometer/Prometheus:
- `ranking.events.processed` — eventos agregados e materializados com sucesso
- `ranking.events.duplicate` — eventos duplicados ignorados pela deduplicação
- `ranking.events.late.discarded` — eventos com mais de 60 minutos descartados sem DLT
- `ranking.events.dlt{reason="poison_pill"|"redis_unavailable"}` — eventos enviados para `transacoes-credito.DLT`
- `ranking.clients.evicted` — clientes inativos removidos do Redis `ZSET` pelo `Punctuator`

---

## 9. Testes e Verificação

Executar toda a suíte (unitários, `@WebMvcTest`, `TopologyTestDriver`, `ArchUnit` e integração com Testcontainers Kafka + Redis):

```bash
./mvnw clean verify
```

Cobertura automatizada:
- **Domínio e Aplicação:** precisão `BigDecimal`, invariantes, limites de janela 59m59s vs 60m00s e skew futuro.
- **Resiliência Redis:** abertura de Circuit Breaker e fail-fast em leitura; 3 tentativas de Retry com backoff exponencial + jitter em escrita/dedup.
- **Contrato Web & RFC 7807:** `@WebMvcTest` validando `200`, `400`, `500` e `503` em `application/problem+json` sem vazamento de stack traces.
- **Topologia Kafka Streams (`TopologyTestDriver`):** agregação em múltiplos buckets, evicção parcial e total via avanço de relógio, deduplicação, descarte de late events, roteamento de poison pills, rollback de RocksDB + release de dedup + replay em falha do Redis.
- **Arquitetura (`ArchitectureTest`):** validação estática das 5 regras Hexagonais com ArchUnit.
- **Integração End-to-End (`TopBuyersIntegrationTest`):** fluxo completo Kafka → Kafka Streams (RocksDB) → Redis `ZSET` → `GET /top-compradores` + validação de DLT em containers reais via Testcontainers.
