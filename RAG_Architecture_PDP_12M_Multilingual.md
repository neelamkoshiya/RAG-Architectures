# RAG System Architecture: 12M Product Catalog, 14 Languages, 400ms SLA
### Expert Technical Design — v1.0

---

## 1. Executive Summary

This document specifies a production-grade Retrieval-Augmented Generation (RAG) architecture for a 12-million-product e-commerce catalog, served in 14 languages at ≤400ms P95 end-to-end latency with 50,000+ QPS peak throughput. The system supports three query modalities: **semantic search**, **conversational Q&A**, and **multi-product comparison reasoning**.

Key design axioms:
- **Retrieval is the critical path.** Generation can be parallelised, cached, or deferred — retrieval cannot. Every latency optimisation prioritises the retrieve→rerank pipeline.
- **Multilingual is a first-class concern, not an afterthought.** Language detection, routing, embedding model selection, and LLM prompting are all language-aware from day one.
- **The catalog is a stream, not a snapshot.** Daily delta ingestion is treated as a continuous near-real-time CDC (Change Data Capture) pipeline, not a nightly batch job.
- **Cache aggressively, invalidate precisely.** At 50K QPS with a slowly-changing catalog, the majority of compute can be eliminated via layered caching.

---

## 2. Constraints and Requirements Matrix

| Dimension | Requirement | Design Impact |
|---|---|---|
| Catalog size | 12M SKUs | Sharded vector index; distributed ID-to-chunk map |
| Languages | 14 (EN, ES, FR, DE, IT, PT, ZH, JA, KO, AR, HI, NL, PL, TR) | Multilingual embeddings; per-language LLM routing; RTL/LTR handling |
| Latency SLA | P95 ≤ 400ms | Strict latency budget per layer; aggressive caching; async generation |
| Catalog freshness | Daily updates | CDC pipeline; incremental index patching; cache TTL alignment |
| Peak QPS | 50K+ | Horizontal vector DB sharding; stateless API tier; query result cache |
| Query types | Semantic search, Q&A, Comparison | Query classification gate; mode-specific retrieval strategies |

### 2.1 Latency Budget (end-to-end, P95)

```
Total budget:                          400ms
├── Network ingress (edge → API):       10ms
├── Query analysis & routing:           15ms   ← language detect + query classify
├── Query embedding (inference):        20ms   ← GPU-backed, batched
├── Vector retrieval (ANN search):      25ms   ← HNSW, pre-filtered
├── Reranking (cross-encoder):          40ms   ← top-K candidate rerank
├── Context assembly & prompt build:    10ms
├── LLM generation (token streaming):  240ms  ← first token; stream remainder
├── Response serialisation + egress:    20ms
└── Slack / P95 headroom:              20ms
```

> **Critical path note:** For semantic search (no generation), budget collapses to ~120ms, giving substantial headroom. For Q&A and comparison, generation dominates; streaming is mandatory so perceived latency (time-to-first-token) stays under 400ms even if full response takes 1–2 seconds.

---

## 3. System Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           QUERY PLANE (Online)                               │
│                                                                               │
│  Client ──► Edge CDN/WAF ──► API Gateway (rate-limit, auth, lang-detect)    │
│                                    │                                          │
│                          ┌─────────▼──────────┐                             │
│                          │  Query Orchestrator  │  ← stateless, horizontal   │
│                          │  (classify + route)  │                             │
│                          └──┬──────┬───────┬───┘                             │
│                Semantic      │  Q&A │  Cmp  │                                 │
│                Search        │      │       │                                 │
│                  │           │      │       │                                 │
│              ┌───▼───────────▼──────▼───────▼────┐                           │
│              │         Retrieval Service           │                          │
│              │  embed → ANN → filter → rerank      │                          │
│              └───────────────┬───────────────────┘                           │
│                              │                                                │
│              ┌───────────────▼───────────────────┐                           │
│              │       Vector Store Cluster         │                           │
│              │  (Qdrant / Weaviate sharded)        │                          │
│              └───────────────┬───────────────────┘                           │
│                              │ hits                                           │
│              ┌───────────────▼───────────────────┐                           │
│              │        Metadata Store              │                           │
│              │  (Redis cluster — full PDP payload) │                         │
│              └───────────────┬───────────────────┘                           │
│                              │                                                │
│              ┌───────────────▼───────────────────┐                           │
│              │       Generation Service           │                           │
│              │  (vLLM / Bedrock — per lang route) │                          │
│              └───────────────────────────────────┘                           │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                          DATA PLANE (Offline / Near-RT)                       │
│                                                                               │
│  Source Systems (PIM/ERP) ──► CDC Connector (Debezium/Kafka)                │
│                                    │                                          │
│                          ┌─────────▼──────────┐                             │
│                          │   Ingestion Worker   │  (Flink / Spark Streaming) │
│                          │  chunk → normalise → │                             │
│                          │  translate → embed   │                             │
│                          └──────────┬──────────┘                             │
│                                     │                                         │
│               ┌─────────────────────▼──────────────────┐                    │
│               │                                          │                   │
│    ┌──────────▼────┐  ┌──────────────┐  ┌──────────────▼──────┐            │
│    │  Vector Store  │  │ Object Store  │  │   Metadata / Cache   │           │
│    │  (sharded)     │  │ (S3 — chunks) │  │   (Redis + Postgres) │           │
│    └───────────────┘  └──────────────┘  └─────────────────────┘            │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Data Layer Design

### 4.1 Document Model and Chunking Strategy

Each Product Detail Page (PDP) is **not** stored as a single embedding. A 12M-product catalog with rich content (title, description, specs, attributes, FAQs, reviews) would exceed context limits and destroy retrieval precision. Instead, each PDP is decomposed into typed chunks.

**Chunk taxonomy per product:**

| Chunk Type | Content | Avg Tokens | Embedding Strategy |
|---|---|---|---|
| `title_attrs` | Title + brand + category + key attributes | 80–120 | Semantic embed (critical) |
| `description` | Long-form description, split at 512-token windows with 64-token overlap | 512 | Semantic embed |
| `spec_table` | Structured specs serialised as "key: value" pairs | 200–400 | Semantic embed |
| `faq` | Individual Q+A pairs | 100–200 | Semantic embed (QA-optimised) |
| `review_summary` | Synthesised review digest (pre-generated offline) | 150–300 | Semantic embed |

**Chunking decision rationale:**
- Splitting at 512 tokens with overlap preserves context across boundaries — critical for descriptions that span multiple paragraphs.
- FAQ chunks are stored as individual Q+A pairs because FAQ retrieval is a distinct semantic task; embedding a full FAQ section would dilute recall.
- `spec_table` chunks use key:value serialisation rather than prose so the embedding captures attribute-value relationships (e.g. "RAM: 16GB") rather than syntactic noise.

**Estimated index size:**
```
12M products × avg 6 chunks/product = 72M vectors
72M × 1024 dimensions × 4 bytes (fp32) = ~295GB raw
With HNSW graph overhead (~30%): ~385GB
Compressed (int8 quantisation): ~100GB per shard
```

### 4.2 Multilingual Embedding Architecture

**Chosen embedding model: `multilingual-e5-large` (Microsoft) or `paraphrase-multilingual-mpnet-base-v2`**

**Rationale for a single multilingual model over language-specific models:**

| Approach | Pros | Cons | Decision |
|---|---|---|---|
| Per-language monolingual models (14×) | Highest quality per language | 14× index storage, 14× inference fleet, complex routing | Rejected |
| Single multilingual model | 1 index, cross-lingual retrieval works natively | Slightly lower per-language quality vs mono | Selected |
| Translate-then-embed (translate to EN, embed EN) | Reuse high-quality EN model | Translation latency (60–80ms), error propagation, loses nuance for ZH/JA | Rejected for query path, retained for index build |

**Cross-lingual retrieval:** With multilingual embeddings, a query in French can retrieve a product whose embeddings were built from English content. This is the key architectural benefit: the index is built once in the source language(s) of the catalog, and queries in any of the 14 languages retrieve correctly.

**Embedding model deployment:** GPU inference nodes (A10G/L4 class), batch size 32, mean latency 18ms. Two pools: one for online query embedding (latency-optimised), one for offline index build (throughput-optimised).

### 4.3 Source-Language Handling for Index Build

The catalog content may be in one or multiple source languages. The recommended strategy:

1. **Index primary content in English** (or the catalog's canonical language). Translate non-English source content to English at index-build time using a high-quality MT system (DeepL API or NLLB-200).
2. **Store original-language text as metadata** for retrieval and display.
3. **Add language-specific keyword fields** (BM25-compatible) for each of the 14 languages as supplementary signal.

This means a French query retrieves English-embedded product text, which works because the multilingual model places both in the same embedding space. The LLM generation step then responds in the user's detected language.

---

## 5. Vector Store Design

### 5.1 Technology Selection

**Selected: Qdrant** (self-hosted on Kubernetes) with Weaviate as a secondary evaluation option.

| Criterion | Qdrant | Weaviate | Milvus | pgvector |
|---|---|---|---|---|
| 72M vector scale | Proven at 100M+ | Proven | Purpose-built | Struggles past 10M |
| Sharding + replication | Native | Native | Native | Manual |
| Filtered ANN (payload filters) | Pre-filtering, fast | Supported | Supported | Post-filter only |
| Quantisation (int8/binary) | Native scalar quant | PQ supported | IVF+PQ | N/A |
| Hybrid search (dense + sparse) | v1.7+ native | BM25 fusion | Plugin-based | No |
| Operational simplicity | Single binary | JVM-based, heavier | Complex deployment | Simplest |

**Qdrant selected** for pre-filtering capability (critical for category/brand facets), native hybrid search, and lightweight operational footprint.

### 5.2 Sharding Strategy

```
72M vectors across 12 shards (6M vectors per shard)
Each shard: 3 replicas (1 primary + 2 read replicas)
Total shard-replica instances: 36

Sharding key: product_id % 12  (consistent hash)
Each shard node: 32GB RAM, 16 vCPU, NVMe SSD
Qdrant collection: payload index on [category, brand, language, price_range, in_stock]
```

**Why 12 shards:** Allows each shard to serve ~6M vectors, well within Qdrant's tested range for sub-25ms ANN latency. Shard count is a multiple of typical cluster sizes.

**Read replica topology:** Each shard has 2 read replicas. The retrieval service load-balances ANN reads across all 3 replicas (round-robin), giving effective 36-node read capacity while maintaining consistency for writes via primary-only ingestion.

### 5.3 HNSW Index Parameters

```yaml
hnsw_config:
  m: 16              # number of edges per node — higher = better recall, more memory
  ef_construct: 200  # build-time exploration — set once at index build
  ef: 128            # query-time exploration — trade recall vs latency
  
# Recall@10 target: >= 0.95
# ANN latency target: <= 25ms at P95
# Memory: ~100GB per shard after int8 scalar quantisation
```

**Quantisation decision:** int8 scalar quantisation reduces memory 4× with <2% recall degradation. Binary quantisation (32× reduction) was rejected because the ~8% recall degradation is unacceptable for a commerce use case where missing the right product has direct revenue impact.

### 5.4 Hybrid Search (Dense + Sparse)

For product retrieval, pure semantic search has weaknesses: exact model numbers (e.g. "iPhone 15 Pro Max"), SKU codes, and highly specific attribute queries (e.g., "USB-C 240W charging") perform poorly with dense vectors alone.

**Solution: BM25 + Dense fusion via Reciprocal Rank Fusion**

```
hybrid_score = RRF(dense_rank, bm25_rank, k=60)
```

Qdrant's sparse vectors (v1.7+) enable storing BM25-compatible sparse representations alongside dense vectors in the same collection. At query time, dense ANN and sparse BM25 both run in parallel; results are fused before reranking.

**Weight tuning by query type:**
- Navigational ("Sony WH-1000XM5"): BM25 weight 0.7, dense 0.3
- Exploratory ("noise-cancelling headphones for travel"): Dense 0.8, BM25 0.2
- Attribute-specific ("headphones under $200 with ANC"): Dense 0.6, BM25 0.4 + hard filter on price

---

## 6. Retrieval Pipeline

### 6.1 Query Orchestration Layer

The Query Orchestrator is a stateless service (Go or Rust, 50–100ms budget) that performs:

```
1. Language detection           → lingua (offline, <1ms)
2. Query classification         → lightweight classifier (distilbert fine-tuned, 5ms)
   ├── Type: {navigational, exploratory, comparison, conversational}
   └── Intent signals: facets, price mentions, brand mentions, comparison words
3. Query expansion              → optional, only for short/ambiguous queries
   └── LLM-based HyDE (Hypothetical Document Embeddings) — adds 20ms, gated by confidence
4. Route to retrieval strategy  → (see §6.2)
5. Assemble prompt + call LLM   → only for Q&A and comparison modes
```

**Query classification model:** A fine-tuned DistilBERT (66M params) running on CPU clusters — fast enough to fit in the 15ms budget. Training data: human-labelled query logs + synthetic examples. Four-class classifier: navigational / exploratory / comparison / conversational.

### 6.2 Mode-Specific Retrieval Strategies

#### Mode A: Semantic Search

```
Flow:
  Query → embed (20ms)
        → hybrid ANN on Qdrant, top-50 candidates (25ms)
        → rerank with cross-encoder, top-10 (40ms)
        → metadata hydration from Redis (5ms)
        → return ranked product cards
        
Total: ~90–100ms  (well within 400ms; 300ms to spare for UI rendering)
```

No generation step. Response is a ranked list of product IDs + display metadata. This mode can be heavily cached: identical or near-identical query strings hit a semantic query cache (see §8).

**Filtering:** Category, brand, price range, and availability filters are applied as **pre-filters** in Qdrant before ANN search. Pre-filtering on indexed payload fields adds only 2–3ms vs post-filtering which requires fetching full result sets.

#### Mode B: Conversational Q&A

```
Flow:
  Query → language detect + classify (15ms)
        → embed query (20ms)
        → ANN retrieval top-20 (25ms)
        → rerank top-5 (40ms)
        → metadata hydration: fetch full PDP chunks from Redis (10ms)
        → build prompt with top-5 chunks as context (5ms)
        → stream LLM response (first token <= 240ms)
        
Total to first token: ~355ms  (fits within 400ms)
```

**Context window management:** Top-5 chunks × avg 400 tokens = 2,000 tokens of context. Fits comfortably in 4K context models. For comparison mode, this expands to 4,000–6,000 tokens.

**Prompt engineering for multilingual Q&A:**
```
System: You are a product assistant. Answer ONLY from the provided product context.
        Respond in {detected_language}. If the answer is not in the context, say so.
        Do not invent specifications.
        
Context: [chunk_1] ... [chunk_5]

User query ({language}): {query}
```

The explicit "respond in {language}" directive is critical — without it, LLMs default to English when product context is in English.

#### Mode C: Multi-Product Comparison

```
Flow:
  Query → parse comparison entities (product names/IDs) (10ms)
        → for each entity: parallel ANN retrieval top-5 (25ms, all in parallel)
        → rerank per product (40ms, parallel)
        → hydrate full spec_table chunks for each product (10ms)
        → assemble comparison prompt (10ms)
        → stream LLM structured comparison table (first token <= 260ms)
```

**Parallel retrieval:** All per-product retrievals fire concurrently via async fan-out. For a 3-product comparison: 3 parallel ANN queries × 25ms each = still 25ms total (not 75ms).

**Structured output:** LLM is prompted to return a markdown comparison table (or JSON for API consumers). Temperature = 0 to ensure deterministic, factual comparisons.

---

## 7. Reranking Layer

**Technology: cross-encoder reranker** — `ms-marco-MiniLM-L-12-v2` or multilingual equivalent `cross-encoder/mmarco-mMiniLMv2-L12-H384-v1`

| Approach | Latency | Quality | Decision |
|---|---|---|---|
| No reranking (pure ANN rank) | 0ms | Moderate — cosine similarity ≠ task relevance | Suboptimal for Q&A |
| Bi-encoder rerank (second pass) | 8ms | Slightly better than ANN alone | Marginal gain |
| Cross-encoder rerank (top-50 → top-10) | 35–45ms | Significantly better, reads full query-chunk pair jointly | Selected |
| LLM-as-reranker (pairwise) | 200ms+ | Best quality | Too slow |

Cross-encoder receives (query, chunk_text) pairs and scores relevance 0–1. This is a **full attention** model — it reads the query and document jointly, unlike bi-encoders which embed independently. The quality improvement is substantial for commerce queries (e.g., distinguishing "charger cable" vs "cable management" for the query "charging cable").

**Deployment:** Cross-encoder runs on GPU pods (T4 class), batch size 50 (all candidates per query in one batch), mean latency 38ms. Auto-scales based on queue depth.

---

## 8. Caching Architecture

At 50K QPS with 12M products and a slowly-changing catalog, caching is not optional — it is the primary scaling mechanism.

### 8.1 Cache Layers

```
Layer 1: Edge Cache (CDN — Cloudflare / Fastly)
  - What: Semantic Search results only (deterministic, no personalisation)
  - Key: hash(normalised_query + lang + country + facets)
  - TTL: 10 minutes
  - Hit rate target: 30–40% of search traffic

Layer 2: Query Result Cache (Redis Cluster)
  - What: Full API response payloads for search + Q&A
  - Key: hash(query_embedding_quantised + mode + lang + facets)  — semantic cache key
  - TTL: 30 minutes
  - Hit rate target: 50–65%
  - Implementation: ANN on cached query embeddings (paraphrase-aware)

Layer 3: Embedding Cache (Redis)
  - What: Query embedding vectors
  - Key: hash(query_text + lang + model_version)
  - TTL: 6 hours

Layer 4: Metadata Cache (Redis Cluster)
  - What: Full PDP chunk payloads (by product_id + chunk_type)
  - Key: product_id:chunk_type:lang
  - TTL: 26 hours (longer than 24h update cycle)
  - Memory: ~12M products × 6 chunks × 1KB avg = ~72GB
  - Eviction: LRU; hot products stay cached indefinitely
```

### 8.2 Semantic Query Cache

Standard caches key on exact strings. The semantic cache keys on embedding similarity: if query Q1 is within cosine distance 0.05 of cached query Q2, return Q2's result. This dramatically improves cache hit rates for paraphrases ("best laptop for gaming" and "top gaming laptops" resolve to the same cache entry).

**Implementation:** A small dedicated Qdrant collection holds vectors of recently-served queries mapped to their result UUIDs. On query: embed → ANN on cache index → if similarity ≥ threshold, return cached result without touching the main index.

### 8.3 Cache Invalidation on Daily Update

```
CDC event arrives for product_id P:
  1. Delete Redis keys: P:*  (all chunks)
  2. Re-embed updated chunks → upsert to Qdrant vectors
  3. Publish invalidation event to CDN via cache purge API (tag: product:{P})
  4. Increment catalog_version counter
  5. Query cache TTL expiry (30min) handles stale query results for non-critical updates
  6. For critical changes (price, stock-out): active invalidation via Redis hot-invalidation Set
```

---

## 9. Generation Layer

### 9.1 LLM Selection and Routing

**Routing by language and query complexity:**

| Language Group | Default Model | Rationale |
|---|---|---|
| EN, FR, DE, ES, IT, PT, NL, PL | GPT-4o-mini via Azure OpenAI | Excellent multilingual, ~200ms first-token, cost-effective |
| ZH, JA, KO | Qwen-2.5-7B (self-hosted vLLM) | CJK-purpose-built; Western LLMs have uneven CJK quality |
| AR | Command R+ (Cohere) or GPT-4o | Strong RTL and Arabic morphological understanding |
| HI, TR | GPT-4o-mini | Acceptable quality; monitored |
| Comparison (all languages) | GPT-4o | Complex structured output; quality difference is material |

### 9.2 vLLM Deployment (Self-Hosted Path)

For CJK and high-volume languages where per-token API costs become prohibitive:

```yaml
vLLM config:
  model: Qwen/Qwen2.5-7B-Instruct
  gpu: A100-80GB (4x per node, tensor parallel)
  tensor_parallel: 4
  max_batch_size: 32
  max_model_len: 8192
  quantisation: AWQ (4-bit)
  
Expected throughput: ~800 tokens/sec per node
Expected first-token latency: ~180ms at batch=1, ~220ms at batch=8
```

### 9.3 Streaming Protocol

All generation responses use **Server-Sent Events (SSE)** streaming. The UI renders tokens as they arrive, meeting the 400ms perceived-latency SLA even when full generation takes 1.5–2 seconds.

```
User experience:
  t=0ms:    Request sent
  t=355ms:  First token rendered ("The Sony WH-1000XM5 features...")  ← SLA met
  t=1200ms: Full response complete
```

---

## 10. Daily Catalog Update Pipeline

### 10.1 Pipeline Architecture

```
PIM / ERP System
    │
    ▼  (Debezium CDC → Kafka topic: product.changes)
Kafka Consumer Group: ingestion-workers (Apache Flink)
    │
    Per-event processing:
    1. Deserialise + validate PDP event
    2. Normalise (clean HTML, strip PII)
    3. Chunk (per §4.1 taxonomy)
    4. Language detection on source content
    5. Translate non-primary chunks if needed
    6. Embed all chunks (batch embedding service)
    7. Upsert to Qdrant (by product_id)
    8. Upsert to Redis metadata store
    9. Emit cache invalidation event
    10. Write audit log to S3
    │
    ▼ (Flink sink)
  Qdrant + Redis + S3 raw store
```

### 10.2 Throughput and SLA

Daily delta assumption: 2–5% of catalog updates daily = 240K–600K products/day.

```
600K products × 6 chunks = 3.6M upserts/day
3.6M / 86,400 seconds = ~42 upserts/second sustained

Embedding throughput:
  42 products/sec × 6 chunks × batch=32 → ~8 GPU batch calls/sec
  Well within A10G capacity of ~140 batch calls/sec

Qdrant upsert throughput: 10K–50K vectors/sec per shard — no bottleneck
```

### 10.3 Full Reindex Strategy

For embedding model upgrades or schema changes:

```
1. Spin up shadow Qdrant cluster (new collection: products_v2)
2. Read all 12M PDPs from S3 raw store in parallel Spark job
3. Embed in batch on GPU fleet:
   72M vectors at batch=32: ~31 GPU-hours on 8× A10G nodes
4. Populate products_v2 collection
5. Blue-green switch: update retrieval service config to products_v2
6. Decommission products_v1
Target: full reindex < 24 hours
```

---

## 11. Concurrency and Scaling Model

### 11.1 Capacity Planning at 50K QPS

Assuming query type distribution: 70% semantic search, 25% Q&A, 5% comparison.

| Component | QPS served | Instances | Notes |
|---|---|---|---|
| API Gateway | 50,000 | 10× | NGINX / Envoy, horizontal |
| Query Orchestrator | 50,000 | 50× | Go pods, 1K QPS each |
| Embedding Service (query) | ~35,000 | 8× GPU A10G | Cache absorbs ~30%; A10G: ~4,500 QPS batched |
| Qdrant ANN (shard-replicas) | 35,000 | 36× | 36 shard-replicas, ~1K QPS each |
| Reranker Service | 35,000 | 20× GPU T4 | T4: ~1,750 QPS |
| Redis Cluster (metadata) | ~200,000 | 20 nodes r6g.2xl | Metadata + cache reads ~4× QPS |
| LLM Generation | ~15,000 | 30× GPU A100/A10G | Only Q&A+compare + cache miss; ~500 QPS/node streaming |

### 11.2 Auto-Scaling Triggers

- **Embedding Service:** Scale on GPU utilisation >70% or queue depth >500
- **Qdrant:** Scale read replicas on p99 ANN latency >30ms
- **Reranker:** Scale on p99 latency >50ms or queue >200
- **LLM nodes:** Scale on token queue depth >1000 or TTFT >300ms

All services deploy on Kubernetes with HPA + KEDA (queue-depth-based autoscaling).

---

## 12. Multilingual Deep-Dive

### 12.1 Language Detection

Tool: **lingua-py** (offline, 50-language model, <1ms on CPU). Applied at the API gateway so language is available to all downstream services without re-detection. Fallback: if confidence < 0.85, default to English and log for monitoring.

### 12.2 RTL Language Handling (Arabic)

Arabic requires special handling in: response formatting (include `text_direction: "rtl"` field in JSON), LLM prompting (system prompt explicitly instructs Arabic output), and chunk storage (Arabic-language metadata stored separately from LTR chunks). API consumers must respect `text_direction` in rendering.

### 12.3 CJK Tokenisation (ZH, JA, KO)

CJK languages have no whitespace tokenisation. BM25 sparse vectors for these languages use **character n-gram tokenisation** rather than whitespace splitting. Qdrant sparse vectors for CJK queries are built with language-aware tokenisers (Jieba for ZH, MeCab for JA, Mecab-ko for KO) at both index and query time.

### 12.4 Translation Quality Monitoring

A/B testing framework compares retrieval quality across languages via NDCG@10 per language, answer faithfulness (LLM-as-judge vs ground-truth PDP content), and click-through / add-to-cart rates as business proxy metrics. Alert threshold: >5% NDCG@10 degradation week-over-week triggers investigation.

---

## 13. Observability and Monitoring

### 13.1 Metrics Stack

**OpenTelemetry → Prometheus → Grafana**

Key dashboards:
- Latency percentiles (P50/P95/P99) per component, language, query type, and country
- Cache hit rates per layer
- Retrieval quality: NDCG@K (sampled, judged offline)
- Generation quality: hallucination rate (LLM-as-judge, 1% sample), groundedness score
- Ingestion lag: time from PIM update to index availability

### 13.2 Distributed Tracing

Full distributed traces via **Jaeger/Tempo** with trace IDs propagated through every hop:
```
request_id → query_embed_span → qdrant_span → rerank_span → llm_span → response_span
```
Every latency SLA breach is automatically captured with full trace context for root-cause analysis.

### 13.3 RAG-Specific Quality Metrics

| Metric | Definition | Target |
|---|---|---|
| Retrieval recall@K | % of relevant products in top-K | >0.90 |
| Answer faithfulness | LLM answer supported by retrieved context | >0.95 |
| Hallucination rate | Factual claims not in context | <0.02 |
| Context relevance | Retrieved chunks relevant to query | >0.85 |
| Latency SLA compliance | P95 ≤ 400ms | >99.5% |

---

## 14. Security and Compliance

- **Query sanitisation:** All queries stripped of injection attempts before embedding (LLM prompt injection defence)
- **PII in queries:** Query logger filters and masks detected PII (email, phone, name patterns)
- **Access control:** Product visibility rules (region-restricted items, B2B-only items) enforced as Qdrant payload pre-filters — restricted products never appear in results regardless of vector similarity
- **Rate limiting:** Per-user, per-IP, and per-tenant limits at API gateway
- **Model output filtering:** Generation responses pass through a PII/toxicity filter before return (<5ms, lightweight classifier)
- **Audit logging:** All Q&A queries and LLM responses logged to immutable S3 with 90-day retention

---

## 15. Technology Stack Summary

| Layer | Technology | Rationale |
|---|---|---|
| API Gateway | Kong / Envoy | Rate limiting, auth, language detection header injection |
| Query Orchestrator | Go (fiber) | Sub-millisecond overhead; goroutine concurrency |
| Embedding | multilingual-e5-large on Triton Inference Server | ONNX-optimised, GPU batching, 14 languages |
| Vector Store | Qdrant (self-hosted, Kubernetes) | Pre-filtering, hybrid search, int8 quant, Rust performance |
| Sparse BM25 | Qdrant native sparse vectors | Unified store, no separate Elasticsearch cluster |
| Reranker | cross-encoder/mmarco on TorchServe | Multilingual, full-attention precision |
| Metadata Store | Redis Cluster (Valkey) | Sub-millisecond PDP payload retrieval |
| LLM (EN/EU langs) | GPT-4o-mini (Azure OpenAI) | Cost, latency, multilingual quality |
| LLM (CJK) | Qwen2.5-7B on vLLM | CJK-optimised, self-hosted cost control |
| Message Bus | Apache Kafka | CDC fan-out, ingestion worker decoupling |
| Stream Processing | Apache Flink | Exactly-once semantics on catalog updates |
| Object Storage | S3 / GCS | Raw PDP store for reindex, audit logs |
| Observability | OTel + Prometheus + Grafana + Jaeger | Full-stack tracing and metrics |
| Deployment | Kubernetes + Helm + ArgoCD | GitOps, horizontal scaling, multi-region |

---

## 16. Key Architectural Decisions — Decision Log

| Decision | Options Considered | Chosen | Rationale |
|---|---|---|---|
| Embedding strategy | 14× mono models vs 1 multilingual | 1 multilingual | 14× storage/ops reduction outweighs small quality delta |
| Vector DB | Qdrant vs Weaviate vs Milvus vs pgvector | Qdrant | Pre-filtering, hybrid search, Rust latency, simpler ops |
| Chunking | Whole PDP vs typed chunks | Typed chunks | spec_table, FAQ, description have distinct semantic signatures |
| Quantisation | FP32 vs INT8 vs Binary | INT8 | 4× memory reduction, <2% recall loss — binary's 8% loss too high |
| Reranking | None vs bi-encoder vs cross-encoder vs LLM | Cross-encoder | Best recall-latency tradeoff; 40ms well within budget |
| LLM routing | Single model vs language-specific | Language-specific routing | CJK and Arabic quality requires domain-specific models |
| Cache key | Exact string vs semantic embedding | Semantic cache | Paraphrase hit rate dramatically improves efficiency at scale |
| Catalog updates | Nightly batch vs CDC stream | CDC stream (Kafka/Flink) | Decouples from batch window; fine-grained freshness control |
| Index freshness | Sync update vs async | Async with TTL | Vector DB eventual consistency (seconds) acceptable; TTL manages visibility |

---

## 17. Failure Modes and Mitigations

| Failure | Impact | Mitigation |
|---|---|---|
| Qdrant shard unavailable | 1/12 queries miss a shard | Automatic failover to replica; degraded recall flagged in response header |
| Embedding service overloaded | Query latency spike | Queue-based backpressure; fallback to BM25-only search |
| LLM provider outage | Q&A / comparison unavailable | Return retrieval results only; surface "detailed answers unavailable" |
| Redis metadata cache miss | +20ms latency | Postgres hot-standby as L3 fallback |
| Ingestion lag > 2 hours | Stale catalog | Alert + SLA breach reporting; acceptable within daily update cadence |
| Multilingual model drift | Quality degradation per language | Per-language NDCG monitoring; rollback to previous checkpoint |

---

*Document version: 1.0 | Architecture scope: Online query plane + offline ingestion + multilingual RAG*
*Design constraints: 12M products, 14 languages, P95 ≤ 400ms, 50K+ QPS*
