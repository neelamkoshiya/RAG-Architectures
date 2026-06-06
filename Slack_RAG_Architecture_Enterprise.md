# Slack RAG System Architecture: Enterprise Knowledge Intelligence
### Expert Technical Design — v1.0
### Use Cases: Internal Q&A · Decision Retrieval · Cross-Workspace Search · Multi-Source Knowledge

---

## 1. Executive Summary

This document specifies a production-grade RAG system for enterprise Slack knowledge retrieval at scale: 50,000+ users, 5+ years of message history, spanning Slack, Confluence, Jira/Linear, GitHub, and Google Drive. The system answers questions like "What did we decide about the payments API in March?", "Find the discussion about dropping support for IE11", and "What's our current policy on vendor security reviews?"

This is a fundamentally harder problem than product catalog RAG because:

- **The data is conversational, not structured.** Slack threads contain signal buried in noise: jokes, reactions, tangents, and the actual decision in reply #17.
- **Permissions are the most complex constraint.** Every retrieval must be access-controlled at the document, channel, and user level. A user asking a question must only see content they were already authorised to see.
- **The unit of meaning is the thread, not the message.** A single Slack message without its thread context is often meaningless.
- **Decisions are distributed.** The same decision may be referenced across a Slack thread, a Confluence page update, a Jira ticket comment, and a GitHub PR description. Synthesis across sources is required.
- **Content is ephemeral and high-velocity.** Enterprise Slack generates millions of messages per day. The ingestion pipeline must be near-real-time, not daily.

Key design axioms:

- **Permission-first architecture.** Access control is enforced at retrieval time, not post-retrieval. No document is ever returned to a user who lacks permission, regardless of semantic similarity.
- **Thread is the atomic unit.** Slack messages are indexed as thread-level documents with message-level granularity for retrieval, but assembled as threads for LLM context.
- **Source provenance is mandatory.** Every answer must cite the exact source: channel name, date, author, and deep-link. Trust in the system is impossible without traceability.
- **Multi-source fusion is deliberate, not accidental.** When a question spans Slack + Confluence + Jira, the retrieval strategy must explicitly fan out across sources, not hope one source contains everything.

---

## 2. Constraints and Requirements Matrix

| Dimension | Requirement | Design Impact |
|---|---|---|
| Users | 50,000+ active | Per-user permission graph; sharded user-ACL index |
| History depth | 5+ years | ~500M–2B messages estimated; partitioned index by time |
| Data sources | Slack, Confluence, Jira/Linear, GitHub, Google Drive | Source-specific connectors; unified document schema |
| Query types | Q&A, decision retrieval, cross-workspace search | Intent classification; multi-source fan-out; synthesis |
| Permission model | Channel-level, workspace-level, document-level | Per-user ACL checked at retrieval time; no post-filtering |
| Latency | Interactive: P95 ≤ 3s (acceptable for knowledge retrieval) | Streaming generation; retrieval ≤ 500ms |
| Freshness | Near-real-time (minutes, not hours) | Event-driven ingestion via Slack Events API + webhooks |
| Compliance | Enterprise (GDPR, SOC2, data residency) | Tenant isolation; PII redaction; audit logs; retention policies |

### 2.1 Scale Estimation

```
Enterprise (50K users, 5 years):
  Slack messages: 50K users × 40 msgs/day × 365 days × 5 years = ~3.65B messages
  Threads: ~730M threads (avg 5 messages/thread)
  Unique indexable threads (signal > noise filter): ~150–200M
  Confluence pages: ~500K–1M pages with version history
  Jira tickets: ~2M tickets with comments
  GitHub PRs + issues: ~500K items
  Google Drive docs: ~1M files (indexable subset)

Estimated total indexed chunks: 400M–600M
Estimated total vectors (1024-dim, int8): ~450GB
```

---

## 3. System Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                          QUERY PLANE (Interactive)                            │
│                                                                                │
│  User query (Slack /ask, web app, API)                                        │
│       │                                                                        │
│       ▼                                                                        │
│  ┌────────────────────────────────────────────────────────────────────────┐   │
│  │                     Query Orchestrator                                  │   │
│  │  ┌──────────────┐  ┌──────────────┐  ┌─────────────────────────────┐  │   │
│  │  │ Intent       │  │ ACL Resolver │  │ Source Router               │  │   │
│  │  │ Classifier   │  │ (user perms) │  │ (which sources to query)    │  │   │
│  │  └──────────────┘  └──────────────┘  └─────────────────────────────┘  │   │
│  └────────────────────────────────────────────────────────────────────────┘   │
│       │                                                                        │
│       ▼ (per-source fan-out, parallel)                                         │
│  ┌────────┐  ┌────────────┐  ┌──────────┐  ┌───────────┐  ┌──────────────┐  │
│  │ Slack  │  │ Confluence │  │  Jira /  │  │  GitHub   │  │ Google Drive │  │
│  │ Index  │  │   Index    │  │  Linear  │  │   Index   │  │    Index     │  │
│  └───┬────┘  └─────┬──────┘  └────┬─────┘  └─────┬─────┘  └──────┬───────┘  │
│      └─────────────┴──────────────┴───────────────┴───────────────┘          │
│                          │ (per-source top-K)                                  │
│                          ▼                                                     │
│              ┌───────────────────────┐                                        │
│              │   Cross-Source Rerank  │  ← unified scoring across sources     │
│              └───────────┬───────────┘                                        │
│                          │                                                     │
│              ┌───────────▼───────────┐                                        │
│              │   Context Assembler   │  ← thread reconstruction, dedup        │
│              └───────────┬───────────┘                                        │
│                          │                                                     │
│              ┌───────────▼───────────┐                                        │
│              │   Generation Service  │  ← LLM synthesis with citations        │
│              └───────────┬───────────┘                                        │
│                          │                                                     │
│              ┌───────────▼───────────┐                                        │
│              │   Response Formatter  │  ← Slack blocks, web UI, API JSON      │
│              └───────────────────────┘                                        │
│                                                                                │
└──────────────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────────────┐
│                          INGESTION PLANE (Near-Real-Time)                     │
│                                                                                │
│  Slack Events API ──► Event Bus (Kafka) ──► Slack Ingestion Worker           │
│  Confluence Webhooks ──────────────────► Confluence Ingestion Worker         │
│  Jira Webhooks ────────────────────────► Jira Ingestion Worker               │
│  GitHub Webhooks ──────────────────────► GitHub Ingestion Worker             │
│  Google Drive Push Notifications ──────► Drive Ingestion Worker              │
│                                    │                                           │
│              ┌─────────────────────▼────────────────────┐                    │
│              │         Enrichment Pipeline               │                    │
│              │  normalise → chunk → embed → ACL-tag      │                    │
│              └─────────────────────┬────────────────────┘                    │
│                                    │                                           │
│       ┌────────────────────────────▼──────────────────────────┐              │
│       │                                                         │              │
│  ┌────▼──────┐  ┌──────────────────┐  ┌──────────────────────▼──────┐       │
│  │  Vector   │  │  ACL Permission   │  │   Document Metadata Store   │       │
│  │  Store    │  │  Store (Redis)    │  │   (Postgres + Elasticsearch) │       │
│  │ (Qdrant)  │  └──────────────────┘  └─────────────────────────────┘       │
│  └───────────┘                                                                │
│                                                                                │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 4. The Permission Architecture

This section comes before data design because **permission enforcement shapes every other decision**. Getting this wrong is not a correctness issue — it is a trust-destroying, compliance-failing security issue.

### 4.1 The Fundamental Rule

> A user querying the system must receive only results they were authorised to see in the original source system. Semantic similarity does not grant access.

### 4.2 Permission Model by Source

| Source | Permission Granularity | How Enforced |
|---|---|---|
| Slack | Workspace → Channel (public/private) → DM | Channel membership at query time |
| Confluence | Space → Page → Page restrictions | Confluence permission API |
| Jira | Project → Issue visibility | Jira permission scheme |
| GitHub | Org → Repo → visibility (public/private) | GitHub team membership |
| Google Drive | File → Shared drive → individual sharing | Drive permission API |

### 4.3 ACL Enforcement Strategy: Pre-Filter, Not Post-Filter

There are two approaches to access control in RAG:

**Post-filter (WRONG for this use case):** Retrieve top-K semantically similar documents, then filter out what the user can't see. Problem: if the top-5 results are all in private channels the user can't access, the system returns nothing useful even though relevant public content exists. Worse, you may leak the *existence* of content (returning "I found results but can't show you them" tells an attacker something they shouldn't know).

**Pre-filter (CORRECT):** Restrict the ANN search space to only documents the user has permission to see, before any retrieval happens. This is Qdrant's **payload pre-filter** applied to ACL tags.

```
Query execution:
  1. Resolve user's permission set:
     - Slack: list of channel_ids user is member of
     - Confluence: list of space_keys + allowed page_ids
     - Jira: list of project_keys
     - GitHub: list of repo_ids
     - Drive: resolved via Drive API at query time (cached 5 min)
  
  2. Build Qdrant filter:
     {
       "must": [
         {
           "key": "acl_tokens",
           "match": { "any": ["slack:C012AB3CD", "slack:C045EF6GH", 
                               "confluence:space:ENG", "jira:project:INFRA", ...] }
         }
       ]
     }
  
  3. ANN search applies this filter BEFORE computing nearest neighbours
```

### 4.4 ACL Token Design

Each indexed document carries a set of **ACL tokens** — opaque strings representing access grants. The ACL token design must be:

- **Source-namespaced:** `slack:{channel_id}`, `confluence:{space_key}:{page_id}`, `jira:{project_key}`, `github:{org}/{repo}`, `drive:{file_id}`
- **Hierarchical where applicable:** A user with access to `confluence:space:ENG` gets all pages in that space; page-level restrictions add additional tokens
- **Resolved at index time** (when a document is ingested, its ACL tokens are computed and stored) and **verified at query time** (user's current permission set is fetched live, not from cache older than 5 minutes)

### 4.5 Permission Staleness and Revocation

When a user is removed from a Slack channel or a Confluence space is made private:
- The ACL token for that resource is removed from the user's resolved permission set immediately (live lookup at query time handles this automatically)
- The documents in the index are NOT re-tagged — the pre-filter handles this because the user's permission set no longer includes the token
- For hard compliance requirements (e.g., GDPR deletion requests): a background worker re-indexes or deletes affected documents within SLA

---

## 5. Data Ingestion Pipeline

### 5.1 Source Connectors

#### Slack Connector

Slack is the highest-velocity, highest-complexity source.

```
Event streams (real-time):
  - message.channels  (new messages in public channels)
  - message.groups    (new messages in private channels — requires user token)
  - message.im        (DMs — excluded by policy unless user opts in)
  - message_changed   (edits)
  - message_deleted   (deletions — must tombstone the index entry)
  - channel_archive   (archive → mark chunks as archived)
  - member_joined_channel / member_left_channel  → ACL update events

Historical backfill:
  Slack Export API (Enterprise Grid) → full message history
  Rate limit: 1 request/sec per channel → 
  For 10K channels × 5 years ≈ 50K API pages → ~14 hours for initial backfill
  Run as parallel workers capped at Slack rate limits
```

**What to index, what to skip:**

| Content Type | Index? | Rationale |
|---|---|---|
| Threaded messages (>3 replies) | Yes, as thread unit | High-signal conversations |
| Single unthreaded messages (no replies) | Conditional — score-filter | Low signal alone; context-poor |
| Bot messages | No (default) | High noise; Jira/CI/alert bots produce meaningless content |
| Reaction-only messages | No | Zero text signal |
| DMs | No (default; opt-in possible) | Privacy; rarely contains org-wide knowledge |
| Shared files (PDF, docx) | Yes — extract text | High signal |
| Code snippets | Yes — tagged as code | Useful for eng Q&A |
| Channel descriptions and bookmarks | Yes | Concise, curated signal |
| Edited messages | Re-index the latest version; keep edit history in metadata | |
| Deleted messages | Tombstone — remove from index immediately | Compliance |

#### Confluence Connector

```
Webhook events: page_created, page_updated, page_deleted, 
                space_permissions_updated, page_restrictions_updated

Per-page processing:
  - Strip Confluence storage format XML → plain text + structured sections
  - Preserve heading hierarchy for chunk boundary decisions
  - Extract inline code blocks as separate chunk type
  - Capture: title, space, author, last_modified, version, labels, url
  - ACL: resolve space permissions + page-level restrictions at ingest time
```

#### Jira/Linear Connector

```
Webhook events: issue_created, issue_updated, comment_created, 
                issue_resolved, sprint_completed

Index per issue:
  - Title + description (chunked at 512 tokens)
  - Comments (each comment as a separate chunk, linked to parent issue)
  - Status transitions log (condensed)
  - Labels, components, priority, assignee (as metadata, searchable)
  
Key signal: Issue resolution comments ("Fixed by...", "Root cause was...") 
            are highest-value chunks — weight them in scoring
```

#### GitHub Connector

```
Webhook events: pull_request (opened, merged, closed, commented),
                issues (opened, closed, commented), 
                push (commit messages — limited indexing)

Index:
  - PR title + description + review comments (high signal for architecture decisions)
  - Issue title + body + comments
  - Commit messages (title only; bodies for merge commits)
  - README changes (trigger re-index on main branch push)
  
Skip: individual file diffs (too voluminous; low retrieval precision)
```

#### Google Drive Connector

```
Push notifications via Drive API (watch resources)
Events: change (file modified), trash (deleted), share (permissions changed)

Index:
  - Google Docs: export to text, chunk at 512 tokens with overlap
  - Google Sheets: convert to markdown tables for structured data
  - PDFs: text extraction via pdfminer/pymupdf
  - Slides: extract speaker notes + slide titles (body text often visual/sparse)
  - Skip: binary files (images, videos, executables)

ACL: Drive permission API at ingest time → resolve to user/group emails
     Map emails to internal user IDs for ACL token generation
```

### 5.2 Unified Document Schema

All source-specific content is normalised into a unified schema before chunking and embedding:

```json
{
  "doc_id": "slack:T012AB3CD:C045EF6GH:1709218800.123456",
  "source": "slack",
  "source_type": "thread",
  "workspace_id": "T012AB3CD",
  "channel_id": "C045EF6GH",
  "channel_name": "engineering-platform",
  "thread_ts": "1709218800.123456",
  "author_ids": ["U001", "U002", "U003"],
  "created_at": "2024-03-01T10:00:00Z",
  "updated_at": "2024-03-01T14:23:00Z",
  "title": "[inferred] API rate limiting decision thread",
  "content": "[full thread text, reconstructed]",
  "chunk_index": 0,
  "chunk_total": 3,
  "url": "https://yourorg.slack.com/archives/C045EF6GH/p1709218800123456",
  "acl_tokens": ["slack:C045EF6GH", "slack:workspace:T012AB3CD"],
  "signal_score": 0.82,
  "tags": ["decision", "api", "rate-limiting"],
  "metadata": {
    "reply_count": 23,
    "reaction_count": 14,
    "has_bookmark": true,
    "participants": 8
  }
}
```

### 5.3 The Signal Scoring Problem

Slack in particular is extremely noisy. A thread about what to order for lunch should not surface when someone asks "What's the API pagination strategy?" Signal scoring is applied at index time to weight chunks:

```
Signal score = weighted combination of:

  reply_count:          more replies → more substantive discussion
  unique_participants:  more people engaged → broader relevance
  reaction_score:       👍, ✅, 💡 weighted higher than 😂, 🎉
  has_bookmark:         bookmarked by a user → explicitly flagged as important
  author_role_weight:   messages from staff+ engineers, managers weighted higher
                        (requires HRIS/org chart integration)
  keyword_signals:      presence of "decision:", "decided:", "agreed:", "action item:",
                        "we will", "going forward", "policy is" → strong positive signal
  time_decay:           recent content gets slight boost for freshness
  channel_type_weight:  #decisions, #announcements > #random, #memes

Signal score range: 0.0–1.0
Indexing threshold: score > 0.25 (tune empirically)
High-signal chunks (score > 0.7): stored in priority tier of vector index
```

---

## 6. Chunking Strategy for Conversational Content

### 6.1 The Thread-First Principle

A Slack message without its thread is like a reply with no question. The canonical indexing unit for Slack is the **thread** (root message + all replies), not the individual message.

```
Thread reconstruction:
  1. Fetch all messages in thread (root + replies)
  2. Assemble in chronological order with speaker labels:
     "[U001 @alice, 2024-03-01 10:00]: Has anyone decided on our rate limit strategy?"
     "[U002 @bob, 2024-03-01 10:15]: I think we should go with token bucket..."
     "[U003 @carol, 2024-03-01 11:30]: Agreed. Decision: token bucket, 1000 req/min per API key."
  3. Chunk the assembled thread at 512 tokens with 64-token overlap
  4. Metadata: store thread_ts, reply_count, participant list, date range

Why speaker labels in the text: The embedding captures "who said what" as semantic content,
not just the content itself. "Carol decided" + "token bucket" co-occur in the embedding space.
```

### 6.2 Chunk Types by Source

| Source | Chunk Approach | Boundary Logic |
|---|---|---|
| Slack thread | Thread as document, 512-token windows | Thread break at 512 tokens, overlap 64 |
| Confluence page | Section-aware chunking | Split at H2/H3 headings; never split a table |
| Jira issue | Issue header + each comment as separate chunk | Comment boundary = natural chunk boundary |
| GitHub PR | Description + each review comment as chunk | Review thread as sub-document |
| Google Doc | Paragraph-aware, 512-token windows | Never split mid-sentence or mid-table |

### 6.3 Generating Synthetic Titles for Slack Threads

Slack threads rarely have explicit titles. For retrieval, a thread titled "[inferred] API rate limiting decision" is far more useful than raw message text. Generate synthetic titles offline using a lightweight LLM:

```
Prompt: "Generate a 5–10 word title for this Slack thread that describes the main topic
         or decision. Use noun phrases. Do not start with 'Thread about'.
         Thread: {first 500 chars of assembled thread}"

Generated title stored as: title field in document schema
Title is also embedded separately as a high-weight chunk (title_weight: 1.5×)
```

This is a one-time offline step per thread, run during ingestion.

---

## 7. Vector Store Design

### 7.1 Multi-Source Index Organisation

Two options for organising multi-source content in a vector store:

**Option A: Single collection with source as a filter field.** Simpler ops; cross-source queries in one ANN call; filtering on `source=slack` for source-specific queries.

**Option B: Per-source collections with cross-collection fan-out.** Better isolation; independent scaling; source-specific HNSW tuning.

**Decision: Option A (single collection) with source-type payload index.**

Rationale: At ~500M vectors total, a single sharded Qdrant collection is manageable and far simpler to operate. The cross-source reranking step already normalises scores. Per-source collections multiply operational complexity (12 index types × 12 shards = 144 shard instances).

```
Qdrant collection: enterprise_knowledge
  Payload indices (for pre-filtering and faceted search):
    - source          (slack, confluence, jira, github, drive)
    - workspace_id    (for cross-workspace isolation)
    - channel_id      (Slack-specific)
    - project_key     (Jira-specific)
    - created_at      (timestamp — range queries for "last month")
    - signal_score    (float — boost high-signal results)
    - acl_tokens      (keyword array — the permission filter)
    - content_type    (thread, page, issue, pr, doc)
    - tags            (keyword array — decision, policy, incident, etc.)

Sharding: 20 shards × 3 replicas = 60 shard-replica instances
  ~500M vectors / 20 shards = 25M vectors/shard
  Per-shard memory: ~25M × 1024 dims × 1 byte (int8) = ~25GB + HNSW overhead ≈ 35GB
  Node spec: 64GB RAM, 16 vCPU, NVMe SSD
```

### 7.2 Temporal Index Partitioning

Five years of Slack history has a strong temporal access pattern: recent content is queried far more often than content from 4 years ago. Qdrant's payload pre-filter on `created_at` is not sufficient alone — the HNSW graph still traverses all vectors.

**Solution: Logical hot/cold partitioning**

```
Hot partition (Qdrant, NVMe SSD):
  Content from last 18 months
  Size: ~150M vectors
  Latency target: ≤ 50ms ANN

Cold partition (Qdrant, HDD-backed or object store):
  Content older than 18 months
  Size: ~350M vectors
  Only queried when:
    (a) user explicitly specifies a date range in the past, OR
    (b) hot partition returns <3 high-confidence results
  Latency target: ≤ 200ms ANN (acceptable for historical queries)

Partition migration:
  Background job promotes new content to hot, ages old content to cold
  Runs nightly; partition boundary is a rolling 18-month window
```

---

## 8. Query Processing and Retrieval Pipeline

### 8.1 Intent Classification

Unlike product search where query types are clear, enterprise knowledge queries require nuanced intent classification:

| Intent Class | Example Queries | Retrieval Strategy |
|---|---|---|
| `factual_lookup` | "What's the oncall rotation tool?" | Top-1 high-confidence retrieval; single-source likely sufficient |
| `decision_retrieval` | "What did we decide about deprecating v1 API?" | Thread-first retrieval; Slack + Jira; date-range expansion |
| `policy_query` | "What's the security review process for new vendors?" | Confluence-first; official docs outweigh Slack discussion |
| `incident_retrospective` | "What happened during the payments outage in Nov?" | Multi-source: Slack incident channel + Jira + GitHub PRs |
| `people_lookup` | "Who owns the billing service?" | Metadata query; Jira + Confluence owner fields |
| `cross_workspace_search` | "Find all discussions about GDPR compliance across teams" | Fan-out across all workspace indexes + Confluence |
| `exploratory` | "What are the main debates about our auth architecture?" | Broad semantic search; summarisation over multiple threads |

**Classifier:** Fine-tuned DistilBERT (7 classes), ~8ms inference on CPU. Trained on labelled Slack query logs.

### 8.2 Source Routing Logic

Not every query should hit all sources. Unnecessary source fan-out adds latency and retrieval noise.

```
Source routing matrix:
                        Slack  Confluence  Jira  GitHub  Drive
factual_lookup          HIGH   HIGH        LOW   LOW     MEDIUM
decision_retrieval      HIGH   MEDIUM      HIGH  LOW     LOW
policy_query            LOW    HIGH        LOW   LOW     HIGH
incident_retrospective  HIGH   LOW         HIGH  HIGH    LOW
people_lookup           LOW    MEDIUM      HIGH  LOW     LOW
cross_workspace_search  HIGH   HIGH        LOW   LOW     MEDIUM
exploratory             HIGH   HIGH        LOW   LOW     LOW

HIGH   = include, top-20 candidates per source
MEDIUM = include, top-5 candidates per source
LOW    = exclude unless primary sources return <3 high-confidence results
```

Source routing reduces latency by ~40% compared to always querying all 5 sources. Implemented as a lookup table with LLM override for ambiguous cases.

### 8.3 Query Rewriting and Expansion

Enterprise knowledge queries are often terse, pronounless, and jargon-heavy: "auth decision", "payments outage root cause". These fail with naive ANN search.

**Techniques applied in order:**

1. **Acronym and jargon expansion** (rule-based, <1ms): "SSO" → "single sign-on SSO", "RCA" → "root cause analysis RCA". Expansion dictionary maintained by the team, bootstrapped from Slack jargon.

2. **Temporal reference resolution** (<1ms): "last quarter", "before the reorg" → absolute date ranges stored as Qdrant range filters.

3. **Hypothetical Document Embedding (HyDE)** (LLM-based, 150ms — gated): For vague or exploratory queries, generate a hypothetical ideal Slack thread or Confluence page that would answer the question, then embed that hypothetical document. Retrieval uses this richer embedding rather than the sparse query. Used when intent = `exploratory` or query confidence score < 0.6.

4. **Multi-query generation** (LLM-based, 150ms — gated): For complex queries, generate 2–3 semantically distinct reformulations and retrieve for each. Fusion via RRF. Used for `decision_retrieval` and `incident_retrospective` where the answer may use different vocabulary in the source than in the query.

```
Example:
Query: "rate limiting decision"
Generated variants:
  - "API throttling policy agreement"
  - "request rate limit token bucket thread"
  - "per-client API quota discussion"
All three retrieve; RRF fusion of results
```

### 8.4 The Retrieval Flow

```
Query: "What did we decide about deprecating the v1 payments API?"

1. Intent classification:      decision_retrieval (confidence: 0.91)
2. ACL resolution:              user U789 → channels: [C001...C847], 
                                 Confluence spaces: [ENG, PRODUCT, FINANCE]
3. Temporal parsing:            no explicit date → default last 24 months
4. Jargon expansion:            "v1 payments API" → "payments API v1 version 1 deprecated"
5. Multi-query generation:      
   a. "v1 payments API deprecation decision"
   b. "payments service version 1 sunset timeline"
   c. "legacy payments API migration agreement"
6. Embed 3 variants:            3× 20ms (parallel) → 20ms total
7. Source routing:              Slack HIGH, Jira HIGH, Confluence MEDIUM
8. ANN retrieval (parallel):    
   Slack: top-20 per variant, pre-filtered by ACL + date + source=slack  → 60 candidates
   Jira: top-10 per variant, pre-filtered by ACL + source=jira         → 30 candidates
   Confluence: top-5 per variant                                        → 15 candidates
   Total candidates: 105 (deduplicated by doc_id → ~70 unique)
9. Cross-source rerank:         Cross-encoder scores all 70 candidates → top-8
10. Thread reconstruction:      For Slack candidates, fetch full thread context from Redis
11. Context assembly:           Build prompt with top-8 results, citing sources
12. Generation:                 LLM synthesises answer with citations
13. Response formatting:        Slack Block Kit with source links + "Was this helpful?"

Total latency: ~2.1s (streaming; first token at ~600ms)
```

### 8.5 Cross-Source Reranking

Cross-source reranking is more complex than single-source because scores from different sources are not directly comparable. A Confluence page relevance score is not the same magnitude as a Slack thread relevance score.

**Solution: Calibrated cross-encoder with source-aware normalisation**

```
Step 1: Per-source normalisation
  For each source, normalise cross-encoder scores to [0,1] using 
  source-specific calibration curves (built from click-through data)

Step 2: Source authority weighting by intent
  For decision_retrieval: Slack threads +0.1 bonus, Jira +0.05
  For policy_query: Confluence +0.15 bonus, Drive +0.10

Step 3: Signal score injection
  final_score = normalised_ce_score × 0.75 + signal_score × 0.15 + source_authority × 0.10

Step 4: Recency bonus (small)
  For queries with no explicit date, content from last 90 days gets +0.05
  Prevents overwhelming recency bias while still preferring fresh results

Step 5: Final ranking: top-8 across all sources
```

### 8.6 Deduplication

The same decision may appear in a Slack thread, a Confluence page that summarises the thread, and a Jira ticket linked from both. Without deduplication, the LLM context is full of redundant information and the answer looks repetitive.

**Deduplication strategy:**

1. **Exact dedup:** Hash content fingerprints; identical or near-identical chunks (Jaccard similarity > 0.85) → keep highest-scored, discard rest.

2. **Semantic dedup:** If two chunks from different sources have cosine similarity > 0.92 after reranking, they likely express the same fact. Keep both but mark as "corroborating" — the LLM prompt instructs it to synthesise, not repeat.

3. **Source hierarchy for conflicts:** If Confluence page says "rate limit is 1000 req/min" and a Slack message says "we changed it to 500 req/min", the Slack message date wins if it's more recent. LLM is instructed to flag temporal conflicts.

---

## 9. Context Assembly and Generation

### 9.1 Context Window Strategy

For enterprise knowledge Q&A, context quality matters more than context quantity. Stuffing 20 loosely relevant chunks produces worse answers than 5 tightly relevant ones.

```
Context budget: 6,000 tokens (leaves room for system prompt + generation)

Allocation by result type:
  Top-3 results:  up to 1,200 tokens each   = 3,600 tokens
  Results 4–6:    up to 400 tokens each (excerpt) = 1,200 tokens
  Metadata block: source names, dates, URLs  = 200 tokens
  Reserved for generation:                   = 1,000 tokens
  Total: 6,000 tokens

Excerpt generation for results 4–6:
  Extract the most relevant 2–3 sentences using keyword overlap with query
  Include surrounding sentence for context
```

### 9.2 System Prompt Design

```
System: You are an internal knowledge assistant for {org_name}. 
        Your job is to answer questions using ONLY the provided source excerpts.

Rules:
  1. Ground every claim in the provided sources. Do not hallucinate.
  2. If sources conflict, note the conflict and cite both with dates.
  3. If the answer is not in the sources, say exactly:
     "I don't have enough information in the retrieved sources to answer this.
      You may want to check [most relevant channel/space] directly."
  4. Always cite sources using the format: [Source: #channel-name, @author, date]
     or [Source: Confluence: Page Title, date]
  5. For decisions: summarise what was decided, who decided it, and when.
  6. For policies: state the policy clearly, then note where the full policy lives.
  7. Keep answers concise. Do not pad. If a one-sentence answer suffices, give one sentence.

Today's date: {date}
Querying user: {user_display_name} ({user_team})

Sources:
[SOURCE 1] Type: Slack thread | Channel: #payments-eng | Date: 2024-03-15 | 
Author: @alice, @bob | Replies: 23 | URL: {url}
{thread_excerpt}

[SOURCE 2] Type: Jira Issue | Key: PAY-1823 | Title: Deprecate v1 API | 
Status: Done | Resolved: 2024-04-01 | URL: {url}
{issue_excerpt}

...

Question: {user_query}
```

### 9.3 Answer Formatting for Slack

When the query arrives via the Slack `/ask` command, the response must be formatted as Slack Block Kit for rich display:

```json
{
  "blocks": [
    {
      "type": "section",
      "text": {
        "type": "mrkdwn",
        "text": "*Answer*\nThe v1 Payments API was formally deprecated on April 1, 2024..."
      }
    },
    {
      "type": "divider"
    },
    {
      "type": "section",
      "text": {
        "type": "mrkdwn",
        "text": "*Sources*\n• <https://...|#payments-eng thread, @alice, Mar 15 2024>\n• <https://...|Jira PAY-1823 - Resolved Apr 1 2024>"
      }
    },
    {
      "type": "actions",
      "elements": [
        {"type": "button", "text": {"text": "👍 Helpful"}, "action_id": "feedback_positive"},
        {"type": "button", "text": {"text": "👎 Not helpful"}, "action_id": "feedback_negative"},
        {"type": "button", "text": {"text": "View all sources"}, "action_id": "expand_sources"}
      ]
    }
  ]
}
```

---

## 10. The Decision Retrieval Use Case (Deep Dive)

Decision retrieval is the highest-value use case in this system. "What did we decide about X?" is asked hundreds of times per day in most enterprises, and the answer is almost always buried in a thread that happened months ago.

### 10.1 Decision Detection at Index Time

During ingestion, the enrichment pipeline runs a lightweight decision detection classifier over each chunk:

```
Decision signals detected:
  - Explicit markers: "Decision:", "Decided:", "AGREED:", "Going forward:", 
                      "We will", "The policy is", "After discussion we"
  - Structural signals: message is in a thread with 10+ replies, sent by a manager/lead
  - Reaction signals: ✅ or 🎉 reactions on a specific message within a thread

When detected:
  - Tag chunk: content_type=decision, decision_confidence=0.87
  - Store the specific "decision message" separately as a high-priority chunk
  - Generate a decision summary: "Decision by @carol on 2024-03-15: 
    Token bucket rate limiting, 1000 req/min per API key"
  - Index this summary as a separate chunk with title prefix "DECISION:"
```

The `DECISION:` prefixed chunks are the highest-priority results for `decision_retrieval` intent queries. They surface the conclusion of a 40-message thread without requiring the user to read 40 messages.

### 10.2 Decision Timeline Queries

Queries like "How has our deployment strategy evolved?" require temporal ordering of decisions, not just retrieval.

**Strategy:** Retrieve top-20 decision-tagged chunks for the topic, sort by `created_at`, and prompt the LLM to synthesise a timeline:

```
"Summarise the evolution of {topic} decisions in chronological order, 
 noting when positions changed and why, based only on the sources provided.
 Format as: [Date]: {what changed} — [Source]"
```

---

## 11. Cross-Workspace Search

Enterprise Grid Slack workspaces often split by department (eng-workspace, sales-workspace, product-workspace). Cross-workspace queries — "Has sales discussed this API pricing concern?" — require crossing workspace boundaries, which in Slack means separate APIs, separate auth tokens, and separate permission models.

### 11.1 Architecture for Cross-Workspace

```
Per-workspace ingestion:
  Each workspace has its own Slack Bot token with appropriate scopes
  Ingestion workers are per-workspace (separate credential context)
  ACL tokens are workspace-namespaced: "slack:workspace:T012AB:channel:C045EF"

At query time:
  User's cross-workspace permissions resolved:
    - Which workspaces is this user a member of?
    - In each workspace, what channels can they see?
  
  Qdrant pre-filter combines all workspace tokens:
    acl_tokens: any_of([
      "slack:workspace:T012:channel:C001",   // eng workspace channels
      "slack:workspace:T099:channel:C044",   // product workspace channels
      ...
    ])

  A single ANN query covers all workspaces because the index is unified.
  The workspace boundary is purely an ACL concern, not an index concern.
```

### 11.2 Cross-Workspace Permission Governance

Not all users should be able to cross workspace boundaries even if they are members of multiple workspaces. A policy layer sits above the ACL resolver:

```
Cross-workspace search policy:
  - Default: enabled for users who are members of >1 workspace
  - Admin override: restrict cross-workspace to specific user groups
  - Audit log: all cross-workspace queries logged separately for compliance
  - Rate limit: cross-workspace searches limited to 10/minute (more expensive)
```

---

## 12. Near-Real-Time Ingestion Design

### 12.1 Ingestion Latency Targets

```
Source               | Ingest SLA (time to index) | Method
---------------------|---------------------------|---------------------------
Slack new message    | < 2 minutes               | Events API → Kafka → worker
Slack edit/delete    | < 1 minute                | Events API → priority queue
Confluence page edit | < 5 minutes               | Webhook → worker
Jira issue update    | < 5 minutes               | Webhook → worker
GitHub PR merge      | < 5 minutes               | Webhook → worker
Google Drive edit    | < 10 minutes              | Push notification → worker
```

### 12.2 The Edit and Delete Problem

**Edits:** When a Slack message is edited, the existing vector must be replaced. Qdrant supports upsert by document ID — the ingestion worker re-chunks and re-embeds the updated content, then upserts by `doc_id`. Old vectors are atomically replaced.

**Deletes:** When a message is deleted (user or workspace admin):

```
Immediate action:
  1. Remove vector from Qdrant by doc_id
  2. Remove metadata from Redis/Postgres
  3. Emit "content tombstoned" event to audit log
  4. If the deleted message was the root of a thread:
     → Reconstruct thread without root → re-embed → upsert
  5. If this was a decision-tagged chunk:
     → Alert: "A previously indexed decision has been deleted. Manual review required."
  
GDPR "right to be forgotten" extension:
  Personal deletion request → pipeline identifies all doc_ids containing 
  that user's content → batch delete from Qdrant + metadata stores → audit log
  SLA: 72 hours (within GDPR requirement)
```

### 12.3 Handling Slack Rate Limits

Slack's Events API has no rate limit for inbound events. However, the History API (for backfill) is rate-limited at ~50 requests/minute per workspace.

```
Backfill strategy:
  Priority queue ordered by:
    1. High-signal channels first (identified by reaction velocity)
    2. Channels with recent activity
    3. Older channels last
  
  Worker pool: 5 workers × 10 requests/minute each = 50 req/min (at Slack limit)
  
  Estimated full backfill time (10K channels, 5 years):
    50K API pages / 50 req/min = ~17 hours
    Run overnight; pause during business hours if needed
```

---

## 13. Feedback Loop and Quality Improvement

### 13.1 Feedback Collection

Every answer in Slack includes thumbs up/down buttons (see §9.3). Every thumbs-down triggers:

```
1. Log: {query, retrieved_chunks, generated_answer, user_id, timestamp}
2. Async: route to human review queue for annotation
3. If thumbs-down rate for a source > 15% in last 7 days:
   Alert: source quality degradation detected → investigate chunking/embedding
4. Thumbs-up with "View all sources" click = strong positive signal
```

### 13.2 Retrieval Quality Metrics

```
Automated metrics (no labels required):
  - Answer groundedness: does the answer contain only claims verifiable in context?
    → LLM-as-judge, sampled 5%, score 0–1, target > 0.92
  - Source citation accuracy: do cited URLs resolve to the claimed content?
    → URL verification job, run nightly
  - Query zero-result rate: queries returning "no information found"
    → target < 5%; higher = index coverage problem

Human-labelled metrics (sampled weekly):
  - NDCG@5 for retrieved chunks vs human-ranked relevance
  - Answer helpfulness on scale 1–5
  - Decision retrieval accuracy: did the answer correctly state the decision?
```

### 13.3 Continuous Index Quality

```
Nightly quality jobs:
  1. Stale content purge: Confluence pages deleted 30+ days ago → remove from index
  2. Orphaned chunk detection: chunks whose parent thread/doc no longer exists
  3. ACL drift correction: re-verify 1% random sample of ACL tokens vs live source
     (detects permission changes that didn't fire a webhook)
  4. Signal score recalibration: update signal scores based on new click-through data
  5. Embedding model drift check: sample 1K queries, compare old vs new embedding 
     cosine distances — alert if drift > 3%
```

---

## 14. Enterprise Compliance and Security

### 14.1 Data Residency

For enterprises with data residency requirements (EU GDPR, financial services):

```
Multi-region deployment:
  EU region: separate Qdrant cluster, separate Redis, separate Postgres
             Ingests only EU-workspace Slack + EU-hosted Confluence instances
  US region: US workspace data only
  
  Query routing: user's home region determines which cluster they query
  Cross-region: prohibited unless explicitly enabled by admin
  
  Implementation: workspace-level region tagging at ingestion;
                  API gateway routes to correct regional cluster
```

### 14.2 PII Handling

```
At ingestion (Slack messages often contain PII in HR/legal channels):
  
  PII detection pipeline (runs on every chunk before indexing):
    - Email addresses: regex → replace with [EMAIL_REDACTED]
    - Phone numbers: regex + ML classifier → [PHONE_REDACTED]
    - SSN/financial identifiers: ML classifier → [SENSITIVE_DATA_REDACTED]
    - Names in sensitive contexts (HR channels): detect + flag for human review
  
  PII is redacted in the indexed chunk but preserved in the raw source
  (which remains in Slack — this system doesn't control source data)
  
  Channel-level policy: HR, Legal, Finance channels can be excluded from 
  indexing entirely via admin configuration
```

### 14.3 Audit Logging

```
All queries logged to immutable audit store (S3 + Athena):
  - user_id, timestamp, query_text (hashed for PII protection), 
    intent_class, sources_retrieved (doc_ids), response_hash
  - Retention: 2 years
  - Accessible to: compliance team, security team (with access justification)

Anomaly detection:
  - User querying for content outside their normal access pattern → alert
  - Bulk query patterns (>100 queries in 10 minutes) → rate limit + alert
  - Cross-workspace query volume spike → investigate
```

---

## 15. Technology Stack Summary

| Layer | Technology | Rationale |
|---|---|---|
| Slack Integration | Slack Bolt SDK (Python/Node) | Official SDK; handles OAuth, Events API, Block Kit |
| Event Bus | Apache Kafka | High-throughput event fan-out across source connectors |
| Stream Processing | Apache Flink | Exactly-once ingestion semantics; stateful thread reconstruction |
| Embedding Model | text-embedding-3-large (OpenAI) or multilingual-e5-large | Strong English performance; good across code/prose/conversation |
| Vector Store | Qdrant (self-hosted, Kubernetes) | Pre-filtering for ACL, payload indices, hybrid search |
| Metadata Store | PostgreSQL + Redis | Postgres for durable metadata; Redis for hot ACL resolution cache |
| Full-text Search | Elasticsearch / OpenSearch | BM25 for jargon/acronym-heavy queries; complements dense retrieval |
| Reranker | cross-encoder/ms-marco-MiniLM-L-12 | Calibrated cross-source reranking |
| LLM Generation | GPT-4o (Azure OpenAI) | Complex synthesis; structured citation; instruction-following |
| Permission Store | Redis Cluster | Sub-5ms ACL resolution cache (TTL: 5 min per user) |
| Object Store | S3 / GCS | Raw content snapshots; audit logs; embedding model artefacts |
| Observability | OTel + Prometheus + Grafana + Jaeger | End-to-end trace from Slack event to answer |
| Compliance | Immutable S3 audit log + Macie (PII scanning) | SOC2, GDPR audit trail |
| Deployment | Kubernetes + Helm + ArgoCD | GitOps; per-region clusters for data residency |

---

## 16. Key Architectural Decisions — Decision Log

| Decision | Options | Chosen | Rationale |
|---|---|---|---|
| ACL enforcement | Post-filter vs pre-filter | Pre-filter (Qdrant payload) | Post-filter leaks existence of restricted content; unpredictable recall |
| Index organisation | Per-source collections vs single unified | Single collection with source payload | Simpler ops; cross-source ANN in one call; source is a filter, not a boundary |
| Slack indexing unit | Message vs thread | Thread | Single messages are context-free; thread is the atomic unit of meaning |
| Cold/hot partitioning | Single index vs time-partitioned | Time-partitioned (18mo rolling hot) | 5-year history at 50K users = 500M+ vectors; temporal locality dominates access |
| Query rewriting | None vs rule-based vs LLM | Layered (rule-based fast path + LLM gated) | Rules handle 80% of cases in <1ms; LLM handles complex/exploratory queries |
| Decision detection | Query-time detection vs index-time tagging | Index-time tagging | Query-time adds latency and is unreliable; index-time is pre-computed |
| Cross-source reranking | Per-source rank fusion vs unified cross-encoder | Unified cross-encoder with source calibration | Pure rank fusion loses cross-source comparability; calibrated scores are better |
| PII handling | Post-retrieval filter vs pre-index redaction | Pre-index redaction + channel exclusion | Post-retrieval risks exposing PII in LLM prompt; pre-index is safer |

---

## 17. Failure Modes and Mitigations

| Failure | Impact | Mitigation |
|---|---|---|
| Slack Events API outage | Message ingestion gap | Kafka offset tracking; resume from last committed offset on recovery |
| Qdrant shard unavailable | Degraded recall for affected shard | Automatic failover to read replica; log shard miss in response header |
| ACL resolver (Redis) down | Cannot resolve user permissions | Fail closed: return empty results with "temporarily unavailable" message — never fail open |
| LLM provider outage | No generated answers | Return retrieval results only (ranked list of sources) with no synthesis |
| High-velocity delete flood (mass deletion in Slack) | Indexing queue saturation | Rate-limited tombstone queue; bulk delete batched and throttled |
| Permission misconfiguration (ACL tokens wrong) | Wrong content shown to wrong users | Nightly ACL drift correction job; canary permission audit on 1% sample |
| Cross-workspace permission leak | User sees content from workspace they shouldn't | workspace_id mandatory in every ACL token; workspace-level pre-filter applied before channel-level |
| GDPR deletion request | PII remains indexed | 72-hour SLA deletion pipeline; doc_id registry enables fast targeted deletion |

---

## 18. Operational Runbooks (Summary)

**"A user reports seeing a message from a channel they weren't in"**
→ Immediate: disable the user's search access pending investigation.
→ Pull audit log for user + time window. Identify which doc_id was returned.
→ Check ACL tokens on that doc_id in Qdrant. Compare against channel membership at time of query.
→ Root cause: likely a webhook that fired for a permission change but failed to update ACL tokens. Run ACL re-sync for affected channel.

**"Search quality dropped for a specific team"**
→ Check per-team NDCG metrics in Grafana. Identify which source degraded.
→ If Slack: check ingestion lag (is their workspace falling behind?). Check signal score distribution.
→ If Confluence: check if their space was recently restructured (headings changed → chunk boundaries shifted → embeddings stale).
→ Remediation: trigger re-ingestion of affected source for that team's data.

**"The /ask command is timing out"**
→ Check per-component latency breakdown in Jaeger traces.
→ Most likely cause at 50K users: Qdrant ANN latency spike (check shard queue depth) or LLM provider latency spike (check Azure OpenAI p99).
→ If LLM: circuit break to "retrieval only" mode.
→ If Qdrant: check if a shard is running a compaction job; reschedule compaction to off-peak.

---

*Document version: 1.0 | Architecture scope: Enterprise Slack RAG, multi-source, permission-first*
*Design constraints: 50K users, 5-year history, 500M+ vectors, P95 ≤ 3s (first token ≤ 600ms)*
*Sources: Slack, Confluence, Jira/Linear, GitHub, Google Drive*
