<p align="center">
  <a href="https://orbistats.com">
    <img src="assets/banner.png" alt="Distributed Feed Consumer Architecture" width="100%">
  </a>
</p>

<h1 align="center">Distributed Feed Consumer Architecture</h1>
<p align="center"><strong>A Python reference architecture for partitioned consumers, concurrent processing, durable checkpoints, retries, dead-letter handling and idempotent storage.</strong></p>

---

## 1. What is a Distributed Feed Consumer Architecture?

A distributed feed consumer is a backend system that continuously receives messages from one or more data feeds and processes them reliably across multiple workers. Rather than having one process do everything, the system separates ingestion, routing, processing, persistence, retry handling and checkpoint management.

Sports-data applications are a natural example. A single feed can publish updates for many matches and sports at the same time. A consumer may need to process score changes, match-state updates, pre-match information and in-play market messages while keeping the data for each sporting event consistent.

A good architecture must balance two goals:

- **Throughput:** process independent events concurrently so one slow match does not block every other match.
- **Consistency:** preserve ordering for messages that belong to the same logical event or partition.

This repository demonstrates a practical middle ground: messages are routed to a stable worker partition using an event key, each partition is processed sequentially, and different partitions can run concurrently. A durable SQLite store tracks processed message identities, local projections, retry attempts, dead-letter records and feed checkpoints.

### What this repository includes

- A normalized feed-message model.
- A partition router that maps the same event key to the same worker.
- Multiple asynchronous worker loops.
- Per-message idempotency using a stable message identifier.
- A durable local inbox and projection store.
- Bounded retry handling with exponential backoff.
- A dead-letter table for messages that exhaust retries.
- A batch checkpoint that advances only after the batch is durably handled.
- An optional REST pull adapter shaped around the documented Orbistats customer feed.
- Synthetic demo messages and unit tests.

### What it does not claim

This is a reference implementation, not a production broker cluster. SQLite is used to make the example runnable without infrastructure. The design illustrates consumer responsibilities; it does not provide distributed consensus, multi-host leader election, a production-grade broker, exactly-once network delivery, or global transactions across a remote feed and local database.

## 2. Why partitioned consumers?

A single sequential consumer is easy to understand but can become a bottleneck. A fully concurrent consumer can improve throughput but may reorder updates for the same sporting event.

Partitioning provides a useful compromise:

```text
                Incoming feed batch
                        |
                        v
                 Message validator
                        |
                        v
                 Partition router
                  /      |      \
                 v       v       v
              Queue 0  Queue 1  Queue N
                |        |        |
             Worker 0 Worker 1 Worker N
                |        |        |
                +--------+--------+
                         |
                         v
                Durable inbox + state
                         |
                         v
                Batch checkpoint store
```

The router uses a stable key such as `data.orbistatsId`. All messages for the same event are assigned to the same queue. Each queue has one worker, so messages routed to that queue are processed in queue order. Different queues can make progress concurrently.

This is *partition-local ordering*, not a global ordering guarantee. If the upstream feed does not define a total order for all messages, the consumer should not invent one.

## 3. Architecture components

| Component | Responsibility |
|---|---|
| Feed adapter | Retrieves messages from REST, SSE or WebSocket transport. |
| Envelope validator | Checks message identity and event routing key. |
| Partition router | Maps an event key to a stable worker queue. |
| Worker | Processes messages sequentially within its queue. |
| Inbox ledger | Remembers message IDs already committed. |
| Projection store | Maintains application-specific state. |
| Retry policy | Delays transient retries and caps attempts. |
| Dead-letter store | Preserves messages that cannot be processed. |
| Checkpoint store | Persists the last fully handled feed cursor. |
| Observability | Measures lag, throughput, retries, failures and queue depth. |

## 4. Repository layout

```text
distributed-feed-consumer-architecture/
├── assets/
│   └── banner.png
├── docs/
│   └── ARCHITECTURE.md
├── examples/
│   └── synthetic_demo.py
├── src/
│   └── feed_arch/
│       ├── __init__.py
│       ├── models.py
│       ├── partition.py
│       ├── store.py
│       ├── retry.py
│       ├── consumer.py
│       └── orbistats_rest.py
├── tests/
│   └── test_architecture.py
├── .github/workflows/tests.yml
├── .gitignore
├── LICENSE
├── pyproject.toml
└── README.md
```

## 5. Quick start

Requirements: Python 3.10 or newer. The core example uses only the Python standard library.

```bash
git clone https://github.com/YOUR-ORG/distributed-feed-consumer-architecture.git
cd distributed-feed-consumer-architecture

python -m venv .venv
# macOS / Linux
source .venv/bin/activate
# Windows PowerShell
# .venv\Scripts\Activate.ps1

pip install -e .
python examples/synthetic_demo.py
```

Run the tests:

```bash
python -m unittest discover -s tests -v
```

No credentials, broker, external service, or network request is needed for the synthetic demo.

## 6. Message model and identity

The internal message model separates two identifiers:

- `message_id`: identifies one feed message delivery record and is used by the local inbox for deduplication.
- `event_key`: identifies the logical sporting event and is used for partition routing.

This distinction matters. An event can receive many legitimate updates over time. Deduplicating every message only by event ID would incorrectly discard later score or market updates.

The optional Orbistats adapter maps the documented message envelope `id` to `message_id` and `data.orbistatsId` to `event_key`. The official API reference describes `id` as a message identifier and `data.orbistatsId` as the shared event identifier. The adapter rejects messages missing either field rather than silently inventing IDs.

## 7. Partition routing

A stable hash maps an event key to one of the worker queues:

```python
from feed_arch.partition import PartitionRouter

router = PartitionRouter(partitions=8)
queue_number = router.partition_for("ORB-EVENT-123")
```

Use a deterministic hash function. Python's built-in `hash()` is intentionally randomized between interpreter processes and should not be used for persistent partition assignments.

Changing the number of partitions changes key-to-worker assignment. In a live system, scale partitions carefully: drain workers or use a consistent-hashing / broker-partition strategy if reassignment must avoid disrupting in-flight work.

## 8. Processing lifecycle

1. Fetch a feed batch or receive a streaming message.
2. Validate the outer message envelope.
3. Extract the stable message ID and event key.
4. Route the message to its partition queue.
5. Process messages sequentially inside each partition.
6. Check the durable inbox for an already committed message ID.
7. Apply the local projection and insert the inbox record in one transaction.
8. Retry transient failures using a bounded backoff policy.
9. Persist terminal failures in the dead-letter store.
10. Advance the batch cursor only after all messages have either committed or been durably dead-lettered.

The checkpoint is deliberately separate from the per-message inbox. A batch cursor describes feed progress; a message ID describes a processed message. They solve different problems and should not be conflated.

## 9. Retry and dead-letter handling

Retries are useful for transient failures such as temporary database locks or downstream service interruptions. They are not a substitute for validation or error classification.

The included policy uses exponential backoff:

\[
delay_n = \min(max\_delay,\ base\_delay \times 2^{n-1})
\]

A production deployment should add jitter to avoid synchronized retry spikes. It should also distinguish transient errors from permanent failures, cap total attempts, and preserve the original message and error context in a dead-letter queue.

The demo's dead-letter store is a SQLite table. In a broker-backed system, you may instead publish a dead-letter message to a dedicated topic or queue.

## 10. Checkpointing and replay

For the documented Orbistats REST pull feed, the response includes a `cursor`. The next pull request sends that saved cursor as the `since` parameter. This is a feed continuation checkpoint, not a timestamp and not the same thing as `data.orbistatsId`.

A safe batch flow is:

```text
read saved cursor
      |
      v
GET provider-data?since=<cursor>
      |
      v
validate and route every message
      |
      v
process / retry / dead-letter
      |
      v
ensure every message is durably handled
      |
      v
save returned cursor
```

If the process crashes before the cursor is saved, the batch can be fetched again. The inbox ledger makes already committed messages safe to encounter again. If the cursor is saved before processing is durable, messages can be skipped after a crash. Therefore, persist the new cursor only after the batch has been fully handled.

For SSE, the Orbistats documentation describes the `provider-event` event name and `Last-Event-ID` resume header. For WebSocket, use the documented resume and filtering behaviour. The REST adapter in this repository does not pretend to implement SSE or WebSocket; those transports should feed the same normalized consumer interface.

## 11. Orbistats integration notes

This project includes a small REST pull adapter for the documented Orbistats customer feed.

Documented integration details used by the adapter:

- `GET /api/customer/provider-data`
- Customer authentication header: `X-Customer-Key`
- `limit` range: 1–1000 (documented default 50)
- `since`: the previously saved feed cursor
- Optional `sourceName` filter
- Response envelope includes `messages` and `cursor`
- Message envelope `id` is the message identifier
- `data.orbistatsId` is the shared sporting-event identifier

The adapter accepts a configured base URL because the official documentation instructs customers to use the base URL supplied for their account. It does not hard-code an account host or credentials. Set `ORBISTATS_BASE_URL` and `ORBISTATS_CUSTOMER_KEY` in your server environment.

```bash
export ORBISTATS_BASE_URL="https://YOUR-ACCOUNT-HOST"
export ORBISTATS_CUSTOMER_KEY="YOUR_CUSTOMER_KEY"
```

Example pull:

```python
from feed_arch.orbistats_rest import OrbistatsRestClient

client = OrbistatsRestClient.from_env()
batch = client.fetch(since=0, limit=50)
print("messages:", len(batch.messages))
print("next cursor:", batch.cursor)
```

The code does not automatically poll or checkpoint a live customer account. Review account-specific coverage and test credentials in your own environment before connecting production traffic.

## 12. About Orbistats

<a href="https://orbistats.com">Orbistats</a> is a sports-data platform with a unified customer feed for sports event messages. Its developer documentation describes REST pull, Server-Sent Events (SSE) and WebSocket delivery. The feed can carry event identity, sport, league, participant, status, score and market information, depending on the message type and customer coverage.

A distributed consumer architecture can sit behind this feed: it retrieves or receives updates, validates the message envelope, routes work by event identity, processes messages, and persists its own application state and checkpoints. This repository is an independent reference implementation for those consumer-side responsibilities; it is not an official Orbistats SDK and does not imply an endorsement or service-level guarantee.

Official resources:
- [Orbistats website](https://orbistats.com)
- [Sports Data API documentation](https://docs.orbistats.com/products/sports-data-api.html)
- [API Architecture](https://docs.orbistats.com/core-concepts/api-architecture.html)
- [Sports Data Integration guide](https://docs.orbistats.com/integration-guides/sports-data-integration.html)
- [API Reference overview](https://docs.orbistats.com/api-reference/index.html)

## 13. Synthetic data policy

Every message in `examples/synthetic_demo.py` and the automated tests is synthetic. IDs such as `SYN-MSG-001` and `SYN-EVENT-001` are illustrative and are not real Orbistats identifiers. The adapter's field mapping and endpoint shape follow public documentation, but no real account response is bundled in this repository.

## 14. Operational monitoring

Monitor these signals from day one:

| Metric | Why it matters |
|---|---|
| Feed cursor age | Detects ingestion lag. |
| Last message timestamp | Shows freshness of consumed data. |
| Messages received / processed | Measures throughput. |
| Duplicate message count | Helps detect redelivery or replay volume. |
| Retry count and retry age | Highlights unstable dependencies. |
| Dead-letter count | Tracks messages requiring investigation. |
| Queue depth per partition | Reveals hot partitions and worker imbalance. |
| Processing latency | Measures end-to-end consumer performance. |
| Checkpoint advancement time | Detects stalled batch completion. |

Include `message_id`, `event_key`, partition number, attempt count, and correlation ID in structured logs. Never log customer keys or other secrets.

## 15. Production deployment considerations

### Worker scaling
Scale consumers based on queue depth, processing latency and partition count. More workers than partitions do not increase useful parallelism in this architecture.

### Hot partitions
A very active event can dominate one partition. Preserve per-event ordering where required, but consider isolating unusually hot keys or splitting work only when domain semantics allow it.

### Durable storage
SQLite is a compact demo store. For multi-host workers, use a transactional database with suitable uniqueness constraints and isolation, or a broker-native state model. Do not share a local SQLite file across hosts as a distributed coordination mechanism.

### Schema evolution
Store the raw message alongside normalized fields when practical. Feed schemas evolve, and sport-specific score structures may differ. Treat optional fields as optional and validate types before parsing.

### Security
Keep customer credentials server-side, use environment variables or a secret manager, apply TLS, rotate credentials, and redact secrets from logs. Do not place customer keys in browser code or commit them to Git.

## 16. Tests

The included tests cover:
- deterministic partition routing;
- same event key maps to the same partition;
- independent partitions can process concurrently;
- messages within one partition preserve queue order;
- duplicate message IDs do not apply effects twice;
- retryable failures are retried;
- exhausted retries are stored as dead letters;
- batch checkpoint advances after durable handling;
- invalid message envelopes are rejected.

Run:

```bash
python -m unittest discover -s tests -v
```

## 17. Image prompts

The actual README banner is included at `assets/banner.png` (1600×500).

**Improved README banner prompt**

> Create a premium 1600x500 sports-data engineering banner for “Distributed Feed Consumer Architecture”. Dark midnight-blue stadium atmosphere, cyan and electric-blue data streams, multiple sports feeds converging into partitioned consumer workers, load balancing, retry queue, checkpoint manager and a durable database. Show a clean left-to-right system flow with high contrast and readable typography. Professional enterprise developer-tool aesthetic, subtle stadium lights, no fake logos and no unsupported API claims.

**Social preview prompt (1200×630)**

> Create a 1200x630 GitHub social preview for “Distributed Feed Consumer Architecture”. Visualize several synthetic sports event streams routed by event key into parallel worker partitions, then through retry and checkpoint services into a durable database and analytics consumers. Dark navy and cyan palette, clear technical infographic, concise readable title, clean spacing, no vendor logos or claims of guaranteed global exactly-once delivery.

## 18. Contextual backlinks and external discovery plan

The README links to Orbistats' official website and relevant developer documentation in the context of feed ingestion and consumer architecture. For external discovery:

1. Publish a tutorial explaining partition keys, per-key ordering and checkpoint-safe feed consumption.
2. Link to this repository as the runnable reference implementation.
3. Share a queue-routing and checkpoint diagram in relevant engineering communities that allow technical resources.
4. Submit the repository to curated open-source lists for event streaming, Python and sports-data tooling.
5. If Orbistats maintains a relevant resources page, request inclusion only when the article adds genuine value and the site owner approves it.
6. Keep the repository description and project name consistent across technical articles.
7. Avoid automated comment spam, paid link schemes, or implying an official partnership.

External links should be reviewed for relevance and editorial rules before submission. Backlinks are not guaranteed.

## 19. GitHub repository metadata

**Repository name**

`distributed-feed-consumer-architecture`

**Description**

`Python reference architecture for distributed sports-feed consumers with partitioned workers, concurrent processing, durable checkpoints, retries, dead-letter handling and idempotent storage.`

**Website**

`https://orbistats.com`

**Suggested GitHub topics**

`distributed-systems`, `event-driven-architecture`, `feed-consumer`, `event-streaming`, `sports-data`, `message-processing`, `partitioning`, `checkpointing`, `retry-queue`, `dead-letter-queue`, `python`, `orbistats`

## 20. Roadmap

- [ ] Broker adapter (Kafka / RabbitMQ) behind a transport interface
- [ ] PostgreSQL store for multi-host deployments
- [ ] Prometheus metrics exporter
- [ ] OpenTelemetry tracing
- [ ] SSE transport adapter
- [ ] WebSocket transport adapter
- [ ] Consistent-hash partition rebalancing
- [ ] Load and failure-injection benchmarks

## 21. Contributing

Contributions are welcome. Add focused tests for changes, document operational trade-offs, preserve the distinction between event identity and message identity, and keep provider-specific assumptions inside adapters.

## 22. License

MIT License. See [LICENSE](LICENSE).

---

<p align="center"><strong>Partition by event. Process with control. Recover from interruption.</strong><br><a href="https://orbistats.com">Orbistats</a></p>
