# EventPulse v1 Roadmap

This is the plan for taking EventPulse from a simulated publisher to a complete, honest, end-to-end event pipeline. It defines what v1 is, the order to build it in, and how to know it is finished.

Each phase gets its own detailed guide when it starts, in the same style as [Phase 0](phase-0-reliability-foundation.md). This document fixes the scope, the architecture, and the decisions that cross phases, so the guides stay consistent with each other.

## What v1 is

```mermaid
flowchart LR
    LG[loadgen] -->|POST /v1/events| API
    Client[any HTTP client] -->|POST /v1/events| API
    API[api<br/>ingest + query] -->|confirmed publish| X{{events.topic}}
    X --> Q[(events.processing<br/>quorum queue)]
    X -.unroutable.-> AE{{events.unroutable}} --> UQ[(events.unroutable)]
    Q -->|deliver, manual ack| P[processor]
    Q -.delivery limit / poison.-> DLX{{events.dlx}} --> DLQ[(events.dead)]
    P -->|one transaction| PG[(PostgreSQL<br/>events + minute aggregates)]
    API -->|GET /v1/stats| PG
    Prom[Prometheus] -.scrape.-> API & P & RMQ[RabbitMQ :15692]
    Prom --> Graf[Grafana]
```

Three binaries share the `internal/` packages:

| Binary | Role |
|---|---|
| `cmd/api` (today's `cmd/eventpulse`) | HTTP ingestion, query endpoints, health/readiness, metrics. Publishes to RabbitMQ; reads PostgreSQL. |
| `cmd/processor` | Consumes `events.processing`, writes events and aggregates to PostgreSQL idempotently, acks after commit. |
| `cmd/loadgen` | Today's simulation generator, moved out of the service. Sends events **over HTTP**, so the demo exercises the real ingestion path and doubles as a load-test tool. |

### The v1 guarantee

This is the sentence the README should be able to state, and that the tests must prove:

> An event that the API answered with `202 Accepted` is durably queued in RabbitMQ and will be counted **exactly once** in the aggregates, even if RabbitMQ, the processor, or PostgreSQL restart. Delivery between components is at-least-once; exactly-once *counting* comes from idempotent writes keyed by the client-supplied event ID. A `503` means "not accepted, retry with the same ID". Events are not retained while the API itself cannot reach RabbitMQ.

It deliberately does not claim high availability, exactly-once delivery, or survival of a single-node broker's disk loss.

### Explicitly out of scope for v1

- RabbitMQ clustering, multi-node PostgreSQL, multi-region anything
- A transactional outbox (accepting events while RabbitMQ is down)
- Authentication/multi-tenancy beyond a single static API key (optional, see Phase 3)
- Async confirm batching / high-throughput tuning (measure in Phase 5 first)
- Delayed (backoff) retries in the consumer; v1 uses a bounded delivery limit
- A custom analytics UI (stretch goal; Grafana covers v1)
- Data retention, partitioning, and roll-ups beyond per-minute buckets

## Cross-phase decisions

Make these once, now, so later phases don't relitigate them.

1. **Event identity is client-owned and required.** `POST /v1/events` rejects events without an `id`. If the server generated IDs, a client retry after a timeout would create a second logical event and break deduplication. The same ID is the AMQP `MessageId` and the PostgreSQL primary key.
2. **Keep the custom session manager; pin `amqp091-go` v1.14+ with library recovery off.** Phase 0 builds the session manager, and it is the core learning artifact. v1.11 had nine reachable security advisories, so the client was upgraded, first to v1.14.0 and then to v1.17.0. Since v1.14 the library offers opt-in automatic recovery (`amqp.Config.Recovery`). Leave it `nil` so there is only one recovery owner. Before each upgrade, re-check the return/ack ordering that `Publish` relies on; `TestIntegrationReturnCorrelation` guards it. The consumer reuses the same session abstraction with a consumer channel. `govulncheck` runs in CI so the next advisory is caught automatically.
3. **Quorum queues for anything durable.** `events.processing` and `events.dead` are quorum queues (RabbitMQ 4 default for replicated-safe semantics, and they support `x-delivery-limit` natively). Classic queue `test-queue` goes away.
4. **Ack after commit, never before.** The processor acks a delivery only after its PostgreSQL transaction commits.
5. **Aggregate by event time**, `date_trunc('minute', occurred_at)`, not by processing time, so late or redelivered events land in the correct bucket.
6. **Configuration stays in `internal/config`** (Phase 0 Step 1) and grows per binary; every new setting is validated and secrets are never logged.
7. **PostgreSQL access uses `pgx/v5` with plain SQL**, migrations as embedded `.sql` files run by `goose` (or `golang-migrate`). No ORM: the interesting SQL (`ON CONFLICT`, transactional upserts) should be visible.

## Target layout

```text
cmd/
  api/            # was cmd/eventpulse
  processor/
  loadgen/
internal/
  config/         # per-binary config structs + validation
  broker/         # session manager, publisher, consumer, topology, backoff, errors
  event/          # TrackingEvent schema, validation, schema version
  ingest/         # HTTP handlers for POST /v1/events (+ batch)
  query/          # HTTP handlers for GET /v1/stats
  processor/      # delivery handling, error classification
  store/          # pgx repository: InsertEvent+aggregate tx, stats queries
  httpx/          # server lifecycle, health/readiness, middleware (request ID, logging, limits)
  metrics/        # Prometheus collectors shared by binaries
migrations/       # 0001_events.sql, 0002_event_counts_minute.sql, ...
deploy/           # prometheus.yml, grafana dashboards + provisioning
test/integration/ # end-to-end and chaos tests (build tag: integration)
```

## Phase plan

Each phase ends buildable, tested, and merged via its own PR. Rough sizes assume part-time work.

### Prep (½ day)

Small cleanups so Phase 0 starts from a clean base:

- Commit the pending `README.md` change and `guides/project-walkthrough.md`.
- `go mod tidy`: every dependency is currently marked `// indirect` even though it is imported directly.
- Makefile: add missing targets to `.PHONY` (`rabbit-down`, `tidy`), remove the nonexistent `clean`, add `test-race` and `lint`.
- `.gitignore` ignores `docs/`; confirm that is intentional before adding any `docs/` content (guides live in `guides/`).

### Phase 0: Reliable publisher (already specified)

Implement [phase-0-reliability-foundation.md](phase-0-reliability-foundation.md) as written, following its eight-commit sequence and definition of done. Two additions so it fits v1:

- Build the session manager so the **channel role is pluggable**: Phase 1 needs a consumer channel (with `Qos`) on its own connection, rebuilt the same way.
- Put the topology in one place (`broker.EventPulseTopology()`) instead of a literal in `main`, so the API and processor declare the identical topology.

Exit: Phase 0 checklist is all ticked; `docker restart eventpulse-rabbit` during `make run` shows generation 1 → 2 and publishing resumes.

### Phase 1: Production topology and consumer (≈1–1.5 weeks)

Topology (declared by both API and processor, validated by Phase 0's topology checks):

| Entity | Type | Purpose |
|---|---|---|
| `events.topic` | topic exchange, `alternate-exchange=events.unroutable` | Main ingress |
| `events.unroutable` | fanout exchange → `events.unroutable` queue | Captures anything that matched no binding, durably |
| `events.processing` | quorum queue, bound `event.#`, `x-delivery-limit=5`, `x-dead-letter-exchange=events.dlx`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish` | Work queue for the processor |
| `events.dlx` | fanout exchange → `events.dead` quorum queue | Poison and exhausted messages |

Changing queue arguments on an existing queue raises `PRECONDITION_FAILED`, so this phase also adds a dev-only `make rabbit-reset` (wipes the volume) and documents it.

Consumer (`internal/broker` consumer session + `internal/processor`):

- Separate connection from the publisher; `Qos(prefetch)` configurable (default 32); manual acks.
- On session loss, in-flight deliveries are implicitly requeued by RabbitMQ. The handler must therefore tolerate redelivery (Phase 2 makes it idempotent).
- Classify every failure:
  - **Poison** (unparseable JSON, unknown schema version, failed validation): `Reject(requeue=false)` → DLQ immediately, logged with message ID.
  - **Transient** (PostgreSQL unavailable/timeouts): do **not** burn the delivery limit. Pause: stop pulling (cancel the consumer or stop acking new work), `Nack(requeue=true)` the in-flight delivery, wait for the store's health check with backoff, then resume.
  - **Unexpected** (bug): `Nack(requeue=true)`; the delivery limit eventually dead-letters it.
- Graceful shutdown: cancel the consumer, let in-flight handlers finish within the deadline, ack/nack them, then close.
- `make dlq-replay` dev tool (shovel `events.dead` back to `events.topic`) is a nice-to-have.

Until Phase 2 lands, the handler can log and ack, so this phase is testable alone.

Exit: integration tests show poison → DLQ, delivery-limit exhaustion → DLQ, unroutable → `events.unroutable`, processor restart → redelivery.

### Phase 2: PostgreSQL storage and aggregation (≈1 week)

- Add `postgres:17` to Compose with a healthcheck and volume; `DATABASE_URL` in config (redacted in logs).
- Migrations:

  ```sql
  CREATE TABLE events (
      id          text PRIMARY KEY,
      type        text NOT NULL,
      user_id     text NOT NULL,
      session_id  text NOT NULL,
      page        text NOT NULL,
      metadata    jsonb,
      occurred_at timestamptz NOT NULL,
      received_at timestamptz NOT NULL DEFAULT now()
  );
  CREATE INDEX ON events (occurred_at);

  CREATE TABLE event_counts_minute (
      bucket  timestamptz NOT NULL,
      type    text        NOT NULL,
      count   bigint      NOT NULL,
      revenue numeric(14,2) NOT NULL DEFAULT 0,
      PRIMARY KEY (bucket, type)
  );
  ```

- The idempotent write, in **one transaction**:
  1. `INSERT INTO events ... ON CONFLICT (id) DO NOTHING`.
  2. If a row was inserted, upsert `event_counts_minute` (`count + 1`, `revenue + amount` for purchases). If not, it is a duplicate: skip step 2.
  3. Commit, then ack.

  This is what turns at-least-once delivery into exactly-once counting. Write a test that delivers the same event twice and checks the count is 1.
- `store` package exposes `RecordEvent(ctx, evt) (duplicate bool, err error)`, `Stats(ctx, from, to, types)`, and `Ping`. Unit-test SQL against a real PostgreSQL (Compose or `testcontainers-go`), not mocks.
- Metrics hook points: inserted vs duplicate counts, transaction latency.

Exit: processor writes events; killing PostgreSQL pauses consumption without DLQ-ing anything; restarting it resumes; duplicates never double-count.

### Phase 3: HTTP API (≈1 week)

Rename `cmd/eventpulse` → `cmd/api`; `SERVER_PORT` finally gets a listener.

| Endpoint | Behavior |
|---|---|
| `POST /v1/events` | Body ≤ 64 KiB, `id` required, type in the known set, `timestamp` not more than 5 min in the future, metadata validated per type. Publishes with Phase 0's `Publish` and maps outcomes: confirmed → `202`; validation → `400`; too large → `413`; `ErrNotReady` → `503` + `Retry-After`; nack → `503`; uncertain → `503` with a body that says "retry with the same id"; returned → `500` (topology bug, alert). |
| `POST /v1/events:batch` | Optional for v1. Up to N events, per-event status in the response. |
| `GET /v1/stats?from&to&type&step=minute` | Reads `event_counts_minute`; bounded range (e.g. ≤ 24 h) to keep queries cheap. |
| `GET /healthz` | Liveness: process is serving. |
| `GET /readyz` | Readiness: broker session ready **and** PostgreSQL ping OK. |
| `GET /metrics` | Prometheus. |

- `http.Server` with read/write/idle timeouts, `MaxBytesReader`, request ID middleware, structured access log.
- Shutdown order: readiness → false, stop accepting, drain in-flight requests within the deadline (deadline > publish timeout), then close broker and DB.
- Optional static API key (`X-API-Key`) for ingest; mention it as development-grade auth in the README.
- Move the generator to `cmd/loadgen`: flags for rate, duration, target URL, and a `--duplicate-rate` that resends some IDs on purpose to demo idempotency. It records every ID that got `202` to a file, which the end-to-end test uses.
- Handler tests with `httptest` and a fake `Publisher` interface; this is where the narrow interface from Phase 0 Step 7 pays off.

Exit: `make up && make loadgen` produces rising stats via `curl /v1/stats`.

### Phase 4: Observability (≈3–4 days)

- `prometheus/client_golang` collectors:
  - API: requests by route and status, publish outcomes (confirmed/nacked/returned/uncertain/not_ready), confirm latency histogram, session state and generation, reconnect attempts.
  - Processor: deliveries by outcome (stored/duplicate/poison/requeued), handler latency, paused state, in-flight count.
- RabbitMQ: the `rabbitmq:4-management` image already serves Prometheus metrics on `:15692`; expose the port.
- Compose profile `observability` with Prometheus and Grafana, provisioned from `deploy/`. Two dashboards: **Pipeline** (ingest rate, publish outcomes, queue depth, DLQ depth, processing lag, DB latency) and **Analytics** (events per minute by type, revenue).
- A few alert rules written down in `deploy/prometheus/alerts.yml` (disconnected > 1 min, DLQ depth > 0, unroutable > 0, processing lag rising), even if nothing pages anyone.
- Logs: every log line about an event carries `event_id` and `generation`.

Exit: a broker restart is visible on the Pipeline dashboard as a readiness dip, a 503 spike, and a recovery.

### Phase 5: Packaging, CI, proof, and release (≈1 week)

Containers and local stack:

- One multi-stage `Dockerfile` with a build arg per binary; `gcr.io/distroless/static:nonroot` runtime.
- Compose runs the whole stack (`rabbitmq`, `postgres`, `api`, `processor`, optional `loadgen` and `observability` profiles), with healthchecks and `depends_on: condition: service_healthy`.
- Makefile: `up`, `down`, `loadgen`, `test`, `test-race`, `test-integration`, `lint`, `chaos`.

CI (GitHub Actions):

- `gofmt` check, `go vet`, `golangci-lint`, `go test -race ./...`, `govulncheck`.
- Integration job with RabbitMQ and PostgreSQL as pinned service containers, running `-tags integration`.
- Docker build for all three binaries.

The end-to-end reconciliation test, which is the proof of the v1 guarantee:

1. Bring up the stack; run `loadgen` at a fixed rate with some duplicate IDs.
2. During the run: restart RabbitMQ, kill and restart the processor, restart PostgreSQL.
3. Stop `loadgen`, wait for `events.processing` to drain.
4. Assert: set of IDs that received `202` ⊆ rows in `events`; `count(*)` equals the number of distinct accepted IDs; `sum(count)` in `event_counts_minute` equals the same number; `events.dead` and `events.unroutable` are empty.

Run it in CI (possibly nightly if it is slow) and as `make chaos` locally.

Measure once and write down: sustained events/s with synchronous confirms on a laptop, p50/p99 ingest latency. This is the capacity envelope, and the evidence for whether async confirms are worth doing in v2.

Documentation:

- README rewritten around the architecture diagram, the v1 guarantee, quick start (`make up && make loadgen`), endpoint reference, and the failure demo.
- `guides/` gains one guide per phase (as built), and `project-walkthrough.md` is updated for the new layout.
- Short ADRs (`guides/adr/`) for: client-owned IDs, quorum queues + delivery limit, ack-after-commit, idempotent aggregation, no outbox in v1.
- Runbooks section: broker down, DLQ non-empty, unroutable messages, PostgreSQL down, topology `PRECONDITION_FAILED`.

Release: tag `v1.0.0`, write a CHANGELOG entry, attach the dashboard screenshot and chaos test output to the release notes.

## v1 definition of done

- [ ] Phase 0 checklist complete.
- [ ] `make up && make loadgen` runs the whole pipeline from a clean checkout with no manual steps.
- [ ] `POST /v1/events` maps every publish outcome to a documented status code.
- [ ] Processor acks only after commit; duplicates never double-count (tested).
- [ ] Poison messages land in `events.dead`; unroutable ones in `events.unroutable`; both are visible on the dashboard.
- [ ] PostgreSQL outages pause consumption instead of dead-lettering messages.
- [ ] `/healthz` and `/readyz` have different, documented semantics on both services.
- [ ] Prometheus metrics and two provisioned Grafana dashboards.
- [ ] CI runs lint, race tests, integration tests, vulnerability scan, and image builds on every PR.
- [ ] The reconciliation chaos test passes: every `202` is counted exactly once across RabbitMQ, processor, and PostgreSQL restarts.
- [ ] A measured throughput/latency number is published in the README.
- [ ] README states the v1 guarantee and its limits, with no "exactly once delivery" or HA claims.
- [ ] `v1.0.0` tagged.

## Suggested order and checkpoints

| # | Phase | Checkpoint you can demo |
|---|---|---|
| — | Prep | Clean tree, tidy modules |
| 0 | Reliable publisher | Broker restart without app restart |
| 1 | Topology + consumer | Poison message ends up in DLQ |
| 2 | PostgreSQL | Same event twice, counted once |
| 3 | HTTP API + loadgen | `curl` an event in, see it in `/v1/stats` |
| 4 | Observability | Outage visible on a dashboard |
| 5 | CI, chaos test, docs | Green reconciliation test, `v1.0.0` |

Phases 3 and 4 can overlap with 2 if you want variety, but do not start Phase 1 before Phase 0 is done: the consumer's recovery depends on the same session manager.

## After v1 (candidates for v2)

- Transactional outbox so ingestion survives broker outages
- Async confirm window, measured against the Phase 5 baseline
- Delayed retries via per-attempt TTL queues
- RabbitMQ three-node cluster with quorum queues actually replicated
- Real authentication, per-tenant rate limits
- A small analytics UI; retention and hourly/daily roll-ups
