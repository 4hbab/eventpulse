# EventPulse: A Complete Walkthrough

This guide explains every file in EventPulse, what each part of the code does, and *why* it behaves the way it does at runtime. Read it top to bottom the first time; afterwards, use it as a reference while you read the code.

The [Phase 0 guide](phase-0-reliability-foundation.md) explains why the design looks like this and how it was built; the [v1 roadmap](v1-roadmap.md) says what comes next. This guide explains what the code does now, and links to those two instead of repeating them.

Line numbers refer to the code as of commit `5128b0d`. Functions are named wherever possible, because names survive edits and line numbers don't.

---

## Table of contents

1. [The big picture](#1-the-big-picture)
2. [Concepts you need first](#2-concepts-you-need-first)
3. [Repository tour](#3-repository-tour)
4. [Project and infrastructure files](#4-project-and-infrastructure-files)
5. [`internal/config`: validated configuration](#5-internalconfig-validated-configuration)
6. [`cmd/eventpulse/main.go`: the conductor](#6-cmdeventpulsemaingo-the-conductor)
7. [`internal/broker`: the session-based client](#7-internalbroker-the-session-based-client)
8. [`publisher.go` and `errors.go`: publishing with outcomes](#8-publishergo-and-errorsgo-publishing-with-outcomes)
9. [`topology.go`: declaring the plumbing](#9-topologygo-declaring-the-plumbing)
10. [`internal/event` and `internal/simulation`](#10-internalevent-and-internalsimulation)
11. [Runtime traces](#11-runtime-traces)
12. [How it is tested](#12-how-it-is-tested)
13. [Current limitations and what comes next](#13-current-limitations-and-what-comes-next)
14. [Exercises to check your understanding](#14-exercises-to-check-your-understanding)

---

## 1. The big picture

EventPulse pretends to be a website that emits tracking events (page views, clicks, sign-ups, purchases) and publishes them to RabbitMQ. Nothing consumes them yet; they pile up in a queue you can inspect in the management UI.

The interesting part is the publisher. It keeps a working connection across broker restarts and network failures, and it tells the caller exactly what it knows about each publish.

```text
┌──────────────────────────────── EventPulse process ─────────────────────────────────┐
│  main.go: run()  loads config, starts the broker client, waits until ready,         │
│    │             starts two workers, waits for Ctrl+C, shuts down in order          │
│    ▼                                                                                │
│  Generator ──(every 1/rate s)──► Client.Publish ──► current session                 │
│  (simulation)  broker.Message                         ├─ amqp.Connection (TCP)      │
│    │                                                  ├─ amqp.Channel (confirms)    │
│    ▼                                                  ├─ return + blocked listeners │
│  Stats ◄── reportStats (every 3 s)                    └─ topology already declared  │
│                                                                                     │
│  Client.Run: builds a session, watches it, rebuilds it (generation 1, 2, 3 …)       │
└────────────────────────────────────────┬────────────────────────────────────────────┘
                                         │ AMQP 0-9-1 over TCP 127.0.0.1:5672
                                         ▼
┌────────────────────────────────── RabbitMQ (Docker) ────────────────────────────────┐
│  exchange "events.topic" (topic) ──binding "event.#"──► queue "test-queue" (classic)│
└─────────────────────────────────────────────────────────────────────────────────────┘
```

Package dependencies point one way:

```text
cmd/eventpulse ──► internal/config
       │      ──► internal/broker
       │      ──► internal/event
       │      ──► internal/simulation ──► internal/broker
       │                              ──► internal/event
```

`internal/broker` knows nothing about tracking events; it publishes a `broker.Message` whose payload is anything JSON can encode. `internal/simulation` sees the broker only through a one-method interface and the outcome errors, which is why its tests need no RabbitMQ.

---

## 2. Concepts you need first

### RabbitMQ / AMQP 0-9-1

| Term | Meaning | Where it appears |
|---|---|---|
| **Connection** | One long-lived TCP connection to the broker. Expensive to open. | `openSession` |
| **Channel** | A lightweight virtual connection inside a connection, where declaring and publishing happen. **If the connection dies, its channels die too. A channel can also die alone** (a channel-level error), leaving the connection open. | `openSession` |
| **Exchange / queue / binding** | Publishers send to an exchange; it routes to queues according to bindings. Only queues store messages. | `topology.go` |
| **Routing key / topic exchange** | A string such as `event.click` on each message. A topic exchange matches it word by word: `*` is one word, `#` zero or more, so `event.#` matches every event type. | `EventPulseTopology` |
| **Durable / persistent** | A durable exchange or queue survives a broker restart; a persistent message (`DeliveryMode: 2`) in a durable queue does too. | `topology.go`, `Publish` |
| **Publisher confirms** | Channel mode in which the broker answers every publish with `ack` (I'm responsible for it now) or `nack`. | `openSession`, `Publish` |
| **Mandatory flag** | If the message matches no queue, the broker sends it back as a **`basic.return`** and *then* acks it. Without the flag it is silently dropped and still acked. EventPulse always sets it. | `Publish` |
| **`PRECONDITION_FAILED` (406)** | The answer to redeclaring an exchange or queue with *different* properties. It closes the channel. | `declareError` |
| **`connection.blocked`** | The broker has stopped accepting publishes because of a memory or disk alarm, until `connection.unblocked`. | `openSession` |

### Go

| Concept | One-line reminder | Where it appears |
|---|---|---|
| Buffered channel as a semaphore | A `chan struct{}` of capacity 1: send to take the slot, receive to give it back. Unlike a mutex, you can wait for it in a `select` next to `ctx.Done()`. | `Client.publishSlot` |
| Closing a Go channel | Unblocks every receiver at once: a broadcast. Closing twice panics. | `readyCh`, `done` |
| `sync.Once` | Runs a function at most once. | `session.closeOnce` |
| `sync.WaitGroup.Go` | Starts a goroutine and tracks it (Go 1.25+). | `Client.wg`, `workers` |
| `sync/atomic` | Values safe to share between goroutines without a lock. | `session.blocked`, generator counters |
| `context.WithoutCancel` | Keeps a context's values but drops its cancellation. | `run`, `Generator.Start` |
| `%w`, `errors.Is`, `errors.Join` | Wrap errors so callers can test for them; join several into one so a validator reports everything at once. | `errors.go`, every validator |

---

## 3. Repository tour

```text
eventpulse/
├── cmd/eventpulse/
│   ├── main.go                  # main → run → shutdown
│   ├── main_test.go             # run() without a broker
│   └── integration_test.go      # full lifecycle against RabbitMQ (build tag: integration)
├── internal/
│   ├── config/config.go         # environment → validated Config; redacts the password
│   ├── broker/
│   │   ├── client.go            # Client: Run loop, readiness, install/invalidate
│   │   ├── session.go           # one generation of connection + channel + listeners
│   │   ├── state.go             # State enum
│   │   ├── backoff.go           # capped exponential backoff, full jitter
│   │   ├── publisher.go         # Message, Publish, classify
│   │   ├── errors.go            # publish outcome tree, PublishError
│   │   └── topology.go          # TopologyConfig, Validate, Setup/Teardown
│   ├── event/events.go          # TrackingEvent, EventType (= routing key), Schema
│   └── simulation/
│       ├── generator.go         # Config, Generator
│       └── stats.go             # Outcome, Stats
├── guides/                      # this guide, Phase 0 guide, v1 roadmap
├── .github/workflows/ci.yml     # lint, govulncheck, race tests, integration tests
├── docker-compose.yml           # local RabbitMQ, pinned, loopback only
├── Makefile
└── go.mod / go.sum
```

`internal/` can't be imported from outside this module. `cmd/<name>/` is the convention for executables; the roadmap adds `cmd/processor` and `cmd/loadgen` and renames this one `cmd/api`.

---

## 4. Project and infrastructure files

### `go.mod`

```go
module github.com/4hbab/eventpulse
go 1.27.0
toolchain go1.27.5

require (
	github.com/joho/godotenv v1.5.1        // loads .env into the environment
	github.com/rabbitmq/amqp091-go v1.17.0 // the official AMQP 0-9-1 client
	github.com/rs/xid v1.6.0               // short, sortable unique IDs (event IDs)
	go.uber.org/goleak v1.3.0              // tests only: fails a test that leaks goroutines
)
```

The `toolchain` line makes an older `go` command download 1.27.5 automatically. The AMQP client went from v1.11 to v1.14 and then v1.17 for security fixes ([roadmap, decision 2](v1-roadmap.md#cross-phase-decisions)). Since v1.14 it offers automatic recovery; EventPulse leaves it off because it owns recovery itself (§7).

### `docker-compose.yml`

- `rabbitmq:4.4.2-management`, **pinned** to the version the tests and docs were verified against. CI uses the same image.
- `container_name: eventpulse-rabbit`, so `docker stop eventpulse-rabbit` works; the restart test relies on it.
- Ports `5672` (AMQP) and `15672` (UI at <http://localhost:15672>, guest/guest) are **bound to `127.0.0.1`**. This image lets `guest` log in from any host, so binding all interfaces would expose the broker to your network.
- A named volume keeps durable queues and persistent messages across container restarts; a healthcheck runs `rabbitmq-diagnostics -q ping`.

### `Makefile`

| Target | Notes |
|---|---|
| `rabbit`, `rabbit-down` | Start / stop the broker. The volume survives `down`. |
| `rabbit-reset` | Development only: `down -v` then `up -d`, deleting all broker data. Needed after changing an existing queue's or exchange's properties (§9). |
| `run` | `go run ./cmd/eventpulse`. Needs `RABBITMQ_URL`. |
| `test`, `test-race` | Unit tests; no broker needed. |
| `test-integration` | `-race -tags integration -count=1 -p 1` against the Compose broker (§12). `-p 1` runs one package at a time so the container-restart test can't disturb another package. |
| `lint`, `tidy` | `gofmt` check and `go vet`; `go mod tidy` + fmt + vet. |

`.env` is git-ignored because it holds credentials. `godotenv.Load()` never overrides variables already set in the shell. The README lists [every setting and its default](../README.md#2-configuration).

---

## 5. `internal/config`: validated configuration

All environment parsing lives in `config.Load(getenv)`. It returns a `Config` known to be valid, or one error listing **every** problem. Nothing else reads the environment. `getenv` is a parameter so tests can pass a map lookup instead of mutating the process environment.

What `Load` checks:

- **`RABBITMQ_URL`** is required (no default: it carries credentials) and must parse with `amqp.ParseURI`. The parse error is deliberately *not* wrapped, because it could echo the URL and its password into a log (`config.go:72-74`).
- **`BrokerAddress`** is produced by `redact`: scheme, user, host, port and vhost, without the password. It is the only form of the address that is ever logged; the raw URL goes only to `amqp.DialConfig`.
- **`LOG_LEVEL`**: `debug`, `info`, `warn`/`warning` or `error`, case-insensitive. A typo is an error.
- **Durations** must parse and be positive. Then, cross-field rules (`config.go:107-122`):
  - `RECONNECT_BASE ≤ RECONNECT_MAX`;
  - `RABBITMQ_HEARTBEAT` is whole seconds, at least 1 s. AMQP negotiates heartbeats in seconds, and `amqp091-go` treats a value that truncates to 0 as "use the server's value" (60 s), which would silently weaken failure detection;
  - `SHUTDOWN_TIMEOUT ≥ PUBLISH_TIMEOUT`, so the publish in flight at shutdown always has time to finish.
- **`GENERATOR_RATE`** is between 1 and `int(time.Second)`, which keeps `time.Second / rate` above zero (`time.NewTicker` panics on zero).

---

## 6. `cmd/eventpulse/main.go`: the conductor

### `main`

```go
if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) { ...exit 1 }
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
go func() { <-ctx.Done(); stop() }()   // a second Ctrl+C now terminates immediately
if err := run(ctx, os.Getenv, os.Stdout); err != nil { ...exit 1 }
```

- A missing `.env` is fine; one that exists but can't be read is fatal.
- After the first signal, `stop()` restores default signal handling, so a **second** Ctrl+C kills the process: the escape hatch if shutdown ever hangs.
- **`os.Exit` skips deferred calls**, so everything needing cleanup lives in `run`. `main` exits only after `run` and its defers have finished.
- `run(ctx, getenv, stdout)` takes its environment and output as parameters, so `main_test.go` can run the whole program in-process.

### `run`

1. `config.Load`; a `slog` text logger at the configured level.
2. `broker.NewClient(...)` with the config, the connection name `"eventpulse"` and `broker.EventPulseTopology()`. It validates and connects to nothing yet.
3. **The client gets its own context** (`main.go:80`):

   ```go
   brokerCtx, stopBroker := context.WithCancel(context.WithoutCancel(ctx))
   go func() { brokerDone <- client.Run(brokerCtx) }()
   ```

   Ctrl+C does not stop the client directly. It must keep serving the in-flight publish after shutdown begins, so `shutdown` stops it last with `stopBroker`.
4. From here, every return passes through a deferred function (`main.go:90-98`) that cancels `appCtx`, calls `shutdown`, and adds any error a worker reported.
5. `client.WaitReady` with `STARTUP_TIMEOUT`. While the broker is down, the client retries in the background and startup just waits. Ctrl+C here logs `startup interrupted` and exits 0; a timeout returns an error and exits 1.
6. Logs `EventPulse started; press Ctrl+C to stop`, builds the generator, and starts two workers with `workers.Go`: `gen.Start(appCtx)`, and `reportStats`. If the generator returns while `appCtx` is still live, that's a bug: it reports to `workerErr` and calls `stopApp()`, shutting the app down.
7. Blocks on `<-appCtx.Done()`.

### `shutdown`

```go
deadline := context.WithTimeout(context.WithoutCancel(ctx), timeout)   // one budget for everything
wait for workers   — or on deadline: stopBroker(); return "timed out ... waiting for the generator"
stopBroker()
wait for brokerDone — or on deadline: return "timed out ... closing the broker connection"
log "shutdown complete"
```

`ctx` is already cancelled when shutdown runs, hence `WithoutCancel`. One deadline covers both stages. The order is the point: **stop producing, let the in-flight publish finish, then close the broker** ([Trace F](#trace-f-graceful-shutdown)).

### `reportStats`

Every 3 s it logs the **per-interval** change in the generator's `Stats` as `publish stats (last interval)`: at `INFO` if everything was published, at `WARN` if anything failed, so an outage stands out. It exits on `ctx.Done()`.

---

## 7. `internal/broker`: the session-based client

### The core idea: a session

Everything bound to one TCP connection is one **session** (`session.go`):

```go
type session struct {
	generation uint64             // 1, 2, 3 … one per installed session
	conn       *amqp.Connection
	ch         *amqp.Channel      // publisher channel, confirm mode
	returns    chan amqp.Return   // basic.return listener
	blocked    atomic.Bool        // true while the broker blocks publishing
	connClosed chan *amqp.Error   // close listeners, capacity 1
	chanClosed chan *amqp.Error
	readyAt    time.Time
	closeOnce  sync.Once
}
```

A session is built completely or not at all, published to callers in one locked pointer swap, and discarded as a unit when the connection *or* the channel fails. Publishers never keep a channel; they ask for the current session on every publish. The old code's publisher held on to a dead channel forever after a reconnect; this structure makes that impossible. The [Phase 0 guide](phase-0-reliability-foundation.md#the-mental-model-a-recoverable-session) has the reasoning.

### `state.go`: the lifecycle

```mermaid
stateDiagram-v2
    [*] --> Disconnected
    Disconnected --> Connecting: runSession starts an attempt
    Connecting --> Initializing: TCP + AMQP handshake done
    Connecting --> Disconnected: dial fails
    Initializing --> Disconnected: channel, confirm or topology fails
    Initializing --> Ready: install(session)
    Ready --> Disconnected: connection or channel closed (invalidate)
    Ready --> Closing: Run's context cancelled
    Disconnected --> Closing: cancelled during backoff
    Closing --> Closed: session closed, goroutines stopped
```

`setStateLocked` (`client.go:287`) keeps two invariants on every transition: `readyCh` is closed exactly when entering `Ready` and replaced when leaving it, and `current` is `nil` in every state except `Ready`. "A session is visible" and "the state is Ready" can never disagree.

### `NewClient`

Validates the config and fills defaults (`DialTimeout` 10 s, `CloseTimeout` 5 s, `PublishTimeout` 5 s, `StableAfter` 30 s). It rejects an empty URL, a backoff with `Base <= 0` (a tight reconnect loop) or `Max < Base`, and an invalid topology. Failing here matters: otherwise those mistakes would fail on *every* reconnect attempt, forever. `jitter` defaults to `rand.Int64N`; tests replace it. The logger gets a `broker=<redacted address>` field once.

### `Run`: the recovery loop

```go
failures := 0
for ctx.Err() == nil {
	uptime, err := c.runSession(ctx)
	if ctx.Err() != nil { break }
	if uptime >= c.cfg.StableAfter { failures = 0 }
	if !c.waitBeforeRetry(ctx, failures, err) { break }
	failures++
}
c.setState(StateClosing)
// deferred: c.wg.Wait(); state → Closed; log "broker client closed"; close(c.done)
```

- **One session at a time.** `runSession` opens, serves, and closes one session and reports how long it was ready.
- **Backoff resets only after stability.** A session that lasted `StableAfter` proves the broker is healthy, so the next failure starts from attempt 0. One that dies at once (say, a topology conflict) keeps backing off instead of hammering the broker. Even after a long-lived session, the client waits a random `[0, Base]` before reconnecting.
- **`waitBeforeRetry`** logs one `reconnect_attempt` warning (attempt, delay, the generation it will try, the cause) and sleeps.
- **By the time `Run` returns, the client owns nothing**: its goroutines have exited (`wg.Wait`) and the state is `Closed`. `Run` returns `nil` unless it was called twice.
- Its doc comment states a limitation: `amqp091-go` dialing and topology declaration don't take a context, so a cancellation during an attempt waits for the attempt to end, bounded by `DialTimeout` and the heartbeat.

### `runSession`, `install`, `invalidate`

```go
gen := c.Generation() + 1
c.setState(StateConnecting)
s, err := c.openSession(gen)
if err != nil { c.setState(StateDisconnected); return 0, err }
c.install(s)                       // → Ready; "broker session ready"
err = c.waitForSessionEnd(ctx, s)  // ctx.Done, connClosed, or chanClosed
if ctx.Err() != nil { c.setState(StateClosing) } else { c.invalidate(s); "broker session ended" }
s.close(c.cfg.CloseTimeout)
return time.Since(s.readyAt), err
```

- **Generations count installed sessions.** `c.generation` changes only in `install`, so failed attempts reuse the number: after generation 1 dies and three dials fail, the next ready session is generation 2.
- **`install`** holds the lock only for the swap; all network I/O happened earlier in `openSession`.
- **`invalidate(s)` clears `s` only if it is still current** (`client.go:271-279`), so a late notification from an old generation can never take down a newer one. Today only `runSession` calls it, for its own session; the check keeps the invariant true regardless (`TestStaleSessionCannotInvalidateCurrent`).
- On cancellation, the state becomes `Closing` *before* the session is closed, so no new publish starts on it.

### `openSession`

Builds one session in this order:

1. **Dial** with `amqp.DialConfig` (`session.go:48-56`): the heartbeat, the connection name (visible in the management UI), `Locale: "en_US"` (set by `amqp.Dial` but not `DialConfig`), the dial timeout, and **`Recovery: nil`**: two recovery loops would fight. Dial errors name only `host:port`.
2. From here, a deferred function closes the connection if any later step fails, so a partial session never leaks.
3. State → `Initializing`. Register the **connection close listener first**, so nothing during initialization goes unnoticed.
4. Open the channel, register its close listener, `Confirm(false)`.
5. `NotifyReturn` with a buffer of 16. The comment at `session.go:13-17` explains: with one publish in flight, at most one return is pending; the headroom only matters if that invariant breaks.
6. `NotifyBlocked`, with a goroutine (tracked by `c.wg`) that stores each event in `s.blocked` and logs `broker blocked publishing` / `broker unblocked publishing`. The library closes that channel with the connection, so the goroutine ends with the session.
7. `SetupTopology` on the same channel (§9).

The close listeners have capacity 1: the library sends at most one error and then closes them, so an unread notification can never block its reader goroutine.

`session.close` runs `conn.CloseDeadline(now + CloseTimeout)` inside `sync.Once`. Closing the connection closes the channel and all listeners. The `Once` makes double closes safe; the deadline keeps a hung broker from stalling shutdown.

### `backoff.go`

```text
cap(attempt) = min(Max, Base · 2^attempt)
delay        = uniform random in [0, cap(attempt)]          ("full jitter")
defaults:      cap = 0.5s, 1s, 2s, 4s, 8s, 16s, 30s, 30s, …
```

`Cap` stops doubling once the next step would pass `Max`, so it never overflows. `Delay` takes the random function as a parameter so tests can pin it. **Why jitter?** When a shared broker restarts, every client loses it at the same instant; without jitter they would all retry in lockstep. `sleep(ctx, d)` returns early on cancellation, which is how `Run` stops promptly mid-backoff.

### Readiness

- `WaitReady(ctx)` returns `nil` once the state is `Ready`, `ErrClosed` once `Run` has ended, or the context's error. It waits on a snapshot of `readyCh`, which is safe because a fresh channel replaces it whenever the client leaves `Ready`.
- `Ready()` is stricter: it is also `false` while the broker blocks publishing. It answers "should new publishes go here?" ([Phase 0, decision 4](phase-0-reliability-foundation.md#4-keep-readiness-stricter-than-liveness)).

---

## 8. `publisher.go` and `errors.go`: publishing with outcomes

### `Message`

```go
type Message struct {
	Exchange, RoutingKey string
	ID      string  // becomes the AMQP MessageId; reuse it on every retry
	Type    string  // AMQP type property, optional
	Schema  string  // "schema" header, optional
	Payload any     // encoded as JSON
}
```

`validate` requires exchange, routing key and ID, and rejects any of those or `Type` longer than 255 bytes (the AMQP `shortstr` limit). **The ID belongs to the caller**: the publisher no longer invents one, so a retry carries the same `MessageId` and a consumer can deduplicate.

### `Publish`, step by step

1. **Validate and encode** (`publisher.go:69-75`). Failures are `ErrInvalidMessage`, before any lock, timer or network.
2. **Bound it**: `context.WithTimeout(ctx, PublishTimeout)`. Every publish has a deadline, even if the caller's context has none; a sooner caller deadline wins.
3. **Fail fast** if `publishableSession()` finds no ready session (`ErrNotReady`) or a blocked broker (`ErrBlocked`). This comes *before* queueing for the channel, so during an outage callers don't line up behind a stuck publish.
4. **Take the publish slot** (`publisher.go:86-91`): a `select` between `publishSlot` and `ctx.Done()`. A caller stuck behind a slow publish gives up at its own deadline with `ErrNotSent`, because it never sent anything.
5. **Snapshot the session again**; it may have changed while we waited.
6. **`discardLateReturns`** (see below).
7. **Build the message**: `MessageId` = `m.ID`, `Type`, `AppId` = connection name, UTC `Timestamp`, `application/json`, persistent, and a `schema` header if set.
8. **Send with `mandatory=true`** (`publisher.go:119`) via `PublishWithDeferredConfirmWithContext`, which returns a handle for this message's confirmation.
9. **`confirm.WaitContext(ctx)`**, not the unbounded `Wait()`. Then record whether the channel is closed and, only if the broker acked in time, `takeReturn()`.
10. **`classify`** the observation into one outcome; on failure, wrap it in a `*PublishError` with message ID, exchange, routing key and generation.

### How a return is matched to its publish

A return and its ack are separate frames. How does `Publish` know a return belongs to *this* message? The comment at `publisher.go:127-138` gives the argument:

1. For an unroutable mandatory message, RabbitMQ sends `basic.return` **before** `basic.ack`.
2. `amqp091-go` processes both on the connection's single reader goroutine, in order, so the return is already in `s.returns` when the confirmation resolves. The comment records that this was verified for v1.14 through v1.17 and must be re-checked on every library upgrade.
3. Only one publish is in flight (the slot), so any return present right after the confirmation belongs to this message.

`Publish` takes that return whenever the confirmation arrived, even if it was a nack. `classify` gives the nack priority, but leaving the return in the buffer would make the next publish misreport it as a late return for an uncertain publish.

The exception is a publish that gave up (uncertain) and was *later* returned: its return is still in the buffer when the next publish starts. `discardLateReturns` drains such returns before sending and logs each as `late return for an earlier uncertain publish: it was unroutable`, since it resolves that earlier outcome. `TestIntegrationReturnCorrelation` publishes 300 messages, every third unroutable, and checks each outcome lands on the right message. This exactness is why there is **one confirm in flight** (§13).

### `classify`: observation → outcome

`classify` is a pure function over an `observation`, so `TestClassify` covers every branch without a broker. The order of the cases matters:

| Observation | Outcome | Why |
|---|---|---|
| send returned `amqp.ErrClosed` | `ErrNotReady` | Refused before writing anything. |
| send returned a context error | `ErrNotSent` | Also before writing anything. |
| send returned any other error | `ErrPublishUncertain` | I/O failed part-way through writing frames. |
| `WaitContext` returned an error | `ErrPublishUncertain` | Sent; no confirmation before the deadline or cancellation. |
| not acked **and** channel closed | `ErrPublishUncertain` | On channel close the library resolves pending confirms as not-acked, indistinguishable from a real nack. |
| not acked, channel open | `ErrPublishNacked` | A real nack. |
| acked, return present | `ErrPublishReturned` | Confirmed but routed nowhere. |
| acked, no return | `nil` | Confirmed and routed. |

### `errors.go`: the outcome tree

```text
ErrInvalidMessage        not sent; fix the input
ErrNotSent               not sent; safe to retry later with the same ID
  └─ ErrNotReady         no ready session
       └─ ErrBlocked     broker is refusing publishes (resource alarm)
ErrPublishNacked         broker rejected it
ErrPublishReturned       confirmed but unroutable
ErrPublishUncertain      sent, but the answer was lost
```

The nesting is built with `%w`, so `errors.Is(err, ErrNotSent)` is true for all three not-sent kinds. Every `Publish` failure is a `*PublishError` whose `Err` wraps exactly one outcome plus the cause, if any (`errors.Is(err, context.DeadlineExceeded)` works too).

| Outcome | What is known | What the caller should do |
|---|---|---|
| `nil` | Confirmed and routed to at least one queue. | Continue. Not proof a consumer processed it. |
| `ErrInvalidMessage` | Never sent. | Fix or reject the input; don't retry it unchanged. |
| `ErrNotSent` (incl. `ErrNotReady`, `ErrBlocked`) | Never sent. | Retry later **with the same ID**; `Ready()`/`WaitReady` say when. The planned HTTP API maps this to `503`. |
| `ErrPublishNacked` | The broker refused responsibility. | Retry by policy; alert if repeated. |
| `ErrPublishReturned` | Accepted, but no binding matched. | A topology defect: fix the bindings. Retrying won't help. |
| `ErrPublishUncertain` | Sent; the broker may or may not have it. | Retry **only with the same ID**, and expect a possible duplicate. |

`ErrClosed` is not a publish outcome: only `WaitReady` returns it. A `Publish` after `Run` has ended gets `ErrNotReady`. The README's [Publish guarantees](../README.md#publish-guarantees) is the user-facing version of this table.

---

## 9. `topology.go`: declaring the plumbing

`TopologyConfig` holds `ExchangeConfig`, `QueueConfig` and `BindingConfig` slices with every property spelled out, so nothing depends on a default. As a value, it can be validated at startup, declared on every session, and torn down in tests. `EventPulseTopology()` is the app's single definition: durable topic exchange `events.topic` (`EventsExchange`), durable classic queue `test-queue`, binding `event.#`.

**`Validate`** reports every problem at once, without contacting RabbitMQ:

- names are non-empty (a server-generated name changes on each declaration, so it can't be redeclared on reconnect), at most 255 bytes, and not `amq.`-prefixed;
- no duplicate exchanges, queues, or argument-free bindings; known exchange kinds only;
- queues are durable or exclusive (RabbitMQ 4 rejects transient shared queues); `x-queue-type` is classic, quorum or stream, and quorum/stream queues are durable, non-exclusive, non-auto-delete;
- bindings refer to an exchange and queue declared in the same topology.

It runs in `NewClient` and again in `SetupTopology`.

**`SetupTopology`** declares exchanges, then queues, then bindings (a binding refers to both), each waiting for the broker's answer. Declarations are **idempotent**: identical properties are a no-op, which is what makes "declare on every session" safe. Different properties fail with `PRECONDITION_FAILED` and close the channel; `declareError` adds a hint (delete it, `make rabbit-reset` in development, or use a new name) while still wrapping the `*amqp.Error`. Because declaration happens inside `openSession`, a conflict fails the whole session: the client never becomes ready with half a topology, and it backs off and retries.

**`TeardownTopology`** deletes queues then exchanges, attempts every deletion, and returns all failures. It's for tests only: durable topology is shared and must not vanish because one process exits.

---

## 10. `internal/event` and `internal/simulation`

### `event/events.go`

`EventType` is a string whose value is also the routing key (`event.pageview`, `event.click`, `event.signup`, `event.purchase`). `TrackingEvent` is the JSON body; `metadata` is omitted when empty. `Schema = "eventpulse.tracking-event.v1"` travels in the `schema` header so future consumers can reject versions they don't know; bump it on any incompatible change.

### `simulation/generator.go`

**`Config`** has the dependencies (`Publisher`, `Exchange`, `EventTypes`, `Rate`, `Logger`) plus three optional hooks: `Rand`, `NewID`, `Now`. Fix all three and the generator produces identical events every run (`TestGeneratedEventsAreDeterministic`). `NewGenerator` validates (reporting every problem), fills defaults (a randomly seeded PCG, `xid`, `time.Now`), and copies `EventTypes`. **`Publisher`** is a one-method interface that `*broker.Client` and the tests' fake both satisfy.

**`Start(ctx)`** publishes one event per tick of `time.Second / Rate`:

- **Ticks are dropped, not queued.** A slow publish lowers the rate instead of building a backlog.
- **The in-flight publish isn't cancelled.** `publishOne` gets `context.WithoutCancel(ctx)` (`generator.go:104`). Cancelling it mid-confirm would turn a probably-successful publish into an uncertain one; instead it finishes within `PUBLISH_TIMEOUT` and the loop sees the cancellation next.
- On cancellation it logs `generator stopped` with totals and returns `nil`.

**`publishOne`** publishes the event with `ID` = the event's own ID, routing key and `Type` = the event type, and `Schema` = `event.Schema`, then counts the outcome. Failures are logged only at debug level, since during an outage there is one per tick.

**It never retries.** A failed event is counted and dropped: retrying uncertain publishes before any consumer deduplicates would only hide duplicates, and the counters make every loss visible.

### `simulation/stats.go`

`Outcome` has one value per result: `Published`, `NotSent`, `Uncertain`, `Nacked`, `Returned`, `Invalid`, and `Unexpected` (an error outside the documented tree, meaning a bug). The package's `classify(err)` maps errors to outcomes with `errors.Is`. `Stats` is an array of counts with `Failed()`, `Sub()` (per-interval deltas) and `LogAttrs()`. The generator keeps one `atomic.Int64` per outcome because `reportStats` reads them concurrently.

---

## 11. Runtime traces

Run these yourself: `make rabbit`, `RABBITMQ_URL=amqp://guest:guest@localhost:5672/` in `.env`, then `LOG_LEVEL=debug make run` to see state transitions too.

### Trace A: startup, up to the first ready session

```text
main        godotenv.Load; signal.NotifyContext                       main.go:29-38
run         config.Load (all errors at once → exit 1); logger
            broker.NewClient: validate config + topology
            go client.Run(brokerCtx)                                   main.go:83
            client.WaitReady(startCtx)   — blocks, up to STARTUP_TIMEOUT
  ── broker goroutine ──
Run         runSession: gen = 0 + 1 = 1; state → connecting
openSession DialConfig (heartbeat, name "eventpulse", Recovery: nil)
            state → initializing
            NotifyClose(conn); Channel(); NotifyClose(ch); Confirm(false)
            NotifyReturn; NotifyBlocked + listener goroutine
            SetupTopology: events.topic, test-queue, binding event.#
install     current = s, generation = 1, state → ready, close(readyCh)
            "broker session ready" generation=1
  ── main goroutine ──
run         WaitReady returns nil; "EventPulse started; press Ctrl+C to stop"
            NewGenerator; workers.Go(generator); workers.Go(reportStats)
            <-appCtx.Done()
```

If RabbitMQ isn't up, the dial fails, `reconnect_attempt` warnings appear with growing delays, and `WaitReady` keeps waiting. Start the broker within `STARTUP_TIMEOUT` and you get generation 1. Otherwise `run` returns `broker not ready within STARTUP_TIMEOUT`, after `shutdown` has stopped the client cleanly, and the process exits 1.

### Trace B: one publish, end to end

```text
generator   tick; nextEvent → TrackingEvent{ID: "d4p2…", Type: event.click}
            Publish(ctx, Message{ID: "d4p2…", RoutingKey: "event.click", …})
Publish     validate; json.Marshal                       (else ErrInvalidMessage)
            ctx = WithTimeout(ctx, 5s)
            publishableSession: ready, not blocked       (else ErrNotReady / ErrBlocked)
            take publishSlot                             (else ErrNotSent at deadline)
            publishableSession again → s (generation 1); discardLateReturns
            basic.publish mandatory=true, MessageId "d4p2…", persistent
                RabbitMQ: events.topic, key event.click; event.# matches
                → enqueue in test-queue, persist
                (if unroutable: basic.return first)
                basic.ack
            WaitContext → acked; channel open; takeReturn → nil
            classify → nil; release publishSlot
generator   counts[Published]++
```

In the management UI, `test-queue`'s "Ready" count climbs about 5 per second; **Get messages** shows the JSON, the `message_id` and the `schema` header.

To see a return, change the binding in `EventPulseTopology` to `event.purchase` and run `make rabbit-reset` (otherwise the old `event.#` binding still exists on the durable queue). Three event types in four now come back as `ErrPublishReturned` and show up as `returned=` in the stats, where the old code reported success.

### Trace C: RabbitMQ restarts

Run the app, then `docker restart eventpulse-rabbit`. The README's [Failure demo](../README.md#failure-demo) has real logs.

```text
1. RabbitMQ closes connection 1 (CONNECTION_FORCED); amqp091 sends the
   error on s.connClosed and closes the channel too.
2. waitForSessionEnd returns "connection closed: …"
   invalidate(s) → current = nil, state → disconnected
   "broker session ended" generation=1
   s.close → the blocked-listener goroutine ends with the connection.
   A publish in flight now ends ErrPublishUncertain; one not yet sent
   ends ErrNotReady. At 5/s the channel is usually idle, so uncertain=0.
3. Session was up < StableAfter (or not): failures counter decides the delay.
   "reconnect_attempt" attempt=1 generation=2, sleep in [0, 500ms]
4. runSession(gen 2): dial → connection refused (broker still booting)
   → disconnected → attempt=2 in [0, 1s], attempt=3 in [0, 2s], … ≤ 30s
   Meanwhile each tick: Publish → ErrNotReady at once, no network
   → stats line turns WARN: published=0 not_sent=15
5. Broker back: openSession(2) dials, opens a NEW channel, enables
   confirms, registers NEW listeners, REDECLARES the topology.
   install → "broker session ready" generation=2
6. The next Publish snapshots generation 2. Publishing resumes without
   restarting anything.
```

Redeclaring matters even though the app's exchange and queue are durable: after `make rabbit-reset`, or on a fresh broker, they wouldn't exist. The restart integration test uses a deliberately **transient** exchange, so a routed publish afterwards proves the topology was redeclared.

### Trace D: a channel-level failure

Publishing to an exchange that doesn't exist makes RabbitMQ close **only the channel**, with `404 NOT_FOUND`:

```text
1. Publish to "it.does-not-exist": the send succeeds (it's asynchronous).
2. RabbitMQ closes the channel; amqp091 resolves the pending confirm as
   not-acked and sends the error on s.chanClosed.
3. Publish: acked=false, channel closed → ErrPublishUncertain.
4. runSession: "channel closed: … 404 …" → invalidate → s.close closes
   the still-healthy CONNECTION too.
5. Backoff, then generation N+1 with a new connection and channel.
```

Step 4 is deliberate: rebuilding the whole session has fewer states than reopening just the channel, which the Phase 0 guide leaves as a later optimization. The generator can't trigger this because its exchange is declared by the topology; `TestIntegrationChannelFailureRebuildsSession` does. A `PRECONDITION_FAILED` during declaration also closes the channel, but then the session was never installed: `openSession` fails and the client backs off.

### Trace E: the broker blocks publishing

On a memory or disk alarm, RabbitMQ sends `connection.blocked` and stops reading from publishing connections:

```text
1. Listener goroutine: Blocking{Active: true} → s.blocked = true
   WARN "broker blocked publishing" reason=…
2. The state stays ready (the session is fine), but Ready() is false.
3. Each new Publish → ErrBlocked at once (an ErrNotReady, an ErrNotSent)
   → counted as not_sent.
4. connection.unblocked → s.blocked = false; "broker unblocked publishing";
   publishing resumes.
```

Without this, every publish would be written to a socket the broker isn't reading and would end uncertain after the full `PUBLISH_TIMEOUT`. A publish already in flight when the block arrives can still end that way. `TestPublishBlocked` covers the fast path. To try it live, lower the memory watermark inside the container (`rabbitmqctl set_vm_memory_high_watermark 0.0001`) and restore it afterwards.

### Trace F: graceful shutdown

```text
1. SIGINT → signal ctx cancelled; stop() so a 2nd Ctrl+C kills  main.go:34-38
2. appCtx (child of ctx) cancelled. Concurrently:
   generator: an in-flight publish continues (WithoutCancel, ≤ PUBLISH_TIMEOUT),
              then the loop sees ctx.Done → "generator stopped"
   reportStats: returns
   run: <-appCtx.Done() returns → deferred shutdown
3. shutdown: "shutting down"; deadline = now + SHUTDOWN_TIMEOUT
   wait for both workers
4. stopBroker() → Run: waitForSessionEnd returns; state → closing
   s.close(CloseTimeout); loop exits; wg.Wait()
   state → closed; "broker client closed"; close(done); brokerDone ← nil
5. "shutdown complete"; run returns nil → exit 0
```

In the old code `main` returned at once and the runtime killed goroutines mid-publish. Here each step waits for the previous one under one deadline. If the generator overruns, `shutdown` still stops the broker and returns a timeout error (exit 1); if the broker hangs, `CloseTimeout` bounds `s.close`. `TestIntegrationRunGracefulShutdown` checks the log order with `goleak`; `TestIntegrationShutdownWithHungBroker` freezes the network and checks `Run` still returns in time.

---

## 12. How it is tested

### Unit tests (`make test`, `make test-race`)

No broker needed. Each piece is tested through its injection point:

| File | What it covers |
|---|---|
| `config_test.go` | Defaults, overrides, every rejection, all errors reported together, and no error ever containing the password. |
| `backoff_test.go` | Caps, overflow safety, jitter bounds with a pinned random function, `sleep` cancellation. |
| `client_test.go` | Lifecycle invariants with hand-made `&session{generation: n}` values and no network: stale invalidation, visibility only in `Ready`, `WaitReady` wake-ups. `TestRunStopsPromptlyDuringBackoff` uses a closed port and a one-hour backoff. |
| `publisher_test.go` | Validation, not-ready and blocked fast paths, the slot honouring deadlines (by filling `publishSlot` by hand), every `classify` branch, return draining. |
| `topology_test.go` | `Validate` accepts and rejects the right topologies; `NewClient` refuses invalid ones. |
| `generator_test.go` | A scripted fake publisher: deterministic events, event ID = message ID, every outcome counted, in-flight publish not cancelled. |
| `main_test.go` | `run()` in-process: bad config, a broker that never becomes ready, Ctrl+C during startup, all checked with `goleak`. |

### Integration tests (`make test-integration`)

The integration files start with `//go:build integration`, so a plain `go test` doesn't compile them. The Makefile adds `-tags integration` and sets `EVENTPULSE_TEST_RABBITMQ_URL` (without it the tests skip) and `EVENTPULSE_TEST_RABBITMQ_CONTAINER` (only the restart test needs it; set it empty to skip that test locally, while under `CI=true` a missing value fails the test instead). Broker tests use their own topology (`it.events` → `it.queue`, which expires on its own), never the app's `test-queue`.

**The fault-injecting proxy** (`faultproxy_test.go`) is a small TCP proxy between the client and RabbitMQ; `proxiedURL` points the client's URL at it. It injects two failures that are hard to get from a real broker:

- **`Sever()`** closes every open connection, like a dropped network or crashed broker. New connections are still accepted, so the client can recover.
- **`Freeze()`** stops forwarding bytes *without closing anything*: a hung network, where the connection looks alive but never answers. Each forwarder takes a read lock on `gate` before every write while `Freeze` holds the write lock; `Thaw()` releases it.

| Test | Scenario | What it proves |
|---|---|---|
| `TestIntegrationConnectionDropRecovers` | `Sever` | A new generation becomes ready; publishing resumes. |
| `TestIntegrationHungBrokerPublishIsUncertain` | `Freeze` during a publish | Ends at its deadline as uncertain, never not-sent, never hangs. |
| `TestIntegrationCancelWhileAwaitingConfirm` | `Freeze`, then cancel | Uncertain, wrapping `context.Canceled`, promptly. |
| `TestIntegrationShutdownWithHungBroker` | `Freeze`, then stop `Run` | `Run` returns within the close timeout. |
| `TestIntegrationBrokerRestartRecovers` | `docker stop` / `start` | Fast `ErrNotSent` during the outage; a higher generation with the topology redeclared afterwards. |
| `TestIntegrationSessionCloseTwice` | Close the session twice | No panic; the client rebuilds. |

`integration_test.go` adds message properties as they arrive in the queue, concurrent publishes, return correlation, the channel failure of Trace D, a topology conflict that must never become ready, and idempotent redeclaration with a helpful `PRECONDITION_FAILED`. `cmd/eventpulse/integration_test.go` runs the whole program and checks the shutdown order.

**CI** (`.github/workflows/ci.yml`) runs on pushes to `main` and on pull requests: `gofmt`, `go vet` with and without the integration tag, a `go mod tidy` check, `govulncheck`, unit tests under `-race`, and `make test-integration` against a `rabbitmq:4.4.2-management` service container, including the real restart test.

---

## 13. Current limitations and what comes next

Phase 0 made the publisher honest; it didn't make EventPulse a pipeline. "Planned" below means listed in the [v1 roadmap](v1-roadmap.md), not built.

| # | Limitation | Where | Why / what's next |
|---|---|---|---|
| 1 | **One confirm in flight**: about one publish per broker round trip. | `Publish` doc comment | Keeps return correlation exact (§8). An async confirm window is a v2 candidate, to be justified by the throughput measurement planned in Phase 5. |
| 2 | **Dial and topology declaration can't be cancelled.** | `Run` doc comment | `amqp091-go` takes no context there. Bounded by `DialTimeout` and the heartbeat. |
| 3 | **No buffering while disconnected**; events produced during an outage are counted `not_sent` and dropped. | `publishableSession`, generator | Deliberate ([Phase 0, decision 1](phase-0-reliability-foundation.md#1-do-not-buffer-indefinitely-while-disconnected)). An outbox is out of scope for v1, listed for v2. |
| 4 | **The generator never retries.** | `Generator` doc comment | Needs deduplicating consumers first. It moves to `cmd/loadgen` and sends over HTTP in Phase 3. |
| 5 | **No consumer, no storage**; nothing deduplicates by `MessageId` yet. | — | Phases 1 (consumer, DLQ) and 2 (PostgreSQL, idempotent writes). |
| 6 | **Development topology**: a classic `test-queue`; returned messages are counted but not kept. | `EventPulseTopology` | Phase 1: quorum queues, an alternate exchange for unroutable messages, a dead-letter exchange. |
| 7 | **Any failure rebuilds the whole session**, even a channel-only error. | `runSession` | Simpler to verify; reopening just the channel is a possible later optimization. |
| 8 | **The session has one fixed role** (publisher channel). | `openSession` | The roadmap asks for a pluggable channel role so the Phase 1 consumer can reuse it; not built yet. |
| 9 | **A late return is only noticed when the next publish starts.** | `discardLateReturns` | Logged then; never, if no further publish happens. |
| 10 | **`WaitReady` ignores blocking** (documented in its comment): it returns once the state is `Ready`, even while `Ready()` is false. | `WaitReady` vs `Ready` | Harmless today (startup only); matters before building `/readyz` on it. |
| 11 | **Observability is log lines only**: no metrics, no health endpoints. | `reportStats` | Phases 3 (`/healthz`, `/readyz`) and 4 (Prometheus, Grafana). |
| 12 | **Single local broker, development credentials.** | `docker-compose.yml` | CI covers lint, `govulncheck` and both test suites; image builds and the end-to-end chaos test are Phase 5. TLS, users and clustering are in the Phase 0 guide's [production readiness](phase-0-reliability-foundation.md#what-it-takes-to-become-production-ready) list, not in v1. |

---

## 14. Exercises to check your understanding

Try answering each before checking the hint.

1. **Why does `Publish` call `publishableSession()` both before and after taking the slot?**
   *Hint:* What can happen while you wait? What would callers do during an outage without the first check?

2. **`errors.Is(err, ErrNotSent)` is true. Is a retry safe? What about `ErrPublishUncertain`?**
   *Hint:* §8, and what "the same ID" buys you.

3. **Run the app, then `docker restart eventpulse-rabbit`. Predict the log lines and generation numbers before you look.** Why does `uncertain` usually stay at 0?

4. **Why does `invalidate` check `c.current != s` when its only caller always passes its own session?**
   *Hint:* `TestStaleSessionCannotInvalidateCurrent`, and future code such as a consumer session.

5. **What would Ctrl+C do to an in-flight publish if the generator didn't use `context.WithoutCancel`?** And what would go wrong if `run` gave the broker client `ctx` instead of `brokerCtx`?
   *Hint:* `classify`'s `waitErr` row; Trace F.

6. **Change the binding to `event.purchase`, `make rabbit-reset`, and run. Which counter climbs, and what did the pre-Phase-0 code report?**

7. **With default settings, what is the longest possible wait before reconnect attempt 8? Before the first attempt after a session that was up for an hour?**
   *Hint:* `Backoff.Cap`, and when `Run` resets `failures`.

8. **Write a test:** using `testClient` and a hand-made session as in `TestPublishBlocked`, show that `WaitReady` returns `nil` while the session is blocked even though `Ready()` is `false`. Is that what you want (§13, item 10)?

When you can answer all eight comfortably, you're ready for [v1 Phase 1](v1-roadmap.md#phase-1-production-topology-and-consumer-115-weeks).
