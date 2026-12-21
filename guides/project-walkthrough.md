# EventPulse: A Complete Walkthrough

> **Outdated.** This walkthrough describes the code *before* Phase 0 (commit `c0d7247`). Phase 0 replaced `broker.Connection` and `broker.Publisher` with the session-based `broker.Client`, moved configuration into `internal/config`, and rewrote `main` and the generator. The concepts in sections 1–3 still apply; the file-by-file sections do not. See the [Phase 0 guide](phase-0-reliability-foundation.md) and the code itself until this is rewritten.

This guide explains every file in EventPulse, what each block of code does, and *why* it behaves the way it does at runtime. Read it top to bottom the first time; afterwards, use it as a reference while you work through [Phase 0](phase-0-reliability-foundation.md).

Line numbers refer to the code as of commit `c0d7247` on `main`.

---

## Table of contents

1. [The big picture](#1-the-big-picture)
2. [Concepts you need first](#2-concepts-you-need-first)
3. [Repository tour](#3-repository-tour)
4. [Project and infrastructure files](#4-project-and-infrastructure-files)
5. [`cmd/eventpulse/main.go`: the conductor](#5-cmdeventpulsemaingo-the-conductor)
6. [`internal/broker/connection.go`: staying connected](#6-internalbrokerconnectiongo-staying-connected)
7. [`internal/broker/topology.go`: declaring the plumbing](#7-internalbrokertopologygo-declaring-the-plumbing)
8. [`internal/broker/publisher.go`: sending with confirmation](#8-internalbrokerpublishergo-sending-with-confirmation)
9. [`internal/event/events.go`: the message shape](#9-internaleventeventsgo-the-message-shape)
10. [`internal/simulation/generator.go`: fake traffic](#10-internalsimulationgeneratorgo-fake-traffic)
11. [Trace 1: the life of a single event](#11-trace-1-the-life-of-a-single-event)
12. [Trace 2: RabbitMQ restarts](#12-trace-2-rabbitmq-restarts)
13. [Trace 3: pressing Ctrl+C](#13-trace-3-pressing-ctrlc)
14. [Known issues, mapped to Phase 0](#14-known-issues-mapped-to-phase-0)
15. [Exercises to check your understanding](#15-exercises-to-check-your-understanding)

---

## 1. The big picture

EventPulse pretends to be a website that emits tracking events (page views, clicks, sign-ups, purchases) and publishes them to RabbitMQ. Nothing consumes the events yet. They pile up in a queue you can inspect in the RabbitMQ management UI.

```text
┌──────────────────────────── EventPulse process ────────────────────────────┐
│                                                                            │
│  main.go                                                                   │
│    │ builds everything, then waits for Ctrl+C                              │
│    ▼                                                                       │
│  Generator ──(every 200 ms)──► Publisher ──► amqp.Channel ──┐              │
│  (simulation)    TrackingEvent   (broker)     (one, fixed)  │              │
│                                                             │              │
│  Connection ── owns ── amqp.Connection (TCP) ◄──────────────┘              │
│  (broker)      reconnect goroutine watches it                              │
└───────────────────────────────────┬────────────────────────────────────────┘
                                    │ AMQP 0-9-1 over TCP :5672
                                    ▼
┌──────────────────────────── RabbitMQ (Docker) ─────────────────────────────┐
│  exchange "events.topic" (topic) ──binding "event.#"──► queue "test-queue" │
└────────────────────────────────────────────────────────────────────────────┘
```

Package dependencies point in one direction only:

```text
cmd/eventpulse ──► internal/broker
       │      ──► internal/event
       │      ──► internal/simulation ──► internal/broker
       │                              ──► internal/event
```

`internal/event` depends on nothing. `internal/broker` knows nothing about events; it publishes any value that can be turned into JSON. That separation is deliberate and worth keeping.

---

## 2. Concepts you need first

### RabbitMQ / AMQP 0-9-1

| Term | Meaning | Where it appears |
|---|---|---|
| **Connection** | One long-lived TCP connection between the app and the broker. Expensive to open. | `connection.go` |
| **Channel** | A lightweight virtual connection *inside* a connection. Almost all work (declare, publish, consume) happens on a channel. **If the connection dies, all its channels die with it.** | `publisher.go`, `main.go` |
| **Exchange** | Where publishers send messages. It never stores messages; it only decides where to route them. | `topology.go` |
| **Queue** | Where messages are stored until a consumer takes them. | `topology.go` |
| **Binding** | A rule that says "exchange X sends messages matching pattern P to queue Q". | `topology.go` |
| **Routing key** | A string attached to each published message, such as `event.click`. The exchange compares it to binding patterns. | `events.go`, `generator.go` |
| **Topic exchange** | Matches routing keys word by word (words are separated by `.`). `*` matches exactly one word; `#` matches zero or more. So `event.#` matches `event.click`, `event.purchase`, and even `event`. | `main.go:51` |
| **Durable** | The exchange or queue definition survives a broker restart. | `topology.go` |
| **Persistent message** | `DeliveryMode: 2`. The broker writes the message to disk, so it survives a restart *if it is in a durable queue*. | `publisher.go:54` |
| **Publisher confirms** | A channel mode in which the broker replies `ack` (I've taken responsibility for this message) or `nack` (I couldn't) to every publish. Without it, a publish is "fire and hope". | `publisher.go:29` |
| **Mandatory flag** | If set and the message matches no queue, the broker *returns* it to the publisher. If not set (as here), an unroutable message is **silently dropped, and the broker still acks it**. | `publisher.go:58` |

### Go

| Concept | One-line reminder | Where it appears |
|---|---|---|
| Goroutine | `go f()` runs `f` concurrently. | reconnect loop, generator, stats loop |
| Channel (Go) | A typed pipe between goroutines. Don't confuse it with an AMQP channel. | `closed chan struct{}`, `notifyClose` |
| `select` | Waits on several channel operations and runs whichever is ready first. | reconnect loop, generator loop |
| Closing a Go channel | Every receiver unblocks at once. That makes it a cheap "broadcast stop" signal. Closing an already-closed channel **panics**. | `Connection.Close` |
| `sync.Mutex` / `RWMutex` | Ensures only one goroutine touches shared data at a time. `RWMutex` lets many readers in, or one writer. | `Connection.mu`, `Publisher.mu` |
| `sync/atomic` | Lock-free counters that are safe to update from many goroutines. | generator stats |
| `context.Context` | Carries cancellation ("stop now") and deadlines through call chains. | generator, publisher |
| `%w` in `fmt.Errorf` | Wraps an error so callers can inspect the original with `errors.Is` / `errors.As`. | everywhere |
| `slog` | The standard library's structured logger: `logger.Info("msg", "key", value, ...)`. | everywhere |

---

## 3. Repository tour

```text
eventpulse/
├── cmd/eventpulse/main.go          # entry point: wiring + lifecycle
├── internal/
│   ├── broker/
│   │   ├── connection.go           # TCP connection + auto-reconnect
│   │   ├── topology.go             # declare/delete exchanges, queues, bindings
│   │   └── publisher.go            # publish JSON with confirms
│   ├── event/events.go             # TrackingEvent type + routing keys
│   └── simulation/generator.go     # produces random events at a fixed rate
├── guides/                         # this guide + the Phase 0 plan
├── docker-compose.yml              # local RabbitMQ
├── Makefile                        # shortcuts
├── go.mod / go.sum                 # module + dependency lock
└── .gitignore                      # ignores .env and docs/
```

**Why `internal/`?** Go forbids code outside this module from importing anything under `internal/`. It signals "these are implementation details, not a public library".

**Why `cmd/eventpulse/`?** The convention for executables. If you later add a consumer binary, it goes in `cmd/consumer/` and reuses the same `internal/` packages.

---

## 4. Project and infrastructure files

### `go.mod`

```go
module github.com/4hbab/eventpulse   // import path prefix for every package here
go 1.25.0                             // minimum Go version (language semantics)

require (
	github.com/joho/godotenv v1.5.1  // indirect   — loads .env into env vars
	github.com/rabbitmq/amqp091-go v1.11.0 // indirect — the official AMQP client
	github.com/rs/xid v1.6.0 // indirect           — short, sortable unique IDs
)
```

All three are marked `// indirect`, but the code imports them directly. That's harmless but misleading. `make tidy` (`go mod tidy`) will remove the comments. `go.sum` records a cryptographic hash of every dependency so builds are reproducible and tamper-evident.

### `docker-compose.yml`

| Line(s) | What it does |
|---|---|
| `image: rabbitmq:4-management` | RabbitMQ 4 plus the web management plugin. |
| `container_name: eventpulse-rabbit` | Fixed name, so `docker stop eventpulse-rabbit` works (useful for Trace 2). |
| `restart: unless-stopped` | Docker restarts it if it crashes, but not if you stopped it. |
| `5672:5672` | The AMQP port the Go app dials. |
| `15672:15672` | Management UI at <http://localhost:15672> (guest/guest). |
| `RABBITMQ_DEFAULT_USER/PASS` | Creates the `guest` user. RabbitMQ only lets `guest` log in from localhost, so this is dev-only. |
| `volumes: rabbitmq_data:/var/lib/rabbitmq` | A named volume that keeps durable queues and persistent messages across container restarts. |
| `healthcheck` | Runs `rabbitmq-diagnostics ping` every 10 s; `docker ps` shows `healthy` once it's ready. |

### `Makefile`

| Target | Command | Notes |
|---|---|---|
| `rabbit` | `docker compose up -d` | Start the broker in the background. |
| `rabbit-down` | `docker compose down` | Stop it. The volume survives; add `-v` to wipe it. |
| `run` | `go run ./cmd/eventpulse` | Compile and run. |
| `test` | `go test ./... -v` | There are no tests yet. |
| `tidy` | `go mod tidy`, `go fmt`, `go vet` | Housekeeping plus static checks. |

`.PHONY` lists `clean` (which doesn't exist) but omits `rabbit-down` and `tidy`. It still works; `.PHONY` only matters if a file with the target's name exists.

### `.gitignore` and `.env`

`.env` is ignored because it may contain credentials. `main.go` reads three variables from it:

```env
RABBITMQ_URL=amqp://guest:guest@localhost:5672/   # user:password@host:port/vhost
LOG_LEVEL=info                                     # only "debug" changes anything
SERVER_PORT=8080                                   # only printed; no server exists yet
```

---

## 5. `cmd/eventpulse/main.go`: the conductor

`main` builds every component in order, starts two background goroutines, and blocks until you press Ctrl+C.

### Lines 1–15: imports

The standard library provides `context`, `log/slog`, `os`, `os/signal`, `syscall` and `time`. Then come the three internal packages and `godotenv`.

### Lines 18–21: load `.env`

```go
err := godotenv.Load()
if err != nil {
	slog.Warn("No .env file found, falling back to system environment variables")
}
```

`godotenv.Load()` reads `.env` from the **current working directory** and calls `os.Setenv` for each line. It does **not** override variables that are already set in the shell. If the file is missing, that's fine: the variables might come from the real environment (as they would in Docker or Kubernetes). `slog.Warn` here uses the *default* logger because the custom one doesn't exist yet.

### Lines 23–33: read config and build the logger

```go
rabbitURL := os.Getenv("RABBITMQ_URL")
logLevelStr := os.Getenv("LOG_LEVEL")

var programLevel = slog.LevelInfo
if logLevelStr == "debug" {
	programLevel = slog.LevelDebug
}

logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
	Level: programLevel,
}))
```

- `os.Getenv` returns `""` if a variable is unset. Nothing checks for that.
- Only the exact string `debug` enables debug logs. `DEBUG`, `warn` and typos silently mean `info`.
- `NewTextHandler` prints `time=... level=INFO msg=... key=value`. Swapping in `NewJSONHandler` would give machine-readable logs.
- This `logger` is passed into every component (dependency injection) rather than each package using a global.

### Lines 36–41: connect

```go
conn, err := broker.NewConnection(rabbitURL, logger)
if err != nil {
	logger.Error("failed to connect", "error", err, "url", rabbitURL)
	os.Exit(1)
}
defer conn.Close()
```

- `NewConnection` dials once and starts the reconnect watcher (see §6). If the *first* dial fails, the app exits; it doesn't retry at startup.
- ⚠️ `"url", rabbitURL` logs the password.
- `defer conn.Close()` runs when `main` returns normally. **`os.Exit` skips all deferred calls**, so every later `os.Exit(1)` leaves the connection unclosed. The OS closes the socket anyway, but RabbitMQ logs it as an unclean disconnect.

### Lines 43–44: banner

This logs `SERVER_PORT`, but nothing listens on it. It's a placeholder for a future HTTP server.

### Lines 47–63: declare topology on a temporary channel

```go
ch, _ := conn.Channel()
topo := broker.TopologyConfig{
	Exchanges: []broker.ExchangeConfig{{Name: "events.topic", Kind: "topic", Durable: true}},
	Queues:    []broker.QueueConfig{{Name: "test-queue", Durable: true, Args: nil}},
	Bindings:  []broker.BindingConfig{{QueueName: "test-queue", ExchangeName: "events.topic", RoutingKey: "event.#"}},
}
if err := broker.SetupTopology(ch, topo, logger); err != nil { ...; os.Exit(1) }
ch.Close()
```

- A throwaway channel is opened just to declare things, then closed.
- ⚠️ The error is discarded with `_`. If `Channel()` fails, `ch` is `nil` and `SetupTopology` panics on the first `ch.ExchangeDeclare`.
- The topology is described as *data* (a struct literal) and applied by a function. This is the "declarative topology" from the README. It makes Phase 0's "redeclare after reconnect" easy, because the same value can be applied again.
- This runs **once**. If RabbitMQ restarts with a wiped volume, nothing redeclares the topology.

### Lines 66–69: publisher and generator

```go
pub, _ := broker.NewPublisher(conn, logger)
defer pub.Close()
gen := simulation.NewGenerator(pub, "events.topic", event.AllTypes(), logger)
```

- `NewPublisher` opens a **second** channel, which the publisher keeps for its whole life (§8).
- ⚠️ The error is discarded again. If it fails, `pub` is `nil`, and the generator's first `Publish` call panics with a nil-pointer dereference about 200 ms later.
- Deferred calls run **last-in, first-out**, so at shutdown `pub.Close()` runs before `conn.Close()`. That's the correct order: close the channel, then its connection.

### Lines 72–77: start the generator

```go
ctx, cancel := context.WithCancel(context.Background())
go func() {
	gen.Start(ctx, 5)
}()
```

- `ctx` is the "stop" signal for the generator. Calling `cancel()` closes `ctx.Done()`.
- `Start` blocks forever, so it runs in its own goroutine.
- Its returned `error` (for example, a non-positive rate) is thrown away.
- Rate `5` is hard-coded, which means one event every 200 ms.

### Lines 80–86: stats printer

```go
go func() {
	for {
		time.Sleep(3 * time.Second)
		pub, errs := gen.Stats()
		logger.Info("stats", "published", pub, "errors", errs)
	}
}()
```

- Prints cumulative counters every 3 s.
- It has no exit condition, so it ignores `ctx`. It only stops because the whole process exits.
- `pub` here **shadows** the outer `pub` (the publisher) inside this closure. That's harmless but confusing; a name like `published` would be clearer.

### Lines 89–93: wait for a signal, then stop

```go
quit := make(chan os.Signal, 1)
signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
<-quit
cancel()
logger.Info("shutting down...")
```

- `SIGINT` comes from Ctrl+C; `SIGTERM` is what Docker and Kubernetes send on stop.
- The buffer of 1 matters: `signal.Notify` never blocks, so an unbuffered channel could miss the signal.
- `<-quit` blocks the main goroutine until a signal arrives.
- `cancel()` tells the generator to stop, but `main` **doesn't wait** for it. `main` returns right away, the defers run, and the process exits. See Trace 3.

---

## 6. `internal/broker/connection.go`: staying connected

### The struct (lines 13–19)

```go
type Connection struct {
	url    string
	conn   *amqp.Connection // the *current* live connection; replaced on reconnect
	mu     sync.RWMutex     // guards conn
	logger *slog.Logger
	closed chan struct{}    // closed exactly once, by Close(), to mean "stop everything"
}
```

`chan struct{}` carries no data; `struct{}` takes zero bytes. It is used only for its *closing* behaviour, which acts as a broadcast.

### `NewConnection` (lines 21–35)

1. Build the struct and allocate the `closed` channel.
2. `c.connect()` makes the first dial. On failure, it returns a wrapped error.
3. `go c.handleReconnect()` starts the watcher goroutine. It lives until `Close()` is called.

(Go style prefers lower-case error strings such as `"initial connection failed"`, because they often get wrapped mid-sentence. `go vet` and linters will mention this.)

### `connect` (lines 37–49)

```go
conn, err := amqp.Dial(c.url)       // TCP connect + AMQP handshake + auth
...
c.mu.Lock(); c.conn = conn; c.mu.Unlock()
c.logger.Info("Connected to RabbitMQ", "url", c.url)   // ⚠️ logs credentials
```

- `amqp.Dial` uses library defaults: a 10 s heartbeat, a 30 s dial timeout, and no connection name. Phase 0 Step 1 switches to `amqp.DialConfig` to make these explicit.
- The dial happens *outside* the lock, so slow network I/O never blocks readers. Only the pointer swap is locked. That's good practice.

### `handleReconnect` (lines 51–74): the watcher loop

```go
for {
	c.mu.RLock(); conn := c.conn; c.mu.RUnlock()   // snapshot the current connection
	if conn == nil { return }

	notifyClose := conn.NotifyClose(make(chan *amqp.Error, 1))

	select {
	case <-c.closed:          // app is shutting down
		return
	case err := <-notifyClose: // this connection died
		if err != nil { c.logger.Error("Connection lost", "error", err) }
	}

	c.reconnectWithBackoff()   // blocks until reconnected or shut down
}
```

How `NotifyClose` works in `amqp091-go`: you hand it a Go channel. When the connection shuts down, the library sends one `*amqp.Error` (if the shutdown was abnormal) and then **closes** the channel. A graceful `conn.Close()` sends nothing and just closes it, so `err` is `nil`. That's why the code checks `if err != nil`. If the connection is *already* closed when you register, the library closes your channel immediately.

Each loop iteration registers a fresh listener on whatever connection is current, so after a successful reconnect the next iteration watches the *new* connection.

### `reconnectWithBackoff` (lines 76–116)

```text
backoff: 1s → 2s → 4s → 8s → 16s → 30s → 30s → …
```

- Lines 81–85: a non-blocking check (`select` with `default`) for "are we shutting down?".
- Line 92: tries to dial.
- Lines 99–104: on failure, it waits for `backOff` **or** for shutdown, whichever comes first. This is what makes the wait interruptible.
- Lines 106–109: doubles the delay, capped at 30 s.
- Line 114: on success, it returns, and `handleReconnect` loops to watch the new connection.

What's missing (Phase 0 Step 3):
- **No jitter.** If 100 instances lose RabbitMQ at once, they all retry at the same instants.
- **It isn't driven by `context.Context`**, so it can't be tested with fake time.
- **Recovery stops at the TCP connection.** Channels, confirm mode and topology aren't rebuilt (see Trace 2).

### `Channel` (lines 119–133)

This takes a read lock and refuses if there's no live connection. Otherwise it returns a **new** `*amqp.Channel` from the *current* connection. The caller owns that channel and must close it. The crucial point: the caller keeps a pointer to a channel bound to *this* connection, forever.

### `Close` (lines 135–146)

```go
close(c.closed)            // 1. tell the watcher goroutine to stop
c.mu.Lock(); defer c.mu.Unlock()
if c.conn != nil && !c.conn.IsClosed() {
	return c.conn.Close()  // 2. graceful AMQP close (also closes all its channels)
}
```

- ⚠️ Calling `Close` twice panics with "close of closed channel". `sync.Once` is the usual fix.
- It doesn't wait for the watcher goroutine to actually exit. Phase 0 adds a `sync.WaitGroup` for that.

---

## 7. `internal/broker/topology.go`: declaring the plumbing

### Config types (lines 13–35)

These are plain data structs: `TopologyConfig` holds slices of `ExchangeConfig`, `QueueConfig` and `BindingConfig`. Keeping them as data rather than hard-coded calls means the same value can be applied, reapplied after reconnect, validated, or torn down in tests.

### `SetupTopology` (lines 37–96)

The order matters: **exchanges → queues → bindings**, because a binding refers to both.

**`ExchangeDeclare(name, kind, durable, autoDelete=false, internal=false, noWait=false, args=nil)`**
- `autoDelete=false`: keep the exchange even when no queues are bound.
- `internal=false`: publishers may send to it directly.
- `noWait=false`: wait for the broker's `declare-ok`, so errors surface here and not later.

**`QueueDeclare(name, durable, autoDelete=false, exclusive=false, noWait=false, args)`**
- `exclusive=false`: other connections may use the queue. An exclusive queue is deleted when its connection closes.
- `args` is an `amqp.Table` for options like `x-queue-type: quorum` or `x-dead-letter-exchange`. It's `nil` here, which gives a *classic* queue.
- The first return value (queue state: message count and consumer count) is ignored.

**`QueueBind(queue, routingKey, exchange, noWait=false, args=nil)`**
- Note the argument order: queue, *key*, exchange. It's easy to get wrong.

Declarations are **idempotent**: declaring something that already exists with *identical* properties is a no-op. If the properties differ (say, an existing non-durable `test-queue`), the broker raises `PRECONDITION_FAILED` (406) **and closes the channel**. This is why topology errors are fatal and why channels must be treated as disposable.

### `TeardownTopology` (lines 98–114)

This deletes queues, then exchanges. The `false, false, false` flags mean "delete even if it is in use, even if it is non-empty". Errors only log a warning, and the function always returns `nil`. Nothing calls it yet; it's intended for tests and cleanup.

---

## 8. `internal/broker/publisher.go`: sending with confirmation

### Struct and constructor (lines 15–39)

```go
type Publisher struct {
	conn   *Connection    // stored but never used after construction
	ch     *amqp.Channel  // ⚠️ captured once; never replaced
	logger *slog.Logger
	mu     sync.Mutex
}
```

`NewPublisher` opens a channel and calls `ch.Confirm(false)`:
- This switches the channel into **confirm mode**. From now on the broker acks or nacks every publish on this channel, with a per-channel sequence number (delivery tag 1, 2, 3, …).
- `false` is `noWait=false`, so it waits for the broker to agree.
- If that fails, it closes the channel to avoid leaking it. That's good hygiene.

### `Publish` (lines 41–68)

```go
body, err := json.Marshal(payload)          // 1. serialize OUTSIDE the lock
p.mu.Lock(); defer p.mu.Unlock()            // 2. one publish at a time

msg := amqp.Publishing{
	MessageId:    xid.New().String(),       // 3. new ID per call
	Timestamp:    time.Now(),
	ContentType:  "application/json",
	DeliveryMode: amqp.Persistent,          // 4. write to disk in a durable queue
	Body:         body,
}

dc, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey,
	false /*mandatory*/, false /*immediate*/, msg)   // 5. send
if err != nil { return ... }

if !dc.Wait() { return fmt.Errorf("publish not confirmed by broker") }  // 6. block for ack/nack
return nil
```

Step by step:

1. **Marshal first.** Bad payloads fail fast without taking the lock.
2. **Why the mutex?** An `amqp.Channel` is not designed for concurrent publishing, and confirm sequence numbers must match publish order. Holding the lock through `Wait()` also means only **one message is in flight at a time**. That's simple and correct, but throughput is capped at about 1 / round-trip time. At 5 events/s that's fine. Phase 0 explicitly defers batching.
3. **`MessageId` is generated here, not by the caller.** A retry would therefore get a *different* ID, and a consumer couldn't de-duplicate. It's also a different ID from `TrackingEvent.ID` in the body. Phase 0 Step 4 has the caller supply a stable ID.
4. **Persistent.** Combined with a durable queue, the message survives a broker restart once confirmed.
5. **What `ctx` actually does.** In `amqp091-go` v1.11, `PublishWithDeferredConfirmWithContext` checks `ctx` **only once, before sending**. If `ctx` is already cancelled, it returns `ctx.Err()`; otherwise the context is ignored. `mandatory=false` means unroutable messages are dropped silently. `immediate` is unsupported by RabbitMQ and must be `false`.
6. **`Wait()` has no timeout.** It blocks until the broker acks or nacks, or until the channel closes. On close, the library resolves every pending confirmation with `ack=false`, so `Wait()` returns `false`. If the broker never answers and the channel stays open, `Wait()` blocks forever while holding the mutex. The library has `WaitContext(ctx)` for this; Phase 0 Step 4 uses it.

**What "confirmed" does and doesn't mean here:**

| Situation | Broker reply | `Publish` returns |
|---|---|---|
| Routed to `test-queue`, persisted | ack | `nil` ✅ |
| Routing key matched no binding | **ack** (dropped, `mandatory=false`) | `nil` ⚠️ silent loss |
| Broker couldn't accept (rare internal error) | nack | `"not confirmed"` |
| Channel/connection died before the reply | — | `"not confirmed"`. **Actual outcome unknown.** The broker may have stored it. |
| Channel already closed when called | — | `amqp.ErrClosed` |

The "unknown" row is the key insight behind Phase 0's "uncertain" outcome.

### `Close` (lines 70–77)

This closes the channel under the lock. Because `Publish` holds the same lock while it waits for a confirm, `Close` waits for any in-flight publish to finish first.

---

## 9. `internal/event/events.go`: the message shape

```go
type EventType string                      // a named string type; gives type safety

const (
	PageView EventType = "event.pageview"  // value == routing key
	Click    EventType = "event.click"
	Signup   EventType = "event.signup"
	Purchase EventType = "event.purchase"
)

func AllTypes() []EventType { ... }        // returns a fresh slice each call,
                                           // so callers can't mutate a shared one
type TrackingEvent struct {
	ID        string         `json:"id"`
	Type      EventType      `json:"type"`
	UserID    string         `json:"user_id"`
	SessionID string         `json:"session_id"`
	Page      string         `json:"page"`
	Metadata  map[string]any `json:"metadata,omitempty"` // omitted if nil/empty
	Timestamp time.Time      `json:"timestamp"`          // RFC 3339 in JSON
}
```

The event type doubles as the routing key. That's convenient, because `string(eventType)` is all the generator needs. The trade-off is that renaming a type changes routing.

A message body looks like this:

```json
{"id":"d4p2...","type":"event.click","user_id":"user-412","session_id":"sess-7",
 "page":"/cart","metadata":{"element":"button","x":1033,"y":288},
 "timestamp":"2026-11-09T14:03:12.481+06:00"}
```

---

## 10. `internal/simulation/generator.go`: fake traffic

### Struct (lines 16–24)

This holds its dependencies plus two `atomic.Int64` counters. They're atomic because the generator goroutine writes them while the stats goroutine in `main` reads them.

### `Start` (lines 35–59)

```go
if rate <= 0 { return error }               // guards divide-by-zero
interval := time.Second / time.Duration(rate)  // 5 → 200ms
ticker := time.NewTicker(interval)
defer ticker.Stop()                         // release ticker resources on exit

for {
	select {
	case <-ctx.Done():  // cancelled → log totals, return
		...
	case <-ticker.C:    // tick → publish one event, bump a counter
		...
	}
}
```

- **The ticker drops ticks when you're slow.** `ticker.C` has a buffer of 1. If a publish takes 500 ms, the missed ticks aren't queued up, so the effective rate quietly falls below the target. That's usually what you want: no thundering catch-up.
- `rate > 1e9` would make `interval` zero and `NewTicker` would panic. Phase 0 Step 7 validates this.
- The loop is single-threaded, so publishes never overlap from here.

### `publishOne` (lines 61–75)

It picks a random event type, builds a `TrackingEvent` with random user (0–999), session (0–99), page and metadata, and calls `Publish` with routing key `string(eventType)`.

`math/rand` top-level functions are safe for concurrent use and, since Go 1.20, are seeded randomly at startup, so every run differs.

### `Stats`, `randomPage`, `randomMetadata` (lines 77–112)

`Stats` is an atomic read of both counters. `randomMetadata` gives each event type a plausible payload: purchases get `amount`/`currency`/`items`, clicks get `element`/`x`/`y`, sign-ups get `method`, and page views get `nil`, which `omitempty` drops from the JSON.

---

## 11. Trace 1: the life of a single event

```text
t=0ms    ticker fires                               generator.go:50
         publishOne builds TrackingEvent{ID: "a1"}  generator.go:64
         Publish(ctx, "events.topic", "event.click", evt)
           json.Marshal → []byte                    publisher.go:42
           lock mu                                  publisher.go:47
           MessageId = "b2" (≠ "a1")                publisher.go:51
           basic.publish frame → TCP → RabbitMQ     publisher.go:58
                 RabbitMQ: exchange events.topic, key "event.click"
                 binding "event.#" matches → enqueue in test-queue
                 queue is durable + msg persistent → fsync to disk
                 send basic.ack(delivery-tag=N)
           dc.Wait() returns true                   publisher.go:63
           unlock mu
         published.Add(1)                           generator.go:55
t≈1-3ms  done; next tick at 200ms
```

To watch this happen, run `make rabbit && make run`, open <http://localhost:15672> → **Queues** → `test-queue`. The "Ready" count climbs by about 5 per second. Use **Get messages** to see the JSON.

---

## 12. Trace 2: RabbitMQ restarts

This is the most important trace, because it explains why Phase 0 exists. Try it yourself: run the app, then `docker restart eventpulse-rabbit`.

```text
1. Broker goes down. TCP connection A breaks.
   amqp091 closes connection A AND every channel on it,
   including the publisher's channel A.
   Any Wait() in progress returns false → "publish not confirmed".

2. handleReconnect gets the error from notifyClose     connection.go:66
   logs "Connection lost"; reconnectWithBackoff starts.

3. Dial fails (broker still booting) → wait 1s, 2s, 4s…   connection.go:92-109
   Meanwhile, every 200ms the generator calls Publish on channel A
   → amqp.ErrClosed ("channel/connection is not open") → errors++.

4. Broker is back. Dial succeeds → c.conn = connection B.   connection.go:44
   Logs "reconnected successfully". Looks healthy!

5. BUT Publisher.ch still points to channel A (dead, bound to connection A).
   Nothing ever calls conn.Channel() again.
   → Every Publish keeps failing with ErrClosed. Forever.
   The stats line shows published frozen and errors climbing by ~15 every 3s.

6. Also: the topology is never redeclared. With the named volume this
   doesn't matter (durable objects survive), but after
   `docker compose down -v` the exchange would no longer exist.
```

The fix is the "recoverable session" idea in Phase 0 Step 2. Treat *connection + channel + confirm mode + listeners + topology* as one unit that's rebuilt together, and make publishers ask for the *current* session instead of keeping a channel.

---

## 13. Trace 3: pressing Ctrl+C

```text
1. SIGINT → quit channel → <-quit unblocks             main.go:91
2. cancel() closes ctx.Done()                           main.go:92
3. "shutting down..." logged; main returns immediately  main.go:93-94
   ── concurrently ──
   generator may be mid-Publish, holding p.mu, inside Wait()
4. Deferred calls, in LIFO order:
   a. pub.Close()  → waits for p.mu → closes channel     publisher.go:71
   b. conn.Close() → close(c.closed); conn.Close()      connection.go:136
5. main has returned → the Go runtime exits the process.
   Goroutines (generator, stats, watcher) are killed without finishing;
   "generator stopped" usually never gets logged.
```

Usually this is fine in practice. But "fine" relies on timing, not design. Phase 0 Step 6 replaces it with: stop the generator → wait for it, with a deadline → close the publisher → close the connection → wait for all goroutines.

---

## 14. Known issues, mapped to Phase 0

| # | Issue | Where | Phase 0 step |
|---|---|---|---|
| 1 | AMQP URL (with password) logged | `connection.go:47`, `main.go:38` | 1 |
| 2 | Missing/invalid env vars not validated; log-level typos ignored | `main.go:23-29` | 1 |
| 3 | `amqp.Dial` defaults are implicit (heartbeat, connection name) | `connection.go:38` | 1 |
| 4 | Errors from `conn.Channel()` / `NewPublisher` ignored → nil panics | `main.go:47`, `main.go:66` | 1–2 |
| 5 | Publisher keeps a dead channel after reconnect | `publisher.go:17`, `:58` | 2 |
| 6 | Topology declared once, never after reconnect | `main.go:47-63` | 2, 5 |
| 7 | Backoff has no jitter and isn't context-driven | `connection.go:76-116` | 3 |
| 8 | `Close()` twice panics; doesn't wait for the watcher goroutine | `connection.go:136` | 2, 6 |
| 9 | `Wait()` has no deadline; `ctx` only checked before send | `publisher.go:58-63` | 4 |
| 10 | `mandatory=false` → unroutable messages silently dropped but "confirmed" | `publisher.go:58` | 4 |
| 11 | Message ID generated per call; differs from event ID | `publisher.go:51`, `generator.go:65` | 4, 7 |
| 12 | Lost confirms are reported as plain failures, not "uncertain" | `publisher.go:63-64` | 4 |
| 13 | `main` doesn't wait for goroutines; stats loop ignores `ctx`; generator error dropped | `main.go:73-93` | 6 |
| 14 | Generator rate not validated against zero intervals | `generator.go:39` | 7 |
| 15 | No tests | — | 7 (unit + integration) |
| 16 | Cosmetic: deps marked `// indirect`; `.PHONY` list stale; capitalized error strings; `pub` shadowing | `go.mod`, `Makefile`, several | any |

---

## 15. Exercises to check your understanding

Try answering each before checking the hint.

1. **Why is the topology declared on a separate channel and then closed, rather than on the publisher's channel?**
   *Hint:* What happens to a channel when a declaration fails with `PRECONDITION_FAILED`?

2. **Change the binding to `event.purchase` only, run the app, and watch the stats. Why does `errors` stay at 0 even though three-quarters of events go nowhere?**
   *Hint:* §8, the `mandatory` row.

3. **Run the app, then `docker restart eventpulse-rabbit`. Predict the log lines before you look.** Compare with Trace 2.

4. **If `Publish` returned the error "publish not confirmed by broker", is the event definitely *not* in the queue?**
   *Hint:* No. Explain why, in one sentence.

5. **Why does `Connection` use `RWMutex` but `Publisher` uses a plain `Mutex`?**
   *Hint:* Who reads and who writes in each case?

6. **Set the rate to 2000 and run it. Is the actual rate 2000/s? Why not?**
   *Hint:* Lock held during `Wait()` plus ticker dropping ticks.

7. **What would happen if `quit` were created with `make(chan os.Signal)` (unbuffered)?**

8. **Write the first unit test:** call `Start(ctx, 0)` and assert it returns an error. Then call `randomMetadata(event.PageView)` and assert `nil`. Run `make test`.

When you can answer all eight comfortably, you understand the codebase well enough to start [Phase 0 Step 1](phase-0-reliability-foundation.md#step-1-centralize-and-validate-configuration).
