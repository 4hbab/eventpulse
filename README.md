# EventPulse

EventPulse is a Go-based service for publishing simulated tracking events through RabbitMQ. It currently provides the foundation of an event pipeline. Phase 0 is in progress: session recovery, explicit publish outcomes, topology validation, and graceful shutdown are done; generator hardening is next.

## Features

- **Session Recovery**: The connection, publisher channel, confirm mode, listeners, and topology are rebuilt together after a connection or channel failure, with capped exponential backoff and full jitter. Publishes fail fast with `ErrNotReady` while no session is ready; nothing is buffered.
- **Confirmed, Routed Publishing**: Persistent JSON messages, each carrying the event's own ID as its AMQP `MessageId`, published as `mandatory` with publisher confirms and a bounded deadline. Every publish ends in exactly one outcome (see below).
- **Declarative, Validated Topology**: Exchanges, queues, and bindings are defined once in Go with every property explicit. They are validated before RabbitMQ is contacted (duplicate or reserved names, unknown kinds, bindings to undeclared entities, queue types, and the transient shared queues RabbitMQ 4 rejects), then declared on every new session before it becomes ready.
- **Traffic Simulation**: Configurable tracking-event generation.
- **Structured Logging**: Uses Go's standard `slog` for structured, leveled logging.
- **Environment Configuration**: Easy configuration via `.env` files.
- **Docker Integration**: Includes a `docker-compose.yml` for quick RabbitMQ setup.

## Publish guarantees

`broker.Client.Publish` returns `nil` only when RabbitMQ has confirmed the message **and** routed it to at least one queue. That means RabbitMQ has taken responsibility for it. It does not mean a consumer has processed it. Every failure wraps exactly one outcome, which you can test with `errors.Is`:

| Outcome | What is known | What the caller should do |
|---|---|---|
| `ErrInvalidMessage` | Not sent: missing ID, exchange or routing key, or the payload can't be encoded | Fix the input; don't retry it unchanged |
| `ErrNotSent` (includes `ErrNotReady`, `ErrBlocked`) | Not sent: no ready session, the broker is blocking publishes, or the deadline passed first | Retry later with the same ID |
| `ErrPublishNacked` | RabbitMQ rejected it | Retry by policy; alert if repeated |
| `ErrPublishReturned` | Confirmed, but no queue matched the routing key | A topology defect: fix the configuration |
| `ErrPublishUncertain` | Sent, but the answer was lost (timeout or disconnect) | It may or may not have been accepted; retry only with the same ID |

Because an uncertain publish can be retried, a message can be delivered more than once. Consumers will deduplicate by `MessageId`, which is the reason the ID must stay the same across retries. EventPulse does not buffer events while the broker is unavailable and does not claim exactly-once delivery.

## Prerequisites

- [Go](https://go.dev/doc/install) (version 1.25 or later)
- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) (for running RabbitMQ)

## Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/4hbab/eventpulse.git
cd eventpulse
```

### 2. Configuration

Create a `.env` file in the root directory (or use environment variables). Only `RABBITMQ_URL` is required; it has no default because it carries credentials, and it is never logged (logs show a redacted address).

```env
RABBITMQ_URL=amqp://guest:guest@localhost:5672/
```

Optional settings, shown with their defaults. Invalid values stop startup with an error that lists every problem.

| Variable | Default | Notes |
|---|---|---|
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |
| `GENERATOR_RATE` | `5` | Simulated events per second |
| `RABBITMQ_HEARTBEAT` | `10s` | AMQP heartbeat interval; whole seconds, at least `1s` |
| `PUBLISH_TIMEOUT` | `5s` | Deadline for one publish and its confirm |
| `SHUTDOWN_TIMEOUT` | `15s` | Must be at least `PUBLISH_TIMEOUT` |
| `STARTUP_TIMEOUT` | `30s` | |
| `RECONNECT_BASE` | `500ms` | Must not exceed `RECONNECT_MAX` |
| `RECONNECT_MAX` | `30s` | |

Durations use Go syntax (`500ms`, `5s`, `1m`). `STARTUP_TIMEOUT` bounds how long startup waits for the first ready session. `PUBLISH_TIMEOUT` bounds every publish, including the wait for the broker's confirmation. `SHUTDOWN_TIMEOUT` bounds the whole shutdown.

### 3. Start RabbitMQ

Use the provided Makefile to start RabbitMQ in a Docker container:

```bash
make rabbit
```

### 4. Run the application

```bash
make run
```

### Stopping

Press Ctrl+C or send `SIGTERM`. EventPulse stops generating new events, lets a publish already in flight finish (it is not cancelled, so it isn't turned into an uncertain outcome), closes the RabbitMQ connection, and waits for every goroutine it started, all within `SHUTDOWN_TIMEOUT`. It exits with status 0 after a clean shutdown and status 1 if shutdown overran its deadline or a component failed. A second Ctrl+C exits immediately.

## Development

### Available Commands

- `make rabbit`: Start RabbitMQ container.
- `make rabbit-down`: Stop RabbitMQ container.
- `make rabbit-reset`: Development only. Deletes the broker's data volume and restarts it. Use it after changing the properties of an existing queue or exchange, which RabbitMQ refuses to do in place (`PRECONDITION_FAILED`).
- `make run`: Run the application.
- `make test`: Run tests.
- `make test-race`: Run tests with the race detector.
- `make test-integration`: Run unit and integration tests against the Compose RabbitMQ (`make rabbit` first).
- `make lint`: Check formatting and run `go vet`.
- `make tidy`: Tidy go modules, format code, and run vet.

## Engineering Guides

- [Project Walkthrough](guides/project-walkthrough.md): every file and code path explained
- [v1 Roadmap](guides/v1-roadmap.md): scope, architecture, and phase plan for v1
- [Phase 0: Build an Honest Reliability Foundation](guides/phase-0-reliability-foundation.md)

## Project Structure

- `cmd/eventpulse`: Main entry point of the application.
- `internal/config`: Environment loading, validation, and credential redaction.
- `internal/broker`: RabbitMQ session lifecycle (`client.go`, `session.go`), backoff, publishing, and topology.
- `guides`: Implementation and reliability guides.
