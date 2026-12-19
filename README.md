# EventPulse

EventPulse is a Go-based service for publishing simulated tracking events through RabbitMQ. It currently provides the foundation of an event pipeline. Phase 0 is in progress: publisher session recovery is done; explicit publish outcomes and graceful shutdown are next.

## Features

- **Session Recovery**: The connection, publisher channel, confirm mode, listeners, and topology are rebuilt together after a connection or channel failure, with capped exponential backoff and full jitter. Publishes fail fast with `ErrNotReady` while no session is ready; nothing is buffered.
- **Confirmed Publishing**: Persistent JSON messages published with RabbitMQ publisher confirms.
- **Declarative Topology**: Exchange, queue, and binding configuration in Go.
- **Traffic Simulation**: Configurable tracking-event generation.
- **Structured Logging**: Uses Go's standard `slog` for structured, leveled logging.
- **Environment Configuration**: Easy configuration via `.env` files.
- **Docker Integration**: Includes a `docker-compose.yml` for quick RabbitMQ setup.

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

Durations use Go syntax (`500ms`, `5s`, `1m`). `STARTUP_TIMEOUT` bounds how long startup waits for the first ready session. `PUBLISH_TIMEOUT` and `SHUTDOWN_TIMEOUT` are validated now and take effect later in Phase 0.

### 3. Start RabbitMQ

Use the provided Makefile to start RabbitMQ in a Docker container:

```bash
make rabbit
```

### 4. Run the application

```bash
make run
```

## Development

### Available Commands

- `make rabbit`: Start RabbitMQ container.
- `make rabbit-down`: Stop RabbitMQ container.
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
