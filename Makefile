.PHONY: rabbit rabbit-down rabbit-reset run test test-race test-integration lint tidy

rabbit:
	docker compose up -d

rabbit-down:
	docker compose down

# Development only: deletes the broker volume (all queues, messages, users),
# e.g. after changing the properties of an existing queue or exchange.
rabbit-reset:
	docker compose down -v
	docker compose up -d

run:
	go run ./cmd/eventpulse

test:
	go test ./... -v

test-race:
	go test -race ./...

# Needs RabbitMQ running (make rabbit).
test-integration:
	EVENTPULSE_TEST_RABBITMQ_URL=$${EVENTPULSE_TEST_RABBITMQ_URL:-amqp://guest:guest@localhost:5672/} \
		go test -race -tags integration -count=1 ./...

lint:
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; echo "gofmt needed"; exit 1)
	go vet ./...

tidy:
	go mod tidy
	go fmt ./...
	go vet ./...
