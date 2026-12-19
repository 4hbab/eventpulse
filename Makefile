.PHONY: rabbit rabbit-down run test test-race lint tidy

rabbit:
	docker compose up -d

rabbit-down:
	docker compose down

run:
	go run ./cmd/eventpulse

test:
	go test ./... -v

test-race:
	go test -race ./...

lint:
	@test -z "$$(gofmt -l cmd internal)" || (gofmt -l cmd internal; echo "gofmt needed"; exit 1)
	go vet ./...

tidy:
	go mod tidy
	go fmt ./...
	go vet ./...
