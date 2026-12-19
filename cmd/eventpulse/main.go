package main

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/4hbab/eventpulse/internal/broker"
	"github.com/4hbab/eventpulse/internal/config"
	"github.com/4hbab/eventpulse/internal/event"
	"github.com/4hbab/eventpulse/internal/simulation"
	"github.com/joho/godotenv"
)

func main() {
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Error("reading .env", "error", err)
		os.Exit(1)
	}

	cfg, err := config.Load(os.Getenv)
	if err != nil {
		slog.Error("startup aborted", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	// Setup connection
	conn, err := broker.NewConnection(cfg.RabbitMQURL, broker.ConnectionConfig{
		Address:   cfg.BrokerAddress,
		Name:      "eventpulse",
		Heartbeat: cfg.RabbitMQHeartbeat,
	}, logger)
	if err != nil {
		// err never contains the URL: amqp091 dial errors report only host:port.
		logger.Error("failed to connect", "error", err, "broker", cfg.BrokerAddress)
		os.Exit(1)
	}
	defer conn.Close()

	logger.Info("EventPulse started!")
	logger.Info("Press Ctrl+C to exit")

	// Setup topology
	ch, _ := conn.Channel()
	topo := broker.TopologyConfig{
		Exchanges: []broker.ExchangeConfig{
			{Name: "events.topic", Kind: "topic", Durable: true},
		},
		Queues: []broker.QueueConfig{
			{Name: "test-queue", Durable: true, Args: nil},
		},
		Bindings: []broker.BindingConfig{
			{QueueName: "test-queue", ExchangeName: "events.topic", RoutingKey: "event.#"},
		},
	}
	if err := broker.SetupTopology(ch, topo, logger); err != nil {
		logger.Error("topology setup failed", "error", err)
		os.Exit(1)
	}
	ch.Close()

	// Create publisher + generator
	pub, _ := broker.NewPublisher(conn, logger)
	defer pub.Close()

	gen := simulation.NewGenerator(pub, "events.topic", event.AllTypes(), logger)

	// Run generator
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		gen.Start(ctx, cfg.GeneratorRate)
	}()

	logger.Info("publishing events - check RabbitMQ UI", "rate_per_sec", cfg.GeneratorRate)

	// Print stats every 3 seconds
	go func() {
		for {
			time.Sleep(3 * time.Second)
			pub, errs := gen.Stats()
			logger.Info("stats", "published", pub, "errors", errs)
		}
	}()

	// Wait for shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	cancel()
	logger.Info("shutting down...")
}
