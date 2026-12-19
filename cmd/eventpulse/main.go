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

	client, err := broker.NewClient(broker.ClientConfig{
		URL:            cfg.RabbitMQURL,
		Address:        cfg.BrokerAddress,
		Name:           "eventpulse",
		Heartbeat:      cfg.RabbitMQHeartbeat,
		PublishTimeout: cfg.PublishTimeout,
		Backoff:        broker.Backoff{Base: cfg.ReconnectBase, Max: cfg.ReconnectMax},
		Topology:       broker.EventPulseTopology(),
	}, logger)
	if err != nil {
		logger.Error("startup aborted", "error", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(ctx) }()

	startCtx, cancelStart := context.WithTimeout(ctx, cfg.StartupTimeout)
	err = client.WaitReady(startCtx)
	cancelStart()
	if err != nil {
		logger.Error("broker not ready before startup timeout", "timeout", cfg.StartupTimeout, "error", err)
		cancel()
		<-runDone
		os.Exit(1)
	}

	logger.Info("EventPulse started!")
	logger.Info("Press Ctrl+C to exit")

	gen := simulation.NewGenerator(client, broker.EventsExchange, event.AllTypes(), logger)

	// Run generator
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
	logger.Info("shutting down...")
	cancel()
	if err := <-runDone; err != nil {
		logger.Error("broker client stopped with error", "error", err)
	}
	logger.Info("broker client closed")
}
