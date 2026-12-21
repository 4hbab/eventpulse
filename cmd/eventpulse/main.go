package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/4hbab/eventpulse/internal/broker"
	"github.com/4hbab/eventpulse/internal/config"
	"github.com/4hbab/eventpulse/internal/event"
	"github.com/4hbab/eventpulse/internal/simulation"
	"github.com/joho/godotenv"
)

const statsInterval = 3 * time.Second

// main only sets up the process and turns run's result into an exit status.
// Everything that needs cleanup lives in run, so deferred calls always run:
// os.Exit would skip them.
func main() {
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Error("reading .env", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop() // a second Ctrl+C now terminates immediately
	}()

	if err := run(ctx, os.Getenv, os.Stdout); err != nil {
		slog.Error("eventpulse failed", "error", err)
		os.Exit(1)
	}
}

// run starts EventPulse and blocks until ctx is cancelled or a component
// fails, then shuts down in order within SHUTDOWN_TIMEOUT:
//
//  1. stop the generator, so no new publishes begin;
//  2. let an in-flight publish finish (bounded by PUBLISH_TIMEOUT);
//  3. stop the stats reporter;
//  4. stop the broker client: it stops being ready, closes the channel and
//     connection once, and waits for its own goroutines.
//
// run returns only after every goroutine it started has stopped, or with an
// error if that took longer than SHUTDOWN_TIMEOUT.
func run(ctx context.Context, getenv func(string) string, stdout io.Writer) (err error) {
	cfg, err := config.Load(getenv)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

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
		return err
	}

	// The broker client outlives ctx: it must keep serving in-flight
	// publishes after shutdown begins, so it gets its own cancellation,
	// triggered last.
	brokerCtx, stopBroker := context.WithCancel(context.WithoutCancel(ctx))
	defer stopBroker()
	brokerDone := make(chan error, 1)
	go func() { brokerDone <- client.Run(brokerCtx) }()

	// From here on, every return goes through shutdown. A worker that fails
	// reports here (buffered, so it never blocks) and stops its siblings.
	var workers sync.WaitGroup
	workerErr := make(chan error, 1)
	appCtx, stopApp := context.WithCancel(ctx)
	defer func() {
		stopApp()
		err = errors.Join(err, shutdown(ctx, cfg.ShutdownTimeout, logger, &workers, stopBroker, brokerDone))
		select {
		case werr := <-workerErr:
			err = errors.Join(err, werr)
		default:
		}
	}()

	startCtx, cancelStart := context.WithTimeout(appCtx, cfg.StartupTimeout)
	err = client.WaitReady(startCtx)
	cancelStart()
	switch {
	case ctx.Err() != nil:
		logger.Info("startup interrupted")
		return nil
	case err != nil:
		return fmt.Errorf("broker not ready within STARTUP_TIMEOUT (%s): %w", cfg.StartupTimeout, err)
	}
	logger.Info("EventPulse started; press Ctrl+C to stop", "rate_per_sec", cfg.GeneratorRate)

	gen, err := simulation.NewGenerator(simulation.Config{
		Publisher:  client,
		Exchange:   broker.EventsExchange,
		EventTypes: event.AllTypes(),
		Rate:       cfg.GeneratorRate,
		Logger:     logger,
	})
	if err != nil {
		return err
	}

	workers.Go(func() {
		genErr := gen.Start(appCtx)
		if appCtx.Err() == nil {
			// The generator should only stop when asked to.
			if genErr == nil {
				genErr = errors.New("stopped unexpectedly")
			}
			workerErr <- fmt.Errorf("generator: %w", genErr)
			stopApp()
		}
	})
	workers.Go(func() { reportStats(appCtx, gen, logger) })

	<-appCtx.Done()
	return nil
}

// shutdown waits for the workers, then stops the broker client, all within
// timeout. It is a no-op wait for workers that never started.
func shutdown(
	ctx context.Context,
	timeout time.Duration,
	logger *slog.Logger,
	workers *sync.WaitGroup,
	stopBroker context.CancelFunc,
	brokerDone <-chan error,
) error {
	logger.Info("shutting down", "timeout", timeout)
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	workersDone := make(chan struct{})
	go func() { workers.Wait(); close(workersDone) }()
	select {
	case <-workersDone:
	case <-deadline.Done():
		stopBroker()
		return fmt.Errorf("shutdown timed out after %s waiting for the generator", timeout)
	}

	stopBroker()
	select {
	case err := <-brokerDone:
		if err != nil {
			return fmt.Errorf("broker client: %w", err)
		}
	case <-deadline.Done():
		return fmt.Errorf("shutdown timed out after %s closing the broker connection", timeout)
	}

	logger.Info("shutdown complete")
	return nil
}

// reportStats logs publish outcomes for each interval: at info level when
// everything succeeded, at warn level when anything failed.
func reportStats(ctx context.Context, gen *simulation.Generator, logger *slog.Logger) {
	ticker := time.NewTicker(statsInterval)
	defer ticker.Stop()
	var last simulation.Stats
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := gen.Stats()
			delta := now.Sub(last)
			last = now
			level := slog.LevelInfo
			if delta.Failed() > 0 {
				level = slog.LevelWarn
			}
			logger.Log(ctx, level, "publish stats (last interval)", delta.LogAttrs()...)
		}
	}
}
