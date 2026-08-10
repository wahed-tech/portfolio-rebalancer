package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"portfolio-rebalancer/internal/config"
	"portfolio-rebalancer/internal/handlers"
	"portfolio-rebalancer/internal/queue"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	config, err := config.Load()
	if err != nil {
		fatal(log, "invalid configuration", err)
	}

	// Cancelled on SIGINT/SIGTERM. Everything long-running takes this context.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Startup gets its own deadline, so a dependency that accepts the connection but
	// never answers fails the boot instead of hanging the process with no output.
	startupCtx, cancelStartup := context.WithTimeout(ctx, 30*time.Second)
	defer cancelStartup()

	// Postgres
	store, err := storage.NewPostgres(startupCtx, config.PostgresDSN, config.PostgresMaxConns)
	if err != nil {
		fatal(log, "failed to connect to postgres", err)
	}
	defer store.Close()

	if err := store.Migrate(startupCtx); err != nil {
		fatal(log, "failed to run migrations", err)
	}
	log.Info("database ready")

	// NATS
	nats, err := queue.Connect(config.NATS)
	if err != nil {
		fatal(log, "failed to connect to nats", err)
	}
	defer nats.Close()

	if err := nats.EnsureStreams(startupCtx); err != nil {
		fatal(log, "failed to create streams", err)
	}
	log.Info("streams ready", "stream", config.NATS.StreamName, "dlq", config.NATS.DLQStreamName)

	// Services
	publisher := queue.NewPublisher(nats)
	deadLetters := queue.NewDeadLetterPublisher(nats)

	portfolioService := services.NewPortfolioService(store)
	rebalanceService := services.NewRebalanceService(store, publisher, log)
	worker := services.NewRebalanceWorker(store, log)
	sweeper := services.NewSweeper(store, publisher, log, config.Sweep.OlderThan, config.Sweep.BatchSize)

	// Worker
	jsConsumer, err := nats.Consumer(startupCtx)
	if err != nil {
		fatal(log, "failed to create consumer", err)
	}

	consumer := queue.NewConsumer(jsConsumer, worker, store, deadLetters, log, queue.ConsumerOptions{
		MaxAttempts: config.Worker.MaxAttempts,
		BaseBackoff: config.Worker.BaseBackoff,
		MaxBackoff:  config.Worker.MaxBackoff,
	})

	// The consumer loop and the recovery sweep both block, so they run in goroutines. The
	// WaitGroup is what lets shutdown wait for them, so the deferred store.Close() cannot
	// pull the pool out from under work still in flight.
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		consumer.Run(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		sweeper.Run(ctx, config.Sweep.Interval)
	}()

	// HTTP
	router := handlers.NewRouter(
		handlers.NewPortfolioHandler(portfolioService, log),
		handlers.NewRebalanceHandler(rebalanceService, log),
		handlers.NewHealthHandler(dependencyChecks(store, nats)),
	)

	server := &http.Server{
		Addr:              ":" + config.AppPort,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Info("http server listening", "port", config.AppPort)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fatal(log, "http server failed", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown signal received, draining")

	shutdown(log, config.ShutdownTimeout, server, &wg)
	log.Info("shutdown complete")
}

// shutdown drains in order: stop accepting HTTP requests, then stop pulling messages and
// let the ones already in flight finish and acknowledge, then wait for the sweep.
//
// The order matters. Cancelling everything at once would abandon messages mid-process;
// they would stay unacknowledged until AckWait expired, and their requests would show as
// still processing for that whole window.
func shutdown(log *slog.Logger, timeout time.Duration, server *http.Server, wg *sync.WaitGroup) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Error("http server did not shut down cleanly", "error", err)
	}

	// The consumer and the sweep saw the same cancelled context; this waits for the batch
	// each is mid-way through, so nothing is abandoned unacknowledged.
	wg.Wait()
}

// dependencyChecks is what GET /health actually probes.
//
// A health endpoint that returns 200 unconditionally tells a load balancer nothing: a
// process that is running but cannot reach its database would keep receiving traffic.
func dependencyChecks(store storage.Store, nats *queue.Client) map[string]handlers.Check {
	return map[string]handlers.Check{
		"postgres": func(r *http.Request) error {
			return store.Ping(r.Context())
		},
		"nats": func(*http.Request) error {
			if !nats.Healthy() {
				return errors.New("not connected")
			}
			return nil
		},
	}
}

// fatal reports a startup failure and exits. Nothing here is recoverable, and a service
// that starts anyway and fails on its first request is far harder to diagnose.
func fatal(log *slog.Logger, msg string, err error) {
	log.Error(msg, "error", err)
	os.Exit(1)
}
