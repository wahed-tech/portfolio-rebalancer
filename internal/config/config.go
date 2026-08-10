// Package config loads settings from the environment and validates them at startup.
//
// Everything is validated eagerly and the process refuses to start on a bad value. A
// service that boots and then fails on its first request is much harder to diagnose
// than one that never boots and says why.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"portfolio-rebalancer/internal/queue"
)

type Config struct {
	AppPort         string
	ShutdownTimeout time.Duration

	PostgresDSN      string
	PostgresMaxConns int32

	NATS queue.Config

	Worker Worker
	Sweep  Sweep
}

// Worker is the retry policy applied to a failed message.
type Worker struct {
	// MaxAttempts is where the application gives up and dead-letters. It is
	// deliberately lower than NATS.MaxDeliver so there is a spare delivery left to
	// write the terminal status on.
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
}

// Sweep configures the recovery sweep that republishes requests whose message was lost.
type Sweep struct {
	Interval  time.Duration
	OlderThan time.Duration
	BatchSize int
}

func Load() (*Config, error) {
	config := &Config{
		AppPort:         env("APP_PORT", "8080"),
		ShutdownTimeout: 15 * time.Second,

		// The defaults point at the ports docker-compose publishes (5433 and 4223), not
		// the conventional 5432 and 4222. Running the binary directly should reach the
		// compose dependencies, never whatever else happens to be on the standard ports.
		PostgresDSN: env("POSTGRES_DSN",
			"postgres://postgres:postgres@localhost:5433/portfolio_rebalancer?sslmode=disable"),

		NATS: queue.Config{
			URL:           env("NATS_URL", "nats://localhost:4223"),
			StreamName:    env("NATS_STREAM", "REBALANCE"),
			Subject:       env("NATS_SUBJECT", "rebalance.requested"),
			ConsumerName:  env("NATS_CONSUMER", "rebalance-workers"),
			DLQStreamName: env("NATS_DLQ_STREAM", "REBALANCE_DLQ"),
			DLQSubject:    env("NATS_DLQ_SUBJECT", "rebalance.dead"),

			AckWait:       30 * time.Second,
			MaxAckPending: 256,

			// Comfortably longer than the sweep interval, so a republished message is
			// still recognised as a duplicate by the broker.
			DedupeWindow: 5 * time.Minute,
		},

		Worker: Worker{
			BaseBackoff: 2 * time.Second,
			MaxBackoff:  30 * time.Second,
		},

		Sweep: Sweep{
			Interval:  15 * time.Second,
			OlderThan: 30 * time.Second,
			BatchSize: 100,
		},
	}

	var err error
	if config.PostgresMaxConns, err = envInt32("POSTGRES_MAX_CONNS", 10); err != nil {
		return nil, err
	}
	if config.NATS.Replicas, err = envInt("NATS_STREAM_REPLICAS", 1); err != nil {
		return nil, err
	}
	if config.Worker.MaxAttempts, err = envInt("WORKER_MAX_ATTEMPTS", 5); err != nil {
		return nil, err
	}

	// One spare delivery beyond the application's own limit. The worker stops first and
	// records a terminal status; the headroom means it still has a delivery to do that
	// on even if one attempt is lost to a crash.
	config.NATS.MaxDeliver = config.Worker.MaxAttempts + 2

	if err := config.validate(); err != nil {
		return nil, err
	}
	return config, nil
}

func (c *Config) validate() error {
	if c.PostgresDSN == "" {
		return fmt.Errorf("POSTGRES_DSN must be set")
	}
	if c.NATS.URL == "" {
		return fmt.Errorf("NATS_URL must be set")
	}
	if c.PostgresMaxConns < 1 {
		return fmt.Errorf("POSTGRES_MAX_CONNS must be at least 1, got %d", c.PostgresMaxConns)
	}
	if c.NATS.Replicas < 1 {
		return fmt.Errorf("NATS_STREAM_REPLICAS must be at least 1, got %d", c.NATS.Replicas)
	}
	if c.Worker.MaxAttempts < 1 {
		return fmt.Errorf("WORKER_MAX_ATTEMPTS must be at least 1, got %d", c.Worker.MaxAttempts)
	}
	if c.Sweep.Interval <= 0 || c.Sweep.OlderThan <= 0 {
		return fmt.Errorf("sweep interval and age threshold must both be positive")
	}
	// Waiting at least one full sweep interval before treating a request as stuck stops
	// a healthy system republishing work a worker was about to pick up anyway.
	if c.Sweep.OlderThan < c.Sweep.Interval {
		return fmt.Errorf("sweep OlderThan (%s) must be at least the sweep interval (%s)",
			c.Sweep.OlderThan, c.Sweep.Interval)
	}
	// A republished message is only recognised as a duplicate while the broker still
	// remembers its ID, so the dedupe window has to outlast the age threshold.
	if c.NATS.DedupeWindow <= c.Sweep.OlderThan {
		return fmt.Errorf("NATS dedupe window (%s) must exceed sweep OlderThan (%s)",
			c.NATS.DedupeWindow, c.Sweep.OlderThan)
	}
	return nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) (int, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return value, nil
}

func envInt32(key string, fallback int32) (int32, error) {
	value, err := envInt(key, int(fallback))
	if err != nil {
		return 0, err
	}
	return int32(value), nil
}
