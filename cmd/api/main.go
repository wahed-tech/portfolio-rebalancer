package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"portfolio-rebalancer/internal/config"
	"portfolio-rebalancer/internal/handlers"
	"portfolio-rebalancer/internal/kafka"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/worker"
)

const shutdownTimeout = 15 * time.Second

func main() {
	cfg := config.Load()

	// One context for the whole process: a SIGTERM cancels the consumer loop
	// and any in-flight dependency calls along with the HTTP server.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := storage.InitElastic(ctx, cfg.ElasticURL); err != nil {
		log.Fatalf("elasticsearch: %v", err)
	}

	var wg sync.WaitGroup
	if cfg.KafkaEnabled() {
		if err := kafka.Init(ctx, cfg.KafkaBroker, cfg.KafkaTopic, cfg.KafkaDLQTopic); err != nil {
			log.Fatalf("kafka: %v", err)
		}
		defer kafka.Close()

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := kafka.RunConsumer(ctx, cfg.KafkaBroker, cfg.KafkaTopic, cfg.KafkaGroupID, worker.HandleMessage); err != nil {
				log.Printf("consumer stopped: %v", err)
			}
		}()
	} else {
		log.Println("kafka not configured; /rebalance will be processed synchronously")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/portfolio", handlers.HandlePortfolio)
	mux.HandleFunc("/rebalance", handlers.HandleRebalance)
	mux.HandleFunc("/health", handlers.HandleHealth)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("server listening on :%s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server: %v", err)
		}
	}()

	<-ctx.Done()
	stop()
	log.Println("shutting down")

	// Drain in-flight requests on a fresh context; the signal one is cancelled.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("server shutdown: %v", err)
	}

	// Wait for the consumer to finish its current message before closing the
	// writers, so nothing is left half-published.
	wg.Wait()
	log.Println("stopped")
}
