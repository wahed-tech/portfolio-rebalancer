// Package kafka is the async transport for rebalance events: the API hands a
// message off here and returns immediately, and a worker applies it later with
// retries and a dead-letter topic behind it.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// partitions is what caps consumer parallelism: ordering is guaranteed per
// partition, and messages are keyed by user, so this is the number of workers
// that can process distinct users concurrently.
const partitions = 3

// ErrPermanent marks a message that will never succeed no matter how often it
// is retried (malformed payload, unknown user). Handlers wrap their error with
// it to send the message straight to the dead-letter topic.
var ErrPermanent = errors.New("permanent failure")

var (
	writer    *kafkago.Writer
	dlqWriter *kafkago.Writer
)

// Enabled reports whether the async path is wired up. When it is not, callers
// fall back to processing inline.
func Enabled() bool { return writer != nil }

// Init verifies the broker is reachable, creates the topics, and opens the
// writers. Unlike a naive readiness check it never publishes a probe message,
// so nothing bogus ever lands in the topic consumers read.
func Init(ctx context.Context, broker, topic, dlqTopic string) error {
	const attempts = 10
	for i := 1; ; i++ {
		err := createTopics(ctx, broker, topic, dlqTopic)
		if err == nil {
			break
		}
		if i == attempts {
			return fmt.Errorf("connect to kafka after %d attempts: %w", attempts, err)
		}
		log.Printf("kafka not ready (%d/%d): %v", i, attempts, err)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}

	writer = newWriter(broker, topic)
	dlqWriter = newWriter(broker, dlqTopic)
	log.Printf("kafka ready (topic=%s dlq=%s)", topic, dlqTopic)
	return nil
}

func newWriter(broker, topic string) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:  kafkago.TCP(broker),
		Topic: topic,
		// Hash on the message key so every event for a user lands on the same
		// partition, and therefore on one consumer, in order. That is what stops
		// two concurrent rebalances for the same user racing each other in
		// Elasticsearch, without any locking.
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll,
		Async:        false,
	}
}

func createTopics(ctx context.Context, broker string, topics ...string) error {
	conn, err := kafkago.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}

	controllerConn, err := kafkago.DialContext(ctx, "tcp",
		net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer controllerConn.Close()

	configs := make([]kafkago.TopicConfig, 0, len(topics))
	for _, topic := range topics {
		configs = append(configs, kafkago.TopicConfig{
			Topic:             topic,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
		})
	}
	// CreateTopics is idempotent; existing topics are left alone.
	return controllerConn.CreateTopics(configs...)
}

// Publish sends a message keyed for per-user ordering.
func Publish(ctx context.Context, key string, payload []byte) error {
	if writer == nil {
		return errors.New("kafka writer not initialized")
	}
	return writer.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(key),
		Value: payload,
	})
}

// publishDLQ parks a message that could not be processed, tagging it with the
// reason so it can be inspected or replayed later.
func publishDLQ(ctx context.Context, msg kafkago.Message, reason string) error {
	if dlqWriter == nil {
		return errors.New("kafka dlq writer not initialized")
	}
	return dlqWriter.WriteMessages(ctx, kafkago.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: []kafkago.Header{
			{Key: "error", Value: []byte(reason)},
			{Key: "origin_topic", Value: []byte(msg.Topic)},
			{Key: "origin_offset", Value: []byte(strconv.FormatInt(msg.Offset, 10))},
		},
	})
}

// Close flushes and shuts the writers down.
func Close() error {
	var errs []error
	for _, w := range []*kafkago.Writer{writer, dlqWriter} {
		if w != nil {
			if err := w.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
