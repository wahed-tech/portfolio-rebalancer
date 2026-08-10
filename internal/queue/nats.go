// Package queue wraps NATS JetStream: stream setup, publishing, and the consumer loop
// that drives the worker.
package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config describes the streams and consumer this service needs.
type Config struct {
	URL string

	StreamName   string
	Subject      string
	ConsumerName string

	DLQStreamName string
	DLQSubject    string

	// AckWait is how long JetStream waits for an ack before assuming the worker died
	// and redelivering. This is the crash safety net: nothing in our code has to
	// notice a process disappearing.
	AckWait time.Duration

	// MaxDeliver is set above the application's own attempt limit on purpose. The
	// worker gives up first and writes a terminal status; the headroom means it still
	// gets a delivery to do that on even if one attempt is lost.
	MaxDeliver    int
	MaxAckPending int

	// DedupeWindow is how long JetStream remembers a message ID. It has to comfortably
	// exceed the recovery sweep's interval, or a republished message would no longer be
	// recognised as the duplicate it is.
	DedupeWindow time.Duration

	Replicas int
}

type Client struct {
	conn   *nats.Conn
	js     jetstream.JetStream
	config Config
}

func Connect(config Config) (*Client, error) {
	conn, err := nats.Connect(config.URL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to nats: %w", err)
	}

	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("init jetstream: %w", err)
	}

	return &Client{conn: conn, js: js, config: config}, nil
}

func (c *Client) Close() {
	if c.conn != nil {
		c.conn.Close()
	}
}

// Healthy reports whether the connection is currently usable, for /health.
func (c *Client) Healthy() bool {
	return c.conn != nil && c.conn.IsConnected()
}

// EnsureStreams creates the work stream and the dead-letter stream if they are missing.
func (c *Client) EnsureStreams(ctx context.Context) error {
	// WorkQueuePolicy deletes a message once it is acknowledged, which is what keeps
	// the stream from growing without bound.
	//
	// DiscardNew rather than DiscardOld is the important choice here: on a work queue
	// DiscardOld silently deletes the *oldest unprocessed jobs* to make room, whereas
	// DiscardNew rejects the publish. A rejected publish leaves the request row in
	// 'queued' for the sweep to retry, so we get backpressure instead of silent loss.
	_, err := c.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       c.config.StreamName,
		Subjects:   []string{c.config.Subject},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.WorkQueuePolicy,
		Discard:    jetstream.DiscardNew,
		MaxAge:     7 * 24 * time.Hour,
		Duplicates: c.config.DedupeWindow,
		Replicas:   c.config.Replicas,
	})
	if err != nil {
		return fmt.Errorf("ensure work stream: %w", err)
	}

	// The dead-letter stream keeps what it is given: nothing consumes it automatically,
	// so its depth is an alert and its contents are what you replay from once whatever
	// broke has been fixed.
	_, err = c.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      c.config.DLQStreamName,
		Subjects:  []string{c.config.DLQSubject},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		MaxAge:    30 * 24 * time.Hour,
		Replicas:  c.config.Replicas,
	})
	if err != nil {
		return fmt.Errorf("ensure dead-letter stream: %w", err)
	}

	return nil
}

// Consumer returns the durable pull consumer the workers share.
//
// Every replica creates the same durable name, which is idempotent, and JetStream then
// hands each of them a disjoint set of messages. That is the whole of our horizontal
// scaling story — there is no coordination code anywhere.
func (c *Client) Consumer(ctx context.Context) (jetstream.Consumer, error) {
	stream, err := c.js.Stream(ctx, c.config.StreamName)
	if err != nil {
		return nil, fmt.Errorf("look up work stream: %w", err)
	}

	consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       c.config.ConsumerName,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       c.config.AckWait,
		MaxDeliver:    c.config.MaxDeliver,
		MaxAckPending: c.config.MaxAckPending,
		FilterSubject: c.config.Subject,
	})
	if err != nil {
		return nil, fmt.Errorf("ensure consumer: %w", err)
	}

	return consumer, nil
}
