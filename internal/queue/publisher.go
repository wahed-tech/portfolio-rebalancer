package queue

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"portfolio-rebalancer/internal/models"
)

// Publisher puts rebalance events on the work stream.
type Publisher struct {
	js      jetstream.JetStream
	subject string
}

func NewPublisher(client *Client) *Publisher {
	return &Publisher{js: client.js, subject: client.config.Subject}
}

// Publish sends an event and waits for the broker to acknowledge it, so a nil error
// means the message is genuinely durable rather than merely handed off.
//
// WithMsgID puts the request ID into JetStream's dedupe window. That is what makes the
// recovery sweep safe: it can republish anything that looks stuck without first working
// out whether the original publish actually landed.
func (p *Publisher) Publish(ctx context.Context, event models.RebalanceEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal rebalance event: %w", err)
	}

	_, err = p.js.Publish(ctx, p.subject, payload, jetstream.WithMsgID(event.RequestID))
	if err != nil {
		return fmt.Errorf("publish rebalance event: %w", err)
	}
	return nil
}

// DeadLetterPublisher writes messages we have given up on to the dead-letter stream.
type DeadLetterPublisher struct {
	js      jetstream.JetStream
	subject string
}

func NewDeadLetterPublisher(client *Client) *DeadLetterPublisher {
	return &DeadLetterPublisher{js: client.js, subject: client.config.DLQSubject}
}

// DeadLetter is an event we could not process, together with why.
//
// The reason travels with the payload so that whoever inspects the stream later has the
// failure in front of them rather than having to correlate against logs.
type DeadLetter struct {
	Event    models.RebalanceEvent `json:"event"`
	Reason   string                `json:"reason"`
	Attempts int                   `json:"attempts"`
}

func (p *DeadLetterPublisher) Publish(ctx context.Context, letter DeadLetter) error {
	payload, err := json.Marshal(letter)
	if err != nil {
		return fmt.Errorf("marshal dead letter: %w", err)
	}

	_, err = p.js.Publish(ctx, p.subject, payload,
		jetstream.WithMsgID("dlq-"+letter.Event.RequestID))
	if err != nil {
		return fmt.Errorf("publish dead letter: %w", err)
	}
	return nil
}
