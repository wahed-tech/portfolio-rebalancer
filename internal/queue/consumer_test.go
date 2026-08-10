package queue

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
)

// fakeMsg is a jetstream.Msg that records which acknowledgement the consumer chose.
// The choice between ack, nak and term *is* the retry policy, so it is the thing worth
// asserting on.
type fakeMsg struct {
	data      []byte
	delivered uint64

	acked      bool
	terminated bool
	nakDelay   *time.Duration
}

func newFakeMsg(t *testing.T, event models.RebalanceEvent, delivered uint64) *fakeMsg {
	t.Helper()
	payload, err := json.Marshal(event)
	require.NoError(t, err)
	return &fakeMsg{data: payload, delivered: delivered}
}

func (m *fakeMsg) Data() []byte { return m.data }

func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{NumDelivered: m.delivered}, nil
}

func (m *fakeMsg) Ack() error  { m.acked = true; return nil }
func (m *fakeMsg) Term() error { m.terminated = true; return nil }

func (m *fakeMsg) NakWithDelay(delay time.Duration) error {
	m.nakDelay = &delay
	return nil
}

// Unused by the consumer, present to satisfy the interface.
func (m *fakeMsg) Headers() nats.Header            { return nil }
func (m *fakeMsg) Subject() string                 { return "rebalance.requested" }
func (m *fakeMsg) Reply() string                   { return "" }
func (m *fakeMsg) DoubleAck(context.Context) error { return nil }
func (m *fakeMsg) Nak() error                      { return nil }
func (m *fakeMsg) InProgress() error               { return nil }
func (m *fakeMsg) TermWithReason(string) error     { m.terminated = true; return nil }

type fakeHandler struct {
	err    error
	called int
}

func (h *fakeHandler) Handle(context.Context, models.RebalanceEvent) error {
	h.called++
	return h.err
}

type fakeRecorder struct {
	failed     []string
	deadLetter []string
	attempts   int
}

func (r *fakeRecorder) MarkFailed(_ context.Context, requestID, _ string, attempts int) error {
	r.failed = append(r.failed, requestID)
	r.attempts = attempts
	return nil
}

func (r *fakeRecorder) MarkDeadLetter(_ context.Context, requestID, _ string, attempts int) error {
	r.deadLetter = append(r.deadLetter, requestID)
	r.attempts = attempts
	return nil
}

type fakeDLQ struct {
	letters []DeadLetter
}

func (d *fakeDLQ) Publish(_ context.Context, letter DeadLetter) error {
	d.letters = append(d.letters, letter)
	return nil
}

func newTestConsumer(handlerErr error) (*Consumer, *fakeHandler, *fakeRecorder, *fakeDLQ) {
	handler := &fakeHandler{err: handlerErr}
	recorder := &fakeRecorder{}
	dlq := &fakeDLQ{}

	consumer := NewConsumer(nil, handler, recorder, dlq,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConsumerOptions{MaxAttempts: 3, BaseBackoff: testBase, MaxBackoff: testMax},
	)
	return consumer, handler, recorder, dlq
}

var testEvent = models.RebalanceEvent{
	RequestID:  "req-1",
	UserID:     "1",
	Allocation: models.AllocationMap{"stocks": 70, "bonds": 30},
	ObservedAt: time.Now(),
}

func TestConsumerAcknowledgesSuccess(t *testing.T) {
	consumer, handler, recorder, dlq := newTestConsumer(nil)
	msg := newFakeMsg(t, testEvent, 1)

	consumer.handle(context.Background(), msg)

	assert.Equal(t, 1, handler.called)
	assert.True(t, msg.acked)
	assert.False(t, msg.terminated)
	assert.Nil(t, msg.nakDelay)
	assert.Empty(t, recorder.failed)
	assert.Empty(t, dlq.letters)
}

// A retriable failure has to come back, and the request has to be left in a state the
// next delivery can start again.
func TestConsumerRetriesRetriableFailure(t *testing.T) {
	consumer, _, recorder, dlq := newTestConsumer(errors.New("connection reset"))
	msg := newFakeMsg(t, testEvent, 1)

	consumer.handle(context.Background(), msg)

	require.NotNil(t, msg.nakDelay, "a retriable failure must be redelivered")
	assert.False(t, msg.acked)
	assert.False(t, msg.terminated)
	assert.Equal(t, []string{"req-1"}, recorder.failed)
	assert.Empty(t, dlq.letters, "still inside the retry budget")
}

// The backoff grows with the delivery count, so a struggling dependency gets more room
// on each successive attempt rather than being hit at a fixed interval.
func TestConsumerBacksOffFurtherOnLaterAttempts(t *testing.T) {
	consumer, _, _, _ := newTestConsumer(errors.New("connection reset"))

	first := newFakeMsg(t, testEvent, 1)
	consumer.handle(context.Background(), first)

	second := newFakeMsg(t, testEvent, 2)
	consumer.handle(context.Background(), second)

	require.NotNil(t, first.nakDelay)
	require.NotNil(t, second.nakDelay)
	assert.Greater(t, *second.nakDelay, *first.nakDelay)
}

// Retrying something that can never succeed just delays the signal, so a permanent
// error skips the ladder entirely.
func TestConsumerDeadLettersPermanentErrorImmediately(t *testing.T) {
	consumer, _, recorder, dlq := newTestConsumer(services.Permanent(errors.New("no such user")))
	msg := newFakeMsg(t, testEvent, 1)

	consumer.handle(context.Background(), msg)

	assert.True(t, msg.terminated)
	assert.Nil(t, msg.nakDelay, "a permanent error must not be retried")
	assert.Equal(t, []string{"req-1"}, recorder.deadLetter)
	require.Len(t, dlq.letters, 1)
	assert.Equal(t, "req-1", dlq.letters[0].Event.RequestID)
	assert.Equal(t, "no such user", dlq.letters[0].Reason)
}

func TestConsumerDeadLettersOnceAttemptsAreExhausted(t *testing.T) {
	consumer, _, recorder, dlq := newTestConsumer(errors.New("still broken"))

	// MaxAttempts is 3, so the third delivery is where we give up.
	msg := newFakeMsg(t, testEvent, 3)
	consumer.handle(context.Background(), msg)

	assert.True(t, msg.terminated)
	assert.Nil(t, msg.nakDelay)
	assert.Equal(t, []string{"req-1"}, recorder.deadLetter)
	assert.Equal(t, 3, recorder.attempts)
	require.Len(t, dlq.letters, 1)
	assert.Equal(t, 3, dlq.letters[0].Attempts)
}

// A payload that will not parse has no request ID to record against and will not parse
// on the fourth attempt either, so it leaves the work queue immediately.
func TestConsumerTerminatesUnparseableMessage(t *testing.T) {
	consumer, handler, recorder, dlq := newTestConsumer(nil)
	msg := &fakeMsg{data: []byte(`{"request_id": `), delivered: 1}

	consumer.handle(context.Background(), msg)

	assert.True(t, msg.terminated)
	assert.Zero(t, handler.called, "a message we cannot read must never reach the worker")
	assert.Empty(t, recorder.failed)
	assert.Empty(t, recorder.deadLetter)
	assert.Empty(t, dlq.letters)
}
