package worker

import (
	"context"
	"errors"
	"testing"

	"portfolio-rebalancer/internal/kafka"
)

// Garbage in the topic must not be retried forever; it goes straight to the
// dead-letter topic so the consumer can move on.
func TestHandleMessagePermanentFailures(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{"not json", `not json at all`},
		{"missing user id", `{"event_id":"evt-1","new_allocation":{"stocks":100}}`},
		{"allocation does not total 100", `{"event_id":"evt-1","user_id":"1","new_allocation":{"stocks":60,"bonds":30}}`},
		{"empty allocation", `{"event_id":"evt-1","user_id":"1","new_allocation":{}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := HandleMessage(context.Background(), []byte(tt.payload))
			if !errors.Is(err, kafka.ErrPermanent) {
				t.Errorf("error = %v, want it to wrap kafka.ErrPermanent", err)
			}
		})
	}
}
