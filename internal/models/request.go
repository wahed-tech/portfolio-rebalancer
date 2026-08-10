package models

import "time"

// RequestStatus tracks where a rebalance request has got to.
//
// Only Completed and DeadLetter are terminal. Failed deliberately is not: a failed
// attempt has to stay startable, or a redelivered message would read a terminal-looking
// status and be acknowledged away without doing the work.
type RequestStatus string

const (
	StatusQueued     RequestStatus = "queued"
	StatusProcessing RequestStatus = "processing"
	StatusCompleted  RequestStatus = "completed"
	StatusFailed     RequestStatus = "failed"
	StatusDeadLetter RequestStatus = "dead_letter"
)

func (s RequestStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusDeadLetter
}

// RebalanceRequest is one update from the provider and the state of our attempt to
// apply it.
//
// A request in StatusQueued is also our record that a message still needs publishing, so
// the recovery sweep can find one whose publish was lost. That is why there is no
// separate outbox table.
type RebalanceRequest struct {
	RequestID          string        `json:"request_id"`
	UserID             string        `json:"user_id"`
	ObservedAllocation AllocationMap `json:"new_allocation"`

	// When the provider observed this allocation, not when we received it — ordering
	// decisions depend on it, so it must not come from our own clock.
	ObservedAt time.Time `json:"observed_at"`

	Status        RequestStatus `json:"status"`
	Attempts      int           `json:"attempts"`
	FailureReason string        `json:"failure_reason,omitempty"`

	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

// IsNewerThan reports whether this observation is more recent than the one already
// applied to the portfolio. A nil appliedAt means nothing has been applied yet, so any
// observation counts as newer.
func (r *RebalanceRequest) IsNewerThan(appliedAt *time.Time) bool {
	return appliedAt == nil || r.ObservedAt.After(*appliedAt)
}
