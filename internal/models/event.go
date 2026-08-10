package models

import "time"

// RebalanceEvent is the payload we put on the queue. It carries everything a worker
// needs to do the job, so the worker never has to guess at anything the API knew.
//
// It is a straight projection of the RebalanceRequest row, which is what lets the
// recovery sweep rebuild and re-publish an event purely from the database.
type RebalanceEvent struct {
	RequestID  string        `json:"request_id"`
	UserID     string        `json:"user_id"`
	Allocation AllocationMap `json:"allocation"`
	ObservedAt time.Time     `json:"observed_at"`
}

// EventFromRequest builds the queue payload for a stored request.
func EventFromRequest(req *RebalanceRequest) RebalanceEvent {
	return RebalanceEvent{
		RequestID:  req.RequestID,
		UserID:     req.UserID,
		Allocation: req.ObservedAllocation,
		ObservedAt: req.ObservedAt,
	}
}
