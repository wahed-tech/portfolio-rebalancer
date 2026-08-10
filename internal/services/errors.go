package services

import "errors"

// ErrMissingUserID is returned when a request omits the user it is about.
var ErrMissingUserID = errors.New("user_id is required")

// PermanentError marks a failure that retrying cannot fix: a payload that will never
// parse, a user who does not exist, an allocation that does not add up.
//
// The consumer sends these straight to the dead-letter stream. Everything else is assumed
// retriable, which is the safe default — a transient error retried needlessly costs a few
// seconds, whereas a transient error mistaken for a permanent one loses the job.
type PermanentError struct {
	err error
}

func Permanent(err error) error {
	return &PermanentError{err: err}
}

func (e *PermanentError) Error() string { return e.err.Error() }
func (e *PermanentError) Unwrap() error { return e.err }

// IsPermanent reports whether an error should skip the retry ladder.
func IsPermanent(err error) bool {
	var permanent *PermanentError
	return errors.As(err, &permanent)
}
