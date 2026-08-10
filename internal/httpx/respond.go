// Package httpx holds the small amount of shared plumbing the handlers need: one JSON
// response shape and one place that decides which HTTP status a domain error deserves.
package httpx

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"
	"portfolio-rebalancer/internal/validate"
)

// maxBodyBytes caps how much of a request body we will read: 64 KB.
//
// An allocation map is a few hundred bytes, so this is very generous. It is here so a
// broken or hostile client cannot make us buffer an unbounded amount of memory.
const maxBodyBytes = 64 * 1024

type errorResponse struct {
	Error string `json:"error"`
}

// JSON writes a response body. Passing nil sends the status with no body.
func JSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if body == nil {
		return
	}
	// Nothing useful to do if this fails: the status line has already gone out, so we
	// cannot change it. The client will see a truncated body and retry.
	_ = json.NewEncoder(w).Encode(body)
}

func Error(w http.ResponseWriter, status int, message string) {
	JSON(w, status, errorResponse{Error: message})
}

// RespondError turns a domain error into a response.
//
// A 500 means we did something wrong rather than the caller, so the real cause is logged
// with the operation that produced it and only a generic message goes back over the wire.
func RespondError(w http.ResponseWriter, r *http.Request, log *slog.Logger, op string, err error) {
	status, message := StatusFor(err)
	if status == http.StatusInternalServerError {
		log.ErrorContext(r.Context(), op+" failed", "error", err)
	}
	Error(w, status, message)
}

// DecodeJSON reads a JSON request body into dst.
//
// It reads the body and then unmarshals it, rather than decoding straight off the
// stream. The body is capped at 64 KB anyway so there is nothing to gain by streaming,
// and json.Unmarshal is the stricter of the two: a decoder stops at the end of the first
// JSON value and silently ignores anything after it, whereas this rejects a body that is
// not exactly one JSON object.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	if len(body) == 0 {
		return errors.New("request body is empty")
	}

	return json.Unmarshal(body, dst)
}

// StatusFor maps a domain error onto an HTTP status and a client-facing message.
//
// Centralising this means every endpoint answers identically for the same underlying
// problem, and that handlers do not each grow their own switch. Anything unrecognised
// becomes a 500 with a generic message — the detail goes to the log, not to the client.
func StatusFor(err error) (int, string) {
	switch {
	case errors.Is(err, storage.ErrNotFound):
		return http.StatusNotFound, "not found"

	case errors.Is(err, services.ErrMissingUserID):
		return http.StatusBadRequest, err.Error()

	// 422 rather than 400: the JSON parsed fine, but the values it carried describe an
	// allocation that cannot exist.
	case errors.Is(err, validate.ErrEmptyAllocation),
		errors.Is(err, validate.ErrEmptyAssetName),
		errors.Is(err, validate.ErrNegativePercent),
		errors.Is(err, validate.ErrAllocationNotTotal):
		return http.StatusUnprocessableEntity, err.Error()

	case errors.Is(err, storage.ErrConflict):
		return http.StatusConflict, "already exists"

	default:
		return http.StatusInternalServerError, "internal server error"
	}
}
