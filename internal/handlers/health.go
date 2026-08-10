package handlers

import (
	"net/http"

	"portfolio-rebalancer/internal/httpx"
)

// Check reports whether one dependency is usable right now. A nil error means healthy.
type Check func(*http.Request) error

// HealthHandler answers /health.
//
// It actually checks the dependencies rather than returning a constant 200: a process
// that is running but cannot reach Postgres should be taken out of rotation, and only a
// real check can tell the difference.
type HealthHandler struct {
	checks map[string]Check
}

func NewHealthHandler(checks map[string]Check) *HealthHandler {
	return &HealthHandler{checks: checks}
}

type healthResponse struct {
	Status       string            `json:"status"`
	Dependencies map[string]string `json:"dependencies"`
}

func (h *HealthHandler) Check(w http.ResponseWriter, r *http.Request) {
	response := healthResponse{
		Status:       "ok",
		Dependencies: make(map[string]string, len(h.checks)),
	}

	status := http.StatusOK
	for name, check := range h.checks {
		if err := check(r); err != nil {
			response.Status = "degraded"
			response.Dependencies[name] = err.Error()
			status = http.StatusServiceUnavailable
			continue
		}
		response.Dependencies[name] = "ok"
	}

	httpx.JSON(w, status, response)
}
