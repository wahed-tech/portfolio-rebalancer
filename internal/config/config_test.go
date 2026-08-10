package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadUsesWorkingDefaults(t *testing.T) {
	config, err := Load()
	require.NoError(t, err)

	assert.Equal(t, "8080", config.AppPort)
	assert.NotEmpty(t, config.PostgresDSN)
	assert.NotEmpty(t, config.NATS.URL)
}

func TestLoadReadsTheEnvironment(t *testing.T) {
	t.Setenv("APP_PORT", "9999")
	t.Setenv("NATS_URL", "nats://elsewhere:4222")
	t.Setenv("WORKER_MAX_ATTEMPTS", "7")

	config, err := Load()
	require.NoError(t, err)

	assert.Equal(t, "9999", config.AppPort)
	assert.Equal(t, "nats://elsewhere:4222", config.NATS.URL)
	assert.Equal(t, 7, config.Worker.MaxAttempts)
}

// The broker is allowed more deliveries than the application will use, so the worker
// still has one left to write a terminal status on after it stops retrying.
func TestMaxDeliverLeavesHeadroomAboveMaxAttempts(t *testing.T) {
	config, err := Load()
	require.NoError(t, err)

	assert.Greater(t, config.NATS.MaxDeliver, config.Worker.MaxAttempts)
}

func TestLoadRejectsBadValues(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{"non-numeric attempt limit", "WORKER_MAX_ATTEMPTS", "lots"},
		{"zero attempts", "WORKER_MAX_ATTEMPTS", "0"},
		{"zero connections", "POSTGRES_MAX_CONNS", "0"},
		{"zero replicas", "NATS_STREAM_REPLICAS", "0"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(tt.key, tt.value)

			_, err := Load()

			// Failing at startup with a clear message beats booting and then failing on
			// the first request, which is far harder to diagnose.
			assert.Error(t, err)
		})
	}
}

// The sweep republishes anything still queued past its threshold, and the broker only
// recognises the republished message as a duplicate while it still remembers the ID.
func TestDefaultsKeepDedupeWindowAheadOfTheSweep(t *testing.T) {
	config, err := Load()
	require.NoError(t, err)

	assert.Greater(t, config.NATS.DedupeWindow, config.Sweep.OlderThan)
	assert.GreaterOrEqual(t, config.Sweep.OlderThan, config.Sweep.Interval)
}
