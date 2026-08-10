package services

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"portfolio-rebalancer/internal/validate"
)

func TestIsPermanent(t *testing.T) {
	t.Parallel()

	assert.True(t, IsPermanent(Permanent(errors.New("no such user"))))
	assert.False(t, IsPermanent(errors.New("connection reset")))
	assert.False(t, IsPermanent(nil))
}

// Wrapping must not hide the cause. The consumer decides whether to retry from
// IsPermanent, but the reason it records on the request — and anything reading that
// later — still needs to be able to see what actually went wrong.
func TestPermanentPreservesTheUnderlyingError(t *testing.T) {
	t.Parallel()

	err := Permanent(fmt.Errorf("invalid allocation in event: %w", validate.ErrAllocationNotTotal))

	assert.True(t, IsPermanent(err))
	assert.ErrorIs(t, err, validate.ErrAllocationNotTotal)
	assert.Contains(t, err.Error(), "must sum to 100")
}

// A permanent error wrapped again by a caller must still be recognised, otherwise adding
// context somewhere up the stack would silently turn it into a retriable one.
func TestIsPermanentSeesThroughFurtherWrapping(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("processing request req-1: %w", Permanent(errors.New("no such user")))

	assert.True(t, IsPermanent(err))
}
