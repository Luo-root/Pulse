package pulse_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/Luo-root/pulse"
	coreerrors "github.com/Luo-root/pulse/core/errors"
)

func TestErrorFacadeSharesSentinels(t *testing.T) {
	for _, tc := range []struct {
		legacy    *error
		canonical error
	}{
		{&pulse.ErrSkipped, coreerrors.ErrSkipped},
		{&pulse.ErrUndeclared, coreerrors.ErrUndeclared},
		{&pulse.ErrConflict, coreerrors.ErrConflict},
		{&pulse.ErrGraphStarted, coreerrors.ErrGraphStarted},
		{&pulse.ErrGraphNotStarted, coreerrors.ErrGraphNotStarted},
		{&pulse.ErrDuplicateSource, coreerrors.ErrDuplicateSource},
		{&pulse.ErrNextCalledTwice, coreerrors.ErrNextCalledTwice},
		{&pulse.ErrStreamStopped, coreerrors.ErrStreamStopped},
		{&pulse.ErrDeliveryExpired, coreerrors.ErrDeliveryExpired},
	} {
		if *tc.legacy != tc.canonical || !errors.Is(fmt.Errorf("wrapped: %w", tc.canonical), *tc.legacy) {
			t.Errorf("root sentinel %v should match %v", *tc.legacy, tc.canonical)
		}
		if errors.Is(errors.New(tc.canonical.Error()), tc.canonical) {
			t.Errorf("a fresh error with the same message matches %v", tc.canonical)
		}
	}
}

func TestErrorFacadeSharesTypesAndCauses(t *testing.T) {
	keys := []string{"first", "second"}
	err := pulse.NoValue(keys...)
	keys[0] = "modified"
	var skip *coreerrors.SkipError
	if !errors.As(err, &skip) || !slices.Equal(skip.Keys, []string{"first", "second"}) ||
		!errors.Is(err, coreerrors.ErrSkipped) || err.Error() != "pulse: skipped [first, second]" {
		t.Fatalf("pulse.NoValue returned %v", err)
	}
	var _ *pulse.SkipError = skip

	cause := errors.New("write failed")
	err = fmt.Errorf("bridge: %w", &coreerrors.CheckpointError{Operation: "commit", Err: cause})
	var oldCheckpoint *pulse.CheckpointError
	if !errors.As(err, &oldCheckpoint) || oldCheckpoint.Operation != "commit" || !errors.Is(err, cause) {
		t.Fatalf("checkpoint error lost operation or cause: %v", err)
	}
	var notStarted *coreerrors.CheckpointNotStarted
	if !errors.As(&pulse.CheckpointNotStarted{}, &notStarted) || notStarted == nil {
		t.Fatal("pulse.CheckpointNotStarted did not match core/errors")
	}
	err = (pulse.CheckpointChild{Attempt: "child"}).ScopeFailureWithNestedPassThrough()
	var scope *coreerrors.CheckpointScopeFailure
	if !errors.As(err, &scope) || scope.Scope != "child" {
		t.Fatalf("nested scope failure lost its public cause: %v", err)
	}
}
