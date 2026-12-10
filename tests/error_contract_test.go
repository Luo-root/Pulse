package pulse_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	coreerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

func TestErrorSentinelsMatchThroughWrapping(t *testing.T) {
	for _, sentinel := range []error{
		coreerrors.ErrSkipped,
		coreerrors.ErrUndeclared,
		coreerrors.ErrConflict,
		coreerrors.ErrGraphStarted,
		coreerrors.ErrGraphNotStarted,
		coreerrors.ErrDuplicateSource,
		coreerrors.ErrNextCalledTwice,
		coreerrors.ErrStreamStopped,
		coreerrors.ErrDeliveryExpired,
	} {
		if !errors.Is(fmt.Errorf("wrapped: %w", sentinel), sentinel) {
			t.Errorf("wrapped error should match %v", sentinel)
		}
		if errors.Is(errors.New(sentinel.Error()), sentinel) {
			t.Errorf("a fresh error with the same message matches %v", sentinel)
		}
	}
}

func TestPublicErrorTypesPreserveCauses(t *testing.T) {
	keys := []string{"first", "second"}
	err := coreerrors.NoValue(keys...)
	keys[0] = "modified"
	var skip *coreerrors.SkipError
	if !errors.As(err, &skip) || !slices.Equal(skip.Keys, []string{"first", "second"}) ||
		!errors.Is(err, coreerrors.ErrSkipped) || err.Error() != "pulse: skipped [first, second]" {
		t.Fatalf("NoValue returned %v", err)
	}

	cause := errors.New("write failed")
	err = fmt.Errorf("bridge: %w", &coreerrors.CheckpointError{Operation: "commit", Err: cause})
	var checkpoint *coreerrors.CheckpointError
	if !errors.As(err, &checkpoint) || checkpoint.Operation != "commit" || !errors.Is(err, cause) {
		t.Fatalf("checkpoint error lost operation or cause: %v", err)
	}
	var notStarted *coreerrors.CheckpointNotStarted
	if !errors.As(fmt.Errorf("open: %w", &coreerrors.CheckpointNotStarted{}), &notStarted) || notStarted == nil {
		t.Fatal("wrapped CheckpointNotStarted lost its public type")
	}
	err = (flow.CheckpointChild{Attempt: "child"}).ScopeFailureWithNestedPassThrough()
	var scope *coreerrors.CheckpointScopeFailure
	if !errors.As(err, &scope) || scope.Scope != "child" {
		t.Fatalf("nested scope failure lost its public cause: %v", err)
	}
}
