package pulse_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
)

func TestErrorSentinelsMatchThroughWrapping(t *testing.T) {
	for _, sentinel := range []error{
		fault.ErrSkipped,
		fault.ErrUndeclared,
		fault.ErrConflict,
		fault.ErrGraphStarted,
		fault.ErrGraphNotStarted,
		fault.ErrDuplicateSource,
		fault.ErrNextCalledTwice,
		fault.ErrStreamStopped,
		fault.ErrDeliveryExpired,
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
	err := fault.NoValue(keys...)
	keys[0] = "modified"
	var skip *fault.SkipError
	if !errors.As(err, &skip) || !slices.Equal(skip.Keys, []string{"first", "second"}) ||
		!errors.Is(err, fault.ErrSkipped) || err.Error() != "pulse: skipped [first, second]" {
		t.Fatalf("NoValue returned %v", err)
	}

	cause := errors.New("write failed")
	err = fmt.Errorf("bridge: %w", &fault.CheckpointError{Operation: "commit", Err: cause})
	var checkpoint *fault.CheckpointError
	if !errors.As(err, &checkpoint) || checkpoint.Operation != "commit" || !errors.Is(err, cause) {
		t.Fatalf("checkpoint error lost operation or cause: %v", err)
	}
	var notStarted *fault.CheckpointNotStarted
	if !errors.As(fmt.Errorf("open: %w", &fault.CheckpointNotStarted{}), &notStarted) || notStarted == nil {
		t.Fatal("wrapped CheckpointNotStarted lost its public type")
	}
	err = (flow.CheckpointChild{Attempt: "child"}).ScopeFailureWithNestedPassThrough()
	var scope *fault.CheckpointScopeFailure
	if !errors.As(err, &scope) || scope.Scope != "child" {
		t.Fatalf("nested scope failure lost its public cause: %v", err)
	}
}
