package pulse_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	coreerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

func readOutputMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func readOutputContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func readOutputReceive[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	select {
	case value := <-channel:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("operation did not finish within 2s")
		var zero T
		return zero
	}
}

func readOutputNow[T any](t *testing.T, execution *pulse.Execution, key pulse.Key[T]) (T, pulse.SlotState, error) {
	t.Helper()
	type result struct {
		value T
		state pulse.SlotState
		err   error
	}
	results := make(chan result, 1)
	go func() {
		value, state, err := pulse.ReadOutput(execution, key)
		results <- result{value, state, err}
	}()
	got := readOutputReceive(t, results)
	return got.value, got.state, got.err
}

func readOutputWait(t *testing.T, execution *pulse.Execution) error {
	t.Helper()
	results := make(chan error, 1)
	go func() { results <- execution.Wait() }()
	return readOutputReceive(t, results)
}

func readOutputWant[T any](t *testing.T, execution *pulse.Execution, key pulse.Key[T], want T, state pulse.SlotState) {
	t.Helper()
	value, gotState, err := readOutputNow(t, execution, key)
	if err != nil || gotState != state || !reflect.DeepEqual(value, want) {
		t.Fatalf("ReadOutput(%q) = (%#v, %q, %v), want (%#v, %q, nil)", key.Name(), value, gotState, err, want, state)
	}
}

func readOutputLifecycleError(t *testing.T, execution *pulse.Execution, key pulse.Key[int]) {
	t.Helper()
	value, state, err := readOutputNow(t, execution, key)
	if err == nil || state != "" || value != 0 {
		t.Fatalf("ReadOutput(%q) = (%#v, %q, %v), want zero value, empty state and error", key.Name(), value, state, err)
	}
	if errors.Is(err, coreerrors.ErrGraphNotStarted) || errors.Is(err, coreerrors.ErrUndeclared) {
		t.Fatalf("contract/lifecycle error must be plain, got %v", err)
	}
}

func TestReadOutputLifecycle(t *testing.T) {
	output := pulse.NewKey[int]("output")
	readOutputLifecycleError(t, nil, output)
	readOutputLifecycleError(t, &pulse.Execution{}, output)
	written, finished, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	graph, err := pulse.New("read-output-lifecycle", "", flow.WithObserver(flow.ObserverFunc{
		Finished: func(flow.Site, string, flow.NodeFinishReason, error) { close(finished) },
	}))
	readOutputMust(t, err)
	readOutputMust(t, graph.DeclareOutput(pulse.NewPort(output)))
	readOutputMust(t, graph.Add(pulse.NewNode("write", "", nil, pulse.Provides(output), func(rc *pulse.RunCtx) error {
		if err := pulse.Set(rc, output, 23); err != nil {
			return err
		}
		close(written)
		select {
		case <-release:
			return nil
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
	})))
	execution, err := graph.NewExecution(readOutputContext(t), pulse.Inputs{})
	readOutputMust(t, err)
	readOutputLifecycleError(t, execution, output) // 尚未 Start。
	readOutputMust(t, execution.Start())
	readOutputReceive(t, written)
	readOutputLifecycleError(t, execution, output) // Set 已完成，但本轮仍在运行。
	readOutputMust(t, execution.Err())
	if state := execution.Snapshot().Nodes[0].Outputs[0].State; state != pulse.SlotStateReady {
		t.Fatalf("already written output = %q", state)
	}
	close(release)
	readOutputReceive(t, finished)
	if status := execution.Snapshot().Nodes[0].Status; status != flow.NodeStatusCompleted {
		t.Fatalf("finished node = %q", status)
	}
	readOutputLifecycleError(t, execution, output) // 节点已结束，但尚未 Wait 收尾。
	readOutputMust(t, readOutputWait(t, execution))
	if !errors.Is(execution.Context().Err(), context.Canceled) {
		t.Fatal("Wait must have released the execution context")
	}
	readOutputWant(t, execution, output, 23, pulse.SlotStateReady)
	readOutputMust(t, readOutputWait(t, execution))
	readOutputWant(t, execution, output, 23, pulse.SlotStateReady)
}

func TestReadOutputStates(t *testing.T) {
	zero, explicit, automatic := pulse.NewKey[int]("zero"), pulse.NewKey[int]("explicit"), pulse.NewKey[int]("automatic")
	noValue, allSkipped, optional := pulse.NewKey[int]("no-value"), pulse.NewKey[int]("all-skipped"), pulse.NewKey[int]("optional")
	empty := pulse.NewKey[string]("empty")
	graph, err := pulse.New("read-output-states", "")
	readOutputMust(t, err)
	readOutputMust(t, graph.DeclareInput(pulse.NewPort(optional)))
	readOutputMust(t, graph.DeclareOutput(pulse.NewPort(zero), pulse.NewPort(explicit), pulse.NewPort(automatic),
		pulse.NewPort(noValue), pulse.NewPort(allSkipped), pulse.NewPort(optional), pulse.NewPort(empty)))
	for _, node := range []*pulse.Node{
		pulse.NewNode("source", "", nil, pulse.Provides(zero, explicit, automatic), func(rc *pulse.RunCtx) error {
			if err := pulse.Set(rc, zero, 0); err != nil {
				return err
			}
			return pulse.Skip(rc, explicit)
		}),
		pulse.NewNode("empty", "", nil, pulse.Provides(empty), func(rc *pulse.RunCtx) error { return pulse.Set(rc, empty, "") }),
		pulse.NewNode("no-value", "", nil, pulse.Provides(noValue), func(*pulse.RunCtx) error { return coreerrors.NoValue() }),
		pulse.NewNode("all-skipped", "", pulse.Requires(explicit), pulse.Provides(allSkipped), func(*pulse.RunCtx) error {
			return errors.New("all-skipped node must not enter Run")
		}),
	} {
		readOutputMust(t, graph.Add(node))
	}
	execution, err := graph.NewExecution(readOutputContext(t), pulse.Inputs{})
	readOutputMust(t, err)
	readOutputMust(t, execution.Start())
	readOutputMust(t, readOutputWait(t, execution))
	readOutputWant(t, execution, zero, 0, pulse.SlotStateReady)
	readOutputWant(t, execution, empty, "", pulse.SlotStateReady)
	for _, key := range []pulse.Key[int]{explicit, automatic, noValue, allSkipped} {
		readOutputWant(t, execution, key, 0, pulse.SlotStateSkipped)
	}
	readOutputWant(t, execution, optional, 0, pulse.SlotStatePending)
}
