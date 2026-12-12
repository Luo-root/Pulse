package pulse_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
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

func readOutputNow[T any](t *testing.T, execution *flow.Execution, key flow.Key[T]) (T, flow.SlotState, error) {
	t.Helper()
	type result struct {
		value T
		state flow.SlotState
		err   error
	}
	results := make(chan result, 1)
	go func() {
		value, state, err := flow.ReadOutput(execution, key)
		results <- result{value, state, err}
	}()
	got := readOutputReceive(t, results)
	return got.value, got.state, got.err
}

func readOutputWait(t *testing.T, execution *flow.Execution) error {
	t.Helper()
	results := make(chan error, 1)
	go func() { results <- execution.Wait() }()
	return readOutputReceive(t, results)
}

func readOutputWant[T any](t *testing.T, execution *flow.Execution, key flow.Key[T], want T, state flow.SlotState) {
	t.Helper()
	value, gotState, err := readOutputNow(t, execution, key)
	if err != nil || gotState != state || !reflect.DeepEqual(value, want) {
		t.Fatalf("ReadOutput(%q) = (%#v, %q, %v), want (%#v, %q, nil)", key.Name(), value, gotState, err, want, state)
	}
}

func readOutputLifecycleError(t *testing.T, execution *flow.Execution, key flow.Key[int]) {
	t.Helper()
	value, state, err := readOutputNow(t, execution, key)
	if err == nil || state != "" || value != 0 {
		t.Fatalf("ReadOutput(%q) = (%#v, %q, %v), want zero value, empty state and error", key.Name(), value, state, err)
	}
	if errors.Is(err, fault.ErrGraphNotStarted) || errors.Is(err, fault.ErrUndeclared) {
		t.Fatalf("contract/lifecycle error must be plain, got %v", err)
	}
}

func TestReadOutputLifecycle(t *testing.T) {
	output := pulse.NewKey[int]("output")
	readOutputLifecycleError(t, nil, output)
	readOutputLifecycleError(t, &flow.Execution{}, output)
	written, finished, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	graph, err := pulse.New("read-output-lifecycle", "", flow.WithObserver(flow.ObserverFunc{
		Finished: func(flow.Site, string, flow.NodeFinishReason, error) { close(finished) },
	}))
	readOutputMust(t, err)
	readOutputMust(t, graph.DeclareOutput(pulse.NewPort(output)))
	readOutputMust(t, graph.Add(pulse.NewNode("write", "", nil, flow.Provides(output), func(rc *flow.RunCtx) error {
		if err := flow.Set(rc, output, 23); err != nil {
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
	execution, err := graph.NewExecution(readOutputContext(t), flow.Inputs{})
	readOutputMust(t, err)
	readOutputLifecycleError(t, execution, output) // 尚未 Start。
	readOutputMust(t, execution.Start())
	readOutputReceive(t, written)
	readOutputLifecycleError(t, execution, output) // Set 已完成，但本轮仍在运行。
	readOutputMust(t, execution.Err())
	if state := execution.Snapshot().Nodes[0].Outputs[0].State; state != flow.SlotStateReady {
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
	readOutputWant(t, execution, output, 23, flow.SlotStateReady)
	readOutputMust(t, readOutputWait(t, execution))
	readOutputWant(t, execution, output, 23, flow.SlotStateReady)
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
	for _, node := range []*flow.Node{
		pulse.NewNode("source", "", nil, flow.Provides(zero, explicit, automatic), func(rc *flow.RunCtx) error {
			if err := flow.Set(rc, zero, 0); err != nil {
				return err
			}
			return flow.Skip(rc, explicit)
		}),
		pulse.NewNode("empty", "", nil, flow.Provides(empty), func(rc *flow.RunCtx) error { return flow.Set(rc, empty, "") }),
		pulse.NewNode("no-value", "", nil, flow.Provides(noValue), func(*flow.RunCtx) error { return fault.NoValue() }),
		pulse.NewNode("all-skipped", "", flow.Requires(explicit), flow.Provides(allSkipped), func(*flow.RunCtx) error {
			return errors.New("all-skipped node must not enter Run")
		}),
	} {
		readOutputMust(t, graph.Add(node))
	}
	execution, err := graph.NewExecution(readOutputContext(t), flow.Inputs{})
	readOutputMust(t, err)
	readOutputMust(t, execution.Start())
	readOutputMust(t, readOutputWait(t, execution))
	readOutputWant(t, execution, zero, 0, flow.SlotStateReady)
	readOutputWant(t, execution, empty, "", flow.SlotStateReady)
	for _, key := range []flow.Key[int]{explicit, automatic, noValue, allSkipped} {
		readOutputWant(t, execution, key, 0, flow.SlotStateSkipped)
	}
	readOutputWant(t, execution, optional, 0, flow.SlotStatePending)
}
