package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
)

func sugarSource(t *testing.T, g *flow.Graph, key flow.Key[flow.Stream[int]], values ...int) {
	t.Helper()
	managedPublicOK(t, flow.ProduceStream(g, "source", "渐进来源", key, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error {
		for _, value := range values {
			if err := writer.Send(value); err != nil {
				return err
			}
		}
		return nil
	}, flow.WithBuffer(1)))
}

func TestManagedStreamCompletionWarning(t *testing.T) {
	for _, tc := range []struct {
		name    string
		values  []int
		gate    bool
		early   bool
		fixed   bool
		nested  bool
		timeout bool
	}{
		{name: "backpressure", values: []int{1, 2, 3}, gate: true, timeout: true},
		{name: "fits-buffer", values: []int{1}, gate: true, nested: true},
		{name: "early-stop", values: []int{1, 2, 3}, gate: true, early: true},
		{name: "independent-reader", values: []int{1, 2, 3}},
		{name: "fixed-skip", gate: true, fixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				root := managedPublicGraph(t, "root", flow.WithMaxRunning(1))
				g := root
				if tc.fixed || tc.nested {
					g = managedPublicGraph(t, "pipeline")
				}
				child := managedPublicGraph(t, "child")
				in, left, right := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("left"), pulse.NewKey[flow.Stream[int]]("right")
				summary := pulse.NewKey[int]("summary")
				managedPublicOK(t, child.DeclareInput(pulse.NewPort(left)))
				managedPublicOK(t, child.DeclareOutput(pulse.NewPort(summary)))
				var leftCount, rightCount int
				managedPublicOK(t, flow.ConsumeStream(child, "drain", "", left, func(*flow.RunCtx, int) error {
					leftCount++
					if tc.early {
						return fault.ErrStreamStopped
					}
					return nil
				}))
				managedPublicOK(t, child.Add(pulse.NewNode("summary", "", nil, flow.Provides(summary), func(rc *flow.RunCtx) error { return flow.Set(rc, summary, 1) })))
				if tc.fixed || tc.nested {
					managedPublicOK(t, g.DeclareInput(pulse.NewPort(in)))
				} else {
					sugarSource(t, g, in, tc.values...)
				}
				managedPublicOK(t, flow.TeeStream(g, "tee", "", in, flow.Keys(left, right), flow.WithBuffer(1)))
				managedPublicOK(t, flow.Sub(g, "child", "", []flow.SubBind{flow.In(left, left), flow.Out(summary, summary)}, child))
				requires := flow.Requires(right)
				if tc.gate {
					requires = flow.Deps(requires, flow.Requires(summary))
				}
				managedPublicOK(t, g.Add(pulse.NewNode("right-reader", "", requires, nil, func(rc *flow.RunCtx) error {
					stream, err := flow.Get(rc, right)
					if err != nil {
						return err
					}
					for {
						delivery, err := stream.Receive(rc)
						if err == io.EOF {
							return nil
						}
						if err != nil {
							return err
						}
						rightCount++
						if err := delivery.Ack(); err != nil {
							return err
						}
					}
				})))
				if tc.fixed {
					managedPublicOK(t, flow.Sub(root, "pipeline", "", []flow.SubBind{flow.FixSkip(in)}, g))
				} else if tc.nested {
					sugarSource(t, root, in, tc.values...)
					managedPublicOK(t, flow.Sub(root, "pipeline", "", []flow.SubBind{flow.In(in, in)}, g))
				}
				report := root.Validate()
				managedPublicOK(t, report.Err())
				warnings := report.Warnings
				if tc.gate && !tc.fixed {
					if len(warnings) != 1 {
						t.Fatalf("warnings = %v, want one conditional cycle", warnings)
					}
					for _, text := range []string{"child/drain", "right-reader", "summary", "depends on runtime behavior", "EOF"} {
						if !strings.Contains(warnings[0].Error(), text) {
							t.Errorf("warning %q does not contain %q", warnings[0], text)
						}
					}
					if tc.nested && !strings.Contains(warnings[0].Error(), "pipeline/child/drain") {
						t.Fatalf("warning %q lacks the mounted path", warnings[0])
					}
				} else if len(warnings) != 0 {
					t.Fatalf("unexpected warnings: %v", warnings)
				}
				if problems := root.Topology().Problems; len(problems) != 0 {
					t.Fatalf("unexpected topology problems: %v", problems)
				}
				err := root.Run(ctx, flow.Inputs{})
				frozen := root.Validate()
				managedPublicOK(t, frozen.Err())
				if fmt.Sprint(frozen.Warnings) != fmt.Sprint(warnings) {
					t.Fatalf("frozen warnings = %v, want %v", frozen.Warnings, warnings)
				}
				if len(frozen.Warnings) != 0 {
					frozen.Warnings[0] = nil
					if got := root.Validate().Warnings; fmt.Sprint(got) != fmt.Sprint(warnings) {
						t.Fatalf("modifying report changed later warnings: %v", got)
					}
				}
				if tc.timeout {
					if !errors.Is(err, context.DeadlineExceeded) || leftCount != 1 || rightCount != 0 {
						t.Fatalf("Run = %v, counts %d/%d, want blocked after first left message", err, leftCount, rightCount)
					}
					return
				}
				managedPublicOK(t, err)
				wantLeft := len(tc.values)
				if tc.early {
					wantLeft = 1
				}
				if leftCount != wantLeft || rightCount != len(tc.values) {
					t.Fatalf("counts %d/%d, want %d/%d", leftCount, rightCount, wantLeft, len(tc.values))
				}
			})
		})
	}
}

func TestManagedTeeChildBackpressureWarning(t *testing.T) {
	for _, tc := range []struct {
		name         string
		values       []int
		wantDeadline bool
	}{
		{name: "empty"},
		{name: "fits-buffer", values: []int{1}},
		{name: "backpressure", values: []int{1, 2, 3}, wantDeadline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				root := managedPublicGraph(t, "root")
				child := managedPublicGraph(t, "child")
				input, left, right := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("left"), pulse.NewKey[flow.Stream[int]]("right")
				gate := pulse.NewKey[int]("gate")
				sugarSource(t, root, input, tc.values...)
				managedPublicOK(t, child.DeclareInput(pulse.NewPort(input)))
				managedPublicOK(t, child.DeclareOutput(pulse.NewPort(right), pulse.NewPort(gate)))
				managedPublicOK(t, flow.TeeStream(child, "tee", "", input, flow.Keys(left, right), flow.WithBuffer(1)))
				var leftValues, rightValues []int
				managedPublicOK(t, flow.ConsumeStream(child, "left-reader", "", left, func(_ *flow.RunCtx, value int) error {
					leftValues = append(leftValues, value)
					return nil
				}))
				managedPublicOK(t, child.Add(pulse.NewNode("gate", "", nil, flow.Provides(gate), func(rc *flow.RunCtx) error {
					return flow.Set(rc, gate, 1)
				})))
				managedPublicOK(t, flow.Sub(root, "pipeline", "", []flow.SubBind{flow.In(input, input), flow.Out(right, right), flow.Out(gate, gate)}, child))
				managedPublicOK(t, root.Add(pulse.NewNode("right-reader", "", flow.Deps(flow.Requires(right), flow.Requires(gate)), nil, func(rc *flow.RunCtx) error {
					stream, err := flow.Get(rc, right)
					if err != nil {
						return err
					}
					for {
						delivery, err := stream.Receive(rc)
						if err == io.EOF {
							return nil
						}
						if err != nil {
							return err
						}
						rightValues = append(rightValues, delivery.Value)
						if err := delivery.Ack(); err != nil {
							return err
						}
					}
				})))
				report := root.Validate()
				if len(report.Errors) != 0 || len(report.Warnings) != 1 {
					t.Fatalf("Validate errors = %v, warnings = %v, want one warning and no errors", report.Errors, report.Warnings)
				}
				for _, text := range []string{"pipeline/tee", "right-reader", "gate", "depends on runtime behavior"} {
					if !strings.Contains(report.Warnings[0].Error(), text) {
						t.Errorf("warning %q does not contain %q", report.Warnings[0], text)
					}
				}
				if problems := root.Topology().Problems; len(problems) != 0 {
					t.Fatalf("unexpected topology problems: %v", problems)
				}
				err := root.Run(ctx, flow.Inputs{})
				if tc.wantDeadline {
					if !errors.Is(err, context.DeadlineExceeded) || len(rightValues) != 0 {
						t.Fatalf("Run = %v, right delivered %v, want blocked parent reader", err, rightValues)
					}
					return
				}
				managedPublicOK(t, err)
				if !reflect.DeepEqual(leftValues, tc.values) || !reflect.DeepEqual(rightValues, tc.values) {
					t.Fatalf("left = %v, right = %v, want %v on both", leftValues, rightValues, tc.values)
				}
			})
		})
	}
}

func TestStreamSugarPipelineOneQuotaAndAspects(t *testing.T) {
	var trace streamAspectTrace
	observer := flow.ObserverFunc{
		Waiting:  func(_ flow.Site, id string) { trace.add(id, "waiting") },
		Running:  func(_ flow.Site, id string) { trace.add(id, "running") },
		Finished: func(_ flow.Site, id string, _ flow.NodeFinishReason, _ error) { trace.add(id, "finished") },
	}
	g := managedPublicGraph(t, "sugar-pipeline", flow.WithMaxRunning(1), flow.WithObserver(observer), flow.WithAspects(trace.aspect("graph")))
	input, a, b := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("a"), pulse.NewKey[flow.Stream[int]]("b")
	caller := []flow.Aspect{trace.aspect("local-1"), trace.aspect("local-2")}
	local := flow.WithStreamAspects(caller...)
	caller[0] = trace.aspect("changed")
	opts := []flow.StreamOption{nil, local, flow.WithStreamAspects(trace.aspect("local-3"))}
	var active, peak atomic.Int32
	business := func() {
		n := active.Add(1)
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
		runtime.Gosched()
		active.Add(-1)
	}
	var want []int
	for i := 1; i <= 20; i++ {
		want = append(want, i)
	}
	managedPublicOK(t, flow.ProduceStream(g, "source", "生产说明", input, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error {
		for _, value := range want {
			business()
			if err := writer.Send(value); err != nil {
				return err
			}
		}
		return nil
	}, append(opts, flow.WithBuffer(1))...))
	outs := flow.Keys(a, b)
	managedPublicOK(t, flow.TeeStream(g, "tee", "广播说明", input, outs, append(opts, flow.WithBuffer(1))...))
	outs[0] = pulse.NewKey[flow.Stream[int]]("changed-output")
	var got [2][]int
	for i, key := range flow.Keys(a, b) {
		managedPublicOK(t, flow.ConsumeStream(g, fmt.Sprint("sink", i), "消费说明", key, func(_ *flow.RunCtx, value int) error {
			business()
			got[i] = append(got[i], value)
			return nil
		}, opts...))
	}
	managedPublicOK(t, g.Add(pulse.NewNode("ordinary", "普通说明", nil, nil, func(*flow.RunCtx) error { business(); return nil },
		trace.aspect("local-1"), trace.aspect("local-2"), trace.aspect("local-3"))))
	caller[1] = trace.aspect("changed-after-assembly")
	opts[1] = flow.WithStreamAspects(trace.aspect("changed-options"))
	e := streamAspectsStart(t, managedPublicContext(t), g, flow.Inputs{}, flow.WithExecAspects(trace.aspect("exec")))
	managedPublicOK(t, e.Wait())
	if !reflect.DeepEqual(got, [2][]int{want, want}) || peak.Load() != 1 {
		t.Fatalf("broadcast=%v peak business=%d, want complete ordered copies / 1", got, peak.Load())
	}
	for _, id := range []string{"source", "tee", "sink0", "sink1", "ordinary"} {
		trace.expect(t, id, []string{"graph:in", "exec:in", "local-1:in", "local-2:in", "local-3:in", "waiting", "running",
			"local-3:out", "local-2:out", "local-1:out", "exec:out", "graph:out", "finished"})
	}
	for i, description := range []string{"生产说明", "广播说明", "消费说明", "消费说明", "普通说明"} {
		if g.Topology().Nodes[i].Description != description || e.Snapshot().Nodes[i].Description != description {
			t.Fatalf("node %d lost its description", i)
		}
	}
}

// 慢支的第一条尚未完成时，输入第一条已确认；但第二批不能突破该支的容量。
func TestStreamSugarTeeBackpressureWaitsForCapacity(t *testing.T) {
	g := managedPublicGraph(t, "sugar-backpressure", flow.WithMaxRunning(1))
	input, slow, fast := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("slow"), pulse.NewKey[flow.Stream[int]]("fast")
	sentTwo, sentThree, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var source flow.Stream[int]
	managedPublicOK(t, flow.ProduceStream(g, "source", "", input, func(rc *flow.RunCtx, writer *flow.StreamWriter[int]) error {
		var err error
		source, err = flow.Get(rc, input)
		if err != nil {
			return err
		}
		for value := 1; value <= 3; value++ {
			if err := writer.Send(value); err != nil {
				return err
			}
			if value == 2 {
				close(sentTwo)
			}
		}
		close(sentThree)
		return nil
	}, flow.WithBuffer(1)))
	managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(slow, fast), flow.WithBuffer(1)))
	seen := [2]chan flow.Stream[int]{make(chan flow.Stream[int], 1), make(chan flow.Stream[int], 1)}
	var values [2][]int
	for i, key := range flow.Keys(slow, fast) {
		managedPublicOK(t, flow.ConsumeStream(g, fmt.Sprint("sink", i), "", key, func(rc *flow.RunCtx, value int) error {
			values[i] = append(values[i], value)
			if value == 1 {
				endpoint, err := flow.Get(rc, key)
				if err != nil {
					return err
				}
				seen[i] <- endpoint
				if i == 0 {
					return rc.WaitStream(func(ctx context.Context) error {
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}
			}
			return nil
		}))
	}
	ctx := managedPublicContext(t)
	e := streamAspectsStart(t, ctx, g, flow.Inputs{})
	slowEndpoint, fastEndpoint := streamAspectsAwait(t, ctx, seen[0]), streamAspectsAwait(t, ctx, seen[1])
	streamAspectsAwait(t, ctx, sentTwo)
	if got := source.Snapshot(); got.LastSequence != 2 || got.AckedThrough != 1 || got.InFlight != 1 {
		t.Fatalf("Tee waited for descendant work or overran input capacity: %+v", got)
	}
	for _, endpoint := range []flow.Stream[int]{slowEndpoint, fastEndpoint} {
		if got := endpoint.Snapshot(); got.LastSequence != 1 || got.InFlight > 1 {
			t.Fatalf("Tee overran a branch while the slow callback was active: %+v", got)
		}
	}
	select {
	case <-sentThree:
		t.Fatal("producer exceeded bounded backpressure")
	default:
	}
	close(release)
	managedPublicOK(t, e.Wait())
	if !reflect.DeepEqual(values, [2][]int{{1, 2, 3}, {1, 2, 3}}) {
		t.Fatalf("bounded broadcast=%v", values)
	}
}

func TestStreamSugarConsumeRetriesOnlyCurrentMessage(t *testing.T) {
	g := managedPublicGraph(t, "sugar-message-retry", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("input")
	sugarSource(t, g, key, 1, 2, 3)
	var callbacks []int
	failed := false
	var endpoint flow.Stream[int]
	managedPublicOK(t, flow.ConsumeStream(g, "sink", "消息重试", key, func(rc *flow.RunCtx, value int) error {
		var err error
		endpoint, err = flow.Get(rc, key)
		if err != nil {
			return err
		}
		callbacks = append(callbacks, value)
		if value == 1 {
			return fault.NoValue("normal-message-skip")
		}
		if value == 2 && !failed {
			failed = true
			return errors.New("retry only two")
		}
		return nil
	}, flow.WithMessageHandling(nil, flow.WithMessageRetry(2, 0))))
	managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}))
	if !reflect.DeepEqual(callbacks, []int{1, 2, 2, 3}) || endpoint.Snapshot().AckedThrough != 3 {
		t.Fatalf("callbacks=%v stream=%+v", callbacks, endpoint.Snapshot())
	}
}

// 第一支已暂存、第二支超预算，整批必须不发布，输入也不能确认。
func TestStreamSugarTeeFailedAttemptPublishesNothing(t *testing.T) {
	g := managedPublicGraph(t, "sugar-atomic-tee", flow.WithMaxRunning(1))
	input, a, b := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("a"), pulse.NewKey[flow.Stream[int]]("b")
	sugarSource(t, g, input, 7)
	var endpoints [3]flow.Stream[int]
	capture := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		err := next(rc)
		for i, key := range flow.Keys(input, a, b) {
			endpoint, ok, _, readErr := flow.TryGet(rc, key)
			if readErr != nil || !ok {
				return fmt.Errorf("capture %d: ready=%t err=%v", i, ok, readErr)
			}
			endpoints[i] = endpoint
		}
		return err
	}
	managedPublicOK(t, flow.TeeStream(g, "tee", "不发布失败尝试", input, flow.Keys(a, b), flow.WithBuffer(1),
		flow.WithMessageHandling(flow.WithMessageRetry(2, 0), flow.WithMessageLimit(1)), flow.WithStreamAspects(capture)))
	var called atomic.Int32
	for i, key := range flow.Keys(a, b) {
		managedPublicOK(t, flow.ConsumeStream(g, fmt.Sprint("sink", i), "", key, func(*flow.RunCtx, int) error { called.Add(1); return nil }))
	}
	if err := g.Run(managedPublicContext(t), flow.Inputs{}); err == nil || !strings.Contains(err.Error(), "message output limit 1 exceeded") {
		t.Fatalf("limited TeeStream = %v", err)
	}
	if called.Load() != 0 || endpoints[0].Snapshot().AckedThrough != 0 {
		t.Fatalf("failed attempt ran downstream or confirmed input: calls=%d input=%+v", called.Load(), endpoints[0].Snapshot())
	}
	for _, endpoint := range endpoints[1:] {
		if got := endpoint.Snapshot(); got.LastSequence != 0 || got.InFlight != 0 {
			t.Fatalf("failed Tee attempt leaked output: %+v", got)
		}
	}
}

func TestStreamSugarProgressiveBeforeProducerReturns(t *testing.T) {
	g := managedPublicGraph(t, "sugar-progressive", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("input")
	seen, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error {
		defer close(returned)
		if err := writer.Send(1); err != nil {
			return err
		}
		return writer.Send(2)
	}, flow.WithBuffer(1)))
	var values []int
	managedPublicOK(t, flow.ConsumeStream(g, "sink", "", key, func(rc *flow.RunCtx, value int) error {
		values = append(values, value)
		if value == 1 {
			close(seen)
			return rc.WaitStream(func(ctx context.Context) error {
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}
		return nil
	}))
	ctx := managedPublicContext(t)
	e := streamAspectsStart(t, ctx, g, flow.Inputs{})
	streamAspectsAwait(t, ctx, seen)
	select {
	case <-returned:
		t.Fatal("first message was hidden until the producer callback returned")
	default:
	}
	close(release)
	managedPublicOK(t, e.Wait())
	if !reflect.DeepEqual(values, []int{1, 2}) {
		t.Fatalf("progressive values=%v", values)
	}
}

func TestStreamSugarEmptyAndUnopened(t *testing.T) {
	for _, opened := range []bool{false, true} {
		t.Run(fmt.Sprint(opened), func(t *testing.T) {
			g := managedPublicGraph(t, "sugar-empty", flow.WithMaxRunning(1))
			input, output := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("output")
			if opened {
				sugarSource(t, g, input)
			} else {
				managedPublicOK(t, g.Add(pulse.NewNode("source", "未打开", nil, flow.Provides(input), func(*flow.RunCtx) error { return nil })))
			}
			managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(output)))
			var callbacks atomic.Int32
			managedPublicOK(t, flow.ConsumeStream(g, "sink", "", output, func(*flow.RunCtx, int) error { callbacks.Add(1); return nil }))
			e := streamAspectsStart(t, managedPublicContext(t), g, flow.Inputs{})
			managedPublicOK(t, e.Wait())
			status := flow.NodeStatusSkipped
			if opened {
				status = flow.NodeStatusCompleted
			}
			for _, node := range e.Snapshot().Nodes[1:] {
				if node.Status != status || callbacks.Load() != 0 {
					t.Fatalf("empty/unopened node=%+v callbacks=%d", node, callbacks.Load())
				}
			}
		})
	}
}

func TestStreamSugarConfigurationRejectedAtomically(t *testing.T) {
	for _, target := range []string{"consume-buffer", "produce-message", "tee-duplicate", "tee-empty", "produce-nil-fn", "consume-nil-fn"} {
		t.Run(target, func(t *testing.T) {
			g := managedPublicGraph(t, "sugar-config")
			input, out := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("out")
			before := g.Topology()
			var err error
			switch target {
			case "consume-buffer":
				err = flow.ConsumeStream(g, "node", "", input, func(*flow.RunCtx, int) error { return nil }, flow.WithBuffer(2))
			case "produce-message":
				err = flow.ProduceStream(g, "node", "", out, func(*flow.RunCtx, *flow.StreamWriter[int]) error { return nil }, flow.WithMessageHandling(flow.WithMessageRetry(2, 0)))
			case "tee-duplicate":
				err = flow.TeeStream(g, "node", "", input, flow.Keys(out, out))
			case "tee-empty":
				err = flow.TeeStream(g, "node", "", input, nil)
			case "produce-nil-fn":
				err = flow.ProduceStream(g, "node", "", out, nil)
			case "consume-nil-fn":
				err = flow.ConsumeStream(g, "node", "", input, nil)
			}
			if err == nil || !reflect.DeepEqual(before, g.Topology()) {
				t.Fatalf("invalid configuration changed definition: err=%v topology=%+v", err, g.Topology())
			}
			managedPublicOK(t, flow.ProduceStream(g, "node", "可复用原 ID", out, func(*flow.RunCtx, *flow.StreamWriter[int]) error { return nil }))
		})
	}
}

func TestStreamSugarWholeNodeRetryStillRejected(t *testing.T) {
	for _, target := range []string{"produce", "tee", "consume"} {
		t.Run(target, func(t *testing.T) {
			g := managedPublicGraph(t, "sugar-retry-guard", flow.WithMaxRunning(1))
			input, output := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("output")
			option := func(kind string) flow.StreamOption {
				if kind == target {
					return flow.WithStreamAspects(flow.Retry(2, 0))
				}
				return nil
			}
			managedPublicOK(t, flow.ProduceStream(g, "source", "", input, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error { return writer.Send(1) }, option("produce")))
			managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(output), option("tee")))
			managedPublicOK(t, flow.ConsumeStream(g, "sink", "", output, func(*flow.RunCtx, int) error { return nil }, option("consume")))
			if err := g.Run(managedPublicContext(t), flow.Inputs{}); err == nil || !strings.Contains(err.Error(), "write set") {
				t.Fatalf("ordinary Retry on %s = %v", target, err)
			}
		})
	}
}

func TestStreamSugarProducerFullChainLateFailure(t *testing.T) {
	g := managedPublicGraph(t, "sugar-late-failure", flow.WithMaxRunning(1))
	input, output := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("output")
	bodyReturned, release := make(chan struct{}), make(chan struct{})
	late := errors.New("outer producer aspect failed")
	var source flow.Stream[int]
	aspect := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		if err := next(rc); err != nil {
			return err
		}
		var err error
		source, err = flow.Get(rc, input)
		if err != nil {
			return err
		}
		close(bodyReturned)
		if err := rc.WaitStream(func(ctx context.Context) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}); err != nil {
			return err
		}
		return late
	}
	managedPublicOK(t, flow.ProduceStream(g, "source", "", input, func(*flow.RunCtx, *flow.StreamWriter[int]) error { return nil }, flow.WithStreamAspects(aspect)))
	results := make(chan error, 2)
	probe := flow.WithStreamAspects(func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		err := next(rc)
		results <- err
		return err
	})
	managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(output), probe))
	managedPublicOK(t, flow.ConsumeStream(g, "sink", "", output, func(*flow.RunCtx, int) error { return nil }, probe))
	ctx := managedPublicContext(t)
	e := streamAspectsStart(t, ctx, g, flow.Inputs{})
	streamAspectsAwait(t, ctx, bodyReturned)
	select {
	case <-source.Done():
		t.Fatal("source completed before its outer aspect")
	case err := <-results:
		t.Fatalf("downstream completed before source chain: %v", err)
	default:
	}
	close(release)
	if err := e.Wait(); !errors.Is(err, late) {
		t.Fatalf("late producer failure=%v", err)
	}
	for range 2 {
		if err := streamAspectsAwait(t, ctx, results); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("late failure turned into successful EOF: %v", err)
		}
	}
	if got := source.Snapshot(); got.Terminal != flow.StreamFailed || !errors.Is(got.Err, late) {
		t.Fatalf("source terminal=%+v", got)
	}
}

func TestStreamSugarConsumeExplicitStop(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		t.Run(fmt.Sprint(wrapped), func(t *testing.T) {
			g := managedPublicGraph(t, "sugar-stop", flow.WithMaxRunning(1))
			key := pulse.NewKey[flow.Stream[int]]("input")
			var endpoint flow.Stream[int]
			managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(rc *flow.RunCtx, writer *flow.StreamWriter[int]) error {
				var err error
				endpoint, err = flow.Get(rc, key)
				if err != nil {
					return err
				}
				for value := 1; ; value++ {
					err := writer.Send(value)
					if err == fault.ErrStreamStopped {
						return nil
					}
					if err != nil {
						return err
					}
				}
			}, flow.WithBuffer(1)))
			cause := errors.New("business failed")
			var values []int
			managedPublicOK(t, flow.ConsumeStream(g, "sink", "", key, func(_ *flow.RunCtx, value int) error {
				values = append(values, value)
				if value == 2 {
					if wrapped {
						return errors.Join(cause, fault.ErrStreamStopped)
					}
					return fault.ErrStreamStopped
				}
				return nil
			}))
			err := g.Run(managedPublicContext(t), flow.Inputs{})
			got := endpoint.Snapshot()
			if wrapped {
				if !errors.Is(err, cause) || got.Stopped || got.AckedThrough != 1 {
					t.Fatalf("wrapped failure swallowed: err=%v stream=%+v", err, got)
				}
			} else if err != nil || !got.Stopped || got.AckedThrough != 2 || got.InFlight != 0 || got.Terminal != flow.StreamStopped {
				t.Fatalf("explicit stop: err=%v stream=%+v", err, got)
			}
			if !reflect.DeepEqual(values, []int{1, 2}) {
				t.Fatalf("stop processed extra messages: %v", values)
			}
		})
	}
}

func TestStreamSugarTeeStoppedBranchesAndLateSourceFailure(t *testing.T) {
	for _, allStopped := range []bool{false, true} {
		for _, lateFailure := range []bool{false, true} {
			t.Run(fmt.Sprint(allStopped, lateFailure), func(t *testing.T) {
				g := managedPublicGraph(t, "sugar-broadcast-stop", flow.WithMaxRunning(1))
				input, a, b := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("a"), pulse.NewKey[flow.Stream[int]]("b")
				sourceReturned, release, fullSeen := make(chan struct{}), make(chan struct{}), make(chan struct{})
				stopped := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
				cause := errors.New("source failed after branches stopped")
				var source flow.Stream[int]
				sourceAspect := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
					err := next(rc)
					close(sourceReturned)
					if err != nil || !lateFailure {
						return err
					}
					if err := rc.WaitStream(func(ctx context.Context) error {
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}); err != nil {
						return err
					}
					return cause
				}
				managedPublicOK(t, flow.ProduceStream(g, "source", "", input, func(rc *flow.RunCtx, writer *flow.StreamWriter[int]) error {
					var err error
					source, err = flow.Get(rc, input)
					if err != nil {
						return err
					}
					for value := 1; allStopped || value <= 3; value++ {
						if err := writer.Send(value); err != nil {
							return err // 全分支 Stop 后交给 ProduceStream 核验精确信号。
						}
					}
					return nil
				}, flow.WithBuffer(1), flow.WithStreamAspects(sourceAspect)))
				managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(a, b), flow.WithBuffer(1)))
				var values [2][]int
				var endpoints [2]flow.Stream[int]
				for i, key := range flow.Keys(a, b) {
					stop := i == 0 || allStopped
					probe := flow.WithStreamAspects(func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
						err := next(rc)
						endpoints[i], _, _, _ = flow.TryGet(rc, key)
						if stop {
							close(stopped[i])
						}
						return err
					})
					managedPublicOK(t, flow.ConsumeStream(g, fmt.Sprint("sink", i), "", key, func(_ *flow.RunCtx, value int) error {
						values[i] = append(values[i], value)
						if stop {
							return fault.ErrStreamStopped
						}
						if value == 3 {
							close(fullSeen)
						}
						return nil
					}, probe))
				}
				ctx := managedPublicContext(t)
				e := streamAspectsStart(t, ctx, g, flow.Inputs{})
				streamAspectsAwait(t, ctx, stopped[0])
				if allStopped {
					streamAspectsAwait(t, ctx, stopped[1])
				} else {
					streamAspectsAwait(t, ctx, fullSeen)
				}
				streamAspectsAwait(t, ctx, sourceReturned)
				if lateFailure {
					select {
					case <-source.Done():
						t.Fatal("Stop settled source before its complete chain")
					default:
					}
					close(release)
				}
				err := e.Wait()
				if lateFailure && !errors.Is(err, cause) || !lateFailure && err != nil {
					t.Fatalf("broadcast Stop lost source conclusion: %v", err)
				}
				want := [2][]int{{1}, {1, 2, 3}}
				if allStopped {
					want[1] = []int{1}
				}
				if !reflect.DeepEqual(values, want) || source.Snapshot().Stopped != allStopped {
					t.Fatalf("stopped broadcast values=%v source=%+v", values, source.Snapshot())
				}
				for i, endpoint := range endpoints {
					if i == 0 || allStopped {
						if got := endpoint.Snapshot(); !got.Stopped || got.AckedThrough != 1 || got.InFlight != 0 {
							t.Fatalf("Stop confirmed unread branch messages: %+v", got)
						}
					}
				}
				if lateFailure && !errors.Is(source.Snapshot().Err, cause) {
					t.Fatalf("Stop hid late source failure: %+v", source.Snapshot())
				}
			})
		}
	}
}

func TestStreamSugarProducerStopNormalizationRequiresExactError(t *testing.T) {
	for _, mode := range []string{"not-stopped", "wrapped", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			g := managedPublicGraph(t, "sugar-stop-normalization", flow.WithMaxRunning(1))
			key := pulse.NewKey[flow.Stream[int]]("input")
			cause := errors.New("wrapped source failure")
			want := cause
			if mode == "not-stopped" {
				want = fault.ErrStreamStopped
			} else if mode == "canceled" {
				want = context.Canceled
			}
			managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error {
				if mode != "wrapped" {
					return want
				}
				for value := 1; ; value++ {
					if err := writer.Send(value); err != nil {
						return errors.Join(cause, err)
					}
				}
			}))
			managedPublicOK(t, flow.ConsumeStream(g, "sink", "", key, func(*flow.RunCtx, int) error { return fault.ErrStreamStopped }))
			if err := g.Run(managedPublicContext(t), flow.Inputs{}); !errors.Is(err, want) {
				t.Fatalf("source failure was normalized: mode=%s err=%v want=%v", mode, err, want)
			}
		})
	}
}

func TestStreamSugarSourceAndBranchCheckpointConfiguration(t *testing.T) {
	for _, buffer := range []int{1, 3} {
		for _, explicit := range []bool{false, true} {
			t.Run(fmt.Sprint(buffer, explicit), func(t *testing.T) {
				g := managedPublicGraph(t, "sugar-checkpoint", flow.WithMaxRunning(1))
				input, a, b := pulse.NewKey[flow.Stream[int]]("input"), pulse.NewKey[flow.Stream[int]]("a"), pulse.NewKey[flow.Stream[int]]("b")
				managedPublicOK(t, flow.ProduceStream(g, "source", "", input, func(_ *flow.RunCtx, writer *flow.StreamWriter[int]) error {
					if got := writer.Position(); got.Sequence != 0 || got.Cursor != nil {
						return fmt.Errorf("new source position=%+v", got)
					}
					return writer.SendAt(9, "cursor-9")
				}, flow.WithStreamSource("external-log", true), flow.WithBuffer(buffer)))
				opts := []flow.StreamOption{flow.WithBuffer(buffer), flow.WithMessageHandling(flow.WithMessageRetry(2, 0)), flow.WithStreamAspects()}
				if explicit {
					opts = append(opts, flow.WithStreamSource("explicit-transform", false))
				}
				managedPublicOK(t, flow.TeeStream(g, "tee", "", input, flow.Keys(a, b), opts...))
				var values [2][]int
				for i, key := range flow.Keys(a, b) {
					managedPublicOK(t, flow.ConsumeStream(g, fmt.Sprint("sink", i), "", key, func(_ *flow.RunCtx, value int) error { values[i] = append(values[i], value); return nil }))
				}
				hooks := publicCheckpointStreamHooks()
				open := hooks.StreamHooks.Open
				var mu sync.Mutex
				sources := make(map[string]flow.CheckpointStreamSource)
				var appends []flow.CheckpointStreamAppend
				hooks.StreamHooks.Open = func(ctx context.Context, request flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
					mu.Lock()
					sources[request.Key.Name] = request.Source
					mu.Unlock()
					if request.Capacity != buffer {
						return flow.CheckpointStreamRecord{}, fmt.Errorf("capacity=%d want %d", request.Capacity, buffer)
					}
					return open(ctx, request)
				}
				hooks.StreamHooks.Append = func(_ context.Context, record flow.CheckpointStreamAppend) error {
					mu.Lock()
					defer mu.Unlock()
					appends = append(appends, record)
					return nil
				}
				managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}, flow.WithExecCheckpoint("stable-root", hooks)))
				if sources["input"] != (flow.CheckpointStreamSource{ID: "external-log", Resumable: true}) || len(appends) != 1 || appends[0].Cursor != "cursor-9" {
					t.Fatalf("producer source=%v appends=%+v", sources, appends)
				}
				for _, key := range []string{"a", "b"} {
					want := flow.CheckpointStreamSource{ID: "tee/tee/" + key, Resumable: true}
					if explicit {
						want = flow.CheckpointStreamSource{ID: "explicit-transform", Resumable: false}
					}
					if sources[key] != want {
						t.Fatalf("branch %q source=%+v want %+v", key, sources[key], want)
					}
				}
				if !reflect.DeepEqual(values, [2][]int{{9}, {9}}) {
					t.Fatalf("checkpoint broadcast=%v", values)
				}
			})
		}
	}
}

func TestStreamSugarProducerDoesNotInventResumableSource(t *testing.T) {
	g := managedPublicGraph(t, "sugar-no-source")
	key := pulse.NewKey[flow.Stream[int]]("input")
	var called atomic.Int32
	managedPublicOK(t, flow.ProduceStream(g, "source", "", key, func(*flow.RunCtx, *flow.StreamWriter[int]) error { called.Add(1); return nil }))
	managedPublicOK(t, flow.ConsumeStream(g, "sink", "", key, func(*flow.RunCtx, int) error { return nil }))
	err := g.Run(managedPublicContext(t), flow.Inputs{}, flow.WithExecCheckpoint("stable-root", publicCheckpointStreamHooks()))
	if err == nil || !strings.Contains(err.Error(), "WithStreamSource") || called.Load() != 0 {
		t.Fatalf("unspecified source was treated as resumable: err=%v called=%d", err, called.Load())
	}
}
