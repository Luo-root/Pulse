package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
)

func streamAspectsMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func streamAspectsGraph(t *testing.T, opts ...flow.Option) *flow.Graph {
	t.Helper()
	g, err := pulse.New("stream-aspects", "流节点切面", opts...)
	streamAspectsMust(t, err)
	return g
}

func streamAspectsContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func streamAspectsStart(t *testing.T, ctx context.Context, g *flow.Graph, in flow.Inputs, opts ...flow.ExecOption) *flow.Execution {
	t.Helper()
	e, err := g.NewExecution(ctx, in, opts...)
	streamAspectsMust(t, err)
	t.Cleanup(e.Cancel)
	streamAspectsMust(t, e.Start())
	return e
}

func streamAspectsAwait[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("rendezvous did not complete: ", ctx.Err())
		var zero T
		return zero
	}
}

type streamAspectTrace struct {
	mu     sync.Mutex
	events map[string][]string
}

func (s *streamAspectTrace) add(id, event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.events == nil {
		s.events = make(map[string][]string)
	}
	s.events[id] = append(s.events[id], event)
}

func (s *streamAspectTrace) aspect(label string) flow.Aspect {
	return func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		s.add(rc.NodeID(), label+":in")
		err := next(rc)
		s.add(rc.NodeID(), label+":out")
		return err
	}
}

func (s *streamAspectTrace) expect(t *testing.T, id string, want []string) {
	t.Helper()
	s.mu.Lock()
	got := append([]string(nil), s.events[id]...)
	s.mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s events = %v, want %v", id, got, want)
	}
}

// 三糖与普通节点共用顺序及生命周期；选项可跨节点复用，调用方切片不再控制定义。
func TestStreamAspectsOrderAndScope(t *testing.T) {
	for _, layer := range []string{"none", "graph", "execution", "both"} {
		t.Run(layer, func(t *testing.T) {
			var trace streamAspectTrace
			observer := flow.ObserverFunc{
				GraphStarted:  func(flow.Site) { trace.add("graph", "started") },
				GraphFinished: func(flow.Site, flow.NodeFinishReason, error) { trace.add("graph", "finished") },
				Waiting:       func(_ flow.Site, id string) { trace.add(id, "waiting") },
				Running:       func(_ flow.Site, id string) { trace.add(id, "running") },
				Finished:      func(_ flow.Site, id string, _ flow.NodeFinishReason, _ error) { trace.add(id, "finished") },
			}
			graphOpts := []flow.Option{flow.WithObserver(observer)}
			var execOpts []flow.ExecOption
			var outer []string
			if layer == "graph" || layer == "both" {
				graphOpts = append(graphOpts, flow.WithAspects(trace.aspect("graph")))
				outer = append(outer, "graph")
			}
			if layer == "execution" || layer == "both" {
				execOpts = append(execOpts, flow.WithExecAspects(trace.aspect("execution")))
				outer = append(outer, "execution")
			}
			ctx := streamAspectsContext(t)
			g := streamAspectsGraph(t, graphOpts...)
			src, a, b := pulse.NewKey[<-chan int]("src"), pulse.NewKey[<-chan int]("a"), pulse.NewKey[<-chan int]("b")
			caller := []flow.Aspect{trace.aspect("local-1"), trace.aspect("local-2")}
			local := flow.WithStreamAspects(caller...)
			caller[0] = trace.aspect("changed-before-assembly")
			deadline := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
				limit, ok := rc.Context().Deadline()
				hostLimit, _ := ctx.Deadline()
				if !ok || !limit.Before(hostLimit) {
					return fmt.Errorf("%s has no local timeout context", rc.NodeID())
				}
				return next(rc)
			}
			opts := []flow.StreamOption{nil, flow.WithStreamAspects(), local,
				flow.WithStreamAspects(trace.aspect("local-3"), flow.Timeout(2*time.Second), deadline)}
			streamAspectsMust(t, flow.Produce(g, "produce", "", src, func(rc *flow.RunCtx, send func(int) error) error {
				trace.add(rc.NodeID(), "body")
				ch, err := flow.Get(rc, src)
				if err != nil || cap(ch) != 2 {
					return fmt.Errorf("Produce buffer = %d / %v, want 2 / nil", cap(ch), err)
				}
				return send(7)
			}, append(opts, flow.WithBuffer(2))...))
			streamAspectsMust(t, flow.Tee(g, "tee", "", src, flow.Keys(a, b), append([]flow.StreamOption{flow.WithBuffer(3)}, opts...)...))
			var got [2][]int
			streamAspectsMust(t, flow.Consume(g, "consume", "", a, func(rc *flow.RunCtx, v int) error {
				trace.add(rc.NodeID(), "body")
				ch, err := flow.Get(rc, a)
				if err != nil || cap(ch) != 3 {
					return fmt.Errorf("Tee buffer = %d / %v, want 3 / nil", cap(ch), err)
				}
				got[0] = append(got[0], v)
				return nil
			}, opts...))
			streamAspectsMust(t, flow.Consume(g, "other", "", b, func(rc *flow.RunCtx, v int) error {
				trace.add(rc.NodeID(), "body")
				got[1] = append(got[1], v)
				return nil
			}))
			streamAspectsMust(t, g.Add(pulse.NewNode("ordinary", "", nil, nil, func(rc *flow.RunCtx) error {
				trace.add(rc.NodeID(), "body")
				return nil
			}, trace.aspect("local-1"), trace.aspect("local-2"), trace.aspect("local-3"))))
			caller[1] = trace.aspect("changed-after-assembly")
			opts[2] = flow.WithStreamAspects(trace.aspect("changed-option-list"))
			e := streamAspectsStart(t, ctx, g, flow.Inputs{}, execOpts...)
			streamAspectsMust(t, e.Wait())
			if want := [2][]int{{7}, {7}}; !reflect.DeepEqual(got, want) {
				t.Fatalf("broadcast = %v, want %v", got, want)
			}
			for _, id := range []string{"produce", "tee", "consume", "other", "ordinary"} {
				labels := append([]string(nil), outer...)
				if id != "other" {
					labels = append(labels, "local-1", "local-2", "local-3")
				}
				var want []string
				for _, label := range labels {
					want = append(want, label+":in")
				}
				want = append(want, "waiting", "running")
				if id != "tee" {
					want = append(want, "body")
				}
				for i := len(labels) - 1; i >= 0; i-- {
					want = append(want, labels[i]+":out")
				}
				trace.expect(t, id, append(want, "finished"))
			}
			trace.expect(t, "graph", []string{"started", "finished"})
		})
	}
}

func TestStreamAspectsEmptyOptions(t *testing.T) {
	var empty []flow.Aspect
	for name, opts := range map[string][]flow.StreamOption{
		"omitted": nil, "nil": {nil}, "empty": {flow.WithStreamAspects()},
		"nil-slice": {flow.WithStreamAspects(empty...)}, "nonpositive-buffer": {flow.WithBuffer(0), flow.WithBuffer(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			g := streamAspectsGraph(t)
			src, out := pulse.NewKey[<-chan int]("src"), pulse.NewKey[<-chan int]("out")
			streamAspectsMust(t, flow.Produce(g, "produce", "", src, func(_ *flow.RunCtx, send func(int) error) error { return send(7) }, opts...))
			streamAspectsMust(t, flow.Tee(g, "tee", "", src, flow.Keys(out), opts...))
			var got []int
			streamAspectsMust(t, flow.Consume(g, "consume", "", out, func(_ *flow.RunCtx, v int) error { got = append(got, v); return nil }, opts...))
			streamAspectsMust(t, streamAspectsStart(t, streamAspectsContext(t), g, flow.Inputs{}).Wait())
			if !reflect.DeepEqual(got, []int{7}) {
				t.Fatalf("values = %v, want [7]", got)
			}
		})
	}
}

func TestStreamAspectsConsumeRejectsBufferAtomically(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			g := streamAspectsGraph(t)
			in := pulse.NewKey[<-chan int]("in")
			streamAspectsMust(t, g.DeclareInput(pulse.NewPort(in)))
			before := g.Topology()
			var calls atomic.Int32
			local := flow.WithStreamAspects(func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error { calls.Add(1); return next(rc) })
			opts := []flow.StreamOption{local, flow.WithBuffer(4), flow.WithBuffer(0)}
			if reverse {
				opts = []flow.StreamOption{flow.WithBuffer(4), local}
			}
			err := flow.Consume(g, "consume", "", in, func(*flow.RunCtx, int) error { return nil }, opts...)
			if err == nil || !strings.Contains(err.Error(), `Consume "consume"`) || !strings.Contains(err.Error(), "WithBuffer(4)") {
				t.Fatalf("Consume = %v, want named buffer rejection", err)
			}
			if !reflect.DeepEqual(g.Topology(), before) || calls.Load() != 0 {
				t.Fatal("rejected assembly changed the definition or invoked an aspect")
			}
			// 原 ID 仍可用，输入声明也保持原样。
			streamAspectsMust(t, flow.Consume(g, "consume", "", in, func(*flow.RunCtx, int) error { return nil }, local))
			ch := make(chan int)
			close(ch)
			var inputs flow.Inputs
			streamAspectsMust(t, flow.Seed(&inputs, in, (<-chan int)(ch)))
			streamAspectsMust(t, streamAspectsStart(t, streamAspectsContext(t), g, inputs).Wait())
			if calls.Load() != 1 {
				t.Fatalf("successful assembly aspect calls = %d, want 1", calls.Load())
			}
		})
	}
}

// 不靠调度 sleep：源没有接收者或输入没有数据，必须由本地 deadline 解除真实阻塞。
func TestStreamAspectsTimeoutCancelsManagedIO(t *testing.T) {
	for _, mode := range []string{"Produce/send", "Consume/receive", "Consume/input", "Tee/receive", "Tee/send", "Tee/input"} {
		t.Run(mode, func(t *testing.T) {
			ctx := streamAspectsContext(t)
			g := streamAspectsGraph(t)
			in, out := pulse.NewKey[<-chan int]("in"), pulse.NewKey[<-chan int]("out")
			var inputs flow.Inputs
			innerResult := make(chan error, 1)
			probe := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
				err := next(rc)
				innerResult <- err
				return err
			}
			opts := flow.WithStreamAspects(flow.Timeout(50*time.Millisecond), probe)
			var callbacks atomic.Int32
			src := make(chan int, 1)
			if mode == "Tee/send" {
				src <- 7
				close(src)
			}
			if strings.HasSuffix(mode, "/input") {
				streamAspectsMust(t, g.Add(pulse.NewNode("late", "", nil, flow.Provides(in), func(rc *flow.RunCtx) error {
					<-rc.Context().Done()
					return rc.Context().Err()
				})))
			} else if !strings.HasPrefix(mode, "Produce/") {
				streamAspectsMust(t, g.DeclareInput(pulse.NewPort(in)))
				streamAspectsMust(t, flow.Seed(&inputs, in, (<-chan int)(src)))
			}
			target := strings.Split(mode, "/")[0]
			switch target {
			case "Produce":
				streamAspectsMust(t, flow.Produce(g, target, "", out, func(_ *flow.RunCtx, send func(int) error) error {
					callbacks.Add(1)
					return send(7)
				}, opts))
			case "Consume":
				streamAspectsMust(t, flow.Consume(g, target, "", in, func(*flow.RunCtx, int) error { callbacks.Add(1); return nil }, opts))
			case "Tee":
				streamAspectsMust(t, flow.Tee(g, target, "", in, flow.Keys(out), opts))
			}
			if target != "Consume" {
				// 真正 Requires 出口，但不从 channel 接收，发送必须被超时唤醒。
				streamAspectsMust(t, g.Add(pulse.NewNode("reader", "", flow.Requires(out), nil, func(rc *flow.RunCtx) error {
					<-rc.Context().Done()
					return rc.Context().Err()
				})))
			}
			e := streamAspectsStart(t, ctx, g, inputs)
			err := e.Wait()
			if err == nil || errors.Is(err, fault.ErrSkipped) || ctx.Err() != nil {
				t.Fatalf("Wait = %v, host = %v; want local timeout failure", err, ctx.Err())
			}
			if innerErr := streamAspectsAwait(t, ctx, innerResult); !errors.Is(innerErr, context.DeadlineExceeded) {
				t.Fatalf("managed operation = %v, want deadline exceeded", innerErr)
			}
			for _, node := range e.Snapshot().Nodes {
				if node.ID == target && (node.Status == flow.NodeStatusCompleted || node.Status == flow.NodeStatusSkipped) {
					t.Fatalf("truncated stream was reported as %s", node.Status)
				}
			}
			if target == "Produce" && callbacks.Load() != 1 {
				t.Fatalf("producer did not enter its send: %d", callbacks.Load())
			}
			if target == "Consume" && callbacks.Load() != 0 {
				t.Fatalf("empty or pending input invoked callback: %d", callbacks.Load())
			}
			if mode == "Tee/send" && len(src) != 0 {
				t.Fatal("Tee did not consume the value before its blocked send")
			}
		})
	}
}

// 先会合到内层确实收到取消，再用释放门控制退出；Wait 与 Finished 均必须等这个门。
func TestStreamAspectsTimeoutWaitsForInnerExit(t *testing.T) {
	for _, kind := range []string{"Produce", "Consume", "Tee"} {
		t.Run(kind, func(t *testing.T) {
			ctx := streamAspectsContext(t)
			entered, canceled, exited, release := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			var earlyFinish atomic.Bool
			g := streamAspectsGraph(t, flow.WithObserver(flow.ObserverFunc{
				Finished: func(_ flow.Site, id string, _ flow.NodeFinishReason, _ error) {
					if id == "target" {
						select {
						case <-exited:
						default:
							earlyFinish.Store(true)
						}
					}
				},
			}))
			hold := func(rc *flow.RunCtx) error {
				close(entered)
				<-rc.Context().Done()
				close(canceled)
				<-release
				close(exited)
				return nil // 即使内层在取消后返回 nil，Timeout 仍须保留失败。
			}
			in, out := pulse.NewKey[<-chan int]("in"), pulse.NewKey[<-chan int]("out")
			var inputs flow.Inputs
			if kind != "Produce" {
				streamAspectsMust(t, g.DeclareInput(pulse.NewPort(in)))
				src := make(chan int, 1)
				if kind == "Consume" {
					src <- 7
					close(src)
				}
				streamAspectsMust(t, flow.Seed(&inputs, in, (<-chan int)(src)))
			}
			opts := flow.WithStreamAspects(flow.Timeout(50 * time.Millisecond))
			switch kind {
			case "Produce":
				streamAspectsMust(t, flow.Produce(g, "target", "", out, func(rc *flow.RunCtx, _ func(int) error) error { return hold(rc) }, opts))
			case "Consume":
				streamAspectsMust(t, flow.Consume(g, "target", "", in, func(rc *flow.RunCtx, _ int) error { return hold(rc) }, opts))
			case "Tee":
				// Tee 无业务回调；同一链中的内层包装控制其退出。
				probe := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
					close(entered)
					_ = next(rc)
					close(canceled)
					<-release
					close(exited)
					return nil // 包装在观察取消后自行收尾，也不能把超时改成成功。
				}
				streamAspectsMust(t, flow.Tee(g, "target", "", in, flow.Keys(out), opts, flow.WithStreamAspects(probe)))
			}
			if kind != "Consume" {
				streamAspectsMust(t, flow.Consume(g, "sink", "", out, func(*flow.RunCtx, int) error { return nil }))
			}
			e := streamAspectsStart(t, ctx, g, inputs)
			done := make(chan error, 1)
			go func() { done <- e.Wait() }()
			streamAspectsAwait(t, ctx, entered)
			streamAspectsAwait(t, ctx, canceled)
			select {
			case err := <-done:
				t.Fatalf("Wait returned before inner exit: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			unblock()
			if err := streamAspectsAwait(t, ctx, done); err == nil || errors.Is(err, fault.ErrSkipped) || ctx.Err() != nil {
				t.Fatalf("Wait = %v, host = %v; want local timeout failure", err, ctx.Err())
			}
			streamAspectsAwait(t, ctx, exited)
			if earlyFinish.Load() {
				t.Fatal("node finished before its inner work exited")
			}
		})
	}
}

func TestStreamAspectsProducerRetryStillRejected(t *testing.T) {
	for _, kind := range []string{"Produce", "Tee"} {
		t.Run(kind, func(t *testing.T) {
			ctx := streamAspectsContext(t)
			g := streamAspectsGraph(t)
			in, out := pulse.NewKey[<-chan int]("in"), pulse.NewKey[<-chan int]("out")
			var inputs flow.Inputs
			var callbacks atomic.Int32
			var attempts atomic.Int32
			probe := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error { attempts.Add(1); return next(rc) }
			opts := flow.WithStreamAspects(flow.Retry(2, 0), probe)
			src := make(chan int, 1)
			src <- 7
			close(src)
			if kind == "Produce" {
				streamAspectsMust(t, flow.Produce(g, "target", "", out, func(_ *flow.RunCtx, send func(int) error) error { callbacks.Add(1); return send(7) }, opts))
			} else {
				streamAspectsMust(t, g.DeclareInput(pulse.NewPort(in)))
				streamAspectsMust(t, flow.Seed(&inputs, in, (<-chan int)(src)))
				streamAspectsMust(t, flow.Tee(g, "target", "", in, flow.Keys(out), opts))
			}
			streamAspectsMust(t, flow.Consume(g, "sink", "", out, func(*flow.RunCtx, int) error { callbacks.Add(1); return nil }))
			err := streamAspectsStart(t, ctx, g, inputs).Wait()
			for _, text := range []string{"per-attempt write set", `"target"`, `"out"`, "WithStreamAspects"} {
				if err == nil || !strings.Contains(err.Error(), text) {
					t.Fatalf("Wait = %v, want %q in staging rejection", err, text)
				}
			}
			if ctx.Err() != nil || callbacks.Load() != 0 || attempts.Load() != 2 || len(src) != 1 {
				t.Fatalf("host=%v callbacks=%d attempts=%d input=%d; staging guard did not fail before I/O", ctx.Err(), callbacks.Load(), attempts.Load(), len(src))
			}
		})
	}
}

// 业务体或内层包装已明确看到 deadline 后返回 nil，Timeout 仍须保留失败。
// 重复增加覆盖双就绪分支的机会，不作调度顺序保证；不靠 sleep 安排取消与返回。
func TestStreamAspectsTimeoutRejectsExpiredNil(t *testing.T) {
	for _, kind := range []string{"Produce", "Consume", "Tee"} {
		t.Run(kind, func(t *testing.T) {
			ctx := streamAspectsContext(t)
			for trial := 0; trial < 32; trial++ {
				g := streamAspectsGraph(t)
				in, out := pulse.NewKey[<-chan int]("in"), pulse.NewKey[<-chan int]("out")
				var seenDeadline atomic.Bool
				var bodyCalls atomic.Int32
				observe := func(rc *flow.RunCtx) error {
					<-rc.Context().Done()
					seenDeadline.Store(rc.Context().Err() == context.DeadlineExceeded)
					return nil
				}
				aspects := []flow.Aspect{flow.Timeout(10 * time.Millisecond)}
				if kind != "Produce" {
					// Consume 的循环、Tee 的接收本来会返回取消；包装可以自行收尾成 nil。
					aspects = append(aspects, func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
						if err := next(rc); !errors.Is(err, context.DeadlineExceeded) {
							return fmt.Errorf("managed body returned %v, want deadline exceeded", err)
						}
						return observe(rc)
					})
				}
				opts := flow.WithStreamAspects(aspects...)
				var inputs flow.Inputs
				if kind != "Produce" {
					streamAspectsMust(t, g.DeclareInput(pulse.NewPort(in)))
					src := make(chan int, 1)
					if kind == "Consume" {
						src <- 7
						close(src)
					}
					streamAspectsMust(t, flow.Seed(&inputs, in, (<-chan int)(src)))
				}
				switch kind {
				case "Produce":
					streamAspectsMust(t, flow.Produce(g, "target", "", out, func(rc *flow.RunCtx, _ func(int) error) error {
						bodyCalls.Add(1)
						return observe(rc)
					}, opts))
				case "Consume":
					streamAspectsMust(t, flow.Consume(g, "target", "", in, func(rc *flow.RunCtx, _ int) error {
						bodyCalls.Add(1)
						return observe(rc)
					}, opts))
				case "Tee":
					streamAspectsMust(t, flow.Tee(g, "target", "", in, flow.Keys(out), opts))
				}
				if kind != "Consume" {
					streamAspectsMust(t, flow.Consume(g, "sink", "", out, func(*flow.RunCtx, int) error { return nil }))
				}
				e := streamAspectsStart(t, ctx, g, inputs)
				err := e.Wait()
				if !seenDeadline.Load() || ctx.Err() != nil || (kind != "Tee" && bodyCalls.Load() != 1) {
					t.Fatalf("trial %d: local deadline observed=%v host=%v body calls=%d", trial, seenDeadline.Load(), ctx.Err(), bodyCalls.Load())
				}
				if err == nil || errors.Is(err, fault.ErrSkipped) {
					t.Fatalf("trial %d: inner observed deadline and returned nil, but Wait = %v; snapshot=%+v", trial, err, e.Snapshot().Nodes)
				}
			}
		})
	}
}
