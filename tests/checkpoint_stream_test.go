package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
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

func publicCheckpointStreamHooks() flow.CheckpointHooks {
	var mu sync.Mutex
	sequence := 0
	attempts, failed := make(map[flow.CheckpointAttemptRequest]flow.CheckpointAttempt), make(map[string]bool)
	return flow.CheckpointHooks{
		OpenAttempt: func(_ context.Context, request flow.CheckpointAttemptRequest) (flow.CheckpointAttempt, error) {
			mu.Lock()
			defer mu.Unlock()
			request.Site.Execution = ""
			attempt := attempts[request]
			if attempt.Scope != "" && !failed[attempt.Scope] {
				return attempt, nil
			}
			if attempt.Index == request.Limit {
				attempt.Exhausted = true
				return attempt, nil
			}
			sequence++
			attempt = flow.CheckpointAttempt{Scope: fmt.Sprintf("public-attempt-%d", sequence), Index: attempt.Index + 1}
			attempts[request] = attempt
			return attempt, nil
		},
		FailAttempt: func(_ context.Context, scope string) error {
			mu.Lock()
			defer mu.Unlock()
			failed[scope] = true
			return nil
		},
		OpenChild: func(context.Context, flow.CheckpointChild) ([]flow.NodeCheckpoint, error) { return nil, nil },
		Commit:    func(context.Context, flow.CheckpointCommit) error { return nil },
		StreamHooks: &flow.CheckpointStreamHooks{
			Open: func(_ context.Context, request flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
				return flow.CheckpointStreamRecord{Stream: flow.CheckpointStreamDescriptor{
					ID:    flow.CheckpointStreamID{Scope: request.Scope, NodeID: request.NodeID, Key: request.Key.Name, Group: request.Group, Generation: 1},
					Graph: request.Site.Graph, Path: request.Site.Path, Attempt: request.Attempt, Element: request.Key.Element,
					Source: request.Source, Capacity: request.Capacity,
				}}, nil
			},
			Append: func(context.Context, flow.CheckpointStreamAppend) error { return nil },
			Commit: func(context.Context, flow.CheckpointMessageCommit) error { return nil },
			OpenMessage: func(_ context.Context, request flow.CheckpointMessageAttemptRequest) (flow.CheckpointMessageAttempt, error) {
				return flow.CheckpointMessageAttempt{Attempt: flow.CheckpointAttempt{Scope: request.Attempt + "/message", Index: 1}}, nil
			},
			FailMessage: func(context.Context, string) error { return nil },
			Finish:      func(context.Context, flow.CheckpointStreamFinish) error { return nil },
		},
	}
}

func TestCheckpointStreamDeclarationIdentity(t *testing.T) {
	type pointerEnvelope struct{ *flow.Stream[int] }
	type valueEnvelope struct{ flow.Stream[int] }
	type alias = flow.Stream[int]
	checkCheckpointAggregateDeclaration[pointerEnvelope](t)
	checkCheckpointAggregateDeclaration[valueEnvelope](t)
	checkCheckpointAggregateDeclaration[*flow.Stream[int]](t)

	g := managedPublicGraph(t, "stream-alias")
	key := pulse.NewKey[alias]("stream")
	managedPublicOK(t, g.DeclareInput(pulse.NewPort(key)))
	if got := g.CheckpointPorts()[0].Key.Element; got != reflect.TypeFor[int]() {
		t.Fatalf("Stream alias element = %v, want int", got)
	}
	hooks := publicCheckpointStreamHooks()
	hooks.StreamHooks = nil
	e, err := g.NewExecution(t.Context(), flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
	managedPublicOK(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), "requires complete StreamHooks") {
		t.Fatalf("Start = %v, want missing stream hooks", err)
	}
}

func checkCheckpointAggregateDeclaration[T any](t *testing.T) {
	t.Helper()
	child := managedPublicGraph(t, "child")
	key := pulse.NewKey[T]("envelope")
	managedPublicOK(t, child.DeclareInput(pulse.NewPort(key)))
	managedPublicOK(t, child.Add(pulse.NewNode("reader", "", flow.Requires(key), nil, nil)))
	root := managedPublicGraph(t, "root")
	managedPublicOK(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.FixSkip(key)}, child))
	if got := root.CheckpointPorts()[0].Key.Element; got != nil {
		t.Fatalf("port of %v has stream element %v", reflect.TypeFor[T](), got)
	}
	if got := root.CheckpointNodes()[1].Requires[0].Element; got != nil {
		t.Fatalf("node input of %v has stream element %v", reflect.TypeFor[T](), got)
	}
	var started bool
	e, err := root.NewExecution(t.Context(), flow.Inputs{}, flow.WithExecCheckpoint("root", publicCheckpointStreamHooks()),
		flow.WithExecObserver(flow.ObserverFunc{GraphStarted: func(flow.Site) { started = true }}))
	managedPublicOK(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), `"envelope"`) || !strings.Contains(err.Error(), "stream endpoint") {
		t.Fatalf("Start for %v = %v, want key-specific rejection", reflect.TypeFor[T](), err)
	}
	if started || !errors.Is(e.Wait(), fault.ErrGraphNotStarted) {
		t.Fatal("rejected execution started")
	}
	managedPublicOK(t, root.Add(pulse.NewNode("after-root", "", nil, nil, nil)))
	managedPublicOK(t, child.Add(pulse.NewNode("after-child", "", nil, nil, nil)))
	other := managedPublicGraph(t, "other")
	managedPublicOK(t, other.Add(pulse.NewNode("unrelated", "", nil, nil, nil)))
	managedPublicOK(t, other.Validate().Err())
}

func TestCheckpointRejectsEndpointHiddenInInterface(t *testing.T) {
	g := managedPublicGraph(t, "hidden-stream")
	key := pulse.NewKey[any]("envelope")
	managedPublicOK(t, g.DeclareInput(pulse.NewPort(key)))
	var inputs flow.Inputs
	managedPublicOK(t, flow.Seed(&inputs, key, any(struct{ Value any }{Value: flow.Stream[int]{}})))
	e, err := g.NewExecution(t.Context(), inputs, flow.WithExecCheckpoint("root", publicCheckpointStreamHooks()))
	managedPublicOK(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), `"envelope"`) || !strings.Contains(err.Error(), "stream endpoint") {
		t.Fatalf("Start = %v, want hidden endpoint rejection", err)
	}
}

func TestCheckpointFourHooksStillSupportOrdinaryNodes(t *testing.T) {
	g := managedPublicGraph(t, "ordinary-checkpoint")
	key := pulse.NewKey[int]("result")
	managedPublicOK(t, g.Add(pulse.NewNode("source", "旧四钩子继续合法", nil, flow.Provides(key), func(rc *flow.RunCtx) error { return flow.Set(rc, key, 42) })))
	managedPublicOK(t, g.DeclareOutput(pulse.NewPort(key)))
	hooks := publicCheckpointStreamHooks()
	hooks.StreamHooks = nil
	e, err := g.NewExecution(managedPublicContext(t), flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	managedPublicOK(t, e.Wait())
	value, state, err := flow.ReadOutput(e, key)
	managedPublicOK(t, err)
	if value != 42 || state != flow.SlotStateReady {
		t.Fatalf("ordinary checkpoint output=%d", value)
	}
}

func TestCheckpointActiveSourceContinuesFromPublicPosition(t *testing.T) {
	g := managedPublicGraph(t, "resume-source", flow.WithMaxRunning(1))
	key := pulse.NewKey[flow.Stream[int]]("stream")
	var values []int
	managedPublicOK(t, g.Add(pulse.NewNode("source", "按持久游标续读", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		writer, err := flow.OpenStream(rc, key, flow.WithBuffer(2), flow.WithStreamSource("number-log", true))
		if err != nil {
			return err
		}
		position := writer.Position()
		if position.Sequence != 2 || position.Cursor != 2 {
			return fmt.Errorf("lost resume position: %+v", position)
		}
		return writer.SendAt(30, 3)
	})))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "跳过已确认前缀，收到尾部与新消息", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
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
			values = append(values, delivery.Value)
			if err := delivery.Ack(); err != nil {
				return err
			}
		}
	})))
	hooks := publicCheckpointStreamHooks()
	open := hooks.StreamHooks.Open
	hooks.StreamHooks.Open = func(ctx context.Context, request flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
		record, err := open(ctx, request)
		if err != nil {
			return record, err
		}
		record.Stream.ID.Generation = 7
		record.Resumed, record.LastSequence, record.AckedThrough, record.Cursor = true, 2, 1, 2
		record.Pending = []flow.CheckpointStreamMessage{{Sequence: 2, Value: 20}}
		return record, nil
	}
	var mu sync.Mutex
	var appends []flow.CheckpointStreamAppend
	hooks.StreamHooks.Append = func(_ context.Context, record flow.CheckpointStreamAppend) error {
		mu.Lock()
		defer mu.Unlock()
		appends = append(appends, record)
		return nil
	}
	managedPublicOK(t, g.Run(managedPublicContext(t), flow.Inputs{}, flow.WithExecCheckpoint("stable-root", hooks)))
	if !reflect.DeepEqual(values, []int{20, 30}) || len(appends) != 1 || appends[0].Message.Sequence != 3 || appends[0].Cursor != 3 || appends[0].Stream.Generation != 7 {
		t.Fatalf("resume rewound stream: values=%v appends=%+v", values, appends)
	}
}

func TestCheckpointManagedIORejectsOrdinaryRetryFrame(t *testing.T) {
	g := managedPublicGraph(t, "retry-stream")
	key := pulse.NewKey[flow.Stream[int]]("stream")
	managedPublicOK(t, g.Add(pulse.NewNode("source", "普通 Retry 不能换流", nil, flow.Provides(key), func(rc *flow.RunCtx) error {
		writer, err := flow.OpenStream(rc, key, flow.WithStreamSource("source", true))
		if err != nil {
			return err
		}
		return writer.Send(1)
	}, flow.Retry(2, 0))))
	managedPublicOK(t, g.Add(pulse.NewNode("sink", "读取", flow.Requires(key), nil, func(rc *flow.RunCtx) error {
		stream, err := flow.Get(rc, key)
		if err != nil {
			return err
		}
		_, err = stream.Receive(rc)
		return err
	})))
	hooks := publicCheckpointStreamHooks()
	var opens atomic.Int32
	open := hooks.StreamHooks.Open
	hooks.StreamHooks.Open = func(ctx context.Context, request flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
		opens.Add(1)
		return open(ctx, request)
	}
	err := g.Run(managedPublicContext(t), flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
	if err == nil || !strings.Contains(err.Error(), "Retry") || opens.Load() != 0 {
		t.Fatalf("ordinary retry published a stream: err=%v opens=%d", err, opens.Load())
	}
}

func TestCheckpointSubRecoveryKeepsLiveOutputSource(t *testing.T) {
	for _, tc := range []struct {
		name             string
		confirmedFailure bool
		skipSource       bool
		relay            string
	}{
		{name: "child-fails"},
		{name: "confirmed-failure", confirmedFailure: true},
		{name: "confirmed-failure-with-skipped-source", confirmedFailure: true, skipSource: true},
		{name: "nested-confirmed-failure", confirmedFailure: true, relay: "plain"},
		{name: "nested-with-skipped-source", confirmedFailure: true, skipSource: true, relay: "plain"},
		{name: "nested-with-node-aspect", confirmedFailure: true, skipSource: true, relay: "node-aspect"},
		{name: "nested-with-inherited-aspect", confirmedFailure: true, skipSource: true, relay: "inherited-aspect"},
		{name: "nested-with-legacy-hook", confirmedFailure: true, skipSource: true, relay: "legacy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCheckpointSubLiveOutputSource(t, tc.confirmedFailure, tc.skipSource, tc.relay)
		})
	}
}

func testCheckpointSubLiveOutputSource(t *testing.T, confirmedFailure, skipSource bool, relay string) {
	t.Helper()
	root := managedPublicGraph(t, "root")
	child := managedPublicGraph(t, "child")
	source := pulse.NewKey[flow.Stream[int]]("source")
	port := pulse.NewKey[flow.Stream[int]]("port")
	out := pulse.NewKey[flow.Stream[int]]("out")
	childOutput := pulse.NewKey[flow.Stream[int]]("child-output")
	managedPublicOK(t, child.DeclareInput(pulse.NewPort(port)))
	childOut := port
	transparent := relay == "" || relay == "plain"
	if relay != "" {
		// 同一份定义在不同位置中转，两次各自重命名入口和出口。
		passthrough := managedPublicGraph(t, "passthrough")
		inner := pulse.NewKey[flow.Stream[int]]("inside")
		between := pulse.NewKey[flow.Stream[int]]("between")
		childOut = pulse.NewKey[flow.Stream[int]]("relayed")
		managedPublicOK(t, passthrough.DeclareInput(pulse.NewPort(inner)))
		managedPublicOK(t, passthrough.DeclareOutput(pulse.NewPort(inner)))
		var aspects []flow.Aspect
		if relay == "node-aspect" {
			aspects = append(aspects, func(rc *flow.RunCtx, _ func(*flow.RunCtx) error) error {
				return flow.Skip(rc, childOut)
			})
		}
		managedPublicOK(t, flow.Sub(child, "first", "", []flow.SubBind{flow.In(port, inner), flow.Out(inner, between)}, passthrough))
		managedPublicOK(t, flow.Sub(child, "second", "", []flow.SubBind{flow.In(between, inner), flow.Out(inner, childOut)}, passthrough, aspects...))
	}
	managedPublicOK(t, child.DeclareOutput(pulse.NewPort(childOut)))
	managedPublicOK(t, root.DeclareOutput(pulse.NewPort(out)))
	binds := []flow.SubBind{flow.In(source, port), flow.Out(childOut, out)}
	provides := flow.Provides[flow.Stream[int]]()
	if confirmedFailure {
		// 已确认失败时子图不启动，只有透传出口有父侧来源。
		managedPublicOK(t, child.DeclareOutput(pulse.NewPort(childOutput)))
		managedPublicOK(t, root.DeclareOutput(pulse.NewPort(childOutput)))
		binds = append(binds, flow.Out(childOutput, childOutput))
		provides = flow.Provides(childOutput)
	}
	childErr := errors.New("optional child failed")
	childRuns := 0
	managedPublicOK(t, child.Add(pulse.NewNode("optional", "", nil, provides, func(*flow.RunCtx) error {
		childRuns++
		return childErr
	})))

	release := make(chan struct{})
	managedPublicOK(t, root.Add(pulse.NewNode("source", "", nil, flow.Provides(source), func(rc *flow.RunCtx) error {
		select {
		case <-release:
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
		if skipSource {
			return flow.Skip(rc, source)
		}
		writer, err := flow.OpenStream(rc, source, flow.WithStreamSource("source", true))
		if err != nil {
			return err
		}
		return writer.Send(42)
	})))
	recoverChild := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		err := next(rc)
		if confirmedFailure {
			if _, ok := err.(*fault.CheckpointScopeFailure); !ok {
				return fmt.Errorf("mount returned %v, want confirmed child failure", err)
			}
		} else if err != childErr {
			return err
		}
		if !transparent {
			// 先在待到达的出口上验证未绑定，再放行真实来源的 Skip。
			skipErr := flow.Skip(rc, out)
			close(release)
			return skipErr
		}
		// 上游仍未打开，挂载切面也不能另开端点或将已绑定的出口写成 skipped。
		_, openErr := flow.OpenStream(rc, out, flow.WithStreamSource("alias", true))
		skipErr := flow.Skip(rc, out)
		retryErr := flow.Retry(1, 0)(rc, func(attempt *flow.RunCtx) error {
			return flow.Set(attempt, out, flow.Stream[int]{})
		})
		close(release)
		if !errors.Is(openErr, fault.ErrConflict) || !errors.Is(skipErr, fault.ErrConflict) || !errors.Is(retryErr, fault.ErrConflict) {
			return fmt.Errorf("writes to bound stream: OpenStream=%v Skip=%v Retry Set=%v, want ErrConflict", openErr, skipErr, retryErr)
		}
		return nil
	}
	managedPublicOK(t, flow.Sub(root, "mount", "", binds, child, recoverChild))
	hooks := publicCheckpointStreamHooks()
	if confirmedFailure {
		hooks.OpenChild = func(_ context.Context, req flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
			if req.Site.Path != "mount" {
				return nil, fmt.Errorf("unexpected checkpoint open for %s", req.Site.Path)
			}
			if relay != "" && relay != "legacy" {
				return nil, req.ScopeFailureWithNestedPassThrough()
			}
			return nil, &fault.CheckpointScopeFailure{Scope: req.Attempt}
		}
	}
	var opens atomic.Int32
	open := hooks.StreamHooks.Open
	hooks.StreamHooks.Open = func(ctx context.Context, req flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
		opens.Add(1)
		return open(ctx, req)
	}
	var mountOutput, mountChildOutput flow.CheckpointOutput
	hooks.Commit = func(_ context.Context, commit flow.CheckpointCommit) error {
		if commit.Node.NodeID == "mount" {
			for _, output := range commit.Node.Outputs {
				switch output.Key.Name {
				case out.Name():
					mountOutput = output
				case childOutput.Name():
					mountChildOutput = output
				}
			}
		}
		return nil
	}
	ctx := managedPublicContext(t)
	opts := []flow.ExecOption{flow.WithExecCheckpoint("root", hooks)}
	if relay == "inherited-aspect" {
		opts = append(opts, flow.WithExecAspects(func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
			if rc.NodeID() == "second" {
				return flow.Skip(rc, childOut)
			}
			return next(rc)
		}))
	}
	e, err := root.NewExecution(ctx, flow.Inputs{}, opts...)
	managedPublicOK(t, err)
	defer e.Cancel()
	sub, err := flow.SubscribeStream(e, out)
	managedPublicOK(t, err)
	var childSub *flow.StreamSubscription[int]
	if confirmedFailure {
		childSub, err = flow.SubscribeStream(e, childOutput)
		managedPublicOK(t, err)
	}
	managedPublicOK(t, e.Start())
	delivery, err := sub.Receive(ctx)
	if skipSource {
		if !errors.Is(err, fault.ErrSkipped) {
			e.Cancel()
			t.Fatalf("Receive: %v, want ErrSkipped. Wait: %v", err, e.Wait())
		}
	} else {
		if err != nil || delivery.Value != 42 {
			e.Cancel()
			t.Fatalf("Receive: (%d, %v), want 42 from the real source. Wait: %v", delivery.Value, err, e.Wait())
		}
		managedPublicOK(t, delivery.Ack())
	}
	if childSub != nil {
		if _, err := childSub.Receive(ctx); !errors.Is(err, fault.ErrSkipped) {
			e.Cancel()
			t.Fatalf("child-owned output: %v, want ErrSkipped. Wait: %v", err, e.Wait())
		}
	}
	managedPublicOK(t, e.Wait())
	if confirmedFailure && (mountChildOutput.State != flow.SlotStateSkipped || mountChildOutput.Stream != nil) {
		t.Fatalf("child-owned output = %+v, want skipped with no stream", mountChildOutput)
	}
	wantChildRuns := 1
	if confirmedFailure {
		wantChildRuns = 0
	}
	if childRuns != wantChildRuns {
		t.Fatalf("child ran %d times, want %d", childRuns, wantChildRuns)
	}
	if skipSource {
		if opens.Load() != 0 || mountOutput.State != flow.SlotStateSkipped || mountOutput.Stream != nil {
			t.Fatalf("opens=%d mount output=%+v, want the skipped source", opens.Load(), mountOutput)
		}
	} else if opens.Load() != 1 || mountOutput.State != flow.SlotStateReady || mountOutput.Stream == nil || mountOutput.Stream.ID.Key != source.Name() {
		t.Fatalf("opens=%d mount output=%+v, want the real source descriptor", opens.Load(), mountOutput)
	}
}

func TestCheckpointSubUnopenedStream(t *testing.T) {
	for _, mode := range []string{"direct", "nested", "commit-fails", "unhandled"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testCheckpointSubUnopenedStream(t, mode)
			})
		})
	}
}

func testCheckpointSubUnopenedStream(t *testing.T, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	root := managedPublicGraph(t, "root")
	child := managedPublicGraph(t, "child")
	inside, outside := pulse.NewKey[flow.Stream[int]]("inside"), pulse.NewKey[flow.Stream[int]]("outside")
	business := errors.New("failed before opening stream")
	source := pulse.NewNode("source", "", nil, flow.Provides(inside), func(*flow.RunCtx) error { return business })
	managedPublicOK(t, child.DeclareOutput(pulse.NewPort(inside)))
	if mode == "nested" {
		leaf := managedPublicGraph(t, "leaf")
		managedPublicOK(t, leaf.Add(source))
		managedPublicOK(t, leaf.DeclareOutput(pulse.NewPort(inside)))
		managedPublicOK(t, flow.Sub(child, "relay", "", []flow.SubBind{flow.Out(inside, inside)}, leaf))
	} else {
		managedPublicOK(t, child.Add(source))
	}
	managedPublicOK(t, root.DeclareOutput(pulse.NewPort(outside)))
	catch := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		err := next(rc)
		if mode != "unhandled" && errors.Is(err, business) {
			return nil
		}
		return err
	}
	managedPublicOK(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.Out(inside, outside)}, child, catch))

	committing, confirm := make(chan flow.CheckpointCommit, 1), make(chan error, 1)
	storeErr := errors.New("commit failed")
	hooks := publicCheckpointStreamHooks()
	hooks.Commit = func(ctx context.Context, req flow.CheckpointCommit) error {
		if req.Node.NodeID != "mount" {
			return fmt.Errorf("unexpected commit for %s", req.Node.NodeID)
		}
		committing <- req
		select {
		case err := <-confirm:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	e, err := root.NewExecution(ctx, flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
	managedPublicOK(t, err)
	defer e.Cancel()
	sub, err := flow.SubscribeStream(e, outside)
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	received := make(chan error, 1)
	go func() {
		_, err := sub.Receive(ctx)
		received <- err
	}()
	if mode == "unhandled" {
		if err := e.Wait(); !errors.Is(err, business) || len(committing) != 0 || e.Snapshot().Nodes[0].Outputs[0].State != flow.SlotStatePending {
			t.Fatalf("unhandled child failure committed or published: Wait=%v commits=%d", err, len(committing))
		}
		<-received
		return
	}

	synctest.Wait()
	select {
	case req := <-committing:
		if len(req.Node.Outputs) != 1 || req.Node.Outputs[0].Key.Name != outside.Name() ||
			req.Node.Outputs[0].State != flow.SlotStateSkipped || req.Node.Outputs[0].Stream != nil || len(req.Streams) != 0 {
			t.Fatalf("mount checkpoint = %+v, want one skipped outlet without a stream", req)
		}
	default:
		t.Fatal("mount did not commit the unopened outlet after the child stopped")
	}
	select {
	case err := <-received:
		t.Fatalf("Receive returned %v before checkpoint confirmation", err)
	default:
	}
	if got := e.Snapshot().Nodes[0].Outputs[0].State; got != flow.SlotStatePending {
		t.Fatalf("outlet = %s before checkpoint confirmation, want pending", got)
	}

	if mode == "commit-fails" {
		confirm <- storeErr
		if err := e.Wait(); !errors.Is(err, storeErr) || e.Snapshot().Nodes[0].Outputs[0].State != flow.SlotStatePending {
			t.Fatalf("failed store commit published the outlet: Wait=%v", err)
		}
		if err := <-received; err == nil || errors.Is(err, fault.ErrSkipped) {
			t.Fatalf("failed store commit exposed a skip: Receive=%v", err)
		}
		return
	}
	confirm <- nil
	if err := <-received; !errors.Is(err, fault.ErrSkipped) {
		t.Fatalf("Receive=%v, want ErrSkipped", err)
	}
	managedPublicOK(t, e.Wait())
	if _, state, err := flow.ReadOutput(e, outside); err != nil || state != flow.SlotStateSkipped {
		t.Fatalf("ReadOutput state=%s err=%v, want skipped", state, err)
	}
}

func TestCheckpointSubUnopenedStreamThroughLateRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		root := managedPublicGraph(t, "root")
		child := managedPublicGraph(t, "child")
		relay := managedPublicGraph(t, "relay")
		inside := pulse.NewKey[flow.Stream[int]]("inside")
		outside := pulse.NewKey[flow.Stream[int]]("outside")
		feed := pulse.NewKey[flow.Stream[int]]("feed")
		inlet := pulse.NewKey[flow.Stream[int]]("inlet")
		port := pulse.NewKey[flow.Stream[int]]("port")
		result := pulse.NewKey[flow.Stream[int]]("result")
		business := errors.New("failed before opening stream")
		managedPublicOK(t, child.Add(pulse.NewNode("source", "", nil, flow.Provides(inside), func(*flow.RunCtx) error { return business })))
		managedPublicOK(t, child.DeclareInput(pulse.NewPort(inlet)))
		managedPublicOK(t, child.DeclareOutput(pulse.NewPort(inside), pulse.NewPort(inlet)))
		managedPublicOK(t, relay.DeclareInput(pulse.NewPort(port)))
		managedPublicOK(t, relay.DeclareOutput(pulse.NewPort(port)))
		managedPublicOK(t, root.DeclareOutput(pulse.NewPort(result)))
		managedPublicOK(t, flow.Sub(root, "relay", "", []flow.SubBind{flow.In(outside, port), flow.Out(port, feed)}, relay))
		managedPublicOK(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.Out(inside, outside), flow.In(feed, inlet), flow.Out(inlet, result)}, child,
			func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
				if err := next(rc); !errors.Is(err, business) {
					return err
				}
				return nil
			}))

		startRelay := make(chan struct{})
		committing, confirm := make(chan flow.CheckpointCommit, 1), make(chan struct{})
		hooks := publicCheckpointStreamHooks()
		hooks.OpenChild = func(ctx context.Context, req flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
			if req.NodeID == "relay" {
				select {
				case <-startRelay:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, nil
		}
		hooks.Commit = func(ctx context.Context, req flow.CheckpointCommit) error {
			if req.Node.NodeID != "mount" {
				return nil
			}
			committing <- req
			select {
			case <-confirm:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		e, err := root.NewExecution(ctx, flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
		managedPublicOK(t, err)
		defer e.Cancel()
		sub, err := flow.SubscribeStream(e, result)
		managedPublicOK(t, err)
		managedPublicOK(t, e.Start())
		received := make(chan error, 1)
		go func() {
			_, err := sub.Receive(ctx)
			received <- err
		}()

		// 先让挂载收尾等在尚未接线的 feed 上，再安装经父图绕回的别名。
		synctest.Wait()
		select {
		case req := <-committing:
			t.Fatalf("mount committed before the relay was bound: %+v", req)
		default:
		}
		close(startRelay)
		synctest.Wait()
		select {
		case req := <-committing:
			if len(req.Node.Outputs) != 2 || len(req.Streams) != 0 {
				t.Fatalf("mount checkpoint = %+v, want two skipped outlets without a stream", req)
			}
			for _, output := range req.Node.Outputs {
				if output.State != flow.SlotStateSkipped || output.Stream != nil {
					t.Fatalf("mount output = %+v, want skipped without a stream", output)
				}
			}
		default:
			t.Fatal("mount is waiting for a source it must publish itself")
		}
		select {
		case err := <-received:
			t.Fatalf("Receive returned %v before checkpoint confirmation", err)
		default:
		}
		close(confirm)
		if err := <-received; !errors.Is(err, fault.ErrSkipped) {
			t.Fatalf("Receive=%v, want ErrSkipped", err)
		}
		managedPublicOK(t, e.Wait())
		if _, state, err := flow.ReadOutput(e, result); err != nil || state != flow.SlotStateSkipped {
			t.Fatalf("ReadOutput state=%s err=%v, want skipped", state, err)
		}
	})
}

func TestCheckpointSubStreamCommitCycle(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mounts    int
		failed    int
		restore   bool
		wantCycle bool
	}{
		{name: "two-failed", mounts: 2, failed: 2, wantCycle: true},
		{name: "three-failed", mounts: 3, failed: 3, wantCycle: true},
		{name: "confirmed-failures", mounts: 2, failed: 2, restore: true, wantCycle: true},
		{name: "explicit-skips", mounts: 2},
		{name: "only-one-fails", mounts: 2, failed: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testCheckpointSubStreamCommitCycle(t, tc.mounts, tc.failed, tc.restore, tc.wantCycle)
			})
		})
	}
}

func testCheckpointSubStreamCommitCycle(t *testing.T, mounts, failed int, restore, wantCycle bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	root := managedPublicGraph(t, "root")
	owned, outputs := make([]flow.Key[flow.Stream[int]], mounts), make([]flow.Key[flow.Stream[int]], mounts)
	for i := range owned {
		owned[i] = pulse.NewKey[flow.Stream[int]](fmt.Sprintf("owned-%d", i))
		outputs[i] = pulse.NewKey[flow.Stream[int]](fmt.Sprintf("out-%d", i))
		managedPublicOK(t, root.DeclareOutput(pulse.NewPort(outputs[i])))
	}
	business := errors.New("child failed before opening stream")
	var sourceRuns atomic.Int32
	for i, own := range owned {
		id := fmt.Sprintf("mount-%d", i)
		child := managedPublicGraph(t, "child-"+id)
		inlet, stream := pulse.NewKey[flow.Stream[int]]("inlet"), pulse.NewKey[flow.Stream[int]]("stream")
		managedPublicOK(t, child.DeclareInput(pulse.NewPort(inlet)))
		managedPublicOK(t, child.DeclareOutput(pulse.NewPort(inlet), pulse.NewPort(stream)))
		managedPublicOK(t, child.Add(pulse.NewNode("source", "", nil, flow.Provides(stream), func(rc *flow.RunCtx) error {
			sourceRuns.Add(1)
			if i < failed {
				return business
			}
			return flow.Skip(rc, stream)
		})))
		binds := []flow.SubBind{flow.In(owned[(i+1)%mounts], inlet), flow.Out(stream, own), flow.Out(inlet, outputs[i])}
		managedPublicOK(t, flow.Sub(root, id, "", binds, child, func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
			err := next(rc)
			var confirmed *fault.CheckpointScopeFailure
			if errors.Is(err, business) || errors.As(err, &confirmed) {
				return nil
			}
			return err
		}))
	}
	hooks := publicCheckpointStreamHooks()
	startLast := make(chan struct{})
	last := fmt.Sprintf("mount-%d", mounts-1)
	hooks.OpenChild = func(ctx context.Context, req flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
		if req.NodeID == last {
			select {
			case <-startLast:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if restore {
			return nil, req.ScopeFailureWithNestedPassThrough()
		}
		return nil, nil
	}
	var commits atomic.Int32
	hooks.Commit = func(_ context.Context, req flow.CheckpointCommit) error {
		if req.Site.Path == "" {
			commits.Add(1)
		}
		return nil
	}
	e, err := root.NewExecution(ctx, flow.Inputs{}, flow.WithExecCheckpoint("root", hooks))
	managedPublicOK(t, err)
	defer e.Cancel()
	subs := make([]*flow.StreamSubscription[int], 0, mounts)
	for _, output := range outputs {
		sub, err := flow.SubscribeStream(e, output)
		managedPublicOK(t, err)
		subs = append(subs, sub)
	}
	managedPublicOK(t, e.Start())
	synctest.Wait() // 先让前面的挂载等在尚未接好的最后一条来源上。
	if commits.Load() != 0 {
		t.Fatalf("mounts committed before %s started: %d", last, commits.Load())
	}
	close(startLast)
	err = e.Wait()
	if wantCycle {
		var checkpointErr *fault.CheckpointError
		if !errors.As(err, &checkpointErr) || !strings.Contains(err.Error(), "stream commit cycle") || ctx.Err() != nil || commits.Load() != 0 {
			t.Fatalf("Wait=%v, context=%v, mount commits=%d, want a commit cycle before the deadline", err, ctx.Err(), commits.Load())
		}
		for i := range mounts {
			edge := fmt.Sprintf("Sub \"mount-%d\" output \"out-%d\" waits for Sub \"mount-%d\"", i, i, (i+1)%mounts)
			if !strings.Contains(err.Error(), edge) {
				t.Errorf("cycle missing edge %q: %v", edge, err)
			}
		}
		for _, node := range e.Snapshot().Nodes {
			for _, output := range node.Outputs {
				if output.State != flow.SlotStatePending {
					t.Errorf("unconfirmed output was published: %+v", output)
				}
			}
		}
	} else {
		managedPublicOK(t, err)
		if commits.Load() != int32(mounts) {
			t.Fatalf("mount commits=%d, want %d", commits.Load(), mounts)
		}
		for _, sub := range subs {
			if _, err := sub.Receive(ctx); !errors.Is(err, fault.ErrSkipped) {
				t.Fatalf("Receive=%v, want ErrSkipped", err)
			}
		}
	}
	wantSourceRuns := int32(mounts)
	if restore {
		wantSourceRuns = 0
	}
	if runs := sourceRuns.Load(); runs != wantSourceRuns {
		t.Fatalf("source runs=%d, want %d", runs, wantSourceRuns)
	}
}
