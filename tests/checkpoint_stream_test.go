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

	p "github.com/Luo-root/pulse"
)

func publicCheckpointStreamHooks() p.CheckpointHooks {
	var mu sync.Mutex
	sequence := 0
	attempts, failed := make(map[p.CheckpointAttemptRequest]p.CheckpointAttempt), make(map[string]bool)
	return p.CheckpointHooks{
		OpenAttempt: func(_ context.Context, request p.CheckpointAttemptRequest) (p.CheckpointAttempt, error) {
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
			attempt = p.CheckpointAttempt{Scope: fmt.Sprintf("public-attempt-%d", sequence), Index: attempt.Index + 1}
			attempts[request] = attempt
			return attempt, nil
		},
		FailAttempt: func(_ context.Context, scope string) error {
			mu.Lock()
			defer mu.Unlock()
			failed[scope] = true
			return nil
		},
		OpenChild: func(context.Context, p.CheckpointChild) ([]p.NodeCheckpoint, error) { return nil, nil },
		Commit:    func(context.Context, p.CheckpointCommit) error { return nil },
		StreamHooks: &p.CheckpointStreamHooks{
			Open: func(_ context.Context, request p.CheckpointStreamOpen) (p.CheckpointStreamRecord, error) {
				return p.CheckpointStreamRecord{Stream: p.CheckpointStreamDescriptor{
					ID:    p.CheckpointStreamID{Scope: request.Scope, NodeID: request.NodeID, Key: request.Key.Name, Group: request.Group, Generation: 1},
					Graph: request.Site.Graph, Path: request.Site.Path, Attempt: request.Attempt, Element: request.Key.Element,
					Source: request.Source, Capacity: request.Capacity,
				}}, nil
			},
			Append: func(context.Context, p.CheckpointStreamAppend) error { return nil },
			Commit: func(context.Context, p.CheckpointMessageCommit) error { return nil },
			OpenMessage: func(_ context.Context, request p.CheckpointMessageAttemptRequest) (p.CheckpointMessageAttempt, error) {
				return p.CheckpointMessageAttempt{Attempt: p.CheckpointAttempt{Scope: request.Attempt + "/message", Index: 1}}, nil
			},
			FailMessage: func(context.Context, string) error { return nil },
			Finish:      func(context.Context, p.CheckpointStreamFinish) error { return nil },
		},
	}
}

func TestCheckpointFourHooksStillSupportOrdinaryNodes(t *testing.T) {
	g := managedPublicGraph(t, "ordinary-checkpoint")
	key := p.NewKey[int]("result")
	managedPublicOK(t, g.Add(p.NewNode("source", "旧四钩子继续合法", nil, p.Provides(key), func(rc *p.RunCtx) error { return p.Set(rc, key, 42) })))
	managedPublicOK(t, g.DeclareOutput(p.NewPort(key)))
	hooks := publicCheckpointStreamHooks()
	hooks.StreamHooks = nil
	e, err := g.NewExecution(managedPublicContext(t), p.Inputs{}, p.WithExecCheckpoint("root", hooks))
	managedPublicOK(t, err)
	managedPublicOK(t, e.Start())
	managedPublicOK(t, e.Wait())
	value, state, err := p.ReadOutput(e, key)
	managedPublicOK(t, err)
	if value != 42 || state != p.SlotStateReady {
		t.Fatalf("ordinary checkpoint output=%d", value)
	}
}

func TestCheckpointActiveSourceContinuesFromPublicPosition(t *testing.T) {
	g := managedPublicGraph(t, "resume-source", p.WithMaxRunning(1))
	key := p.NewKey[p.Stream[int]]("stream")
	var values []int
	managedPublicOK(t, g.Add(p.NewNode("source", "按持久游标续读", nil, p.Provides(key), func(rc *p.RunCtx) error {
		writer, err := p.OpenStream(rc, key, p.WithBuffer(2), p.WithStreamSource("number-log", true))
		if err != nil {
			return err
		}
		position := writer.Position()
		if position.Sequence != 2 || position.Cursor != 2 {
			return fmt.Errorf("lost resume position: %+v", position)
		}
		return writer.SendAt(30, 3)
	})))
	managedPublicOK(t, g.Add(p.NewNode("sink", "跳过已确认前缀，收到尾部与新消息", p.Requires(key), nil, func(rc *p.RunCtx) error {
		stream, err := p.Get(rc, key)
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
	hooks.StreamHooks.Open = func(ctx context.Context, request p.CheckpointStreamOpen) (p.CheckpointStreamRecord, error) {
		record, err := open(ctx, request)
		if err != nil {
			return record, err
		}
		record.Stream.ID.Generation = 7
		record.Resumed, record.LastSequence, record.AckedThrough, record.Cursor = true, 2, 1, 2
		record.Pending = []p.CheckpointStreamMessage{{Sequence: 2, Value: 20}}
		return record, nil
	}
	var mu sync.Mutex
	var appends []p.CheckpointStreamAppend
	hooks.StreamHooks.Append = func(_ context.Context, record p.CheckpointStreamAppend) error {
		mu.Lock()
		defer mu.Unlock()
		appends = append(appends, record)
		return nil
	}
	managedPublicOK(t, g.Run(managedPublicContext(t), p.Inputs{}, p.WithExecCheckpoint("stable-root", hooks)))
	if !reflect.DeepEqual(values, []int{20, 30}) || len(appends) != 1 || appends[0].Message.Sequence != 3 || appends[0].Cursor != 3 || appends[0].Stream.Generation != 7 {
		t.Fatalf("resume rewound stream: values=%v appends=%+v", values, appends)
	}
}

func TestCheckpointManagedIORejectsOrdinaryRetryFrame(t *testing.T) {
	g := managedPublicGraph(t, "retry-stream")
	key := p.NewKey[p.Stream[int]]("stream")
	managedPublicOK(t, g.Add(p.NewNode("source", "普通 Retry 不能换流", nil, p.Provides(key), func(rc *p.RunCtx) error {
		writer, err := p.OpenStream(rc, key, p.WithStreamSource("source", true))
		if err != nil {
			return err
		}
		return writer.Send(1)
	}, p.Retry(2, 0))))
	managedPublicOK(t, g.Add(p.NewNode("sink", "读取", p.Requires(key), nil, func(rc *p.RunCtx) error {
		stream, err := p.Get(rc, key)
		if err != nil {
			return err
		}
		_, err = stream.Receive(rc)
		return err
	})))
	hooks := publicCheckpointStreamHooks()
	var opens atomic.Int32
	open := hooks.StreamHooks.Open
	hooks.StreamHooks.Open = func(ctx context.Context, request p.CheckpointStreamOpen) (p.CheckpointStreamRecord, error) {
		opens.Add(1)
		return open(ctx, request)
	}
	err := g.Run(managedPublicContext(t), p.Inputs{}, p.WithExecCheckpoint("root", hooks))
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
	source := p.NewKey[p.Stream[int]]("source")
	port := p.NewKey[p.Stream[int]]("port")
	out := p.NewKey[p.Stream[int]]("out")
	childOutput := p.NewKey[p.Stream[int]]("child-output")
	managedPublicOK(t, child.DeclareInput(p.NewPort(port)))
	childOut := port
	transparent := relay == "" || relay == "plain"
	if relay != "" {
		// 同一份定义在不同位置中转，两次各自重命名入口和出口。
		passthrough := managedPublicGraph(t, "passthrough")
		inner := p.NewKey[p.Stream[int]]("inside")
		between := p.NewKey[p.Stream[int]]("between")
		childOut = p.NewKey[p.Stream[int]]("relayed")
		managedPublicOK(t, passthrough.DeclareInput(p.NewPort(inner)))
		managedPublicOK(t, passthrough.DeclareOutput(p.NewPort(inner)))
		var aspects []p.Aspect
		if relay == "node-aspect" {
			aspects = append(aspects, func(rc *p.RunCtx, _ func(*p.RunCtx) error) error {
				return p.Skip(rc, childOut)
			})
		}
		managedPublicOK(t, p.Sub(child, "first", "", []p.SubBind{p.In(port, inner), p.Out(inner, between)}, passthrough))
		managedPublicOK(t, p.Sub(child, "second", "", []p.SubBind{p.In(between, inner), p.Out(inner, childOut)}, passthrough, aspects...))
	}
	managedPublicOK(t, child.DeclareOutput(p.NewPort(childOut)))
	managedPublicOK(t, root.DeclareOutput(p.NewPort(out)))
	binds := []p.SubBind{p.In(source, port), p.Out(childOut, out)}
	provides := p.Provides[p.Stream[int]]()
	if confirmedFailure {
		// 已确认失败时子图不启动，只有透传出口有父侧来源。
		managedPublicOK(t, child.DeclareOutput(p.NewPort(childOutput)))
		managedPublicOK(t, root.DeclareOutput(p.NewPort(childOutput)))
		binds = append(binds, p.Out(childOutput, childOutput))
		provides = p.Provides(childOutput)
	}
	childErr := errors.New("optional child failed")
	childRuns := 0
	managedPublicOK(t, child.Add(p.NewNode("optional", "", nil, provides, func(*p.RunCtx) error {
		childRuns++
		return childErr
	})))

	release := make(chan struct{})
	managedPublicOK(t, root.Add(p.NewNode("source", "", nil, p.Provides(source), func(rc *p.RunCtx) error {
		select {
		case <-release:
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
		if skipSource {
			return p.Skip(rc, source)
		}
		writer, err := p.OpenStream(rc, source, p.WithStreamSource("source", true))
		if err != nil {
			return err
		}
		return writer.Send(42)
	})))
	recoverChild := func(rc *p.RunCtx, next func(*p.RunCtx) error) error {
		err := next(rc)
		if confirmedFailure {
			if _, ok := err.(*p.CheckpointScopeFailure); !ok {
				return fmt.Errorf("mount returned %v, want confirmed child failure", err)
			}
		} else if err != childErr {
			return err
		}
		if !transparent {
			// 先在待到达的出口上验证未绑定，再放行真实来源的 Skip。
			skipErr := p.Skip(rc, out)
			close(release)
			return skipErr
		}
		// 上游仍未打开，挂载切面也不能另开端点或将已绑定的出口写成 skipped。
		_, openErr := p.OpenStream(rc, out, p.WithStreamSource("alias", true))
		skipErr := p.Skip(rc, out)
		retryErr := p.Retry(1, 0)(rc, func(attempt *p.RunCtx) error {
			return p.Set(attempt, out, p.Stream[int]{})
		})
		close(release)
		if !errors.Is(openErr, p.ErrConflict) || !errors.Is(skipErr, p.ErrConflict) || !errors.Is(retryErr, p.ErrConflict) {
			return fmt.Errorf("writes to bound stream: OpenStream=%v Skip=%v Retry Set=%v, want ErrConflict", openErr, skipErr, retryErr)
		}
		return nil
	}
	managedPublicOK(t, p.Sub(root, "mount", "", binds, child, recoverChild))
	hooks := publicCheckpointStreamHooks()
	if confirmedFailure {
		hooks.OpenChild = func(_ context.Context, req p.CheckpointChild) ([]p.NodeCheckpoint, error) {
			if req.Site.Path != "mount" {
				return nil, fmt.Errorf("unexpected checkpoint open for %s", req.Site.Path)
			}
			if relay != "" && relay != "legacy" {
				return nil, req.ScopeFailureWithNestedPassThrough()
			}
			return nil, &p.CheckpointScopeFailure{Scope: req.Attempt}
		}
	}
	var opens atomic.Int32
	open := hooks.StreamHooks.Open
	hooks.StreamHooks.Open = func(ctx context.Context, req p.CheckpointStreamOpen) (p.CheckpointStreamRecord, error) {
		opens.Add(1)
		return open(ctx, req)
	}
	var mountOutput, mountChildOutput p.CheckpointOutput
	hooks.Commit = func(_ context.Context, commit p.CheckpointCommit) error {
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
	opts := []p.ExecOption{p.WithExecCheckpoint("root", hooks)}
	if relay == "inherited-aspect" {
		opts = append(opts, p.WithExecAspects(func(rc *p.RunCtx, next func(*p.RunCtx) error) error {
			if rc.NodeID() == "second" {
				return p.Skip(rc, childOut)
			}
			return next(rc)
		}))
	}
	e, err := root.NewExecution(ctx, p.Inputs{}, opts...)
	managedPublicOK(t, err)
	defer e.Cancel()
	sub, err := p.SubscribeStream(e, out)
	managedPublicOK(t, err)
	var childSub *p.StreamSubscription[int]
	if confirmedFailure {
		childSub, err = p.SubscribeStream(e, childOutput)
		managedPublicOK(t, err)
	}
	managedPublicOK(t, e.Start())
	delivery, err := sub.Receive(ctx)
	if skipSource {
		if !errors.Is(err, p.ErrSkipped) {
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
		if _, err := childSub.Receive(ctx); !errors.Is(err, p.ErrSkipped) {
			e.Cancel()
			t.Fatalf("child-owned output: %v, want ErrSkipped. Wait: %v", err, e.Wait())
		}
	}
	managedPublicOK(t, e.Wait())
	if confirmedFailure && (mountChildOutput.State != p.SlotStateSkipped || mountChildOutput.Stream != nil) {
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
		if opens.Load() != 0 || mountOutput.State != p.SlotStateSkipped || mountOutput.Stream != nil {
			t.Fatalf("opens=%d mount output=%+v, want the skipped source", opens.Load(), mountOutput)
		}
	} else if opens.Load() != 1 || mountOutput.State != p.SlotStateReady || mountOutput.Stream == nil || mountOutput.Stream.ID.Key != source.Name() {
		t.Fatalf("opens=%d mount output=%+v, want the real source descriptor", opens.Load(), mountOutput)
	}
}
