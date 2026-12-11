package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/Luo-root/pulse"
	coreerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

func TestSubRetryKeepsRenamedNestedMissingStreamNormal(t *testing.T) {
	for _, mode := range []string{"fixed-skip", "seeded-skip", "produced-skip"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			root, err := p.New("root", "")
			streamAspectsMust(t, err)
			child, err := p.New("child", "")
			streamAspectsMust(t, err)
			pass, err := p.New("pass", "")
			streamAspectsMust(t, err)
			input, inner := p.NewKey[flow.Stream[int]]("input"), p.NewKey[flow.Stream[int]]("inner")
			alias, outside := p.NewKey[flow.Stream[int]]("alias"), p.NewKey[flow.Stream[int]]("outside")
			result := p.NewKey[int]("result")
			streamAspectsMust(t, pass.DeclareInput(flow.NewPort(inner)))
			streamAspectsMust(t, pass.DeclareOutput(flow.NewPort(inner)))
			streamAspectsMust(t, child.DeclareInput(flow.NewPort(input)))
			streamAspectsMust(t, child.DeclareOutput(flow.NewPort(alias), flow.NewPort(result)))
			streamAspectsMust(t, flow.Sub(child, "pass", "", []flow.SubBind{flow.In(input, inner), flow.Out(inner, alias)}, pass))
			var attempts atomic.Int32
			streamAspectsMust(t, child.Add(p.NewNode("scalar", "", nil, flow.Provides(result), func(rc *p.RunCtx) error {
				if attempts.Add(1) == 1 {
					return errors.New("retry scalar")
				}
				return p.Set(rc, result, 42)
			})))
			binds := []flow.SubBind{flow.Out(alias, outside), flow.Out(result, result)}
			var inputs flow.Inputs
			switch mode {
			case "fixed-skip":
				binds = append(binds, flow.FixSkip(input))
			case "seeded-skip":
				streamAspectsMust(t, root.DeclareInput(flow.NewPort(input)))
				streamAspectsMust(t, flow.SkipSeed(&inputs, input))
				binds = append(binds, flow.In(input, input))
			case "produced-skip":
				streamAspectsMust(t, root.Add(p.NewNode("absent-source", "", nil, flow.Provides(input), func(rc *p.RunCtx) error {
					return flow.Skip(rc, input)
				})))
				binds = append(binds, flow.In(input, input))
			}
			streamAspectsMust(t, root.DeclareOutput(flow.NewPort(outside), flow.NewPort(result)))
			streamAspectsMust(t, flow.Sub(root, "mount", "", binds, child, flow.Retry(2, 0)))
			execution, err := root.NewExecution(ctx, inputs)
			streamAspectsMust(t, err)
			_, err = flow.SubscribeStream(execution, outside)
			streamAspectsMust(t, err)
			streamAspectsMust(t, execution.Start())
			streamAspectsMust(t, execution.Wait())
			got, state, err := flow.ReadOutput(execution, result)
			if err != nil || got != 42 || state != flow.SlotStateReady || attempts.Load() != 2 {
				t.Fatalf("result=%d state=%v attempts=%d err=%v", got, state, attempts.Load(), err)
			}
			if _, state, err := flow.ReadOutput(execution, outside); err != nil || state != flow.SlotStateSkipped {
				t.Fatalf("missing renamed stream state=%v err=%v", state, err)
			}
		})
	}
}

func TestSubLivePassThroughRecoveryPreservesPendingSource(t *testing.T) {
	for _, action := range []string{"implicit-settlement", "explicit-skip", "explicit-set"} {
		t.Run(action, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			root, err := p.New("root", "")
			streamAspectsMust(t, err)
			child, err := p.New("child", "")
			streamAspectsMust(t, err)
			source := p.NewKey[<-chan int]("source")
			port := p.NewKey[<-chan int]("port")
			out := p.NewKey[<-chan int]("out")
			streamAspectsMust(t, child.DeclareInput(flow.NewPort(port)))
			streamAspectsMust(t, child.DeclareOutput(flow.NewPort(port)))
			streamAspectsMust(t, root.DeclareOutput(flow.NewPort(source), flow.NewPort(out)))
			childErr := errors.New("optional child failed")
			streamAspectsMust(t, child.Add(p.NewNode("optional", "", nil, nil, func(*p.RunCtx) error {
				return childErr
			})))

			// 在挂载收尾之后才由真正的上游兑现来源，确保此时别名仍是 pending。
			finished := make(chan struct{})
			value := make(chan int)
			close(value)
			observer := flow.ObserverFunc{Finished: func(site flow.Site, nodeID string, _ flow.NodeFinishReason, _ error) {
				if site.Graph == root.ID() && nodeID == "mount" {
					close(finished)
				}
			}}
			streamAspectsMust(t, root.Add(p.NewNode("source", "", nil, flow.Provides(source), func(rc *p.RunCtx) error {
				select {
				case <-finished:
					return p.Set(rc, source, (<-chan int)(value))
				case <-rc.Context().Done():
					return rc.Context().Err()
				}
			})))
			var writeErr error
			recoverChild := func(rc *p.RunCtx, next func(*p.RunCtx) error) error {
				if err := next(rc); !errors.Is(err, childErr) {
					return err
				}
				switch action {
				case "explicit-skip":
					writeErr = flow.Skip(rc, out)
				case "explicit-set":
					writeErr = p.Set(rc, out, (<-chan int)(make(chan int)))
				}
				return nil
			}
			streamAspectsMust(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.In(source, port), flow.Out(port, out)}, child, recoverChild))
			e, err := root.NewExecution(ctx, flow.Inputs{}, flow.WithExecObserver(observer))
			streamAspectsMust(t, err)
			defer e.Cancel()
			streamAspectsMust(t, e.Start())
			streamAspectsMust(t, e.Wait())
			if action != "implicit-settlement" && !errors.Is(writeErr, coreerrors.ErrConflict) {
				t.Fatalf("write to a pending bound outlet returned %v, want ErrConflict", writeErr)
			}
			for _, key := range flow.Keys(source, out) {
				got, state, err := flow.ReadOutput(e, key)
				if err != nil || state != flow.SlotStateReady || got != value {
					t.Fatalf("%s: value=%v state=%v err=%v, want the source channel ready", key.Name(), got, state, err)
				}
			}
		})
	}
}

func TestSubLiveOutputBindingConflictLeavesEveryOutputUnbound(t *testing.T) {
	for _, mode := range []string{"ordinary", "checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			root := managedPublicGraph(t, "root")
			child := managedPublicGraph(t, "child")
			one := p.NewKey[flow.Stream[int]]("one")
			two := p.NewKey[flow.Stream[int]]("two")
			managedPublicOK(t, root.DeclareOutput(flow.NewPort(one), flow.NewPort(two)))
			managedPublicOK(t, child.DeclareOutput(flow.NewPort(one), flow.NewPort(two)))
			managedPublicOK(t, child.Add(p.NewNode("source", "", nil, flow.Provides(one, two), func(*p.RunCtx) error {
				return errors.New("child started after an output binding conflict")
			})))
			fallback := func(rc *p.RunCtx, next func(*p.RunCtx) error) error {
				if err := flow.Skip(rc, two); err != nil {
					return err
				}
				if err := next(rc); !errors.Is(err, coreerrors.ErrConflict) {
					return fmt.Errorf("mount returned %v, want ErrConflict", err)
				}
				return nil
			}
			managedPublicOK(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.Out(one, one), flow.Out(two, two)}, child, fallback))
			var opts []flow.ExecOption
			if mode == "checkpoint" {
				hooks := publicCheckpointStreamHooks()
				hooks.OpenChild = func(context.Context, flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
					return nil, errors.New("checkpoint opened a child after an output binding conflict")
				}
				opts = append(opts, flow.WithExecCheckpoint("root", hooks))
			}
			e, err := root.NewExecution(managedPublicContext(t), flow.Inputs{}, opts...)
			managedPublicOK(t, err)
			defer e.Cancel()
			for _, key := range flow.Keys(one, two) {
				_, err := flow.SubscribeStream(e, key)
				managedPublicOK(t, err)
			}
			managedPublicOK(t, e.Start())
			managedPublicOK(t, e.Wait())
			for _, key := range flow.Keys(one, two) {
				if _, state, err := flow.ReadOutput(e, key); err != nil || state != flow.SlotStateSkipped {
					t.Fatalf("%s: state=%v err=%v, want skipped", key.Name(), state, err)
				}
			}
		})
	}
}
