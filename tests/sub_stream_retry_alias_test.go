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
			streamAspectsMust(t, pass.DeclareInput(p.NewPort(inner)))
			streamAspectsMust(t, pass.DeclareOutput(p.NewPort(inner)))
			streamAspectsMust(t, child.DeclareInput(p.NewPort(input)))
			streamAspectsMust(t, child.DeclareOutput(p.NewPort(alias), p.NewPort(result)))
			streamAspectsMust(t, p.Sub(child, "pass", "", []p.SubBind{p.In(input, inner), p.Out(inner, alias)}, pass))
			var attempts atomic.Int32
			streamAspectsMust(t, child.Add(p.NewNode("scalar", "", nil, p.Provides(result), func(rc *p.RunCtx) error {
				if attempts.Add(1) == 1 {
					return errors.New("retry scalar")
				}
				return p.Set(rc, result, 42)
			})))
			binds := []p.SubBind{p.Out(alias, outside), p.Out(result, result)}
			var inputs p.Inputs
			switch mode {
			case "fixed-skip":
				binds = append(binds, p.FixSkip(input))
			case "seeded-skip":
				streamAspectsMust(t, root.DeclareInput(p.NewPort(input)))
				streamAspectsMust(t, p.SkipSeed(&inputs, input))
				binds = append(binds, p.In(input, input))
			case "produced-skip":
				streamAspectsMust(t, root.Add(p.NewNode("absent-source", "", nil, p.Provides(input), func(rc *p.RunCtx) error {
					return p.Skip(rc, input)
				})))
				binds = append(binds, p.In(input, input))
			}
			streamAspectsMust(t, root.DeclareOutput(p.NewPort(outside), p.NewPort(result)))
			streamAspectsMust(t, p.Sub(root, "mount", "", binds, child, p.Retry(2, 0)))
			execution, err := root.NewExecution(ctx, inputs)
			streamAspectsMust(t, err)
			_, err = flow.SubscribeStream(execution, outside)
			streamAspectsMust(t, err)
			streamAspectsMust(t, execution.Start())
			streamAspectsMust(t, execution.Wait())
			got, state, err := p.ReadOutput(execution, result)
			if err != nil || got != 42 || state != p.SlotStateReady || attempts.Load() != 2 {
				t.Fatalf("result=%d state=%v attempts=%d err=%v", got, state, attempts.Load(), err)
			}
			if _, state, err := p.ReadOutput(execution, outside); err != nil || state != p.SlotStateSkipped {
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
			streamAspectsMust(t, child.DeclareInput(p.NewPort(port)))
			streamAspectsMust(t, child.DeclareOutput(p.NewPort(port)))
			streamAspectsMust(t, root.DeclareOutput(p.NewPort(source), p.NewPort(out)))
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
			streamAspectsMust(t, root.Add(p.NewNode("source", "", nil, p.Provides(source), func(rc *p.RunCtx) error {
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
					writeErr = p.Skip(rc, out)
				case "explicit-set":
					writeErr = p.Set(rc, out, (<-chan int)(make(chan int)))
				}
				return nil
			}
			streamAspectsMust(t, p.Sub(root, "mount", "", []p.SubBind{p.In(source, port), p.Out(port, out)}, child, recoverChild))
			e, err := root.NewExecution(ctx, p.Inputs{}, flow.WithExecObserver(observer))
			streamAspectsMust(t, err)
			defer e.Cancel()
			streamAspectsMust(t, e.Start())
			streamAspectsMust(t, e.Wait())
			if action != "implicit-settlement" && !errors.Is(writeErr, coreerrors.ErrConflict) {
				t.Fatalf("write to a pending bound outlet returned %v, want ErrConflict", writeErr)
			}
			for _, key := range p.Keys(source, out) {
				got, state, err := p.ReadOutput(e, key)
				if err != nil || state != p.SlotStateReady || got != value {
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
			managedPublicOK(t, root.DeclareOutput(p.NewPort(one), p.NewPort(two)))
			managedPublicOK(t, child.DeclareOutput(p.NewPort(one), p.NewPort(two)))
			managedPublicOK(t, child.Add(p.NewNode("source", "", nil, p.Provides(one, two), func(*p.RunCtx) error {
				return errors.New("child started after an output binding conflict")
			})))
			fallback := func(rc *p.RunCtx, next func(*p.RunCtx) error) error {
				if err := p.Skip(rc, two); err != nil {
					return err
				}
				if err := next(rc); !errors.Is(err, coreerrors.ErrConflict) {
					return fmt.Errorf("mount returned %v, want ErrConflict", err)
				}
				return nil
			}
			managedPublicOK(t, p.Sub(root, "mount", "", []p.SubBind{p.Out(one, one), p.Out(two, two)}, child, fallback))
			var opts []p.ExecOption
			if mode == "checkpoint" {
				hooks := publicCheckpointStreamHooks()
				hooks.OpenChild = func(context.Context, flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
					return nil, errors.New("checkpoint opened a child after an output binding conflict")
				}
				opts = append(opts, flow.WithExecCheckpoint("root", hooks))
			}
			e, err := root.NewExecution(managedPublicContext(t), p.Inputs{}, opts...)
			managedPublicOK(t, err)
			defer e.Cancel()
			for _, key := range p.Keys(one, two) {
				_, err := flow.SubscribeStream(e, key)
				managedPublicOK(t, err)
			}
			managedPublicOK(t, e.Start())
			managedPublicOK(t, e.Wait())
			for _, key := range p.Keys(one, two) {
				if _, state, err := p.ReadOutput(e, key); err != nil || state != p.SlotStateSkipped {
					t.Fatalf("%s: state=%v err=%v, want skipped", key.Name(), state, err)
				}
			}
		})
	}
}
