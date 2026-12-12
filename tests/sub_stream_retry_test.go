package pulse_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/flow"
)

func TestSubRetryKeepsMissingStreamsNormal(t *testing.T) {
	for _, mode := range []string{"fixed-skip", "seeded-skip", "produced-skip", "skipped-pass-through"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			child, err := pulse.New("skip-retry-child", "")
			streamAspectsMust(t, err)
			root, err := pulse.New("skip-retry-root", "")
			streamAspectsMust(t, err)
			absent, outside := pulse.NewKey[flow.Stream[int]]("absent"), pulse.NewKey[flow.Stream[int]]("outside")
			result := pulse.NewKey[int]("result")
			streamAspectsMust(t, child.DeclareInput(pulse.NewPort(absent)))
			streamAspectsMust(t, child.DeclareOutput(pulse.NewPort(result)))
			streamAspectsMust(t, child.Add(pulse.NewNode("reader", "", flow.Requires(absent), nil, func(*flow.RunCtx) error {
				return errors.New("missing stream entered its reader")
			})))
			var calls atomic.Int32
			streamAspectsMust(t, child.Add(pulse.NewNode("independent", "", nil, flow.Provides(result), func(rc *flow.RunCtx) error {
				if calls.Add(1) == 1 {
					return errors.New("retry scalar work")
				}
				return flow.Set(rc, result, 42)
			})))
			binds := []flow.SubBind{flow.Out(result, result)}
			var inputs flow.Inputs
			switch mode {
			case "fixed-skip", "skipped-pass-through":
				binds = append(binds, flow.FixSkip(absent))
			case "seeded-skip":
				streamAspectsMust(t, root.DeclareInput(pulse.NewPort(absent)))
				streamAspectsMust(t, flow.SkipSeed(&inputs, absent))
				binds = append(binds, flow.In(absent, absent))
			case "produced-skip":
				streamAspectsMust(t, root.Add(pulse.NewNode("skip-source", "", nil, flow.Provides(absent), func(rc *flow.RunCtx) error {
					return flow.Skip(rc, absent)
				})))
				binds = append(binds, flow.In(absent, absent))
			}
			if mode == "skipped-pass-through" {
				streamAspectsMust(t, child.DeclareOutput(pulse.NewPort(absent)))
				streamAspectsMust(t, root.DeclareOutput(pulse.NewPort(outside)))
				binds = append(binds, flow.Out(absent, outside))
			}
			streamAspectsMust(t, root.DeclareOutput(pulse.NewPort(result)))
			streamAspectsMust(t, flow.Sub(root, "mount", "", binds, child, flow.Retry(2, 0)))
			execution, err := root.NewExecution(ctx, inputs)
			streamAspectsMust(t, err)
			defer execution.Cancel()
			streamAspectsMust(t, execution.Start())
			streamAspectsMust(t, execution.Wait())
			value, state, err := flow.ReadOutput(execution, result)
			if err != nil || value != 42 || state != flow.SlotStateReady || calls.Load() != 2 {
				t.Fatalf("value=%d state=%s calls=%d err=%v", value, state, calls.Load(), err)
			}
			if mode == "skipped-pass-through" {
				_, state, err := flow.ReadOutput(execution, outside)
				if err != nil || state != flow.SlotStateSkipped {
					t.Fatalf("missing pass-through = %s, %v", state, err)
				}
			}
		})
	}
}

func TestSubRetryFindsExternalReaderThroughPassThrough(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	root, err := pulse.New("alias-retry-root", "")
	streamAspectsMust(t, err)
	child, err := pulse.New("alias-retry-child", "")
	streamAspectsMust(t, err)
	pass, err := pulse.New("alias-retry-pass", "")
	streamAspectsMust(t, err)
	input, alias := pulse.NewKey[<-chan int]("input"), pulse.NewKey[<-chan int]("alias")
	result := pulse.NewKey[int]("result")
	streamAspectsMust(t, root.DeclareInput(pulse.NewPort(input)))
	streamAspectsMust(t, child.DeclareInput(pulse.NewPort(input)))
	streamAspectsMust(t, child.DeclareOutput(pulse.NewPort(result)))
	streamAspectsMust(t, pass.DeclareInput(pulse.NewPort(input)))
	streamAspectsMust(t, pass.DeclareOutput(pulse.NewPort(input)))
	streamAspectsMust(t, flow.Sub(child, "pass", "", []flow.SubBind{flow.In(input, input), flow.Out(input, alias)}, pass))
	streamAspectsMust(t, flow.Consume(child, "reader", "", alias, func(*flow.RunCtx, int) error { return nil }))
	var calls atomic.Int32
	streamAspectsMust(t, child.Add(pulse.NewNode("scalar", "", nil, flow.Provides(result), func(rc *flow.RunCtx) error {
		calls.Add(1)
		return flow.Set(rc, result, 42)
	})))
	streamAspectsMust(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.In(input, input), flow.Out(result, result)}, child, flow.Retry(2, 0)))
	ch := make(chan int)
	close(ch)
	var inputs flow.Inputs
	streamAspectsMust(t, flow.Seed(&inputs, input, (<-chan int)(ch)))
	if err := root.Run(ctx, inputs); err == nil || !strings.Contains(err.Error(), "live stream input") || calls.Load() != 0 {
		t.Fatalf("external aliased reader passed Retry guard: err=%v calls=%d", err, calls.Load())
	}
}

func TestSubRetryDoesNotWaitForUnusedStreamInput(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	child, err := pulse.New("unused-child", "")
	streamAspectsMust(t, err)
	root, err := pulse.New("unused-root", "")
	streamAspectsMust(t, err)
	unused, result := pulse.NewKey[<-chan int]("unused"), pulse.NewKey[int]("result")
	streamAspectsMust(t, child.DeclareInput(pulse.NewPort(unused)))
	streamAspectsMust(t, child.DeclareOutput(pulse.NewPort(result)))
	var attempts atomic.Int32
	streamAspectsMust(t, child.Add(pulse.NewNode("scalar", "", nil, flow.Provides(result), func(rc *flow.RunCtx) error {
		if attempts.Add(1) == 1 {
			return errors.New("retry once")
		}
		return flow.Set(rc, result, 42)
	})))
	// 此 channel 的发布依赖整个 Sub 的普通输出；它在 child 中没有实际读者。
	streamAspectsMust(t, root.Add(pulse.NewNode("late-unused", "", flow.Requires(result), flow.Provides(unused), func(rc *flow.RunCtx) error {
		ch := make(chan int)
		close(ch)
		return flow.Set(rc, unused, (<-chan int)(ch))
	})))
	streamAspectsMust(t, flow.Sub(root, "mount", "", []flow.SubBind{flow.In(unused, unused), flow.Out(result, result)}, child, flow.Retry(2, 0)))
	streamAspectsMust(t, root.Run(ctx, flow.Inputs{}))
	if attempts.Load() != 2 {
		t.Fatalf("scalar attempts=%d", attempts.Load())
	}
}
