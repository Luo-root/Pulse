package pulse_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Luo-root/pulse"
	"github.com/Luo-root/pulse/fault"
	"github.com/Luo-root/pulse/flow"
)

func skipStreamMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func skipStreamGraph(t *testing.T, id string, opts ...flow.Option) *flow.Graph {
	t.Helper()
	g, err := pulse.New(id, "", opts...)
	skipStreamMust(t, err)
	return g
}

// 输入还未决定的完成等待环：Tee 的 A 出口等待 A 的真实消费节点开始，
// 该节点自己 Requires B 的 done；B 的 done 桥回又等消费节点看到 Tee 关闭。
func skipStreamFlow(t *testing.T, opts ...flow.Option) (*flow.Graph, flow.Key[<-chan int], *atomic.Int32) {
	t.Helper()
	g := skipStreamGraph(t, "flow", opts...)
	src, a, b := pulse.NewKey[<-chan int]("src"), pulse.NewKey[<-chan int]("a"), pulse.NewKey[<-chan int]("b")
	in, trigger, done := pulse.NewKey[<-chan int]("in"), pulse.NewKey[bool]("trigger"), pulse.NewKey[bool]("done")
	count := &atomic.Int32{}
	A, B := skipStreamGraph(t, "A"), skipStreamGraph(t, "B")
	skipStreamMust(t, g.DeclareInput(pulse.NewPort(src)))
	skipStreamMust(t, A.DeclareInput(pulse.NewPort(in), pulse.NewPort(trigger)))
	skipStreamMust(t, B.DeclareInput(pulse.NewPort(in), pulse.NewPort(done)))
	skipStreamMust(t, B.DeclareOutput(pulse.NewPort(done)))
	skipStreamMust(t, A.Add(pulse.NewNode("consume", "", flow.Deps(flow.Requires(in), flow.Requires(trigger)), nil, func(rc *flow.RunCtx) error {
		ch, err := flow.Get(rc, in)
		if err != nil {
			return err
		}
		for {
			select {
			case _, ok := <-ch:
				if !ok {
					return nil
				}
				count.Add(1)
			case <-rc.Context().Done():
				return rc.Context().Err()
			}
		}
	})))
	skipStreamMust(t, flow.Consume(B, "consume", "", in, func(*flow.RunCtx, int) error { count.Add(1); return nil }))
	// 固定普通出口仍等 B 的整体完成才桥回；不额外声明第二个流读取者。
	skipStreamMust(t, flow.Tee(g, "tee", "", src, flow.Keys(a, b)))
	skipStreamMust(t, flow.Sub(g, "B", "", []flow.SubBind{flow.In(b, in), flow.Fix(done, true), flow.Out(done, done)}, B))
	skipStreamMust(t, flow.Sub(g, "A", "", []flow.SubBind{flow.In(a, in), flow.In(done, trigger)}, A))
	return g, src, count
}

func skipStreamExecution(t *testing.T, g *flow.Graph, in flow.Inputs, opts ...flow.ExecOption) *flow.Execution {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	t.Cleanup(cancel)
	e, err := g.NewExecution(ctx, in, opts...)
	skipStreamMust(t, err)
	skipStreamMust(t, e.Start())
	skipStreamMust(t, e.Wait())
	return e
}

func skipStreamChild(t *testing.T, e *flow.Execution, id string) *flow.Execution {
	t.Helper()
	for _, n := range e.Snapshot().Nodes {
		if n.ID == id && n.Child != nil {
			return n.Child
		}
	}
	t.Fatalf("child %q was not created; child.Start was not exercised", id)
	return nil
}

func skipStreamAssertFlow(t *testing.T, e *flow.Execution, count *atomic.Int32) {
	t.Helper()
	if count.Load() != 0 {
		t.Fatalf("skipped flow executed business callbacks: %d", count.Load())
	}
	for _, n := range e.Snapshot().Nodes {
		if n.ID == "tee" && n.Status != flow.NodeStatusSkipped {
			t.Fatalf("Tee status = %s, want skipped", n.Status)
		}
	}
}

func skipStreamAssertTopology(t *testing.T, top *flow.Topology) {
	t.Helper()
	if len(top.Problems) != 0 {
		t.Fatalf("skipped mounted view at %q was rejected: %v", top.Graph.Path, top.Problems)
	}
	for _, n := range top.Nodes {
		if n.Sub != nil {
			skipStreamAssertTopology(t, n.Sub)
		}
	}
}

func TestStreamSkipFixedLifecycle(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "nested"}[nested], func(t *testing.T) {
			pipeline, src, count := skipStreamFlow(t)
			root := skipStreamGraph(t, "root", flow.WithMaxRunning(1))
			if nested {
				middle := skipStreamGraph(t, "middle")
				skipStreamMust(t, flow.Sub(middle, "flow", "", []flow.SubBind{flow.FixSkip(src)}, pipeline))
				// 让 middle 有一个无运行依赖的出口，root 的挂载仍实际启动子执行。
				done := pulse.NewKey[bool]("middle.done")
				skipStreamMust(t, middle.DeclareOutput(pulse.NewPort(done)))
				skipStreamMust(t, middle.Add(pulse.NewNode("done", "", nil, flow.Provides(done), func(rc *flow.RunCtx) error { return flow.Set(rc, done, true) })))
				skipStreamMust(t, flow.Sub(root, "middle", "", []flow.SubBind{flow.Out(done, pulse.NewKey[bool]("root.done"))}, middle))
			} else {
				skipStreamMust(t, flow.Sub(root, "flow", "", []flow.SubBind{flow.FixSkip(src)}, pipeline))
			}
			skipStreamAssertTopology(t, root.Topology())
			skipStreamMust(t, root.Validate().Err())
			e := skipStreamExecution(t, root, flow.Inputs{})
			if nested {
				e = skipStreamChild(t, e, "middle")
			}
			skipStreamAssertFlow(t, skipStreamChild(t, e, "flow"), count)
		})
	}
}

func TestStreamSkipSeededRootStart(t *testing.T) {
	pipeline, src, count := skipStreamFlow(t)
	// 定义没有决定输入值，仍应报原来的 P1 环；本次明确 skip 才能运行。
	if err := pipeline.Validate().Err(); err == nil || !strings.Contains(err.Error(), "stream lifecycle cycle") {
		t.Fatalf("unknown input must retain the lifecycle rejection: %v", err)
	}
	var in flow.Inputs
	skipStreamMust(t, flow.SkipSeed(&in, src))
	e := skipStreamExecution(t, pipeline, in)
	skipStreamAssertFlow(t, e, count)
}

func TestStreamSkipSeededChildStart(t *testing.T) {
	pipeline, src, count := skipStreamFlow(t)
	warm := pulse.NewKey[bool]("warm")
	skipStreamMust(t, pipeline.DeclareInput(pulse.NewPort(warm)))
	var warmed atomic.Int32
	skipStreamMust(t, pipeline.Add(pulse.NewNode("warm", "", flow.Requires(warm), nil, func(*flow.RunCtx) error { warmed.Add(1); return nil })))
	root := skipStreamGraph(t, "root")
	skipStreamMust(t, root.DeclareInput(pulse.NewPort(src), pulse.NewPort(warm)))
	// 一个 ready 输入使 Sub 真正进入 body，不能靠整步自动 skip 绕开 child.Start。
	skipStreamMust(t, flow.Sub(root, "flow", "", []flow.SubBind{flow.In(src, src), flow.In(warm, warm)}, pipeline))
	var in flow.Inputs
	skipStreamMust(t, flow.SkipSeed(&in, src))
	skipStreamMust(t, flow.Seed(&in, warm, true))
	e := skipStreamExecution(t, root, in)
	skipStreamAssertFlow(t, skipStreamChild(t, e, "flow"), count)
	if warmed.Load() != 1 {
		t.Fatalf("child's ready path did not execute: %d", warmed.Load())
	}
}

func TestStreamSkipUnknownAndReadyInputsRemainRejected(t *testing.T) {
	pipeline, src, _ := skipStreamFlow(t)
	if problems := pipeline.Topology().Problems; len(problems) != 1 || !strings.Contains(problems[0].Error(), "stream lifecycle cycle") {
		t.Fatalf("an ordinary unknown inlet was treated as skip: %v", problems)
	}
	ch := make(chan int)
	close(ch) // 即使空流能碰巧跑完，也不把具体业务数据当结构安全证明。
	var in flow.Inputs
	skipStreamMust(t, flow.Seed(&in, src, (<-chan int)(ch)))
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	e, err := pipeline.NewExecution(ctx, in)
	skipStreamMust(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), "stream lifecycle cycle") {
		t.Fatalf("ready input bypassed the lifecycle check: %v", err)
	}
}

// 普通节点全输入 skip 时 body 不进入，但节点/图级/执行级切面仍可以
// 在 gate 前写出 ready channel。没有切面时才能推导其输出为 skip。
func TestStreamSkipSubAspectOutputStaysUnknown(t *testing.T) {
	pipeline, src, _ := skipStreamFlow(t)
	root, pass := skipStreamGraph(t, "root"), skipStreamGraph(t, "pass")
	port := pulse.NewKey[<-chan int]("port")
	skipStreamMust(t, pass.DeclareInput(pulse.NewPort(port)))
	skipStreamMust(t, pass.DeclareOutput(pulse.NewPort(port)))
	var called atomic.Int32
	publish := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		called.Add(1)
		ch := make(chan int)
		close(ch)
		return flow.Set(rc, src, (<-chan int)(ch)) // 不推进 Sub body，父侧输出仍可 ready
	}
	skipStreamMust(t, flow.Sub(root, "source", "", []flow.SubBind{flow.FixSkip(port), flow.Out(port, src)}, pass, publish))
	skipStreamMust(t, flow.Sub(root, "flow", "", []flow.SubBind{flow.In(src, src)}, pipeline))
	if problems := root.Topology().Problems; len(problems) != 1 || !strings.Contains(problems[0].Error(), "stream lifecycle cycle") {
		t.Fatalf("Sub aspect-written output was inferred skipped: %v", problems)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	e, err := root.NewExecution(ctx, flow.Inputs{})
	skipStreamMust(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), "stream lifecycle cycle") {
		t.Fatalf("Start lost the Sub aspect boundary: %v", err)
	}
	if called.Load() != 0 {
		t.Fatal("failed Start executed the Sub aspect")
	}
}

func TestStreamSkipAspectOutputStaysUnknown(t *testing.T) {
	for _, where := range []string{"none", "node", "graph", "execution", "cut-inherited"} {
		t.Run(where, func(t *testing.T) {
			pipeline, src, count := skipStreamFlow(t)
			root := skipStreamGraph(t, "root")
			trigger := pulse.NewKey[bool]("source.trigger")
			// 独立组装一层，保留子图内的未知 channel 接口。
			var bodies, aspects atomic.Int32
			publish := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
				if rc.NodeID() == "generic-source" {
					aspects.Add(1)
					ch := make(chan int)
					close(ch)
					if err := flow.Set(rc, src, (<-chan int)(ch)); err != nil {
						return err
					}
				}
				return next(rc)
			}
			var options []flow.Option
			if where == "graph" {
				options = append(options, flow.WithAspects(publish))
			}
			if where == "cut-inherited" {
				options = append(options, flow.WithoutAspects())
			}
			wrapper := skipStreamGraph(t, "wrapper", options...)
			skipStreamMust(t, wrapper.DeclareInput(pulse.NewPort(trigger)))
			var nodeAspects []flow.Aspect
			if where == "node" {
				nodeAspects = []flow.Aspect{publish}
			}
			skipStreamMust(t, wrapper.Add(pulse.NewNode("generic-source", "", flow.Requires(trigger), flow.Provides(src), func(*flow.RunCtx) error { bodies.Add(1); return nil }, nodeAspects...)))
			// warm ready 使子图的挂载节点真正执行，保留 child.Start 的覆盖。
			warm := pulse.NewKey[bool]("warm")
			skipStreamMust(t, pipeline.DeclareInput(pulse.NewPort(warm)))
			skipStreamMust(t, pipeline.Add(pulse.NewNode("warm", "", flow.Requires(warm), nil, func(*flow.RunCtx) error { return nil })))
			skipStreamMust(t, wrapper.Add(pulse.NewNode("warm", "", nil, flow.Provides(warm), func(rc *flow.RunCtx) error { return flow.Set(rc, warm, true) })))
			skipStreamMust(t, flow.Sub(wrapper, "flow", "", []flow.SubBind{flow.In(src, src), flow.In(warm, warm)}, pipeline))
			skipStreamMust(t, flow.Sub(root, "wrapper", "", []flow.SubBind{flow.FixSkip(trigger)}, wrapper))
			var execOptions []flow.ExecOption
			if where == "execution" || where == "cut-inherited" {
				execOptions = []flow.ExecOption{flow.WithExecAspects(publish)}
			}
			if where == "none" || where == "cut-inherited" {
				e := skipStreamExecution(t, root, flow.Inputs{}, execOptions...)
				child := skipStreamChild(t, skipStreamChild(t, e, "wrapper"), "flow")
				skipStreamAssertFlow(t, child, count)
				if bodies.Load() != 0 || aspects.Load() != 0 {
					t.Fatal("known skipped source executed its body or a cut aspect")
				}
			} else {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()
				e, err := root.NewExecution(ctx, flow.Inputs{}, execOptions...)
				skipStreamMust(t, err)
				defer e.Cancel()
				if err := e.Start(); err == nil || !strings.Contains(err.Error(), "stream lifecycle cycle") {
					t.Fatalf("aspect-written output was incorrectly inferred skipped: %v", err)
				}
				if bodies.Load() != 0 || aspects.Load() != 0 {
					t.Fatal("failed Start executed user code")
				}
			}
		})
	}
}

// body 跳过不等于没有端点：切面在 next 前仍能 OpenStream / Send。
// 定义只知道 FixSkip；Start 还知道本轮 SkipSeed 和有效执行级切面。
func TestStreamSkipReaderChecksOutputFacts(t *testing.T) {
	for _, seed := range []string{"fixed", "root-seed"} {
		for _, where := range []string{"none", "node", "graph", "inherited", "execution", "cut-inherited", "cut-node", "cut-local"} {
			for _, reader := range []string{"none", "buffer-fits", "node", "outlet", "host"} {
				t.Run(seed+"/"+where+"/"+reader, func(t *testing.T) {
					trigger, key := pulse.NewKey[bool]("trigger"), pulse.NewKey[flow.Stream[int]]("stream")
					var opened, sent, bodies, sum atomic.Int32
					messages := 2
					if reader == "buffer-fits" {
						messages = 1 // 能放进缓冲也不能替代声明读者。
					}
					publish := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
						if rc.NodeID() == "writer" {
							writer, err := flow.OpenStream(rc, key, flow.WithBuffer(1))
							if err != nil {
								return err
							}
							opened.Add(1)
							for value := 1; value <= messages; value++ {
								if err := writer.Send(value); err != nil {
									return err
								}
								sent.Add(1)
							}
						}
						return next(rc)
					}
					var childOptions, rootOptions []flow.Option
					if strings.HasPrefix(where, "cut-") {
						childOptions = append(childOptions, flow.WithoutAspects())
					}
					if where == "graph" || where == "cut-local" {
						childOptions = append(childOptions, flow.WithAspects(publish))
					}
					if where == "inherited" || where == "cut-inherited" {
						rootOptions = append(rootOptions, flow.WithAspects(publish))
					}
					child, root := skipStreamGraph(t, "child", childOptions...), skipStreamGraph(t, "root", rootOptions...)
					skipStreamMust(t, child.DeclareInput(pulse.NewPort(trigger)))
					var aspects []flow.Aspect
					if where == "node" || where == "cut-node" {
						aspects = []flow.Aspect{publish}
					}
					skipStreamMust(t, child.Add(pulse.NewNode("writer", "", flow.Requires(trigger), flow.Provides(key), func(*flow.RunCtx) error { bodies.Add(1); return nil }, aspects...)))
					if reader == "node" {
						skipStreamMust(t, flow.ConsumeStream(child, "reader", "", key, func(_ *flow.RunCtx, value int) error { sum.Add(int32(value)); return nil }))
					}
					binds := []flow.SubBind{flow.FixSkip(trigger)}
					var in flow.Inputs
					if seed == "root-seed" {
						skipStreamMust(t, root.DeclareInput(pulse.NewPort(trigger)))
						skipStreamMust(t, flow.SkipSeed(&in, trigger))
						binds = []flow.SubBind{flow.In(trigger, trigger)}
					}
					outlet := reader == "outlet" || reader == "host"
					if outlet {
						skipStreamMust(t, child.DeclareOutput(pulse.NewPort(key)))
						skipStreamMust(t, root.DeclareOutput(pulse.NewPort(key)))
						binds = append(binds, flow.Out(key, key))
					}
					skipStreamMust(t, flow.Sub(root, "mount", "", binds, child))
					effective := where != "none" && where != "cut-inherited"
					hasReader := reader == "node" || reader == "host"
					// 未给本轮输入的定义不能假定 root SkipSeed；仅执行级切面不在定义里。
					definitionRejects := !hasReader && !outlet && (seed == "root-seed" || (effective && where != "execution"))
					problems := root.Topology().Problems
					validation := root.Validate().Err()
					if definitionRejects {
						if len(problems) != 1 || validation == nil || validation.Error() != problems[0].Error() || !strings.Contains(validation.Error(), "nothing consumes it") {
							t.Fatalf("Topology=%v Validate=%v; want one missing-reader diagnostic", problems, validation)
						}
					} else if len(problems) != 0 || validation != nil {
						t.Fatalf("definition rejected normal skip/reader/managed outlet: Topology=%v Validate=%v", problems, validation)
					}
					var options []flow.ExecOption
					if where == "execution" || where == "cut-inherited" {
						options = append(options, flow.WithExecAspects(publish))
					}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					e, err := root.NewExecution(ctx, in, options...)
					skipStreamMust(t, err)
					defer e.Cancel()
					var subscription *flow.StreamSubscription[int]
					if reader == "host" {
						subscription, err = flow.SubscribeStream(e, key)
						skipStreamMust(t, err)
					}
					start := e.Start()
					if effective && !hasReader {
						if start == nil || !strings.Contains(start.Error(), "nothing consumes it") {
							t.Fatalf("Start=%v; possible live output must have a reader", start)
						}
						if opened.Load() != 0 || sent.Load() != 0 || bodies.Load() != 0 || !errors.Is(e.Wait(), fault.ErrGraphNotStarted) {
							t.Fatal("rejected Start executed user I/O or started the execution")
						}
						return
					}
					skipStreamMust(t, start)
					if subscription != nil {
						if effective {
							for value := 1; value <= messages; value++ {
								delivery, err := subscription.Receive(ctx)
								skipStreamMust(t, err)
								if delivery.Value != value {
									t.Fatalf("host value=%d; want %d", delivery.Value, value)
								}
								sum.Add(int32(delivery.Value))
								skipStreamMust(t, delivery.Ack())
							}
							if _, err := subscription.Receive(ctx); !errors.Is(err, io.EOF) {
								t.Fatalf("host terminal=%v; want EOF", err)
							}
						} else if _, err := subscription.Receive(ctx); !errors.Is(err, fault.ErrSkipped) {
							t.Fatalf("absent host endpoint=%v; want skipped", err)
						}
					}
					skipStreamMust(t, e.Wait())
					if bodies.Load() != 0 || (!effective && (opened.Load() != 0 || sent.Load() != 0 || sum.Load() != 0)) {
						t.Fatal("normal skip entered the body or a cut/inexistent aspect")
					}
					if effective && (opened.Load() != 1 || sent.Load() != 2 || sum.Load() != 3) {
						t.Fatalf("reader failed to complete both sends: open=%d sent=%d sum=%d", opened.Load(), sent.Load(), sum.Load())
					}
					if outlet && !effective {
						_, state, err := flow.ReadOutput(e, key)
						skipStreamMust(t, err)
						if state != flow.SlotStateSkipped {
							t.Fatalf("normal skip output=%s", state)
						}
					}
				})
			}
		}
	}
}

func TestStreamSkipReaderWithoutAspectsKeepsExplicitExecAspects(t *testing.T) {
	trigger, key := pulse.NewKey[bool]("trigger"), pulse.NewKey[flow.Stream[int]]("stream")
	g := skipStreamGraph(t, "root", flow.WithoutAspects())
	var called atomic.Int32
	publish := func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
		called.Add(1)
		if _, err := flow.OpenStream(rc, key); err != nil {
			return err
		}
		return next(rc)
	}
	skipStreamMust(t, g.DeclareInput(pulse.NewPort(trigger)))
	skipStreamMust(t, g.Add(pulse.NewNode("writer", "", flow.Requires(trigger), flow.Provides(key), func(*flow.RunCtx) error { called.Add(1); return nil })))
	var in flow.Inputs
	skipStreamMust(t, flow.SkipSeed(&in, trigger))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	e, err := g.NewExecution(ctx, in, flow.WithExecAspects(publish))
	skipStreamMust(t, err)
	defer e.Cancel()
	if err := e.Start(); err == nil || !strings.Contains(err.Error(), "nothing consumes it") {
		t.Fatalf("WithoutAspects erased explicit ExecOption: %v", err)
	}
	if called.Load() != 0 {
		t.Fatal("rejected Start ran user code")
	}
}

// 原生流必须用已知 Tee 声明来检查，不能给手写 channel 凭空认一个发送端。
func TestStreamSkipReaderNativeOutputFacts(t *testing.T) {
	for _, aspect := range []bool{false, true} {
		for _, reader := range []string{"none", "node", "outlet"} {
			t.Run(fmt.Sprintf("aspect=%t/%s", aspect, reader), func(t *testing.T) {
				input, output := pulse.NewKey[<-chan int]("input"), pulse.NewKey[<-chan int]("output")
				child, root := skipStreamGraph(t, "child"), skipStreamGraph(t, "root")
				skipStreamMust(t, child.DeclareInput(pulse.NewPort(input)))
				var called, sum atomic.Int32
				var options []flow.StreamOption
				if aspect {
					options = []flow.StreamOption{flow.WithStreamAspects(func(rc *flow.RunCtx, next func(*flow.RunCtx) error) error {
						called.Add(1)
						ch := make(chan int, 1)
						defer close(ch)
						if err := flow.Set(rc, output, (<-chan int)(ch)); err != nil {
							return err
						}
						for _, value := range []int{1, 2} {
							select {
							case ch <- value:
							case <-rc.Context().Done():
								return rc.Context().Err()
							}
						}
						return next(rc)
					})}
				}
				skipStreamMust(t, flow.Tee(child, "writer", "", input, flow.Keys(output), options...))
				if reader == "node" {
					skipStreamMust(t, flow.Consume(child, "reader", "", output, func(_ *flow.RunCtx, value int) error { sum.Add(int32(value)); return nil }))
				}
				binds := []flow.SubBind{flow.FixSkip(input)}
				if reader == "outlet" {
					skipStreamMust(t, child.DeclareOutput(pulse.NewPort(output)))
					skipStreamMust(t, root.DeclareOutput(pulse.NewPort(output)))
					binds = append(binds, flow.Out(output, output))
				}
				skipStreamMust(t, flow.Sub(root, "mount", "", binds, child))
				problems, validation := root.Topology().Problems, root.Validate().Err()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				e, err := root.NewExecution(ctx, flow.Inputs{})
				skipStreamMust(t, err)
				defer e.Cancel()
				start := e.Start()
				if aspect && reader != "node" {
					if len(problems) != 1 || validation == nil || start == nil || !strings.Contains(start.Error(), "nothing consumes it") {
						t.Fatalf("native output lost its reader obligation: Topology=%v Validate=%v Start=%v", problems, validation, start)
					}
					if called.Load() != 0 {
						t.Fatal("rejected native graph ran aspect")
					}
					return
				}
				if len(problems) != 0 {
					t.Fatalf("legal native control rejected: %v", problems)
				}
				skipStreamMust(t, validation)
				skipStreamMust(t, start)
				skipStreamMust(t, e.Wait())
				if (!aspect && (called.Load() != 0 || sum.Load() != 0)) || (aspect && (called.Load() != 1 || sum.Load() != 3)) {
					t.Fatalf("native control calls=%d sum=%d", called.Load(), sum.Load())
				}
			})
		}
	}
}
