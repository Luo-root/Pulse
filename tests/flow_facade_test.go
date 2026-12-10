package pulse_test

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/Luo-root/pulse"
	coreerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

func TestFlowFacadeComposesGraph(t *testing.T) {
	input := flow.NewKey[int]("input")
	argument := pulse.NewKey[int]("argument")
	label := flow.NewKey[string]("label")
	computed := pulse.NewKey[int]("computed")
	output := flow.NewKey[int]("output")
	registry := pulse.NewRegistry()
	managedPublicOK(t, flow.RegisterKey(registry, input))
	managedPublicOK(t, pulse.RegisterKey(registry, argument))
	managedPublicOK(t, flow.RegisterKey(registry, computed))
	parentIn, err := registry.ResolveKey(input.Name(), "int")
	managedPublicOK(t, err)
	childPorts, err := registry.KeyRefs([]flow.NameType{
		{Name: argument.Name(), Type: "int"},
		{Name: computed.Name(), Type: "int"},
	})
	managedPublicOK(t, err)
	childIn, childOut := childPorts[0], childPorts[1]

	child, err := flow.New("child", "计算子图", pulse.WithMaxRunning(1))
	managedPublicOK(t, err)
	managedPublicOK(t, child.DeclareInput(pulse.PortRef(childIn), flow.NewPort(label)))
	managedPublicOK(t, child.DeclareOutput(flow.PortRef(childOut)))
	var newNode func(string, string, []flow.KeyRef, []flow.KeyRef, func(*flow.RunCtx) error, ...flow.Aspect) *flow.Node = pulse.NewNode
	var requires func(...flow.Key[int]) []flow.KeyRef = pulse.Requires[int]
	inputs := pulse.Deps(requires(argument), flow.Requires(label))
	managedPublicOK(t, child.Add(newNode("work", "读取动态端口与固定输入", inputs, flow.Provides(computed), func(rc *flow.RunCtx) error {
		if err := flow.WaitAll(rc, inputs...); err != nil {
			return err
		}
		value, err := pulse.Get(rc, argument)
		if err != nil {
			return err
		}
		text, err := flow.Get(rc, label)
		if err != nil {
			return err
		}
		return pulse.Set(rc, computed, value+len(text))
	}, flow.Retry(1, 0))))

	root, err := pulse.New("root", "使用根包挂载核心子图", flow.WithMaxRunning(2))
	managedPublicOK(t, err)
	managedPublicOK(t, root.DeclareInput(flow.PortRef(parentIn)))
	managedPublicOK(t, root.DeclareOutput(pulse.NewPort(output)))
	managedPublicOK(t, pulse.Sub(root, "mount", "混用类型化键与动态绑定", []flow.SubBind{
		flow.InRef(parentIn, childIn),
		pulse.Fix(label, "ok"),
		pulse.OutRef(childOut, pulse.Provides(output)[0]),
	}, child))
	managedPublicOK(t, root.Validate().Err())

	hooks := publicCheckpointStreamHooks()
	hooks.StreamHooks = nil
	hooks.OpenChild = func(_ context.Context, request flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
		if request.Site.Path != "mount" || len(request.Bindings) != 1 || request.Bindings[0].Child.Name != argument.Name() {
			return nil, fmt.Errorf("unexpected child checkpoint request: %+v", request)
		}
		return nil, nil
	}
	var finished pulse.Site
	observer := flow.ObserverFunc{GraphFinished: func(site pulse.Site, reason pulse.NodeFinishReason, err error) {
		if site.Path == "" && reason == flow.NodeCompleted && err == nil {
			finished = site
		}
	}}
	var in pulse.Inputs
	managedPublicOK(t, flow.Seed(&in, input, 40))
	options := []flow.ExecOption{pulse.WithExecObserver(observer), flow.WithExecCheckpoint("root", hooks)}
	execution, err := root.NewExecution(managedPublicContext(t), in, options...)
	managedPublicOK(t, err)
	defer execution.Cancel()
	var graph *flow.Graph = execution.Graph()
	if graph != root {
		t.Fatalf("Execution.Graph() = %p, want %p", graph, root)
	}
	managedPublicOK(t, execution.Start())
	managedPublicOK(t, execution.Wait())
	if want := execution.Site(); finished != want {
		t.Fatalf("GraphFinished site = %+v, want %+v", finished, want)
	}
	var readOutput func(*flow.Execution, flow.Key[int]) (int, flow.SlotState, error) = pulse.ReadOutput[int]
	value, state, err := readOutput(execution, output)
	managedPublicOK(t, err)
	if value != 42 || state != flow.SlotStateReady {
		t.Fatalf("ReadOutput = (%d, %s), want (42, ready)", value, state)
	}
}

func TestFlowFacadeComposesManagedStream(t *testing.T) {
	ctx := managedPublicContext(t)
	g, err := flow.New("stream", "从宿主订阅受管流")
	managedPublicOK(t, err)
	key := pulse.NewKey[flow.Stream[int]]("messages")
	managedPublicOK(t, g.DeclareOutput(flow.NewPort(key)))
	managedPublicOK(t, flow.ProduceStream(g, "source", "发送一条消息", key, func(_ *pulse.RunCtx, writer *pulse.StreamWriter[int]) error {
		return writer.Send(7)
	}, pulse.WithBuffer(1)))

	execution, err := g.NewExecution(ctx, flow.Inputs{}, pulse.WithExecMaxRunning(1))
	managedPublicOK(t, err)
	defer execution.Cancel()
	var subscribe func(*flow.Execution, flow.Key[flow.Stream[int]]) (*flow.StreamSubscription[int], error) = pulse.SubscribeStream[int]
	subscription, err := subscribe(execution, key)
	managedPublicOK(t, err)
	managedPublicOK(t, execution.Start())
	var delivery pulse.Delivery[int]
	delivery, err = subscription.Receive(ctx)
	managedPublicOK(t, err)
	if delivery.Value != 7 || delivery.Sequence != 1 {
		t.Fatalf("Receive = %+v, want value 7 at sequence 1", delivery)
	}
	managedPublicOK(t, delivery.Ack())
	if _, err := subscription.Receive(ctx); err != io.EOF {
		t.Fatalf("Receive after Ack = %v, want io.EOF", err)
	}
	managedPublicOK(t, execution.Wait())
}

func TestFlowFacadeStopUsesCanonicalSentinel(t *testing.T) {
	g, key, ctx := hostStreamGraph(t)
	stopped := make(chan struct{})
	sendResult := make(chan error, 1)
	managedPublicOK(t, flow.ProduceStream(g, "source", "宿主停止后尝试发送", key, func(rc *flow.RunCtx, writer *flow.StreamWriter[int]) error {
		select {
		case <-stopped:
			err := writer.Send(1)
			sendResult <- err
			return err
		case <-rc.Context().Done():
			return rc.Context().Err()
		}
	}))
	execution, err := g.NewExecution(ctx, pulse.Inputs{})
	managedPublicOK(t, err)
	defer execution.Cancel()
	subscription, err := pulse.SubscribeStream(execution, key)
	managedPublicOK(t, err)
	managedPublicOK(t, execution.Start())
	managedPublicOK(t, subscription.Stop(ctx))

	previous := pulse.ErrStreamStopped
	t.Cleanup(func() { pulse.ErrStreamStopped = previous })
	pulse.ErrStreamStopped = nil
	close(stopped)
	managedPublicOK(t, execution.Wait())
	select {
	case err := <-sendResult:
		if err != coreerrors.ErrStreamStopped {
			t.Fatalf("Send after Stop = %v, want %v", err, coreerrors.ErrStreamStopped)
		}
	default:
		t.Fatal("producer did not attempt Send after Stop")
	}
}
