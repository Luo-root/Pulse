package pulse_test

import (
	"strings"
	"testing"

	p "github.com/Luo-root/pulse"
	flow "github.com/Luo-root/pulse/core/flow"
)

func TestHostStreamDefinitionCanBeValidatedBeforeSubscription(t *testing.T) {
	g, key, ctx := hostStreamGraph(t)
	streamAspectsMust(t, flow.ProduceStream(g, "source", "", key, func(_ *p.RunCtx, writer *flow.StreamWriter[int]) error {
		return writer.Send(42)
	}))
	streamAspectsMust(t, g.Validate().Err())
	execution, err := g.NewExecution(ctx, flow.Inputs{})
	streamAspectsMust(t, err)
	defer execution.Cancel()
	if err := execution.Start(); err == nil || !strings.Contains(err.Error(), "nothing consumes it") {
		t.Fatalf("declared outlet silently subscribed a reader: %v", err)
	}
	subscription, err := flow.SubscribeStream(execution, key)
	streamAspectsMust(t, err)
	streamAspectsMust(t, execution.Start())
	message, err := subscription.Receive(ctx)
	streamAspectsMust(t, err)
	if message.Value != 42 {
		t.Fatalf("message=%d", message.Value)
	}
	streamAspectsMust(t, message.Ack())
	streamAspectsMust(t, execution.Wait())
}
