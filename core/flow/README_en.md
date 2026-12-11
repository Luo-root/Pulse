[English](README_en.md) | [中文](README.md)

# core/flow

`github.com/Luo-root/pulse/core/flow` is Pulse's core package for graph definition, assembly, and execution. It also provides streams, the checkpoint bridge, the Registry, events, and state views. The package declares `package pulse`, and examples import it as `flow`. The root package `github.com/Luo-root/pulse` keeps basic graph, node, and key constructors plus convenience `Get` / `Set` functions. Its type aliases refer to the same types, so both packages can be used with the same graph.

`core/flow` depends on the Go standard library and `core/errors` in the same module. The root, `observe`, and `yaml` packages import `core/flow` directly. The error package defines error matching and cause checks. [core/errors package reference](../errors/README_en.md)

## Run a workflow

This program declares an integer inlet and outlet, adds a node, and supplies `21` as input for one execution. After the execution succeeds, `ReadOutput` returns `42` with a `ready` slot state.

```go
package main

import (
	"context"
	"fmt"
	"log"

	flow "github.com/Luo-root/pulse/core/flow"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	g, err := flow.New("double", "Double an input")
	if err != nil {
		return err
	}
	input := flow.NewKey[int]("input")
	result := flow.NewKey[int]("result")
	if err := g.DeclareInput(flow.NewPort(input)); err != nil {
		return err
	}
	if err := g.DeclareOutput(flow.NewPort(result)); err != nil {
		return err
	}
	node := flow.NewNode("calculate", "Double the value", flow.Requires(input), flow.Provides(result), func(rc *flow.RunCtx) error {
		value, err := flow.Get(rc, input)
		if err != nil {
			return err
		}
		return flow.Set(rc, result, value*2)
	})
	if err := g.Add(node); err != nil {
		return err
	}

	var inputs flow.Inputs
	if err := flow.Seed(&inputs, input, 21); err != nil {
		return err
	}
	exec, err := g.NewExecution(ctx, inputs)
	if err != nil {
		return err
	}
	if err := exec.Start(); err != nil {
		return err
	}
	if err := exec.Wait(); err != nil {
		return err
	}
	value, state, err := flow.ReadOutput(exec, result)
	if err != nil {
		return err
	}
	if state != flow.SlotStateReady {
		return fmt.Errorf("result slot is %s", state)
	}
	fmt.Printf("result=%d\n", value)
	return nil
}
```

`Graph` owns the topology and ports. Each `Execution` owns its inputs, slots, cancellation, and outcome. After assembly, call `Graph.Validate` to inspect `Errors` and `Warnings`, or use `Err()` on the report to retrieve the first blocking error. Successful validation seals the definition tree. `Execution.Start` also checks the inputs and conditions for that execution. [Lifecycle reference](../../site/en/reference/lifecycle.md)

## Implementation ownership

| Capability | API and implementation |
| --- | --- |
| Graph definition and execution | `Graph` stores declarations and `Execution` manages one run. `Graph.NewExecution` creates an execution and `Execution.Graph` returns its definition. `Validate` returns blocking errors and conditional warnings. [Definition](graph.go) · [Validation plan](validation_plan.go) · [Execution](execution.go) |
| Nodes, keys, and ports | `Node` and `RunCtx` define nodes and their read and write boundaries. `Key[T]` is the typed key used by nodes and hosts, `Port` declares a graph boundary, and `Inputs` supplies values for the current run. [Nodes](node.go) · [Keys, ports, and Registry](key.go) · [Inputs](inputs.go) |
| Subgraphs and composition | `Sub` mounts an existing definition. `In`, `Out`, and `Fix` describe bindings at the mount. `Join` and `FanOut` arrange batch inputs and processing. [Subgraphs](sub.go) · [Composition helpers](sugar.go) |
| Node dispatch, aspects, retries, and cancellation | `Aspect` wraps node execution. `Retry` isolates failed attempts' engine outputs, and `Timeout` sets a cooperative limit on the wrapped operation. [Aspects](aspect.go) · [Node execution and quotas](execution_run.go) |
| Streams and messages | `Produce`, `Consume`, and `Tee` use Go channels. Managed streams deliver and acknowledge messages through `OpenStream`, `Stream.Receive`, and `Delivery.Ack` or `Nack`. The host can register its reading group with `SubscribeStream` before startup. Nodes can use `HandleMessage` to process deliveries and stage writes. [Native streams](stream.go) · [Managed streams](managed_stream.go) · [Deliveries](managed_delivery.go) · [Host subscriptions](host_stream.go) · [Message processing](stream_process.go) |
| Child execution and stream completion | Child executions bind live streams and bridge ordinary outputs after success. The runtime finishes stream readers and writers. [Child execution](execution_sub.go) · [Stream completion](execution_stream.go) |
| Node and child checkpoints | Supply `CheckpointHooks` through `WithExecCheckpoint`. Integrators provide persistent storage. [Checkpoint bridge](checkpoint.go) · [Node attempts](checkpoint_run.go) · [Restore and value checks](checkpoint_restore.go) · [Child scopes](checkpoint_sub.go) |
| Managed stream checkpoints | `CheckpointStreamHooks` provides persistence boundaries for managed streams. [Protocol and records](checkpoint_stream.go) · [Shared Open and endpoint recovery](checkpoint_stream_open.go) · [Send, acknowledgement, and completion](checkpoint_stream_io.go) · [Message attempts and commit](checkpoint_message.go) |
| Events and queries | `Observer` receives lifecycle events and `AspectObserver` receives aspect events. `Graph.Topology` exposes the static graph and `Topology.Mermaid` renders it. `Execution.Snapshot` reads progress and `ReadOutput` reads declared outlets. [Events](observer.go) · [Topology](topology.go) · [Rendering](mermaid.go) · [Snapshots and outputs](snapshot.go) |

## Dynamic assembly and type identity

`KeyRef` is the public alias for an opaque key reference. Obtain dependency lists from typed keys with `Requires` and `Provides`, or resolve dynamic declarations with `Registry.ResolveKey` and `Registry.KeyRefs`. Use valid references with `PortRef`, `InRef`, and `OutRef`. A zero reference cannot declare a port.

`core/flow` retains the package name `pulse`, keeping short tags such as `pulse.Site` and `pulse.Stream[int]` available. Check the actual tags before upgrading if your program relies on reflected definition paths or uses Pulse types in generic type tags. [Migration guide](../../site/en/reference/migration.md) · [Go API documentation](https://pkg.go.dev/github.com/Luo-root/pulse/core/flow)
