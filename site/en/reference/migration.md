# Migration

This page records changes to the graph, execution, checkpoint, and stream APIs. Retain existing tests and verify the module version before upgrading.

## Installing v0.5.2

For v0.5.2, use the documentation and examples from that tag.

```sh
go get github.com/Luo-root/pulse@v0.5.2
go list -m github.com/Luo-root/pulse
```

v0.5.2 requires Go 1.26.0+. Commit your application's go.mod/go.sum; for development changes or local replacements, verify the source directory and resolved version. See the [unified production comparison](production-comparison.md) for current performance, storage and recovery measurements.

## Upgrade from v0.5.1 to v0.5.2

v0.5.2 is a compatible patch and still requires Go 1.26.0 or later. Existing v0.5.1 callers need no signature changes; update the dependency and run existing regressions. The object-model, sugar, and managed-stream sections below help callers of earlier releases or transitional development APIs; these capabilities were not first introduced by this patch.

This release improves sealed-definition validation reuse, shared-child assembly traversal, multi-output permission lookup, Mermaid wiring, and checkpoint declaration enumeration. Inputs, skips, aspects, quota pools, host subscriptions, and restoration records are still checked for each run. Topology now preserves cycle and stream diagnostics in visible child views beneath an invalid ancestor binding; Validate and Start continue to reject missing bindings.

Benchmark tools now verify raw hashes and counts before resume writes, check actual CLI parallelism, reject invalid matrices early, and retain stdout after recovery timeouts. Nonempty older interrupted reports without a verifiable digest are rejected. Older complete reports can be checked against their final hash, while the existing same-sampler-version restriction remains.

The [unified production comparison](production-comparison.md) retains original measurement dates, versions, and failure statuses; historical data are not relabeled as v0.5.2. See the [v0.5.2 Release](https://github.com/Luo-root/pulse/releases/tag/v0.5.2) for the complete changes.

## Migrate to the shared error package

Use `github.com/Luo-root/pulse/core/errors` for `NoValue`, `SkipError`, `CheckpointError`, `CheckpointNotStarted`, `CheckpointScopeFailure`, and the sentinels below. This guide uses `pulseerrors` to distinguish it from Go's standard `errors` package. Continue to match errors with `errors.Is` and `errors.As`.

`ErrUndeclared`, `ErrConflict`, `ErrGraphStarted`, `ErrGraphNotStarted`, `ErrDuplicateSource`, `ErrNextCalledTwice`, `ErrSkipped`, `ErrStreamStopped`, `ErrDeliveryExpired`.

Sentinels are now constants with an `Error()` method. Remove assignments to the former root variables. Define a separate application error for your own failures and use `errors.Is` to check the identity of a sentinel returned by the engine.

Marshalling a sentinel directly with `encoding/json` or `gopkg.in/yaml.v3` now yields its message as a string, where it previously yielded an empty object. This applies when a field such as `Snapshot().Graph.Err` or `observe.Record.Err` directly holds a sentinel. Define an explicit error field if your application exposes a fixed data format. The built-in `SlogSink` and `LineSink` continue to use the same error text.

When `SkipError`, `CheckpointError`, `CheckpointNotStarted`, or `CheckpointScopeFailure` are registered as business key types, their tags may change, including inside containers and generic instances. In the upgraded application, call `reg.TypeTagOf(name)` for each affected key on the application's Registry. Update `requires[].type`, `provides[].type`, and `seeds[].key.type` in the root and child YAML graphs. Run `yaml.Load` with that Registry and then run your workflow tests. Roll back the YAML configuration together with the old binary.

Durable applications that persist business values of these types need a separate compatibility check for old records, types, and fingerprints. That verification is tracked with the Durable migration. [#593](https://github.com/Luo-root/pulse/issues/593)

## Migrate to core/flow

The next minor release narrows the root package's package-level API. You can still define, wire, validate, run, and read results from ordinary workflows by importing `github.com/Luo-root/pulse` alone. The method sets are unchanged, including `Graph.Add`, `Graph.Validate`, `Graph.NewExecution`, `Execution.Start`, and `Execution.Wait`. The retained types are aliases of `core/flow` types, so functions and methods in either package accept the same values.

| Capability | Names retained in the root package |
| --- | --- |
| Graph and execution | `Graph`, `Execution`, `Option`, `ExecOption`, `ValidationReport`, `New`, `WithMaxRunning`, `WithExecMaxRunning` |
| Nodes and aspects | `Node`, `RunCtx`, `RunFunc`, `Aspect`, `NewNode`, `Requires`, `Provides`, `Deps`, `Get`, `TryGet`, `Set`, `Skip`, `WaitAll`, `Only`, `Retry`, `Timeout`, `NamedAspect`, `WithAspects`, `WithExecAspects`, `WithoutAspects` |
| Keys, ports, and results | `Key`, `Port`, `Inputs`, `SlotState`, `NewKey`, `NewPort`, `Keys`, `Seed`, `SkipSeed`, `ReadOutput`, `SlotStatePending`, `SlotStateReady`, `SlotStateSkipped` |
| Assembly and batching | `SubBind`, `Batch`, `BatchItem`, `Sub`, `In`, `Out`, `Fix`, `FixSkip`, `Join`, `FanOut` |

Use `core/errors` for the names listed in the previous section. All other former root package-level names are available from `github.com/Luo-root/pulse/core/flow` under the same names and signatures. For example, use `flow.OpenStream`, `flow.WithExecCheckpoint`, `flow.NewRegistry`, and `flow.WithExecObserver`. Import `core/flow` as `flow` when the same file uses the root package. To name a key reference explicitly, use `flow.KeyRef` with a reference from `ResolveKey`, `Requires`, or `Provides`. Continue to import `observe` and `yaml` from their own packages. [core/flow reference](../packages/core/flow/)

From the Pulse repository root, use commands such as `go doc ./core/flow Graph.Add` to read method documentation for aliased types.

The package name in `core/flow` is `pulse`. Short tags such as `int`, `pulse.Site`, and `pulse.Stream[int]` keep their spelling. The moved types now report `github.com/Luo-root/pulse/core/flow` through `reflect.Type.PkgPath()`, including when used through root aliases. Update type matchers that depend on the defining path. Tags for generic instances containing Pulse types may include that full path, for example an application's own `payload[pulse.Site]`.

Encoders may also derive type names from the defining path. For example, `encoding/gob` with `gob.Register(flow.Site{})` generates a new name for `flow.Site` values stored in interfaces. To keep the name used by existing data, use `gob.RegisterName("github.com/Luo-root/pulse.Site", flow.Site{})` in the upgraded reader and writer. For other affected types, use the corresponding names already stored in the data. The type identity and encoding changes in this section ship in a minor release.

Build the application's Registry with the upgraded code. Check affected keys with `reg.TypeTagOf(name)` and update `requires[].type`, `provides[].type`, and `seeds[].key.type` in the root and child graphs. Run `yaml.Load` with the same Registry, followed by application regression tests. `yaml.Analyze` preserves tags as written in the configuration. `yaml.Load` checks them against the registered types. Roll back the configuration together with the old binary.

Before upgrading a Durable application, verify `Resume` on a copy of the old records. For example, when the type label of a key such as `Payload[pulse.Site]` changes with its definition path, the old record's definition fingerprint will differ and `Resume` will return `durable.ErrConflict`. Keep the affected records and their matching binary and configuration. The paired tests cover writing and recovering records across processes with the same code version. [Durable old-record compatibility #163](https://github.com/Luo-root/pulse-durable/issues/163)

## Migrate to the validation report

`(*Graph).Validate()` returns a `pulse.ValidationReport`. `Errors` lists issues that prevent the definition from passing validation, and `Warnings` lists risks that depend on runtime conditions. With warnings alone, validation succeeds and seals the entire definition tree. `Err()` returns the first error, or `nil` when `Errors` is empty. Callers that use `Validate` as a `func() error` can wrap `g.Validate().Err()` in a function.

```go
report := g.Validate()
for _, warning := range report.Warnings {
    log.Print(warning)
}
if err := report.Err(); err != nil {
    return err
}
```

Callers migrating from v0.5.2 can replace `g.Validate()` with `g.Validate().Err()` where they only need the first blocking error.

## Node sugar constructors gain a description

`Join`, `FanOut`, `Produce`, `Consume`, and `Tee` now take `description string` after `g, id`. Add a business description or `""` after the node ID; shift the remaining arguments one position to the right. Callbacks, aspects, and stream options keep their meanings.

```go
Join(g, id, description, ins, out, fn, aspects...)
FanOut(g, id, description, in, outs, fn, aspects...)
Produce(g, id, description, out, fn, opts...)
Consume(g, id, description, in, fn, opts...)
Tee(g, id, description, in, outs, opts...)
```

These show argument shapes. Every FanOut worker shares the description and retains its existing `id-1` through `id-N` identity. The description is static metadata in Topology / Snapshot, with no runtime setter.

These signatures are part of the v0.5.2 API. Use [matching local source](../guide/installation.md) when testing development changes.

## Local aspect options for stream nodes

`Produce`, `Consume`, and `Tee` accept `WithStreamAspects(aspects ...Aspect) StreamOption` for local aspects. Produce/Tee can combine it with existing `WithBuffer` options. Consume gains `opts ...StreamOption`; existing direct calls without options still work. Code storing an instantiated Consume function as a fixed function type must update that type to include variadic StreamOption or adapt it through a wrapper.

Repeated `WithStreamAspects` options append in declaration order. Graph aspects wrap execution aspects, which wrap local aspects. The option copies the input slice at creation, and applications and assembled nodes keep independent lists. Options are reusable; callers still synchronize business state captured by aspect closures. Empty configurations are valid, and nil StreamOption values are ignored.

Consume creates no send buffer: a positive `WithBuffer` fails during assembly without leaving a node. Zero and negative sizes retain the existing no-change rule. Local Timeout covers input waits, channel operations, and callbacks; expiry cancels and waits for inner work to exit, and a truncated stream remains an execution failure. Produce/Tee still reject Retry write staging. Whole-node Retry on Consume cannot rewind or replay consumed elements. See the complete [streams example](../guide/streams.md).

## Managed streams, live Sub, and incremental recovery

| Migration area | Native compatibility behavior | Managed contract |
|---|---|---|
| Keys and helpers | Key[<-chan T], Produce/Consume/Tee remain | Key[Stream[T]], ProduceStream/ConsumeStream/TeeStream, with description after id |
| Reading | Taking from a channel has no acknowledgement | Receive yields Delivery; explicit Ack releases total in-flight capacity; Nack requeues the same sequence |
| Buffer and quota | Default unbuffered, quota held throughout, conservative capacity checks | Default in-flight limit 1; managed waits release quota and reacquire before business resumes; purely managed pipelines progress with quota 1 |
| Retry | No automatic rewind or message reliability | Finite HandleMessage; progressive SendAt continues by explicit source cursor |
| Sub | Old docs described all outputs waiting for completion | In stably binds pending slots; Stream/native-channel Out binds early; ordinary Out waits for successful child.Wait |
| Host | ReadOutput only after Wait | SubscribeStream after NewExecution and before Start; consume and Ack or Stop |
| Checkpoints | Native and nested channels remain rejected | Four ordinary hooks remain valid; optional complete six-entry StreamHooks separate messages from descriptors |

Native helpers support WithStreamAspects but reject WithStreamSource/WithMessageHandling; they do not silently acquire reliability. ConsumeStream rejects positive WithBuffer; ProduceStream rejects nonempty message handling. WithMessageHandling configures finite managed consumer/Tee attempts. Failed results stay unpublished; closures and external effects do not roll back.

Sub has no aggregate input gate. All skipped inlets still create a child whose independent sources may run. Ordinary Retry rejects actual external streams; absence proven through nested bindings remains normal. Complete finite internal pipelines bridging only ordinary values may retry together. Multiple Out aliases of a completed stream share one recovery ledger; the body stays skipped while Done and the tail are rebuilt. Active sources without continuation promises reject recovery. A host subscription makes a pass-through inlet required for this run, needing Seed/SkipSeed. Wait does not drain for the host. See the [stream guide](../guide/streams.md) and [checkpoint reference](./checkpoint.md). Durable provides storage and process recovery.

## Migrate object responsibilities first

| Concern | Before migration | v0.5.2 |
|---|---|---|
| Graph | One run's definition, slots, context, and error | Reusable static definition |
| Context | Bound when constructing the graph | Supplied to NewExecution or Run |
| External data | Written into the graph object | Declare an input, then write this run's Inputs |
| Execution control | Graph handles start, wait, and error | Execution handles Start, Wait, Err, Cancel |
| Repeated runs | Rebuild the run object | Create multiple Executions from one Graph |
| Observer callbacks | Identified by graph ID | Site carries Graph, Execution, Path |

Do not add Reset to a definition or cache the last Execution as its state. Cross-run business state belongs to the host, not implicitly to Graph slots.

## Current construction entries

Place this fragment in an assembly function returning `error`, with `pulse` imported. Description fields may be empty but their argument positions must remain:

```go
request := pulse.NewKey[string]("request")
result := pulse.NewKey[string]("result")
g, err := pulse.New("migration-demo", "Reusable processing flow")
if err != nil {
	return err
}
if err := g.DeclareInput(pulse.NewPort(request)); err != nil {
	return err
}
if err := g.DeclareOutput(pulse.NewPort(result)); err != nil {
	return err
}
if err := g.Add(pulse.NewNode("copy", "Forward the request",
	pulse.Requires(request), pulse.Provides(result),
	func(rc *pulse.RunCtx) error {
		value, err := pulse.Get(rc, request)
		if err != nil {
			return err
		}
		return pulse.Set(rc, result, value)
	})); err != nil {
	return err
}
var in pulse.Inputs
if err := pulse.Seed(&in, request, "hello"); err != nil {
	return err
}
```

Use `g.Run(ctx, in)` and handle its error when no result handle is needed. For results or progress, create an Execution, Start successfully, Wait, then call `pulse.ReadOutput(e, result)`. The complete host sequence is in [inputs and outputs](../guide/inputs-outputs.md).

The first argument to Seed, SkipSeed, and both name-based input entries is now the address of Inputs. Ports belong to definitions; values belong to this run. Missing required inputs fail at NewExecution/Start rather than waiting for timeout. Zero keys, duplicate input writes, and nil interface inputs are rejected explicitly.

## Migrate topology and children

Successful Validate seals the entire subtree, as does successful Start. Move declarations that could previously be appended before the first successful validation. Use Topology to query structure and problems without assuming definitions remain mutable after validation.

Sub mounts an assembled child definition using an ID, description, binds, and child. Its interface must consist of DeclareInput/DeclareOutput ports. In carries parent values into the child; Out bridges child outputs back. Fix/FixSkip supply mount-specific inputs. Every run and mount has an independent child execution with cancellation derived from the parent node context.

Build static subtrees at assembly time. Supply per-run values through input ports rather than storing them in the child definition.

## Migrate observation, results, and retry

Every custom Observer callback receives Site. Preserve Execution and nonempty Path in records rather than grouping concurrent runs by Graph alone. Give each run a fresh TraceID. WithExecObserver overrides are suitable when reusing a definition.

Snapshots belong to Execution and contain no business values. Static structure belongs to Topology; pass WithMermaidSnapshot to Topology for state diagrams. Hosts read declared outputs only, checking error before ready, skipped, or optional pass-through pending. Callers of transitional value-bearing snapshots should move to ReadOutput.

Failed Retry attempts now stage and discard outputs, so downstream nodes never see failed versions. Success or normal skipping commits the write set. Custom aspects that repeatedly call next are no longer legal retries; use built-in Retry. An error chain containing CheckpointError stops Retry even when this graph has no checkpoints: an unconfirmed reliable operation may already have taken effect. Business code still owns external-effect idempotency. See [retry, timeout, and cancellation](../guide/retry-cancellation.md).

Existing Observers need no additional methods. For aspect facts, implement optional AspectObserver or use RecordObserver to receive Retry/Timeout records automatically. The original five lifecycle callback counts remain unchanged. Independent RPC context errors remain failures; local Cancel cleanup after returning does not relabel them as cancellation. See [observation](../guide/observability.md) for phases and attribution.

Timeout cancels its inner context at expiry and waits for the body to exit. Code that depended on forced return at the deadline must make blocking operations honor rc.Context and finish its own work before the node returns.

## Unicode and UTF-8 quoting in text logs

`observe.AppendTextValue` now checks non-ASCII text using the same rules as slog.TextHandler: Unicode whitespace, non-printable characters and invalid UTF-8 trigger Go string quoting and escaping. For example, `a…b` containing U+0085, U+009B, U+2028 or U+00A0 is quoted with that character escaped, and byte FF is encoded as `\xff`. The valid replacement character U+FFFD also conservatively triggers quoting. Ordinary Chinese text and printable emoji retain their original output.

The rule applies to attribute keys and string values, source, host, error, trace, and host renderers using these primitives. Corresponding fragments from the built-in LineSink and AppendTextValue / AppendAttrs / AppendAttrsExcept remain byte-identical. Text-log parsers and fixed-output assertions should update expectations for these inputs and decode quoted fields as Go string literals.

v0.5.2 uses these text-encoding rules; update log parsers and fixed-output tests when migrating.

## Migrate YAML and recovery integrations

YAML Load returns a definition and SeedPlan, with no execution context in assembly options. Resolve plan.Inputs for each run, then supply ctx and Inputs to execution. Complete added root declarations before Validate.

Analyze takes YAML bytes and LoadOptions without Registry. Its types are document labels; Load and Inputs still verify actual types and values. Install observers and per-run configuration through definition or Execution entries. Declaration preview does not execute those callbacks.

Load and Analyze now reject unknown configuration fields and additional YAML documents. Put custom business data inside `from.value`, or interpret custom `from.kind` values in a host resolver; do not add undeclared fields to configuration structures. Load separate documents separately instead of depending on the previous first-document-only behavior.

Recovery uses explicit WithExecCheckpoint and RestoreNodes. Snapshot is not a persistent recovery interface. Stable RunIDs, versions, codecs, storage, and ownership belong to Durable. Ordinary executions need no reliable hooks. See [checkpoints](./checkpoint.md).

## Validate after upgrading

1. Compile all call sites, checking context placement, descriptions, input addresses, and execution handles.
2. Verify business results for present values, normal skipping, real failure, and cancellation separately.
3. Run one definition twice and check captured business state under concurrent runs or multiple child mounts.
4. Verify that failed Retry writes are no longer visible and review external idempotency boundaries.
5. Update both languages and copyable examples, then run project tests.

Compilation alone cannot prove that skipping and failure stay distinct or that shared business objects are concurrency-safe. For execution failures, consult the [error reference](./errors.md), then [lifecycle](./lifecycle.md) for startup and finalization conditions.

## Next steps

Use the [guides](../guide/orchestration.md) to update individual topics. When reading implementation or historical designs, use this page's version scope to distinguish released APIs, current development behavior, and future plans.
