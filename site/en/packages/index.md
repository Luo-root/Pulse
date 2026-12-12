# Package reference

Pulse provides a graph execution core, with optional observation and YAML assembly packages. This page groups their entry points by responsibility so you can look up configuration, events, fields and strict semantics.

## Packages and dependencies

| Import path | Responsibility | Direct imports (standard library omitted) | Reference |
|---|---|---|---|
| `github.com/Luo-root/pulse` | The five constructors `New`, `NewNode`, `NewKey`, `NewPort`, and `NewRegistry` | `flow`, `internal/engine` | [Quick start](/en/guide/quickstart) · [Current source](https://github.com/Luo-root/pulse) |
| `github.com/Luo-root/pulse/flow` | Workflow types, slot access, dependency declarations, execution, streams, checkpoints, and state views | `internal/engine` | [flow reference](/en/packages/flow/) |
| `github.com/Luo-root/pulse/fault` | Public sentinels, structured errors, and cause checks | None | [fault reference](/en/packages/fault/) · [Errors and troubleshooting](/en/reference/errors) |
| `github.com/Luo-root/pulse/observe` | Converts Observer callbacks into structured records | `flow` | [observe reference](/en/packages/observe/) |
| `github.com/Luo-root/pulse/yaml` | Assembles a graph, produces an input plan, or previews static topology | `pulse`, `flow`, `fault`, `gopkg.in/yaml.v3` | [yaml reference](/en/packages/yaml/) |

`internal/engine` implements workflow objects and execution inside the module and depends on `fault`. Applications create objects with `pulse` and use them through `flow`. For example, `pulse.New` returns a `*flow.Graph`. Call `g.Add` to assemble the graph and `g.Validate` to check it. Run `go doc github.com/Luo-root/pulse/flow Graph` to look up methods. [Migration guide](../reference/migration.md)

## Find the right reference

| Question | Entry |
|---|---|
| How does a definition differ from an execution, and how do I declare inputs or read outputs? | [Core concepts](/en/guide/concepts) · [Inputs and outputs](/en/guide/inputs-outputs) |
| How do nodes connect, subgraphs mount, and retries or cancellation work? | [Orchestration](/en/guide/orchestration) · [Static subgraphs](/en/guide/subgraphs) · [Retries and cancellation](/en/guide/retry-cancellation) |
| When is an event emitted, how do TraceID and Execution differ, and when must a sink flush? | [observe package reference](/en/packages/observe/) |
| Which YAML fields exist, how are factories and types registered, and what do Load and Analyze validate? | [yaml package reference](/en/packages/yaml/) |
| How do I integrate observation or declarative assembly from the beginning? | [Graph observation guide](/en/guide/observability) · [Declarative assembly guide](/en/guide/assembly) |

Package references provide complete minimal programs and lookup tables. Guides explain the integration step by step. The site generates these package references from their bilingual README files.

## Documentation version

See [Installation and versions](../guide/installation.md) to select the source that matches these references.
