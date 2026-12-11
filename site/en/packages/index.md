# Package reference

Pulse provides a graph execution core, with optional observation and YAML assembly packages. This page groups their entry points by responsibility so you can look up configuration, events, fields and strict semantics.

## Packages and dependencies

| Import path | Responsibility | Dependencies | Reference |
|---|---|---|---|
| `github.com/Luo-root/pulse` | Basic graph, node, and key constructors and convenience node-slot reads and writes | Standard library plus `core/flow` in the same module | [Go API documentation](https://pkg.go.dev/github.com/Luo-root/pulse) · [Current source](https://github.com/Luo-root/pulse) |
| `github.com/Luo-root/pulse/core/flow` | Graph definition, execution, nodes and ports, subgraphs, aspects, streams, checkpoint bridge, and state views | Standard library and `core/errors` in the same module | [core/flow package reference](/en/packages/core/flow/) |
| `github.com/Luo-root/pulse/core/errors` | Public sentinels, structured errors, and cause checks | Standard library | [core/errors package reference](/en/packages/core/errors/) · [Errors and troubleshooting](/en/reference/errors) |
| `github.com/Luo-root/pulse/observe` | Converts Observer callbacks into structured Records for text, slog, memory or asynchronous output | `core/flow`, standard library | [observe package reference](/en/packages/observe/) |
| `github.com/Luo-root/pulse/yaml` | Assembles YAML graphs from registered Run bodies and produces input plans or static topology | `core/flow`, `core/errors`, `gopkg.in/yaml.v3`, standard library | [yaml package reference](/en/packages/yaml/) |

Use `core/flow` for dependency declarations, ports, inputs, execution, and output reads in a complete workflow. The root package keeps only basic constructors and convenience node-slot reads and writes. Types from both packages interoperate. `observe` and `yaml` import `core/flow` directly and can be used independently.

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
