[English](README_en.md) | [中文](README.md)

# core/errors

`github.com/Luo-root/pulse/core/errors` provides Pulse's error sentinels, structured errors, node skip signals, and error-chain checks. The package depends only on the Go standard library. Import it as `coreerrors` when also using the standard library's `errors` package.

## Match and propagate errors

Use the standard library's `errors.Is` to match sentinels and `errors.As` to read fields on structured errors. Add context with `%w` to preserve the cause for callers. This program reads the missing keys, checks the cause of a checkpoint failure, and shows the difference between an error tree that contains a skip and one whose branches are all skips.

```go
package main

import (
	"errors"
	"fmt"

	coreerrors "github.com/Luo-root/pulse/core/errors"
)

func main() {
	skipped := fmt.Errorf("collect inputs: %w", coreerrors.NoValue("topic"))
	var missing *coreerrors.SkipError
	if errors.As(skipped, &missing) {
		fmt.Println("missing keys", missing.Keys)
	}

	cause := errors.New("store unavailable")
	failure := &coreerrors.CheckpointError{Operation: "commit", Err: cause}
	fmt.Println("matches store error", errors.Is(failure, cause))

	mixed := errors.Join(skipped, failure)
	fmt.Println("contains skip", errors.Is(mixed, coreerrors.ErrSkipped))
	fmt.Println("only skip causes", coreerrors.OnlySkipCauses(mixed))
}
```

```text
missing keys [topic]
matches store error true
contains skip true
only skip causes false
```

## Public API

| Entry | Use |
| --- | --- |
| `ErrUndeclared`, `ErrConflict`, `ErrDuplicateSource` | Identify undeclared keys or endpoints, conflicting slot operations, and duplicate sources. |
| `ErrGraphStarted`, `ErrGraphNotStarted`, `ErrNextCalledTwice` | Identify invalid operations involving a sealed graph, execution startup, or aspect advancement. |
| `NoValue`, `*SkipError`, `ErrSkipped` | `NoValue` creates a node-level skip signal. `SkipError.Keys` lists absent keys and `Unwrap` returns `ErrSkipped`. |
| `ErrStreamStopped`, `ErrDeliveryExpired` | Identify stopped reading groups and expired message deliveries. |
| `*CheckpointError` | Identify a reliable hook, commit, or recovery protocol failure. `Operation` names the operation and `Unwrap` returns the original `Err`. |
| `*CheckpointNotStarted`, `*CheckpointScopeFailure` | Let the checkpoint integration signal cancellation before starting a reliable operation or a confirmed scope business failure. |
| `OnlySkipCauses`, `OnlyCancellationCauses` | Check whether the causes in an error chain all meet the skip or context cancellation condition. The engine also uses context and error origin to determine the outcome. |
| `AllBranches` | Check direct branches in order with a non-`nil` predicate supplied by the caller. Skip `nil` branches and stop at the first mismatch. It returns `true` when at least one non-`nil` branch exists and all of them match. |

`OnlySkipCauses` matches skip at the leaves. `OnlyCancellationCauses` uses `errors.Is` for a single-cause chain and checks each branch of a multi-cause wrapper. Callers handle panics from custom `Is` or `Unwrap` methods. Once `Wait` finalizes the execution, read `Execution.Snapshot().Graph.Status` for the final status. [Error reference](../../site/en/reference/errors.md)

When cancellation occurs before a reliable operation starts, checkpoint integrations can return a non-`nil` `*CheckpointNotStarted` directly. The engine checks the current call's cancellation context. `OpenChild` can return a non-`nil` `*CheckpointScopeFailure` directly to report a confirmed business failure, with no recovery results and a `Scope` that matches the request's nonempty `Attempt`.

If the checkpoint integration can validate and read nested pass-through references before the inner scope exists, `OpenChild` can also return the signal from `request.ScopeFailureWithNestedPassThrough()` directly. The same scope and empty-result conditions apply. The engine treats an additional wrapper such as `fmt.Errorf` with `%w` or `errors.Join` around any of these signals as a reliable failure. [Checkpoint reference](../../site/en/reference/checkpoint.md)

Managed streams use `err == io.EOF` to detect normal receive completion. When a producer fails with `io.EOF`, `errors.Is(err, io.EOF)` can identify the cause. When a `ConsumeStream` callback returns `ErrStreamStopped` directly, `ConsumeStream` stops the reading group after successfully acknowledging the current message. [Streams guide](../../site/en/guide/streams.md)

## Root package compatibility

The root `pulse` package retains its error type aliases, sentinel variables, and `NoValue` forwarding function. The engine uses the sentinel constants defined here, and assigning to a root variable changes that variable alone. Consult the migration guide when upgrading code that relies on reflection, YAML type tags, or direct error serialization. [Migration guide](../../site/en/reference/migration.md#migrate-to-the-shared-error-package) · [Go API documentation](https://pkg.go.dev/github.com/Luo-root/pulse/core/errors)
