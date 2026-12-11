# Installation and versions

Use this page to choose a version matching the documentation, create a Go module, and inspect the dependency you actually use. Then continue to the [quick start](quickstart.md).

## Requirements

Pulse requires **Go 1.26.0 or later**, aligned with Durable. Check your toolchain:

```sh
go version
```

The execution engine and `pulse/observe` have no third-party runtime dependencies. `pulse/yaml` uses `gopkg.in/yaml.v3`.

## Choose a version

| Version | When to choose it | Documentation |
| --- | --- | --- |
| Release tag | Use a published release | Choose a tag from [Releases](https://github.com/Luo-root/pulse/releases) and use the docs from that tag |
| `main` | Follow the main branch | [Main branch](https://github.com/Luo-root/pulse/tree/main) |
| Local checkout | Run examples against the exact source tree you are reading | Use the local replacement below |

The docs and examples describe the source tree they come from. `go get github.com/Luo-root/pulse@main` resolves the main branch to a concrete version in `go.mod`. To pin a published release, use the same command with its tag in place of `main`.

## Create an example module

In the directory where you want the example:

```sh
mkdir pulse-example
cd pulse-example
go mod init example.com/pulse-example
```

Select the dependency using the table above. For a local checkout, set the replacement described below. Save the [quick-start program](quickstart.md) as `main.go`, then run:

```sh
go mod tidy
go run .
```

Commit your application's `go.mod` and `go.sum` so that teammates and CI use the same dependencies.

## Use matching local source

Obtain a checkout containing the changes you need and provided with these docs. The following assumes its directory is named `pulse`, next to the `pulse-example` module. Set a local replacement inside the example module:

```sh
go mod edit -replace=github.com/Luo-root/pulse=../pulse
```

After saving the example's `main.go`, run:

```sh
go mod tidy
go list -m github.com/Luo-root/pulse
go run .
```

An output containing `=> ../pulse` confirms that this local source is selected. Even if the left-hand version in `go.mod` is older, the replacement determines the implementation. Adjust the relative path for your layout. Do not commit a personal-machine path into a production application. After the changes merge, remove the replacement, select a public commit containing them, and commit the resolved version:

```sh
go mod edit -dropreplace=github.com/Luo-root/pulse
go get github.com/Luo-root/pulse@main
```

## Check the dependency

```sh
go list -m -json github.com/Luo-root/pulse
```

Without a local replacement, inspect the public commit selected by Version. With a replacement, check that Replace.Dir points to the checkout matching the docs. Also inspect `go.work` for intentional overrides. To test public dependencies independently, set `GOWORK=off` for that process; this does not remove a replace from `go.mod`, so check both. Do not change global Go settings for a one-off check.

## Packages and import paths

All packages belong to the same Go module. Use `core/flow` to assemble and run workflows and to read their outputs. The root `pulse` package provides basic constructors and convenience node-slot reads and writes. Streams and checkpoints also come from `core/flow`. Errors, observation, and YAML assembly each have their own packages.

```go
import (
	"github.com/Luo-root/pulse"
	pulseerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
	"github.com/Luo-root/pulse/observe"
	pulseyaml "github.com/Luo-root/pulse/yaml"
)
```

Keep only the packages your program uses, because Go rejects unused imports. See the [package reference](../packages/index.md) to choose and use the optional packages.

## Troubleshooting

**The compiler reports mismatched constructor or `Run` arguments.** Check the selected source first. Older tags, earlier development snapshots, and this API differ. All five node sugar constructors now take `description` after `id`, with an empty string allowed. Unmerged changes require the corresponding local checkout.

**The toolchain cannot be downloaded.** Use Go 1.26.0+ and check toolchain and module download access. Running Pulse requires no online service or credentials.

**You need recovery across process restarts.** Read the [checkpoint bridge](../reference/checkpoint.md) and follow the separate [Durable repository](https://github.com/Luo-root/pulse-durable)'s installation instructions. Pulse core does not store execution history.

Next: [Run your first workflow](quickstart.md).
