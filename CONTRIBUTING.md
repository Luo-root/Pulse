# Contributing to Pulse

Pulse is an open-source Go library, still pre-1.0 (`v0.x`). Contributions are welcome.
The rules below are mostly about **how** work is proposed — not about who proposes it.

Both halves of this file are equivalent: English first, 中文在后. Read whichever you prefer;
if they ever disagree, the English text is the reference.

By participating you agree to the [Code of Conduct](CODE_OF_CONDUCT.md).

---

## English

### Before you start

- **Non-trivial changes start as an issue.** Anything that changes behavior, a public API, a
  documented contract or the repository layout opens an issue first — the issue is where the
  design gets settled, *before* code exists. Typo fixes and small patches that clearly belong
  to an existing issue may go straight to a pull request.
- **Keep pull requests reviewable.** Aim for roughly **~1000 changed lines** per PR. If it
  grows past that, split it into stacked PRs rather than one big drop.
- **Never push to `main`.** Work on a branch (`feat/…`, `fix/…`, `docs/…`, `chore/…`) and open
  a pull request.
- **Security problems do not go into the issue tracker** — see [SECURITY.md](SECURITY.md).

### What an issue must contain

Design proposals and maintenance issues answer these questions in order:

1. **What to do** — the concrete deliverable.
2. **What *not* to do** — the explicit non-goals. This is what keeps a ticket from growing
   while it is being worked on.
3. **Why** — the problem it solves, and what goes wrong if it is not solved.
4. **Design rationale** — how it will be built, which contracts it touches, and which
   alternatives were rejected and why.
5. **Acceptance criteria** — a checklist that can be verified one item at a time.

Use the dedicated form for bug reports, feature requests, and design proposals:

- **Bug report** — reproduction steps, expected vs. actual behavior, and the environment you
  ran in (OS, Go version, Pulse version or commit). *A bug that cannot be reproduced cannot be
  fixed*: a report without a reproduction is likely to be closed as `question`.
- **Feature request** — describe the problem first, then survey how comparable projects solve
  it. Lay out the options and their trade-offs, **including "do nothing"**, and explain your
  recommendation with evidence. The implementation plan can remain undecided.
- **Design proposal** — use the design issue form (`Task`). State the current evidence, the
  affected dependencies, the alternatives (including keeping things as they are), and what
  remains undecided. A proposal that belongs in `docs/design/` states its status and links the
  tracking issue. Approval is not implementation; keep experiments and delivery in separate PRs.

### What a pull request must contain

- **The issue it serves** — write `see #N`. Use a closing keyword only if the PR really
  finishes that issue.
- **Primary type** — choose bug, feature, design, maintenance, or CI in the shared PR template.
- **What changed** — the diff in prose.
- **What is new** — new packages, new exported API, new behavior.
- **Impact / blast radius** — who is affected, whether a frozen contract moves, whether
  anything breaks.
- **How it was tested** — the exact commands and what you observed. "CI is green" is a result,
  not a test plan.
- **Review focus** — where you want a second pair of eyes, and what you are unsure about.

For each relevant claim, state the promised behavior, the evidence, and what remains unverified.

| Type | Evidence to include |
| --- | --- |
| Bug | Trigger and cause, a regression that fails before and passes after the fix, and a neighboring valid case that still works. |
| Feature | Public usage and defaults, success and failure cases, compatibility with existing calls, and updated documentation. |
| Design | Alternatives and trade-offs, evidence already collected, and steps for verification and rollback. Keep the proposal PR separate from implementation. |
| Maintenance | Before/after paths and validation, including which white-box and public-API assertions stay in place. |
| CI | Triggers, permissions, positive and negative controls, changes to required checks, and rollback. |

Before pushing, check the commits and diff against the intended base. When you push a change
for review, open or update its PR as part of the same delivery. Verify the PR's base, head commit,
and tracking issue, then share the PR link. A pushed branch without a PR is not a completed
handoff. Leave merging and releases to the maintainer.

### Local development

Requires **Go 1.26.0+** — the toolchain downloads itself if it is missing.
See the [CI check guide](.github/CI.md) for the runner environment, triggers, and failure diagnosis.

```bash
go build ./...                                  # compilation
go vet ./...                                    # static checks
"$(go env GOROOT)/bin/gofmt" -l $(git ls-files '*.go')  # formatting: empty output = pass
go test -race -count=1 ./...                    # the regression CI runs on every PR
```

`go vet` and the format check are CI gates, and the format gate goes through
`$(go env GOROOT)/bin/gofmt` on purpose: a stale `gofmt` on `PATH` cannot parse newer syntax and
reports the whole tree as unformatted. Both tool failure and non-empty output fail the gate:
`gofmt -l` lists offending files and can still exit 0.

The tests make **no live API calls** and need no credentials. `go.mod` requires only
`gopkg.in/yaml.v3`; with the toolchain and modules cached, the whole suite runs offline.

For documentation changes, also run the signature gate and its negative controls:

```bash
go test -count=1 -run '^TestDocs(ExamplesUseCurrentSignatures|ExampleGateNegativeControls)$' .
```

The gate checks copyable entries in tracked Markdown and Vue files, including the home-page
Go example. Update both languages together; the gate does not replace compilation of complete
examples or a site build.

**Never commit credentials.** `.env`, `.env.*`, `*.pem` and `*.secrets` are gitignored, and
secret scanning with push protection is enabled on this repository.

### Repository map

The root `pulse` package provides five constructors. [`flow`](flow/README_en.md)
exposes workflow assembly, graph validation and execution. Each `Execution` runs nodes as data arrives and
exposes outputs and observation state. Run the focused checks from the repository root and
use the full suite for broader regression coverage.

| Responsibility | Start here | Focused check |
| --- | --- | --- |
| Definitions, typed keys, ports and validation plans | [`graph.go`](internal/engine/graph.go), [`key.go`](internal/engine/key.go), [`problems.go`](internal/engine/problems.go), [`validation_plan.go`](internal/engine/validation_plan.go) | `go test -run '^TestValidationPlanSharedDefinitionsAcrossRoots$' ./internal/engine` |
| Execution, slots and subgraph wiring | [`execution.go`](internal/engine/execution.go), [`slot.go`](internal/engine/slot.go), [`execution_run.go`](internal/engine/execution_run.go) for node dispatch and quotas, [`sub.go`](internal/engine/sub.go) for assembly, [`execution_sub.go`](internal/engine/execution_sub.go) for running and bridging children | `go test -run '^TestSubBridgesValues$' ./internal/engine` |
| Streams and reader groups | [`stream_problems.go`](internal/engine/stream_problems.go) and [`stream_lifecycle.go`](internal/engine/stream_lifecycle.go) check declarations and static wait cycles. [`execution_stream.go`](internal/engine/execution_stream.go) finishes runtime streams. [`managed_stream.go`](internal/engine/managed_stream.go), [`managed_delivery.go`](internal/engine/managed_delivery.go), and [`host_stream.go`](internal/engine/host_stream.go) own endpoints, delivery and host subscriptions. | `go test -run '^TestManagedRuntimeAliasReaderGroups$' ./tests` |
| Checkpointing and recovery | [`checkpoint.go`](internal/engine/checkpoint.go) defines the node bridge. [`checkpoint_run.go`](internal/engine/checkpoint_run.go) runs attempts, [`checkpoint_restore.go`](internal/engine/checkpoint_restore.go) validates and restores results, and [`checkpoint_sub.go`](internal/engine/checkpoint_sub.go) handles child scopes. The stream protocol is in [`checkpoint_stream.go`](internal/engine/checkpoint_stream.go). Its runtime sources are listed in the [package index](flow/README_en.md#implementation-ownership). | `go test -run '^TestCheckpointRestoreBatchAndLifecycle$' ./internal/engine` |
| Outputs, views and observation | [`snapshot.go`](internal/engine/snapshot.go), [`topology.go`](internal/engine/topology.go), [`mermaid.go`](internal/engine/mermaid.go), [`observer.go`](internal/engine/observer.go). Aggregation and rendering live in [`observe/`](observe/). | `go test -run '^TestSnapshotLifecycleAndObserverOrder$' ./internal/engine` · `go test ./observe` |
| YAML assembly and analysis | [`yaml/`](yaml/) | `go test -run '^TestAnalyzeMatchesLoadAndGoTopology$' ./yaml` |

Keep white-box assertions in the package that owns the state; put public-API regressions
in [`tests/`](tests/). Runnable examples stay in [`examples_test.go`](examples_test.go)
for godoc. Test-only files under [`testdata/`](testdata/), including compilation failures,
are loaded explicitly and are not library packages or usage examples.

The root `./...` does not cross module boundaries. With `GOWORK=off`, run
`go test -race -count=1 -timeout=180s ./...` from [`benchmarks/dag/`](benchmarks/dag/), or
`go test -mod=readonly -race -count=1 -timeout=180s ./...` from
[`benchmarks/production/`](benchmarks/production/). Each tests its pinned adapters, not the
current root edits.

Design and contract documents live in [`docs/design/`](docs/design/). Tutorials and references
live in [`site/guide/`](site/guide/), [`site/reference/`](site/reference/) and their English
counterparts under [`site/en/`](site/en/). Examples and API descriptions follow the source code in the same tree. Record release-specific details in installation, migration, and release notes.

### Conventions a reviewer will check

- **Functional options** for anything configurable — `flow.WithObserver()`,
  `flow.WithMaxRunning()`, `observe.WithRenderer()`.
- **No `internal/` or `cmd/`** in library packages: this is a library, not a binary, and
  everything published here is public API.
- **Use Chinese for explanatory code comments and Issue/PR titles and bodies.** This also
  applies to tests, scripts, configuration and CLI submissions using `--body-file`; follow
  the `.github` templates. Keep identifiers, protocol values, compiler directives, example
  output assertions and copyright/license text unchanged. English READMEs/site prose remain English.
- **Observation**: business dimensions go through `Attrs` only — never add named fields to
  `Record`; attr keys follow `<component>.<field>` and belong to the package that owns the fact.
- **The slot contract**: slots are `pending | ready | skipped`; a skip is an arrival, not a
  failure; a node error cancels the graph and is never rewritten as a skip. Declarative graphs
  are YAML only.
- **The freeze contract** (v0.2.0+): under 0.x SemVer a breaking change may only ride a *minor*
  release, never a patch, and every breaking change is listed at the top of the release notes.
- **Line endings are LF**, enforced by `.gitattributes`. If your working copy predates that
  file, re-check it out once.

### Review and merge

- **Self-review first.** Read your own diff the way a reviewer would before asking anyone else
  to.
- **With a second person available, wait for their approval.** Security-related changes always
  need a human review.
- **Merging is the maintainer's call.** A green CI is a precondition, not an approval.

### Releases

Releases are cut from `main` as `vX.Y.Z` tags with notes on GitHub. Before tagging, every issue
and pull request that belongs to that release is merged or closed — a release does not ship
with half-open tickets.

---

## 中文

Pulse 是开源的 Go 库，目前仍在 1.0 之前（`v0.x`）。欢迎贡献。下面的规则主要约束**事情怎么被
提出来**，不约束**谁来提**。

本节与上面的英文内容等价；两者若有出入，以英文为准。

参与即表示你同意[行为准则](CODE_OF_CONDUCT.md)。

### 开工之前

- **非小改动先开 Issue。** 任何会改动行为、公开 API、已文档化的契约或仓库结构的事，都先开
  Issue——设计在 Issue 里定下来，再写代码。错字修正、以及明显属于某个既有 Issue 的小补丁，
  可以直接提 PR。
- **PR 要能被 review。** 有效改动按 **1000 行左右**控制；超过就拆成前后依赖的多个 PR，而不是
  一次性丢一大坨。
- **不要直接推 `main`。** 开分支（`feat/…`、`fix/…`、`docs/…`、`chore/…`）再提 PR。
- **安全问题不要开 Issue**——见 [SECURITY.md](SECURITY.md)。

### Issue 必须写清什么

设计提案和维护事项按以下顺序写清五点：

1. **做什么**——具体的交付物。
2. **不做什么**——明确的非目标。这条决定了票据在执行过程中会不会膨胀。
3. **为什么**——它解决什么问题；不解决会怎样。
4. **设计理念**——打算怎么做、动了哪些契约、否掉了哪些替代方案以及为什么。
5. **验收标准**——能一条条核对的清单。

缺陷、功能和设计提案按对应表单填写：

- **Bug 报告**——复现步骤、期望行为与实际行为、运行环境（操作系统、Go 版本、Pulse 版本或
  commit）。**复现不了的 bug 修不了**：没有复现步骤的报告很可能被按 `question` 关闭。
- **功能需求**——先说明要解决的问题，再调研同类项目的做法。列出候选方案及其取舍，
  **包括「维持现状」**，并用证据说明推荐理由。具体实现方案可以暂未确定。
- **设计提案**——用设计 Issue 表单（`Task`）。写清现状证据、受影响的既有依赖、候选方案（包括维持现状）
  和未决取舍。需要长期保留在 `docs/design/` 的提案注明状态并链接跟踪 Issue。提案获准不代表已经实施；
  验证性试验和后续交付各用独立 PR。

### PR 必须写清什么

- **关联 Issue**——写「见 #N」。除非这个 PR 真的把票干完，否则不要用自动关闭关键字。
- **主要类型**——在公共 PR 模板中选一个：缺陷、功能、设计、维护或 CI。
- **改了什么**——用文字把 diff 讲清楚。
- **新增了什么**——新包、新导出 API、新行为。
- **影响范围**——谁受影响、有没有动冻结契约、有没有破坏性。
- **怎么验证的**——具体命令 + 观察到的结果。「CI 绿了」是结果，不是测试方案。
- **Review 关注点**——希望别人重点看哪里，以及你自己没把握的地方。

针对本次改动的每项主张，写清要守住的行为、可复核的证据和未验证的边界。

| 类型 | 需要给出的证据 |
| --- | --- |
| 缺陷 | 触发条件与根因、修前失败和修后通过的同一回归，以及仍能成功的相邻合法用法。 |
| 功能 | 公开用法和默认值、成功与失败用例、已有调用的兼容性和更新后的文档。 |
| 设计 | 候选与取舍、已取得的证据、后续验收和回退步骤；提案 PR 与实现分开。 |
| 维护 | 迁前迁后的路径与验证，以及保留的白盒和公开 API 断言。 |
| CI | 触发事件、权限、应过与应失败的对照、必需检查的变更与回退。 |

推送前核对相对目标分支的提交和差异。推送送审时，在同一次交付创建或更新 PR；核对 PR 的目标分支、
最新提交和跟踪 Issue，再交付 PR 链接。只推了分支但没有 PR，不算交付完成。合并与发版仍由维护者决定。

### 本地开发

需要 **Go 1.26.0+**，工具链缺失时会自动下载。
运行环境、触发条件和失败定位见 [CI 检查说明](.github/CI.md)。

```bash
go build ./...                                  # 编译
go vet ./...                                    # 静态检查
"$(go env GOROOT)/bin/gofmt" -l $(git ls-files '*.go')  # 格式：输出为空即通过
go test -race -count=1 ./...                     # CI 每个 PR 跑的回归集
```

`go vet` 与格式检查都是 CI 门禁；格式门禁走 `$(go env GOROOT)/bin/gofmt` 是刻意的——`PATH` 上
可能挂着旧版二进制，解析不了新语法。工具失败和输出非空都判失败，因为 `gofmt -l` 列完违规文件仍可能退出 0。

测试**不调用在线 API**，不需要凭据。`go.mod` 只 require `gopkg.in/yaml.v3`；工具链与 module
已缓存时，整套测试离线可跑。

改文档时，还要跑签名门禁及其负向对照：

```bash
go test -count=1 -run '^TestDocs(ExamplesUseCurrentSignatures|ExampleGateNegativeControls)$' .
```

门禁检查已跟踪 Markdown 与 Vue 文件中可复制的入口，包括首页的 Go 示例。中英文一起更新；
它不能代替完整示例的编译或站点构建。

**绝不要提交凭据。** `.env`、`.env.*`、`*.pem`、`*.secrets` 都在 .gitignore 中，且本仓库已开启
secret scanning 与 push protection。

### 仓库职责索引

根包 `pulse` 提供工作流构造器。[`flow`](flow/README.md) 提供完整的工作流装配、校验和执行能力，以及流、检查点、Registry 和事件接入。每个 `Execution` 在数据到达时执行节点，并提供输出和可观测状态。
从仓库根目录运行下列定向检查来定位问题，再用全量测试验证整体行为。

| 职责 | 定位入口 | 定向验证 |
| --- | --- | --- |
| 定义、类型键、端口与校验计划 | [`graph.go`](internal/engine/graph.go)、[`key.go`](internal/engine/key.go)、[`problems.go`](internal/engine/problems.go)、[`validation_plan.go`](internal/engine/validation_plan.go) | `go test -run '^TestValidationPlanSharedDefinitionsAcrossRoots$' ./internal/engine` |
| 执行、槽位和子图接线 | [`execution.go`](internal/engine/execution.go)、[`slot.go`](internal/engine/slot.go)、负责节点调度和配额的 [`execution_run.go`](internal/engine/execution_run.go)、负责静态装配的 [`sub.go`](internal/engine/sub.go)、执行并桥接子图的 [`execution_sub.go`](internal/engine/execution_sub.go) | `go test -run '^TestSubBridgesValues$' ./internal/engine` |
| 流和读组 | [`stream_problems.go`](internal/engine/stream_problems.go) 与 [`stream_lifecycle.go`](internal/engine/stream_lifecycle.go) 检查声明和静态等待环。[`execution_stream.go`](internal/engine/execution_stream.go) 负责运行时流收尾。[`managed_stream.go`](internal/engine/managed_stream.go)、[`managed_delivery.go`](internal/engine/managed_delivery.go) 与 [`host_stream.go`](internal/engine/host_stream.go) 负责端点、交付和宿主订阅。 | `go test -run '^TestManagedRuntimeAliasReaderGroups$' ./tests` |
| 检查点和恢复 | [`checkpoint.go`](internal/engine/checkpoint.go) 定义节点检查点桥接协议。[`checkpoint_run.go`](internal/engine/checkpoint_run.go) 运行节点尝试，[`checkpoint_restore.go`](internal/engine/checkpoint_restore.go) 校验和恢复结果，[`checkpoint_sub.go`](internal/engine/checkpoint_sub.go) 处理子图作用域。[`checkpoint_stream.go`](internal/engine/checkpoint_stream.go) 定义流协议。流运行时文件见[包索引](flow/README.md#实现归属)。 | `go test -run '^TestCheckpointRestoreBatchAndLifecycle$' ./internal/engine` |
| 输出、视图和观测 | [`snapshot.go`](internal/engine/snapshot.go)、[`topology.go`](internal/engine/topology.go)、[`mermaid.go`](internal/engine/mermaid.go)、[`observer.go`](internal/engine/observer.go)。聚合与渲染在 [`observe/`](observe/)。 | `go test -run '^TestSnapshotLifecycleAndObserverOrder$' ./internal/engine` · `go test ./observe` |
| YAML 装配和分析 | [`yaml/`](yaml/) | `go test -run '^TestAnalyzeMatchesLoadAndGoTopology$' ./yaml` |

白盒断言留在拥有内部状态的包，公开 API 回归放 [`tests/`](tests/)。可运行示例留在
[`examples_test.go`](examples_test.go)，便于 godoc 收录。[`testdata/`](testdata/) 下的夹具（含编译失败样例）
由测试显式加载，不是库包或使用示例。

根目录的 `./...` 不跨 module。设置 `GOWORK=off` 后，在 [`benchmarks/dag/`](benchmarks/dag/) 跑
`go test -race -count=1 -timeout=180s ./...`，在 [`benchmarks/production/`](benchmarks/production/) 跑
`go test -mod=readonly -race -count=1 -timeout=180s ./...`。它们验证各自固定版本的适配器，不代表检验了根包当前改动。

设计和契约在 [`docs/design/`](docs/design/)。入门指南和行为参考分别在 [`site/guide/`](site/guide/)、
[`site/reference/`](site/reference/)，英文对应页面在 [`site/en/`](site/en/)。示例和 API 说明与同一份源码保持一致。版本差异记录在安装、迁移和发布说明中。

### Review 会检查的约定

- **可配置处一律用 functional options**——`flow.WithObserver()`、`flow.WithMaxRunning()`、
  `observe.WithRenderer()`。
- **库包不放 `internal/` 或 `cmd/`**：这是库不是可执行程序，这里发布的每个包都是公开 API。
- **说明性代码注释及 Issue／PR 的标题和正文统一中文**，测试、脚本、配置和命令行 `--body-file` 提交同样适用，并遵循 `.github` 模板。代码标识符、协议值、编译指令、示例输出断言与版权／许可证原文保留不变；英文版 README／站点正文仍使用英文。
- **观测**：业务维度一律走 `Attrs`——绝不给 `Record` 加具名字段；attr key 用
  `<组件>.<字段>` 约定，归属定义它的那个包。
- **槽位契约**：槽位是 `pending | ready | skipped`；skip 是「到达」不是「失败」；节点出错会取消
  整张图，绝不改写成 skip。声明式图只用 YAML。
- **freeze 契约**（v0.2.0 起）：0.x SemVer 下 breaking 只能随 **minor** 发布，patch 内永不破坏，
  且每次 breaking 都在 Release notes 顶部显式列出。
- **行尾是 LF**，由 `.gitattributes` 强制。如果你的工作副本早于该文件，重新检出一次即可。

### Review 与合并

- **先自审。**像 reviewer 那样读一遍自己的 diff，再交给别人。
- **有第二人时必须等人审过。**安全相关的改动永远需要人工 review。
- **合并由维护者决定。**CI 绿是前置条件，不是批准。

### 发版

从 `main` 打 `vX.Y.Z` tag 并在 GitHub 上写 notes。打 tag 之前，属于这次发版的 issue 与 PR 全部
合入或关闭——不带着半开的票据发版。
