# Pulse CI 检查

以 Actions 的实际运行和 GitHub Settings 为准。工作流会运行不等于它是必需检查；目前 `main` 保留必需检查 `test`。
用 PR 的 Checks 选项卡或 `gh pr checks <编号>` 查对应提交的结果，再进入报错步骤看日志。

| 检查 | 触发与运行目录 | 验证与本地复查 |
| --- | --- | --- |
| [`test`](workflows/ci.yml) | PR、推送到 `main`；Ubuntu，仓库根目录；必需。 | 用 `go.mod` 声明的工具链、`GOWORK=off`、`GOFLAGS=-mod=readonly` 跑构建、`vet`、跟踪 Go 文件格式与全量 `go test -race -count=1 ./...`。仅对根包运行标准库依赖断言；最后确认 `go.mod`、`go.sum` 未变化。 |
| [`benchmark-correctness`](workflows/ci.yml) | 同上；Ubuntu，`benchmarks/dag`；非必需。 | `GOWORK=off`，运行该模块的构建、`vet`、`go test -race -count=1 -timeout=180s ./...` 和 `python ../tools/test_tools.py`。 |
| [`production-correctness`](workflows/ci.yml) | 同上；Ubuntu 与 Windows，`benchmarks/production`；非必需。 | `GOWORK=off`，运行构建、`vet`、`go test -mod=readonly -race -count=1 -timeout=180s ./...`，以及工作流中的采样和汇总测试。 |
| [`site`](workflows/site.yml) | 命中 README、站点或工作流路径的 PR、`main` 推送，也可手动运行；`site`；非必需。 | Node 22，`npm ci`、`npm run build`；PR 不部署。站点构建与根包的文档签名检查互不替代。 |

在仓库根目录用 Bash 定位 Core 依赖问题：

```bash
GOWORK=off GOFLAGS=-mod=readonly go list -deps -f '{{if and .DepOnly (not .Standard)}}{{.ImportPath}}{{end}}' .
```

依赖列表应无非空行；命令执行失败同样需要处理。`yaml/` 可以依赖 `gopkg.in/yaml.v3`，不要对 `./...` 套用这条断言。
检查本地 `go.mod`、`go.sum` 的差异并确认来源；不要仅为通过检查就重写模块依赖。

Core 的竞态命令在 CI 加 `-json`，不改变实际用例或失败结果。测试步骤失败时先看任务摘要的失败包和用例；如已生成日志，
下载保留 7 天、以 `pulse-core-test-logs-` 开头的工件，其中 `stdout.jsonl` 包含测试和构建事件，`stderr.log` 保留其余诊断。
取消和 runner 强制超时不承诺上传。单独回退诊断 PR 不影响原竞态门禁。

只有新检查在实际 PR 上验证了成功、失败及触发范围，才讨论设为必需。因新增必需项误拦时，只撤回该项并保留 `test`；
实现问题则回退对应工作流 PR。共享 runner 的计时不是合并门槛，详细试点见 [#545](https://github.com/Luo-root/pulse/issues/545)。
