[English](README_en.md) | [中文](README.md)

# core/errors

`github.com/Luo-root/pulse/core/errors` 提供 Pulse 的错误哨兵、结构化错误、节点跳过信号和错误链判据。本包仅依赖 Go 标准库。与标准库的 `errors` 一起导入时，可以用 `coreerrors` 作为别名。

## 匹配和传递错误

用标准库的 `errors.Is` 匹配哨兵，用 `errors.As` 读取结构化错误的字段。添加上下文时使用 `%w`，方便上层继续检查原因。下面的程序读取缺值的键名、检查点失败的原因，并区分错误树中有跳过分支与所有分支皆为跳过。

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

## 公开契约

| 入口 | 用途 |
| --- | --- |
| `ErrUndeclared`、`ErrConflict`、`ErrDuplicateSource` | 识别未声明的键或端点、槽位冲突和重复来源。 |
| `ErrGraphStarted`、`ErrGraphNotStarted`、`ErrNextCalledTwice` | 识别图封口、执行启动或切面推进的时机错误。 |
| `NoValue`、`*SkipError`、`ErrSkipped` | `NoValue` 构造节点级跳过信号。`SkipError.Keys` 列出缺值的键，`Unwrap` 返回 `ErrSkipped`。 |
| `ErrStreamStopped`、`ErrDeliveryExpired` | 识别读取组停止和失效的消息交付。 |
| `*CheckpointError` | 识别可靠钩子、提交或恢复协议的失败。`Operation` 记录操作，`Unwrap` 返回原始 `Err`。 |
| `*CheckpointNotStarted`、`*CheckpointScopeFailure` | 检查点桥向引擎报告可靠操作开始前的取消，或已确认的作用域业务失败。 |
| `OnlySkipCauses`、`OnlyCancellationCauses` | 分别判断错误链中的原因是否全部符合跳过或上下文取消的判据。执行器还结合上下文和错误来源确定终态。 |
| `AllBranches` | 用调用方提供的非 `nil` 判据按顺序检查直接分支，跳过 `nil` 并在首个不匹配处停止。至少有一个非 `nil` 分支且全部匹配时返回 `true`。 |

`OnlySkipCauses` 在叶子处匹配跳过。`OnlyCancellationCauses` 在单原因链上沿用 `errors.Is`，遇到多原因包装时逐个检查分支。调用方负责处理自定义 `Is` 或 `Unwrap` 方法引发的 panic。`Wait` 收尾后，可通过 `Execution.Snapshot().Graph.Status` 读取最终状态。 [错误参考](../../site/reference/errors.md)

可靠操作开始前发生取消时，检查点桥可直接返回非 `nil` 的 `*CheckpointNotStarted`，由引擎核对本次调用的取消域。`OpenChild` 可直接返回非 `nil` 的 `*CheckpointScopeFailure` 报告已确认的业务失败，同时返回空成果，并使信号的 `Scope` 与请求中非空的 `Attempt` 一致。

检查点桥能校验并读取尚未创建内层作用域的嵌套透传引用时，`OpenChild` 也可直接返回 `request.ScopeFailureWithNestedPassThrough()` 生成的专用信号，作用域和空成果条件照常适用。用 `fmt.Errorf` 的 `%w` 或 `errors.Join` 给协议允许的信号再包一层时，引擎按可靠失败处理。 [检查点参考](../../site/reference/checkpoint.md)

受管流用 `err == io.EOF` 识别正常读取结束。若生产者以 `io.EOF` 失败，可用 `errors.Is(err, io.EOF)` 追溯原因。`ConsumeStream` 在回调直接返回 `ErrStreamStopped` 时，成功确认当前消息后停止读取组。 [流式处理指南](../../site/guide/streams.md)

## 根包兼容入口

根包 `pulse` 保留同名错误类型别名、哨兵变量和 `NoValue` 转发。引擎使用本包定义的哨兵常量，给根包变量重新赋值只会改变该变量。升级时如涉及反射类型、YAML 类型标签或直接序列化错误，请查阅迁移说明。 [迁移说明](../../site/reference/migration.md#迁移至共享错误包) · [Go API 文档](https://pkg.go.dev/github.com/Luo-root/pulse/core/errors)
