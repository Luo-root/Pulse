[English](README_en.md) | [中文](README.md)

# core/flow

`github.com/Luo-root/pulse/core/flow` 是 Pulse 图定义、装配和执行的核心包，并提供流、检查点桥、Registry、事件与状态视图的公开入口。本包声明为 `package pulse`。以下示例将它导入为 `flow`。根包 `github.com/Luo-root/pulse` 仅保留基础图、节点、键构造器及 `Get` / `Set` 便捷函数，类型别名与本包类型相同，可在同一张图中组合使用。

`core/flow` 依赖 Go 标准库与同模块的 `core/errors`。根包、`observe` 和 `yaml` 直接依赖 `core/flow`。错误匹配和原因判据在错误包中维护。 [core/errors 包参考](../errors/README.md)

## 运行一次工作流

下面的程序声明一个整数入口和一个整数出口，装配节点，将 `21` 作为本轮输入。成功收尾后，`ReadOutput` 返回 `42`，槽状态为 `ready`。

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

布局和端口属于 `Graph`，输入、槽位、取消与终态属于每次新建的 `Execution`。装配完后可调用 `Graph.Validate`，从报告读取 `Errors`、`Warnings`，或用 `Err()` 取得首个阻断错误。校验通过时封口定义树，`Execution.Start` 还会检查本轮的输入和执行条件。 [生命周期参考](../../site/reference/lifecycle.md)

## 实现归属

| 能力 | 入口与实现 |
| --- | --- |
| 图定义和单次执行 | `Graph` 保存声明，`Execution` 管理单轮状态。`Graph.NewExecution` 创建执行，`Execution.Graph` 返回所属定义。校验报告和条件性告警由 `Validate` 返回。 [定义](graph.go) · [校验计划](validation_plan.go) · [执行](execution.go) |
| 节点、键与端口 | `Node` 和 `RunCtx` 定义节点和读写边界。`Key[T]` 是节点及宿主调用使用的类型化键，`Port` 声明图的接线面，`Inputs` 提供本轮的值。 [节点](node.go) · [键、端口和 Registry](key.go) · [输入](inputs.go) |
| 子图与组合 | `Sub` 挂载已有的图定义。`In`、`Out` 和 `Fix` 描述挂载点的绑定。`Join` 与 `FanOut` 组织批量输入及处理。 [子图](sub.go) · [组合函数](sugar.go) |
| 节点调度、切面、重试与取消 | `Aspect` 包裹节点执行。`Retry` 隔离失败尝试的引擎输出，`Timeout` 为内层执行设置协作式时限。节点运行和并发配额共用运行时入口。 [切面](aspect.go) · [节点执行与配额](execution_run.go) |
| 流与消息 | `Produce`、`Consume` 和 `Tee` 使用原生 channel。受管流通过 `OpenStream`、`Stream.Receive` 和 `Delivery.Ack` 或 `Nack` 传递与确认消息。宿主可在启动前用 `SubscribeStream` 登记读取组，节点可用 `HandleMessage` 处理交付及暂存写入。 [原生流](stream.go) · [受管流](managed_stream.go) · [交付](managed_delivery.go) · [宿主订阅](host_stream.go) · [消息处理](stream_process.go) |
| 子执行与流收尾 | 子执行绑定实时流，成功后桥接普通输出。运行期流收尾处理读者与写者的终态。 [子执行](execution_sub.go) · [流收尾](execution_stream.go) |
| 节点和子图检查点 | 用 `WithExecCheckpoint` 提供 `CheckpointHooks`。持久化存储由集成方提供。 [检查点桥](checkpoint.go) · [节点尝试](checkpoint_run.go) · [恢复与值校验](checkpoint_restore.go) · [子图作用域](checkpoint_sub.go) |
| 受管流检查点 | `CheckpointStreamHooks` 提供受管流的持久化边界。 [协议与记录](checkpoint_stream.go) · [共享 Open 与端点恢复](checkpoint_stream_open.go) · [发送、确认与收尾](checkpoint_stream_io.go) · [消息尝试与提交](checkpoint_message.go) |
| 事件与查询 | `Observer` 接收生命周期事件，`AspectObserver` 接收切面事件。`Graph.Topology` 提供静态图，`Topology.Mermaid` 可将其渲染为 Mermaid。`Execution.Snapshot` 读取进度，`ReadOutput` 读取声明出口。 [事件](observer.go) · [拓扑](topology.go) · [渲染](mermaid.go) · [快照与输出](snapshot.go) |

## 动态装配与类型身份

`KeyRef` 是键引用的公开别名，引用内容由引擎维护。用 `Requires` 和 `Provides` 从类型化键生成依赖列表，或用 `Registry.ResolveKey` 和 `Registry.KeyRefs` 解析动态声明。有效的引用可传给 `PortRef`、`InRef` 和 `OutRef`。零值引用不能声明端口。

`core/flow` 保留 `pulse` 包名，`pulse.Site`、`pulse.Stream[int]` 等普通短标签仍可使用。依赖反射定义路径或在泛型类型标签中使用 Pulse 类型的程序，升级前需要核对实际标签。 [迁移说明](../../site/reference/migration.md) · [Go API 文档](https://pkg.go.dev/github.com/Luo-root/pulse/core/flow)
