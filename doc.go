// Package pulse 提供图定义、装配和执行的入口。实现与完整类型文档位于
// [github.com/Luo-root/pulse/core/flow] 。两个导入路径使用同一组图、节点、
// 执行和流类型。
//
// 用 [New] 创建定义，用 [NewNode] 和 [flow.Graph.Add] 装配。节点用
// [Requires] 和 [Provides] 声明键依赖。每轮执行由 [flow.Graph.NewExecution]
// 创建，外部值由 [Inputs] 提供。只需等待执行并检查错误时，可以用 [flow.Graph.Run] 。
//
// 装配后用 [flow.Graph.Validate] 检查阻断错误和条件性告警。调用
// [flow.Execution.Wait] 完成收尾后，用 [ReadOutput] 读取本轮声明出口的值和状态。
// 用 [flow.Graph.Topology] 查看静态结构，用 [flow.Execution.Snapshot] 查看本轮状态。
// [Observer] 接收执行事件。
//
// [github.com/Luo-root/pulse/core/errors] 定义公开错误契约。
// [github.com/Luo-root/pulse/observe] 将执行事件转换成记录，
// [github.com/Luo-root/pulse/yaml] 负责声明式装配。
package pulse
