// Package pulse 实现 Pulse 的工作流定义、装配和执行，导入路径为
// github.com/Luo-root/pulse/core/flow。与根包一起使用时，可导入为 flow。
//
// [Graph] 保存可复用的图定义。用 [NewNode]、[Requires] 和 [Provides]
// 声明节点及键依赖，再用 [Graph.Add] 装配。图的对外键由
// [Graph.DeclareInput] 和 [Graph.DeclareOutput] 声明，也可通过 [Sub] 挂载子图。
// [KeyRef] 用于传递节点依赖或 Registry 已解析的键引用。
//
// [Graph.Validate] 返回定义错误和条件性告警，成功时封口整棵定义树。
// [Graph.NewExecution] 为每轮创建独立的 [Execution]，输入值通过 [Inputs] 提供。
// [Execution.Start] 还会核对本轮条件。调用 [Execution.Wait] 完成收尾后，
// 用 [ReadOutput] 读取声明出口的值与槽状态。
//
// [Graph.Topology] 提供静态拓扑，[Execution.Snapshot] 提供本轮状态，
// [Observer] 接收执行事件。可靠集成用 [CheckpointHooks] 接入检查点桥。
// 本包依赖 Go 标准库和 core/errors。根包转发基础构造器和节点槽位读写。
package pulse
