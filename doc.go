// Package pulse 提供普通工作流的构造、装配、节点读写和结果读取入口。
//
// 用 [New] 创建定义，用 [NewNode] 和 Graph.Add 装配。节点用 [Requires]
// 和 [Provides] 声明键依赖，通过 [Get] 和 [Set] 读写。外部输入由 [Seed]
// 写入一次运行的 [Inputs]。用 Graph.Run 运行，或用 Graph.NewExecution
// 创建执行并依次调用 Execution.Start 和 Execution.Wait。
//
// 装配后用 Graph.Validate 检查阻断错误和条件性告警。Execution.Wait
// 收尾后，用 [ReadOutput] 读取本轮声明出口的值和状态。
//
// 图和执行与 [github.com/Luo-root/pulse/core/flow] 共用同一类型。
// 流、检查点、Registry、观察者协议和高级视图入口由该包提供。
// [github.com/Luo-root/pulse/core/errors] 定义错误标识、错误类型和跳过信号。
// [github.com/Luo-root/pulse/observe] 提供观察记录和出口，
// [github.com/Luo-root/pulse/yaml] 提供声明式装配。
package pulse
