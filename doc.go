// Package pulse 创建数据驱动工作流所需的对象。
//
// 用 [New] 创建可复用的图定义，用 [NewKey] 声明类型化数据，
// 用 [NewNode] 构造读写这些数据的节点。用 [NewPort] 声明宿主或子图端口。
// 从 YAML 装配时，用 [NewRegistry] 登记键和节点运行函数。
//
// [github.com/Luo-root/pulse/flow] 提供工作流类型、节点读写、执行和结果查询。
// [github.com/Luo-root/pulse/fault] 定义共享错误和原因判据。
// [github.com/Luo-root/pulse/observe] 与 [github.com/Luo-root/pulse/yaml]
// 分别负责观测记录与声明式装配。
package pulse
