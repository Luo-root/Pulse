// Package pulse 提供图、节点和键的基础构造器，以及节点槽位的读写入口。
//
// 完整的图装配、执行和结果读取 API 由
// [github.com/Luo-root/pulse/core/flow] 提供。根包类型是核心类型的别名，
// 可与该包的节点声明、输入、执行和结果读取入口组合使用。
//
// [github.com/Luo-root/pulse/core/errors] 定义错误标识、错误类型和跳过信号。
// [github.com/Luo-root/pulse/observe] 提供观察记录和出口，
// [github.com/Luo-root/pulse/yaml] 提供声明式装配。
package pulse
