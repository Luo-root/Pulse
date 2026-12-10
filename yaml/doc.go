// Package yaml 把声明式工作流装成 core/flow 定义的图。
//
// 拓扑归 YAML：节点必填 id / uses / requires / provides；uses 对应
// Registry 上的具名工厂提供节点的 Run。Key 经 Registry 的名称和类型登记表解析。
//
// 本包使用 gopkg.in/yaml.v3 解码配置，通过 [github.com/Luo-root/pulse/core/flow] 装配图。
package yaml
