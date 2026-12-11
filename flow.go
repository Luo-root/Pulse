package pulse

import flow "github.com/Luo-root/pulse/core/flow"

// Graph 是可复用的工作流定义。参见 [flow.Graph]。
type Graph = flow.Graph

// Key 是一个带名称和 Go 类型的槽位标识。参见 [flow.Key]。
type Key[T any] = flow.Key[T]

// Node 是声明了输入、输出和执行函数的图节点。参见 [flow.Node]。
type Node = flow.Node

// RunCtx 提供节点在本次运行中操作槽位和取消域的接口。参见 [flow.RunCtx]。
type RunCtx = flow.RunCtx

// New 创建可复用的图定义。参见 [flow.New]。
func New(graphID, description string, opts ...flow.Option) (*Graph, error) {
	return flow.New(graphID, description, opts...)
}

// NewNode 构造节点并复制其依赖和切面声明。参见 [flow.NewNode]。
func NewNode(id, description string, requires, provides []flow.KeyRef, run func(*RunCtx) error, aspects ...flow.Aspect) *Node {
	return flow.NewNode(id, description, requires, provides, run, aspects...)
}

// NewKey 创建类型为 T 的具名键。参见 [flow.NewKey]。
func NewKey[T any](name string) Key[T] {
	return flow.NewKey[T](name)
}

// Get 等待槽位到达并读取值。参见 [flow.Get]。
func Get[T any](rc *RunCtx, k Key[T]) (T, error) {
	return flow.Get(rc, k)
}

// Set 给节点声明的输出写入值。参见 [flow.Set]。
func Set[T any](rc *RunCtx, k Key[T], v T) error {
	return flow.Set(rc, k, v)
}
