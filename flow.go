package pulse

import (
	"time"

	flow "github.com/Luo-root/pulse/core/flow"
)

type keyRef = flow.KeyRef

// Graph 是可复用的工作流定义。参见 [flow.Graph]。
type Graph = flow.Graph

// Option 配置图定义的默认运行策略。参见 [flow.Option]。
type Option = flow.Option

// ValidationReport 包含图定义的阻断错误和条件性告警。参见 [flow.ValidationReport]。
type ValidationReport = flow.ValidationReport

// Execution 持有一次运行的输入、状态和取消域。参见 [flow.Execution]。
type Execution = flow.Execution

// ExecOption 配置单次运行。参见 [flow.ExecOption]。
type ExecOption = flow.ExecOption

// Inputs 保存本次运行传给图入口的值和跳过状态。参见 [flow.Inputs]。
type Inputs = flow.Inputs

// Key 是一个带名称和 Go 类型的槽位标识。参见 [flow.Key]。
type Key[T any] = flow.Key[T]

// Port 是图定义上声明的入口或出口。参见 [flow.Port]。
type Port = flow.Port

// Node 是声明了输入、输出和执行函数的图节点。参见 [flow.Node]。
type Node = flow.Node

// RunCtx 提供节点在本次运行中操作槽位和取消域的接口。参见 [flow.RunCtx]。
type RunCtx = flow.RunCtx

// RunFunc 是节点执行函数的签名。参见 [flow.RunFunc]。
type RunFunc = flow.RunFunc

// SlotState 表示槽位正在等待、已就绪或已跳过。参见 [flow.SlotState]。
type SlotState = flow.SlotState

const (
	// SlotStatePending 表示槽位尚未到达。
	SlotStatePending = flow.SlotStatePending
	// SlotStateReady 表示槽位已有值。
	SlotStateReady = flow.SlotStateReady
	// SlotStateSkipped 表示槽位已到达且没有值。
	SlotStateSkipped = flow.SlotStateSkipped
)

// SubBind 描述一次子图挂载时的端口绑定。参见 [flow.SubBind]。
type SubBind = flow.SubBind

// Batch 是 Join 收齐的同类型输入。参见 [flow.Batch]。
type Batch[T any] = flow.Batch[T]

// BatchItem 是批量输入中的单个槽位。参见 [flow.BatchItem]。
type BatchItem[T any] = flow.BatchItem[T]

// Aspect 包裹节点的执行函数。参见 [flow.Aspect]。
type Aspect = flow.Aspect

// New 创建可复用的图定义。参见 [flow.New]。
func New(graphID, description string, opts ...Option) (*Graph, error) {
	return flow.New(graphID, description, opts...)
}

// NewNode 构造节点并复制其依赖和切面声明。参见 [flow.NewNode]。
func NewNode(id, description string, requires, provides []keyRef, run func(*RunCtx) error, aspects ...Aspect) *Node {
	return flow.NewNode(id, description, requires, provides, run, aspects...)
}

// NewKey 创建类型为 T 的具名键。参见 [flow.NewKey]。
func NewKey[T any](name string) Key[T] {
	return flow.NewKey[T](name)
}

// NewPort 为类型化键构造一个可声明的端口。参见 [flow.NewPort]。
func NewPort[T any](k Key[T]) Port {
	return flow.NewPort(k)
}

// Requires 声明节点依赖的输入槽位。
func Requires[T any](keys ...Key[T]) []keyRef {
	return flow.Requires(keys...)
}

// Provides 声明节点可以写入的输出槽位。
func Provides[T any](keys ...Key[T]) []keyRef {
	return flow.Provides(keys...)
}

// Deps 将不同类型的 Requires 或 Provides 声明合成一组。
func Deps(groups ...[]keyRef) []keyRef {
	return flow.Deps(groups...)
}

// Get 等待槽位到达并读取值。参见 [flow.Get]。
func Get[T any](rc *RunCtx, k Key[T]) (T, error) {
	return flow.Get(rc, k)
}

// TryGet 读取槽位的当前状态。参见 [flow.TryGet]。
func TryGet[T any](rc *RunCtx, k Key[T]) (v T, ok bool, skipped bool, err error) {
	return flow.TryGet(rc, k)
}

// Set 给节点声明的输出写入值。参见 [flow.Set]。
func Set[T any](rc *RunCtx, k Key[T], v T) error {
	return flow.Set(rc, k, v)
}

// Skip 把节点声明的输出标记为已到达、无值。参见 [flow.Skip]。
func Skip[T any](rc *RunCtx, k Key[T]) error {
	return flow.Skip(rc, k)
}

// WaitAll 等待指定槽位，任一槽位跳过时返回跳过信号。参见 [flow.WaitAll]。
func WaitAll(rc *RunCtx, keys ...keyRef) error {
	return flow.WaitAll(rc, keys...)
}

// Seed 为本次运行提供一个入口的值。参见 [flow.Seed]。
func Seed[T any](in *Inputs, k Key[T], v T) error {
	return flow.Seed(in, k, v)
}

// SkipSeed 为本次运行提供一个已跳过的入口。参见 [flow.SkipSeed]。
func SkipSeed[T any](in *Inputs, k Key[T]) error {
	return flow.SkipSeed(in, k)
}

// ReadOutput 读取已完成运行的声明出口。参见 [flow.ReadOutput]。
func ReadOutput[T any](e *Execution, k Key[T]) (value T, state SlotState, err error) {
	return flow.ReadOutput(e, k)
}

// Sub 将已定义的子图挂载为父图的一个节点。参见 [flow.Sub]。
func Sub(g *Graph, id, description string, binds []SubBind, child *Graph, aspects ...Aspect) error {
	return flow.Sub(g, id, description, binds, child, aspects...)
}

// In 将父图槽位绑定到子图入口。
func In[T any](parent, child Key[T]) SubBind {
	return flow.In(parent, child)
}

// Out 将子图出口绑定到父图槽位。
func Out[T any](child, parent Key[T]) SubBind {
	return flow.Out(child, parent)
}

// Fix 给当前挂载点的子图入口绑定一个固定值。
func Fix[T any](child Key[T], v T) SubBind {
	return flow.Fix(child, v)
}

// FixSkip 将当前挂载点的子图入口绑定为已跳过。
func FixSkip[T any](child Key[T]) SubBind {
	return flow.FixSkip(child)
}

// Keys 把一组同类型键组成切片。
func Keys[T any](ks ...Key[T]) []Key[T] {
	return flow.Keys(ks...)
}

// Join 在同类型输入均到达后组装批次。参见 [flow.Join]。
func Join[T, O any](g *Graph, id, description string, ins []Key[T], out Key[O],
	fn func(rc *RunCtx, b Batch[T]) (O, error), aspects ...Aspect) error {
	return flow.Join(g, id, description, ins, out, fn, aspects...)
}

// FanOut 为一组同类型输出分别装配节点。参见 [flow.FanOut]。
func FanOut[I, O any](g *Graph, id, description string, in Key[I], outs []Key[O],
	fn func(rc *RunCtx, shard int, in I) (O, error), aspects ...Aspect) error {
	return flow.FanOut(g, id, description, in, outs, fn, aspects...)
}

// Only 写入指定输出并跳过本节点的其他输出。参见 [flow.Only]。
func Only[T any](rc *RunCtx, k Key[T], v T) error {
	return flow.Only(rc, k, v)
}

// Retry 以独立的尝试边界重试节点。参见 [flow.Retry]。
func Retry(attempts int, delay time.Duration) Aspect {
	return flow.Retry(attempts, delay)
}

// Timeout 为包裹的节点逻辑设置协作式截止时间。参见 [flow.Timeout]。
func Timeout(d time.Duration) Aspect {
	return flow.Timeout(d)
}

// NamedAspect 为自定义切面提供名称。参见 [flow.NamedAspect]。
func NamedAspect(name string, aspect Aspect) Aspect {
	return flow.NamedAspect(name, aspect)
}

// WithMaxRunning 声明图定义的并发额度。参见 [flow.WithMaxRunning]。
func WithMaxRunning(n int) Option {
	return flow.WithMaxRunning(n)
}

// WithExecMaxRunning 为本次运行覆盖并发额度。参见 [flow.WithExecMaxRunning]。
func WithExecMaxRunning(n int) ExecOption {
	return flow.WithExecMaxRunning(n)
}

// WithAspects 为图定义声明默认切面。参见 [flow.WithAspects]。
func WithAspects(as ...Aspect) Option {
	return flow.WithAspects(as...)
}

// WithExecAspects 为本次运行追加切面。参见 [flow.WithExecAspects]。
func WithExecAspects(as ...Aspect) ExecOption {
	return flow.WithExecAspects(as...)
}

// WithoutAspects 让子图切断父执行环境的切面继承。参见 [flow.WithoutAspects]。
func WithoutAspects() Option {
	return flow.WithoutAspects()
}
