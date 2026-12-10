package errors

import "fmt"

// CheckpointError 是可靠提交、钩子或恢复协议的失败，不是正常业务跳过。
// errors.Is/As 保留原原因，即使原原因含 ErrSkipped，引擎仍按失败处理。
type CheckpointError struct {
	Operation string
	Err       error
}

func (e *CheckpointError) Error() string {
	return fmt.Sprintf("pulse: checkpoint %s: %v", e.Operation, e.Err)
}

func (e *CheckpointError) Unwrap() error { return e.Err }

// CheckpointScopeFailure 表示桥已完整校验并可靠确认某图作用域的最终业务失败。
// 不携带原错误或成果，不表示存储故障，也不能用来重开失败来源或刷新预算。
//
// OpenChild 直接返回本类型的非 nil 指针或 `CheckpointChild.ScopeFailureWithNestedPassThrough`
// 生成的信号，Scope 精确匹配请求 Attempt 且成果为空时，Core 在安装恢复计划前把失败
// 交回父完整链，由父切面/Retry 决定后续。直接经 In 透传的流仍随实际父侧来源到达。
// 后一种信号也恢复经过无有效切面的中间挂载的透传出口。
// 包装、空/错 Scope、同时返回成果，或其他钩子返回上述信号，均仍是可靠检查点失败。
// 根作用域由集成层在恢复解码/事件/Start 前识别并返回；此时尚未启动执行。
// 原业务错误文本不持久化，因此恢复失败不承诺还原原错误身份。
type CheckpointScopeFailure struct {
	Scope string
}

func (e *CheckpointScopeFailure) Error() string {
	return fmt.Sprintf("pulse: checkpoint scope %q has a confirmed business failure", e.Scope)
}

// CheckpointNotStarted 仅表示桥因调用上下文取消，在任何可靠操作开始前停止。
// 不得用于已经调用 Store、可能写成或结果不确定的错误；不包装其他原因。
// Core 仅在本次调用适用的业务域或控制域已取消时接受直接非 nil 指针，保留为中断；
// 两域传播没有先后保证。包装信号、两域仍健康或任何普通存储错误仍锁存为可靠失败。
type CheckpointNotStarted struct{}

func (*CheckpointNotStarted) Error() string {
	return "pulse: checkpoint operation not started after cancellation"
}
