package errors

// sentinel 是可比较的包内值类型。公开常量可作为 error 使用。
type sentinel string

func (e sentinel) Error() string { return string(e) }

const (
	// ErrSkipped 表示正常无值到达。使用整棵错误树判断节点是否应跳过，
	// 因为 errors.Is 只要求其中一条路径匹配。
	ErrSkipped = sentinel("pulse: skipped")

	// ErrUndeclared 表示访问了当前入口未声明的键或端点。
	// 节点读 Requires 或 Provides，写 Provides。宿主 ReadOutput 读声明出口。
	ErrUndeclared = sentinel("pulse: key not declared on this node")

	// ErrConflict 表示槽位的写入或绑定与现有状态冲突。
	ErrConflict = sentinel("pulse: slot already resolved with a conflicting state")

	// ErrGraphStarted 表示操作要求未启动的执行或尚未封口的图定义。
	// 已封口的定义仍可创建新的执行。
	ErrGraphStarted = sentinel("pulse: graph already started")

	// ErrGraphNotStarted 表示执行尚未成功启动，无法 Wait 或对宿主流订阅执行 Receive、Stop。
	ErrGraphNotStarted = sentinel("pulse: graph has not started")

	// ErrDuplicateSource 表示同一个键被声明或供应了多个来源。
	ErrDuplicateSource = sentinel("pulse: key already has a source")

	// ErrNextCalledTwice 表示切面重叠调用 next，或在同一尝试边界内再次推进。
	// 内置 Retry 为每次尝试打开独立的写暂存。具体的拒绝原因见报文。
	ErrNextCalledTwice = sentinel("pulse: aspect next called concurrently/overlapping")

	// ErrStreamStopped 是读取组显式 Stop 后给生产者的正常停止信号。
	// 生产者应明确处理它；直接作为节点错误返回仍会使这次执行失败。
	ErrStreamStopped = sentinel("pulse: stream reading group stopped")

	// ErrDeliveryExpired 表示交付已被 Nack 或 Stop 作废，不能再推进确认前沿。
	ErrDeliveryExpired = sentinel("pulse: stream delivery expired")
)
