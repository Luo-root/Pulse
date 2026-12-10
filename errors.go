package pulse

import coreerrors "github.com/Luo-root/pulse/core/errors"

// 根包哨兵保留 error 变量的源码签名。给这些变量赋值只会改变变量本身。
// 引擎使用 core/errors 定义的常量。
var (
	// ErrSkipped 的初始值为 [coreerrors.ErrSkipped]。
	ErrSkipped error = coreerrors.ErrSkipped

	// ErrUndeclared 的初始值为 [coreerrors.ErrUndeclared]。
	ErrUndeclared error = coreerrors.ErrUndeclared

	// ErrConflict 的初始值为 [coreerrors.ErrConflict]。
	ErrConflict error = coreerrors.ErrConflict

	// ErrGraphStarted 的初始值为 [coreerrors.ErrGraphStarted]。
	ErrGraphStarted error = coreerrors.ErrGraphStarted

	// ErrGraphNotStarted 的初始值为 [coreerrors.ErrGraphNotStarted]。
	ErrGraphNotStarted error = coreerrors.ErrGraphNotStarted

	// ErrDuplicateSource 的初始值为 [coreerrors.ErrDuplicateSource]。
	ErrDuplicateSource error = coreerrors.ErrDuplicateSource

	// ErrNextCalledTwice 的初始值为 [coreerrors.ErrNextCalledTwice]。
	ErrNextCalledTwice error = coreerrors.ErrNextCalledTwice

	// ErrStreamStopped 的初始值为 [coreerrors.ErrStreamStopped]。
	ErrStreamStopped error = coreerrors.ErrStreamStopped

	// ErrDeliveryExpired 的初始值为 [coreerrors.ErrDeliveryExpired]。
	ErrDeliveryExpired error = coreerrors.ErrDeliveryExpired
)

// SkipError 是 [coreerrors.SkipError] 的别名。
type SkipError = coreerrors.SkipError

// CheckpointError 是 [coreerrors.CheckpointError] 的别名。
type CheckpointError = coreerrors.CheckpointError

// CheckpointScopeFailure 是 [coreerrors.CheckpointScopeFailure] 的别名。
type CheckpointScopeFailure = coreerrors.CheckpointScopeFailure

// CheckpointNotStarted 是 [coreerrors.CheckpointNotStarted] 的别名。
type CheckpointNotStarted = coreerrors.CheckpointNotStarted

// NoValue 调用 [coreerrors.NoValue] 构造节点级跳过信号。
// 显式跳过一条输出时使用 [Skip]。
func NoValue(keys ...string) error { return coreerrors.NoValue(keys...) }
