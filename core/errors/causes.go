package errors

import (
	"context"
	stderrors "errors"
)

// OnlySkipCauses 判断错误树是否有原因且每个非 nil 叶子都匹配 ErrSkipped。
// 有内层原因时检查原因，外层自定义 Is 无法覆盖其中的真实失败。
// 判断节点是否正常跳过时，还需要排除可靠失败与 panic。
// 自定义 Is 或 Unwrap 的 panic 交由调用方处理。
func OnlySkipCauses(err error) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		return AllBranches(e.Unwrap(), OnlySkipCauses)
	case interface{ Unwrap() error }:
		if cause := e.Unwrap(); cause != nil {
			return OnlySkipCauses(cause)
		}
	}
	// 到叶子才按哨兵或自定义 Is 判断；包装层自己的 Is 不得遮住失败分支。
	return stderrors.Is(err, ErrSkipped)
}

// OnlyCancellationCauses 判断错误链是否只表示 context.Canceled 或 context.DeadlineExceeded。
// 单原因链沿用 errors.Is；遇到多原因包装时，所有非 nil 分支都须符合取消判据。
// 判断执行是否取消时，还需要结合实际上下文与错误来源。
// 自定义 Is 或 Unwrap 的 panic 交由调用方处理。
func OnlyCancellationCauses(err error) bool {
	for current := err; current != nil; current = stderrors.Unwrap(current) {
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			return AllBranches(joined.Unwrap(), OnlyCancellationCauses)
		}
	}
	return stderrors.Is(err, context.Canceled) || stderrors.Is(err, context.DeadlineExceeded)
}
