package pulse

import (
	"context"
	"errors"
)

// 执行错误归因由节点收尾、切面和检查点共享。
// isSkipped 只接受整棵错误树都是正常跳过；Join 中任一真实失败不能降格。
// errors.Is 的「存在一条匹配路径」不足以证明这一点。可靠失败和 panic 优先，
// 业务 Is/As/Unwrap 的异常仍由调用处既有的 inspectNodeError 边界隔离。
func isSkipped(err error) bool {
	return err != nil && !isCheckpointFailure(err) && !isPanicFailure(err) && onlySkipped(err)
}

func onlySkipped(err error) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		found := false
		for _, branch := range e.Unwrap() {
			if branch == nil {
				continue
			}
			found = true
			if !onlySkipped(branch) {
				return false
			}
		}
		return found // 空树不是一次正常跳过。
	case interface{ Unwrap() error }:
		if cause := e.Unwrap(); cause != nil {
			return onlySkipped(cause)
		}
	}
	// 到叶子才按哨兵或自定义 Is 判断；包装层自己的 Is 不得遮住失败分支。
	return errors.Is(err, ErrSkipped)
}

// isCanceled 判「这一轮被从外面拆了」：主动取消与父 ctx 的截止时间到期同属
// 一类——对节点而言两者都是「不是我算错了」，在观测里都该是 canceled 而不是
// failed（宿主按 reason 分流，把一个没有 bug 的节点报成失败会指错方向）。
//
// 节点自己的 Timeout 不走这里：它返回一句带节点名与时限的 timeout 错误，
// 归 failed（那是这个节点没在时限内完成，是它的失败）。panic 和执行域仍有效时
// 锁存的 RPC 失败也不能因原始 cause 恰好含 context 错误而降格为 canceled。
func isCanceled(err error) bool {
	var failure *executionFailure
	if err == nil || isCheckpointFailure(err) || errors.As(err, &failure) || isPanicFailure(err) {
		return false
	}
	return cancellationBranches(err)
}

// 单原因链保留自定义 Is 的取消判据。多原因树的每一条非空分支都须是取消，
// 外层包装的 Is 不能掩盖分支中的业务失败。
func cancellationBranches(err error) bool {
	for current := err; current != nil; current = errors.Unwrap(current) {
		if joined, ok := current.(interface{ Unwrap() []error }); ok {
			found := false
			for _, branch := range joined.Unwrap() {
				if branch == nil {
					continue
				}
				if !cancellationBranches(branch) {
					return false
				}
				found = true
			}
			return found
		}
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func finishReason(err error) NodeFinishReason {
	switch {
	case err == nil:
		return NodeCompleted
	case isCheckpointFailure(err), isPanicFailure(err):
		return NodeFailed
	case isSkipped(err):
		return NodeSkipped
	case isCanceled(err):
		return NodeCanceled
	default:
		return NodeFailed
	}
}

func isExecutionCancellation(err error) bool {
	if err == nil {
		return false
	}
	var canceled *executionCancellation
	return errors.As(err, &canceled)
}

func isCheckpointFailure(err error) bool {
	if err == nil {
		return false
	}
	var failure *CheckpointError
	return errors.As(err, &failure)
}

func isPanicFailure(err error) bool {
	if err == nil {
		return false
	}
	var failure *nodePanicError
	return errors.As(err, &failure)
}
