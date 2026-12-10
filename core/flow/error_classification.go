package pulse

import (
	"errors"

	coreerrors "github.com/Luo-root/pulse/core/errors"
)

// 执行错误归因由节点收尾、切面和检查点共享。
// isSkipped 只接受整棵错误树都是正常跳过；Join 中任一真实失败不能降格。
// errors.Is 的「存在一条匹配路径」不足以证明这一点。可靠失败和 panic 优先，
// 业务 Is/As/Unwrap 的异常仍由调用处既有的 inspectNodeError 边界隔离。
func isSkipped(err error) bool {
	return err != nil && !isCheckpointFailure(err) && !isPanicFailure(err) && coreerrors.OnlySkipCauses(err)
}

// isCanceled 识别主动取消和父上下文到期。检查点失败、已归因的业务失败和 panic
// 保持各自的失败语义，即使原因匹配 context.Canceled 或 context.DeadlineExceeded。
func isCanceled(err error) bool {
	var failure *executionFailure
	if err == nil || isCheckpointFailure(err) || errors.As(err, &failure) || isPanicFailure(err) {
		return false
	}
	return coreerrors.OnlyCancellationCauses(err)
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
	var failure *coreerrors.CheckpointError
	return errors.As(err, &failure)
}

func isPanicFailure(err error) bool {
	if err == nil {
		return false
	}
	var failure *nodePanicError
	return errors.As(err, &failure)
}
