// Package errors 定义 Pulse 的公开哨兵、结构化错误和错误链判据。
// 本包仅依赖 Go 标准库。
//
// # 匹配与包装
//
// 同时使用标准库的 errors 包时，可将本包导入为 coreerrors。
// 使用标准库的 errors.Is 匹配哨兵，使用 errors.As 提取结构化错误，
// 使用 fmt.Errorf 的 %w 添加上下文并保留原始原因。
// [NoValue] 构造节点级跳过信号，返回可匹配 [ErrSkipped] 的 [SkipError] 指针。
//
// # 原因与执行终态
//
// [OnlySkipCauses] 和 [OnlyCancellationCauses] 检查错误链。
// Pulse 根据错误来源、执行上下文和协议状态判定执行结果。
// [CheckpointError] 归为可靠失败，其错误链可以包含 [ErrSkipped]。
// 检查点钩子可按各自的契约返回 [CheckpointNotStarted] 或 [CheckpointScopeFailure]。
package errors
