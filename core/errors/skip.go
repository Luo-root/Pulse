package errors

import "strings"

// SkipError 携带以跳过状态到达的键名。Get 和 WaitAll 可用它指出缺值的输入。
// 调用 errors.Is(err, ErrSkipped) 可以识别这个错误。
//
// 节点可以直接返回 WaitAll 给出的 SkipError，让本次节点执行以跳过收尾。
// 引擎将未写入且未绑定其他来源的输出标记为跳过，并保留已发布的值。
type SkipError struct {
	Keys []string
}

// Error 返回跳过提示及已有的键名。
func (e *SkipError) Error() string {
	if len(e.Keys) == 0 {
		return ErrSkipped.Error()
	}
	return ErrSkipped.Error() + " [" + strings.Join(e.Keys, ", ") + "]"
}

// Unwrap 返回 [ErrSkipped]，供 errors.Is 识别。
func (e *SkipError) Unwrap() error { return ErrSkipped }

// NoValue 构造节点级正常跳过信号。引擎保留已发布的值和已绑定的来源，跳过其余输出。
// keys 用于诊断，返回的 SkipError 按传入顺序保存一份独立副本。
func NoValue(keys ...string) error {
	return &SkipError{Keys: append([]string(nil), keys...)}
}
