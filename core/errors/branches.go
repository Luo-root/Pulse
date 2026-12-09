// Package errors 定义 Pulse 的公开哨兵、结构化错误和共享错误链判据。
// 调用方可用 Go 标准库的 errors.Is 和 errors.As 匹配哨兵和类型。
package errors

// AllBranches 按顺序将非 nil 的直接分支交给 match，遇到首个不匹配的分支即停止。
// 至少有一个非 nil 分支且全部匹配时返回 true。
// 调用方须提供非 nil 的 match，由它决定如何处理分支及其子错误。
func AllBranches(branches []error, match func(error) bool) bool {
	found := false
	for _, branch := range branches {
		if branch == nil {
			continue
		}
		if !match(branch) {
			return false
		}
		found = true
	}
	return found
}
