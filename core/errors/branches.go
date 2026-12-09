// Package errors 提供 Pulse 共用的错误链判据。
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
