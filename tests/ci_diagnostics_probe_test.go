//go:build race

package pulse_test

import "testing"

func TestCoreDiagnosticsNegativeControl(t *testing.T) {
	t.Fatal("Pulse #545 失败日志对照：此断言预期失败，探针不可合并")
}
