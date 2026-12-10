package pulse_test

import (
	"os/exec"
	"strings"
	"testing"
)

// Join 的回调参数必须与输入键的元素类型一致。
func TestSugarTypeMismatchFailsToCompile(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go 不在 PATH 上，跳过编译期对齐的负例")
	}
	// 单独构建 testdata 下的夹具，关闭与用例无关的 VCS 探测。
	cmd := exec.Command("go", "build", "-buildvcs=false", "./testdata/compilefail")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("元素类型不匹配的 Join 竟然编译通过了：\n%s", out)
	}
	// 两个元素类型都出现在诊断里时，才算命中预期的类型错误。
	msg := string(out)
	if !strings.Contains(msg, "Batch[int]") || !strings.Contains(msg, "Batch[string]") {
		t.Fatalf("编译失败的原因不是那处类型不匹配（可能坏例本身坏了）：\n%s", msg)
	}
}
