package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// buildAndRun 以当前源码编译并运行 pprofverify -json，返回 stdout。
func buildAndRun(t *testing.T, args ...string) []byte {
	t.Helper()
	bin := t.TempDir() + "/pprofverify"
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Env = os.Environ()
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("构建 pprofverify 失败：%v\n%s", err, out)
	}
	run := exec.Command(bin, append([]string{"-json"}, args...)...)
	run.Env = os.Environ()
	b, err := run.Output()
	if err != nil {
		t.Fatalf("运行 pprofverify 失败：%v\n%s", err, b)
	}
	return b
}

func TestVerifyAllGatesPass(t *testing.T) {
	if testing.Short() {
		t.Skip("short 模式跳过端到端验收")
	}
	b := buildAndRun(t)
	var r struct {
		Passed bool `json:"passed"`
		Gates  []struct {
			Name string `json:"name"`
			Pass bool   `json:"pass"`
			Got  string `json:"got"`
		} `json:"gates"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("解析报告失败：%v\n%s", err, b)
	}
	required := []string{
		"incident_queue_model",
		"flush_p99_under_10ms",
		"file_size_under_32mib",
		"rotation_reconciles",
		"analyze_under_1s",
		"shutdown_reconcile",
		"toggle_stable",
		"memory_under_32mib",
	}
	seen := map[string]bool{}
	for _, g := range r.Gates {
		seen[g.Name] = true
		if !g.Pass {
			t.Errorf("门 %s 未通过：%s", g.Name, g.Got)
		}
	}
	for _, name := range required {
		if !seen[name] {
			t.Errorf("缺少验收门 %s", name)
		}
	}
	if !r.Passed {
		t.Fatalf("整体结论应为 PASS：%s", b)
	}
	if strings.Contains(string(b), `"pass": false`) {
		t.Fatalf("报告中存在 false 门：%s", b)
	}
}
