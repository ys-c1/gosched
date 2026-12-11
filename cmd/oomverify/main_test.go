package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// buildAndRun 以当前进程同样的源码编译并运行子进程，返回其 stdout。
func buildAndRun(t *testing.T, env ...string) []byte {
	t.Helper()
	bin := t.TempDir() + "/oomverify"
	cmd := exec.Command("go", "build", "-o", bin, ".")
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("构建失败：%v\n%s", err, out)
	}
	run := exec.Command(bin, "-json")
	run.Env = append(os.Environ(), env...)
	b, err := run.Output()
	if err != nil {
		t.Fatalf("运行失败：%v", err)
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
		"incident_reproduced_and_fixed",
		"score_hit",
		"zero_false_kill",
		"recovery_under_1s",
		"concurrent_allocate_and_zero",
		"stable_at_bottom",
		"memory_under_16mib",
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
	if strings.Contains(string(b), "FAIL") {
		t.Fatalf("报告里出现 FAIL：%s", b)
	}
}
