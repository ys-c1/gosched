package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// buildAndRun 以当前目录源码编译并运行验收程序，返回其 stdout。
func buildAndRun(t *testing.T) []byte {
	t.Helper()
	bin := t.TempDir() + "/shareverify"
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("构建失败：%v\n%s", err, out)
	}
	run := exec.Command(bin, "-json")
	run.Env = os.Environ()
	b, err := run.Output()
	if err != nil {
		t.Fatalf("运行失败：%v", err)
	}
	return b
}

// TestVerifyAllGatesPass 端到端跑全部验收门，要求整体 PASS 且无 FAIL。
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
		"deviation_under_5pct_and_conserved",
		"equal_weights_split_evenly",
		"single_task_gets_all",
		"concurrent_matches",
		"switch_under_0_1ms",
		"churn_then_converge",
		"repeated_churn_converges",
		"zero_weight_churn_converges",
		"memory_under_8mib",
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
