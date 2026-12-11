package lockcont

import "testing"

func TestLockcont(t *testing.T) {
	ws := []Wait{{Ms: 1}, {Ms: 2}, {Ms: 50}, {Ms: 200}}
	if P99(ws) != 200 {
		t.Fatalf("p99 应为 200：%d", P99(ws))
	}
	if Contended(ws, 10) != 2 {
		t.Fatalf("超阈值应为 2：%d", Contended(ws, 10))
	}
	if P99(nil) != 0 || Contended(nil, 10) != 0 {
		t.Fatal("空集合应返回 0")
	}
}
