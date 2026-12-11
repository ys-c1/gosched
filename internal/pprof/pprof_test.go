package pprof

import "testing"

func TestPprof(t *testing.T) {
	ss := []Sample{{Name: "a", Hits: 10}, {Name: "b", Hits: 50}}
	if Top(ss) != "b" {
		t.Fatalf("应返回 b：%s", Top(ss))
	}
	if Overhead(200, 10000) != 0.02 {
		t.Fatalf("开销应为 2%%：%v", Overhead(200, 10000))
	}
	if Top(nil) != "" || Overhead(0, 0) != 0 {
		t.Fatal("空输入应返回零值")
	}
}
