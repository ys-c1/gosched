package oom

import "testing"

func TestOom(t *testing.T) {
	ps := []Proc{{PID: 1, RSSMB: 100, Score: 10}, {PID: 2, RSSMB: 900, Score: 50}}
	i, ok := Victim(ps)
	if !ok || ps[i].PID != 2 {
		t.Fatalf("应选 2 号：%v", ps[i])
	}
	if Freed(1000, 900) != 100 {
		t.Fatalf("释放后应为 100：%d", Freed(1000, 900))
	}
	if _, ok := Victim(nil); ok {
		t.Fatal("空集合应返回 false")
	}
}
