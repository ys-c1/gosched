package burst

import "testing"

func TestBurst(t *testing.T) {
	w := &Window{Quota: 100, Burst: 20}
	if !w.Allow(110) {
		t.Fatal("突发额度内应允许")
	}
	w.Used = 110
	if w.Allow(20) {
		t.Fatal("超出突发应拒绝")
	}
	if !w.Exhausted() {
		t.Fatal("应判突发打满")
	}
	if w.Allow(0) {
		t.Fatal("零消耗应拒绝")
	}
}
