package cgroupv2

import "testing"

func TestEffective(t *testing.T) {
	if Effective(100, 200) != 100 {
		t.Fatalf("应取父限额 100：%d", Effective(100, 200))
	}
	if Effective(0, 200) != 200 {
		t.Fatal("父无限额应取自身")
	}
	if !OverLimit(100, 200, 150) {
		t.Fatal("超过生效限额应判超限")
	}
	if OverLimit(0, 0, 999) {
		t.Fatal("都无限额不应判超限")
	}
}
