package freezer

import "testing"

func TestFreezer(t *testing.T) {
	s := State{Pending: 2}
	if CanFreeze(s) {
		t.Fatal("有待处理不应冻结")
	}
	s.Pending = 0
	if !CanFreeze(s) {
		t.Fatal("无待处理应可冻结")
	}
	fr := State{Frozen: true, Signals: 3}
	if !SignalLost(fr) {
		t.Fatal("冻结期有信号应判丢失")
	}
	_, sig := Thaw(fr)
	if sig != 3 {
		t.Fatalf("解冻应返回 3 个信号：%d", sig)
	}
}
