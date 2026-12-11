package swap

import "testing"

func TestSwap(t *testing.T) {
	s := Stat{FreeMB: 100, SwapInPS: 200, SwapOutPS: 300}
	if !Pressure(s, 200) {
		t.Fatal("应判有压力")
	}
	if Pressure(Stat{FreeMB: 500}, 200) {
		t.Fatal("空闲充足不应判压力")
	}
	if SwapRatio(s, 1000) != 0.5 {
		t.Fatalf("交换比例应为 0.5：%v", SwapRatio(s, 1000))
	}
}
