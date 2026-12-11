package share

import "testing"

func TestShare(t *testing.T) {
	got, ok := Split(1000, []int{1, 1, 2})
	if !ok || got[0]+got[1]+got[2] != 1000 {
		t.Fatalf("分配不守恒：%v", got)
	}
	if d := Deviation([]int{250, 250, 500}, []int{250, 250, 500}); d != 0 {
		t.Fatalf("完全符合偏差应为 0：%v", d)
	}
	if d := Deviation([]int{100}, []int{150}); d < 0.49 || d > 0.51 {
		t.Fatalf("偏差应为 0.5：%v", d)
	}
	if _, ok := Split(10, []int{-1}); ok {
		t.Fatal("负权重应拒绝")
	}
}
