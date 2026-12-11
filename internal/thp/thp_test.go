package thp

import "testing"

func TestThp(t *testing.T) {
	s := Stat{TotalMB: 1000, HugeMB: 100, FragmentMB: 300}
	if HugeRatio(s) != 0.1 {
		t.Fatalf("大页占比应为 0.1：%v", HugeRatio(s))
	}
	if !WorthMerging(s, 200) {
		t.Fatal("碎片多且大页少应判值得合并")
	}
	if WorthMerging(s, 400) {
		t.Fatal("碎片不足阈值不应合并")
	}
}
