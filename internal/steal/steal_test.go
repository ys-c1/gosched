package steal

import "testing"

func TestSteal(t *testing.T) {
	s := Sample{TotalMs: 1000, StealMs: 250}
	if Ratio(s) != 0.25 {
		t.Fatalf("占比应为 0.25：%v", Ratio(s))
	}
	if Effective(s) != 750 {
		t.Fatalf("可用应为 750：%d", Effective(s))
	}
	if Ratio(Sample{TotalMs: 100, StealMs: 200}) != 1 {
		t.Fatal("偷取超过总时应封顶为 1")
	}
	if Effective(Sample{TotalMs: 10, StealMs: 10}) != 0 {
		t.Fatal("全部被偷应返回 0")
	}
}
