package irq

import "testing"

func TestIrq(t *testing.T) {
	ls := []Load{{CPU: 0, Hits: 1000}, {CPU: 1, Hits: 100}, {CPU: 2, Hits: 100}}
	if Imbalance(ls) != 900 {
		t.Fatalf("极差应为 900：%d", Imbalance(ls))
	}
	got := Overloaded(ls, 2)
	if len(got) != 1 || got[0] != 0 {
		t.Fatalf("应只判 0 号核过载：%v", got)
	}
	if len(Overloaded(nil, 3)) != 0 {
		t.Fatal("空集合应无过载")
	}
}
