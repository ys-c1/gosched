package pagecache

import "testing"

func TestPagecache(t *testing.T) {
	ps := []Page{{ID: 1}, {ID: 2, Dirty: true}, {ID: 3, Accessed: true}}
	got := Victims(ps)
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("可回收页不对：%v", got)
	}
	if Reclaimable(ps) < 0.33 || Reclaimable(ps) > 0.34 {
		t.Fatalf("占比应为 1/3：%v", Reclaimable(ps))
	}
	if Reclaimable(nil) != 0 {
		t.Fatal("空集合应为 0")
	}
}
