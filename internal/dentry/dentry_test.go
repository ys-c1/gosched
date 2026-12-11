package dentry

import "testing"

func TestDentry(t *testing.T) {
	es := []Entry{{Name: "a", IdleMs: 1000}, {Name: "b", Refs: 1, IdleMs: 1000}, {Name: "c", IdleMs: 10}}
	got := Evict(es, 100)
	if len(got) != 1 || got[0] != "a" {
		t.Fatalf("可回收项不对：%v", got)
	}
	if Evictable(es[1], 100) {
		t.Fatal("有引用不应回收")
	}
	if len(Evict(es, 0)) != 0 {
		t.Fatal("阈值非法应返回空")
	}
}
