package futex

import "testing"

func TestLost(t *testing.T) {
	ws := []Waiter{{ID: 1, Enqueued: true, Woken: true}, {ID: 2, Enqueued: true}}
	if Lost(ws) != 1 {
		t.Fatalf("丢失唤醒应为 1：%d", Lost(ws))
	}
	if Orphan(ws) {
		t.Fatal("不应判孤儿")
	}
	if !Orphan([]Waiter{{ID: 3}}) {
		t.Fatal("入队失败未唤醒应判孤儿")
	}
}
