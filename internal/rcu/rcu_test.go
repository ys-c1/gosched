package rcu

import "testing"

func TestRcu(t *testing.T) {
	if Grace(10, 2) != 12 {
		t.Fatalf("宽限期应为 12：%d", Grace(10, 2))
	}
	if !Backlog(5000, 1000, false) {
		t.Fatal("积压且未推进应判积压")
	}
	if Backlog(500, 1000, false) {
		t.Fatal("未超阈值不应判积压")
	}
	if Throughput(2000, 1000) != 2000 {
		t.Fatalf("吞吐应为 2000：%v", Throughput(2000, 1000))
	}
	if Throughput(0, 100) != 0 || Throughput(10, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}
