package cstate

import "testing"

func TestPick(t *testing.T) {
	ss := []State{{Name: "c1", ExitLatency: 2}, {Name: "c3", ExitLatency: 50}, {Name: "c6", ExitLatency: 300}}
	if i, ok := Pick(ss, 60); !ok || ss[i].Name != "c3" {
		t.Fatalf("应选 c3：%v", ss[i])
	}
	if _, ok := Pick(ss, 1); ok {
		t.Fatal("预算过小应无解")
	}
	if WakeLatency(ss[1], 3) != 53 {
		t.Fatalf("唤醒延迟应为 53：%d", WakeLatency(ss[1], 3))
	}
}
