package wakeup

import "testing"

func TestWakeup(t *testing.T) {
	s := Sample{IRQus: 5, Runqus: 30, Switchus: 2}
	if s.Total() != 37 {
		t.Fatalf("总延迟应为 37：%d", s.Total())
	}
	if Dominant(s) != "runq" {
		t.Fatalf("主因应为 runq：%s", Dominant(s))
	}
	if Dominant(Sample{IRQus: 40, Runqus: 1}) != "irq" {
		t.Fatal("主因应判 irq")
	}
}
