package oom

import (
	"strconv"
	"testing"
)

func benchProcs(n int) []Proc {
	ps := make([]Proc, n)
	for i := range ps {
		ps[i] = Proc{PID: i + 1, RSSMB: 32 + i%64, Score: (i * 37) % 100}
	}
	return ps
}

func BenchmarkSelectSingle(b *testing.B) {
	ps := benchProcs(1024)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Select(ps, 64)
	}
}

func BenchmarkSelectMany(b *testing.B) {
	ps := benchProcs(1024)
	total := 0
	for _, p := range ps {
		total += p.RSSMB
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Select(ps, total/2)
	}
}

func BenchmarkManagerAllocateParallel(b *testing.B) {
	m, _ := NewManager(1 << 30)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.Allocate(1)
			m.Release(1)
		}
	})
}

func BenchmarkVictim(b *testing.B) {
	ps := benchProcs(1024)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = Victim(ps)
	}
}

func BenchmarkSelectSizes(b *testing.B) {
	for _, n := range []int{64, 512, 4096} {
		n := n
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ps := benchProcs(n)
			total := 0
			for _, p := range ps {
				total += p.RSSMB
			}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = Select(ps, total/3)
			}
		})
	}
}
