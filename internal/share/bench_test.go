package share

import (
	"math/rand"
	"testing"
)

func BenchmarkDispatch2Tasks(b *testing.B) {
	s := NewSchedulerWindow(DefaultWindow)
	_ = s.Add(0, 1)
	_ = s.Add(1, 2)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = s.Dispatch()
	}
}

func BenchmarkDispatch64Tasks(b *testing.B) {
	s := NewSchedulerWindow(DefaultWindow)
	for i := 0; i < 64; i++ {
		_ = s.Add(i, 1+i%16)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = s.Dispatch()
	}
}

func BenchmarkDispatchSetWeightChurn(b *testing.B) {
	s := NewSchedulerWindow(DefaultWindow)
	for i := 0; i < 8; i++ {
		_ = s.Add(i, 1+i)
	}
	rng := rand.New(rand.NewSource(1))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%8 == 0 {
			_ = s.SetWeight(i%8, 1+rng.Intn(64))
		}
		_, _ = s.Dispatch()
	}
}

func BenchmarkConcurrentDispatch(b *testing.B) {
	s := NewSchedulerWindow(DefaultWindow)
	for i := 0; i < 16; i++ {
		_ = s.Add(i, 1+i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = s.Dispatch()
		}
	})
}
