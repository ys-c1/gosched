package burst

import "testing"

// 热路径基准：窗口额度足够大，所有 Charge 都走成功快路径（同一把互斥锁）。
func BenchmarkAllow(b *testing.B) {
	w := New(1<<60, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !w.Allow(1) {
			b.Fatal("Allow 不应失败")
		}
	}
}

func BenchmarkCharge(b *testing.B) {
	w := New(1<<60, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !w.Charge(1) {
			b.Fatal("Charge 不应失败")
		}
	}
}

// 多容器并发争抢同一组窗口时的判定+记账开销。
func BenchmarkChargeParallel(b *testing.B) {
	w := New(1<<60, 0)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !w.Charge(1) {
				b.Fatal("Charge 不应失败")
			}
		}
	})
}

func BenchmarkSnapshot(b *testing.B) {
	w := New(100, 20)
	for i := 0; i < 1000; i++ {
		w.Charge(1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = w.Snapshot()
	}
}
