package pprof

import (
	"fmt"
	"testing"
	"time"
)

func newBenchCollector(b *testing.B) *Collector {
	b.Helper()
	cfg, err := DefaultConfig("").withDefaults()
	if err != nil {
		b.Fatal(err)
	}
	return NewCollector(cfg)
}

// BenchmarkObserveHot 测量业务钩子在已存在键上的热路径开销（单 goroutine）。
func BenchmarkObserveHot(b *testing.B) {
	c := newBenchCollector(b)
	names := DefaultBusinessNames
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Observe(names[i%len(names)], 1)
	}
}

// BenchmarkObserveParallel 测量并发业务下的钩子扩展性。
func BenchmarkObserveParallel(b *testing.B) {
	c := newBenchCollector(b)
	names := DefaultBusinessNames
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Observe(names[i%len(names)], 1)
			i++
		}
	})
}

// BenchmarkBuildProfile 测量一个满基数周期的归并排序耗时（剖析 1s 门的核心）。
func BenchmarkBuildProfile(b *testing.B) {
	c := newBenchCollector(b)
	for i := 0; i < c.cfg.maxKeys(); i++ {
		c.Record(fmt.Sprintf("fn.%06d", i), 1000+i%97, i%20)
	}
	drained := c.Drain()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = BuildProfile(drained)
	}
}

// BenchmarkHistogramRecord 测量延迟直方图记录开销。
func BenchmarkHistogramRecord(b *testing.B) {
	h := &Histogram{}
	d := 3 * time.Microsecond
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Record(d)
	}
}
