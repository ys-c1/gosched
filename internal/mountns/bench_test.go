package mountns

import (
	"fmt"
	"testing"
)

// BenchmarkCheckUnique 基准：300 条互不重复目标的整批校验。
func BenchmarkCheckUnique(b *testing.B) {
	ms := make([]Mount, 300)
	for i := range ms {
		ms[i] = Mount{Source: fmt.Sprintf("/src/%d", i), Target: fmt.Sprintf("/mnt/%d", i)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Check(ms); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCheckDuplicate 基准：归一化判重在重复规格上的短路成本。
func BenchmarkCheckDuplicate(b *testing.B) {
	ms := []Mount{
		{Source: "/a", Target: "/data/"},
		{Source: "/b", Target: "//data/./"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Check(ms)
	}
}

// BenchmarkTableMountUnmount 基准：复用 128 个目标键的挂载/卸载 churn，
// 与长期运行测试同一形态，用于观察 O(1) 表操作与分配。
func BenchmarkTableMountUnmount(b *testing.B) {
	tbl := New()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := fmt.Sprintf("/bench/%d", i%128)
		if err := tbl.Mount(Mount{Source: "/s", Target: target}); err != nil {
			_ = tbl.Unmount(target)
		}
	}
}

// BenchmarkIncidentStartup 基准：题面事故规模的完整启动路径
// （重复预检 + 容器批量登记 + 300 文件视图 + 重复统计）。
func BenchmarkIncidentStartup(b *testing.B) {
	spec := incidentSpec(incidentFileCount)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Check(spec)
		c := NewContainer("bench")
		rep := c.Start(spec)
		if rep.AppliedCount() != 1 {
			b.Fatalf("applied=%d", rep.AppliedCount())
		}
		names, err := NewView(c.Table).List("/data")
		if err != nil || len(names) != incidentFileCount {
			b.Fatalf("names=%d err=%v", len(names), err)
		}
		_ = DuplicateNames(names)
	}
}

// BenchmarkMountConcurrent 基准：16 路并发登记不同目标。
func BenchmarkMountConcurrent(b *testing.B) {
	spec := make([]Mount, 1024)
	for i := range spec {
		spec[i] = Mount{Source: fmt.Sprintf("/src/%d", i), Target: fmt.Sprintf("/c/%d", i)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl := New()
		rep := tbl.MountConcurrent(spec, 16)
		if rep.AppliedCount() != len(spec) {
			b.Fatalf("applied=%d", rep.AppliedCount())
		}
	}
}
