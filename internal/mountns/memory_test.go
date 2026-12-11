package mountns

import (
	"runtime"
	"testing"
)

// TestMemoryBudgetUnder16MiB 在题面规模（同一目标双挂、300 个文件）以及
// 200 轮重启浸泡之后，强制 GC 再读活堆，要求验收进程的 Go 活堆不超过 16MiB。
// 进程常驻 RSS 的硬门由 cmd/mountnsverify 在独立验收进程中测量（见 make verify-mountns），
// 因为 go test 二进制自带 testing 框架；本测试盯住挂载子系统相关的活堆口径。
func TestMemoryBudgetUnder16MiB(t *testing.T) {
	spec := incidentSpec(incidentFileCount)
	c := NewContainer("memory")
	for r := 0; r < 200; r++ {
		c.Restart(spec)
	}
	// 再构造一次事故现场并保留视图，模拟验收时容器内的真实存活对象。
	live := NewContainer("memory-live")
	rep := live.Start(spec)
	if rep.AppliedCount() != 1 {
		t.Fatalf("现场构造失败：%+v", rep)
	}
	names, err := NewView(live.Table).List("/data")
	if err != nil || len(names) != incidentFileCount {
		t.Fatalf("现场视图错误：n=%d err=%v", len(names), err)
	}

	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	const budget = 16 << 20 // 16 MiB
	t.Logf("活堆 HeapAlloc=%.2fMiB HeapInuse=%.2fMiB Sys=%.2fMiB；视图文件 %d 个",
		float64(m.HeapAlloc)/1048576, float64(m.HeapInuse)/1048576, float64(m.Sys)/1048576, len(names))
	if m.HeapAlloc > budget {
		t.Fatalf("活堆 %.2fMiB 超过 16MiB 预算", float64(m.HeapAlloc)/1048576)
	}
	if rss, err := RSSMiB(); err == nil {
		t.Logf("当前测试进程 VmRSS=%.2fMiB（独立验收进程口径见 cmd/mountnsverify）", rss)
	}
}
