package pagecache

import "testing"

// BenchmarkReclaim64MiB 量 64MiB（16384×4KiB）规模下整列回收的单轮耗时，
// 对应验收项「回收 1 秒内」：两轮（摘 fresh + 真驱逐）都应远低于 1s。
func BenchmarkReclaim64MiB(b *testing.B) {
	const maxPages, pageSize = 16384, 4096
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		c := New(Config{MaxPages: maxPages, PageSize: pageSize, ReclaimBatch: maxPages})
		for id := 0; id < maxPages; id++ {
			if _, err := c.Read(id); err != nil {
				b.Fatal(err)
			}
		}
		c.Reclaim(maxPages) // 首轮摘 fresh 标记
		b.StartTimer()
		c.Reclaim(maxPages) // 计时的是真正驱逐整列的这一轮
	}
}
