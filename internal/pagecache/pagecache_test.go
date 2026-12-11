package pagecache

import (
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"gosched/internal/model"
)

// ---- 旧策略函数保持兼容 ----

func TestVictims(t *testing.T) {
	ps := []Page{{ID: 1}, {ID: 2, Dirty: true}, {ID: 3, Accessed: true}, {ID: 4, Dirty: true, Accessed: true}}
	got := Victims(ps)
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("只有干净且冷的页可回收，实际：%v", got)
	}
	if Reclaimable(ps) < 0.25 || Reclaimable(ps) > 0.26 {
		t.Fatalf("占比应为 1/4：%v", Reclaimable(ps))
	}
	if Reclaimable(nil) != 0 {
		t.Fatal("空集合应为 0")
	}
}

// ---- 回收正确性：脏页不丢、热页不丢、只逐干净冷页 ----

func TestReclaimOnlyCleanCold(t *testing.T) {
	c := New(Config{MaxPages: 10, PageSize: 4096, ReclaimBatch: 10, ActiveRatio: 0.5})
	if c == nil {
		t.Fatal("合法配置构造失败")
	}
	if New(Config{MaxPages: 0}) != nil {
		t.Fatal("非法 MaxPages 应返回 nil")
	}

	// 1..6 补页进 inactive（都带 fresh）
	for id := 1; id <= 6; id++ {
		if hit, err := c.Read(id); err != nil || hit {
			t.Fatalf("首次读 %d 应为未命中且无错：hit=%v err=%v", id, hit, err)
		}
	}
	// 页 1、2 被再次访问 → 提升到 active（热页）
	for _, id := range []int{1, 2} {
		hit, err := c.Read(id)
		if err != nil || !hit {
			t.Fatalf("二次读 %d 应命中：hit=%v err=%v", id, hit, err)
		}
	}
	// 页 3 置脏
	if err := c.Write(3); err != nil {
		t.Fatal(err)
	}

	// 第一次回收：inactive 里 4、5、6 仍是 fresh，只摘标记，不驱逐
	if n := c.Reclaim(10); n != 0 {
		t.Fatalf("新页应享有第二次机会，本轮驱逐应为 0，实际 %d", n)
	}
	if c.Resident() != 6 {
		t.Fatalf("第一次回收不得改变常驻页数，实际 %d", c.Resident())
	}

	// 第二次回收：4、5、6 干净且冷 → 驱逐；脏页 3 与热页 1、2 留下
	n := c.Reclaim(10)
	if n != 3 {
		t.Fatalf("应只驱逐 3 个干净冷页，实际 %d", n)
	}
	for _, id := range []int{1, 2, 3} {
		if hit, _ := c.Read(id); !hit {
			t.Fatalf("页 %d 不应被回收（热页/脏页）", id)
		}
	}
	for _, id := range []int{4, 5, 6} {
		if hit, _ := c.Read(id); hit {
			t.Fatalf("页 %d 应已被回收", id)
		}
	}
}

// ---- 全脏页极端：一个干净冷页都没有时，拒绝写入而不是丢脏页，内存不超限 ----

func TestAllDirtyNoEviction(t *testing.T) {
	const maxPages, pageSize = 128, 4096
	c := New(Config{MaxPages: maxPages, PageSize: pageSize, ReclaimBatch: 32})

	for id := 0; id < maxPages; id++ {
		if err := c.Write(id); err != nil {
			t.Fatalf("写满 %d 个脏页过程中出错：%v", id, err)
		}
	}
	// 回收应该颗粒无收：没有干净页
	if n := c.Reclaim(64); n != 0 {
		t.Fatalf("全脏时回收必须为 0，实际 %d", n)
	}
	// 再写必须报错，且常驻内存不得越过上限
	if err := c.Write(maxPages + 1); !errors.Is(err, model.ErrFull) {
		t.Fatalf("全脏装满应返回 ErrFull，实际 %v", err)
	}
	if c.Resident() != maxPages {
		t.Fatalf("全脏拒绝写入后常驻页数应不变，实际 %d", c.Resident())
	}
	if got := c.MemoryBytes(); got > maxPages*pageSize {
		t.Fatalf("内存越界：%d > %d", got, maxPages*pageSize)
	}

	// 回写后全部变干净，但它们仍带 fresh 标记：首轮摘标记，次轮才真正回收
	if flushed := c.Flush(); flushed != maxPages {
		t.Fatalf("应回写 %d 页，实际 %d", maxPages, flushed)
	}
	if n := c.Reclaim(64); n != 0 {
		t.Fatalf("回写后首轮只应摘 fresh 标记，实际驱逐 %d", n)
	}
	if n := c.Reclaim(64); n != 64 {
		t.Fatalf("次轮应能回收 64 页，实际 %d", n)
	}
	if c.MemoryBytes() > maxPages*pageSize {
		t.Fatal("回写回收后内存仍越界")
	}
}

// ---- 并发读写：-race 下索引与容量不变量必须始终成立 ----

func TestConcurrent(t *testing.T) {
	const maxPages = 512
	c := New(Config{MaxPages: maxPages, PageSize: 4096, ReclaimBatch: 64})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 2000; i++ {
				id := r.Intn(2000)
				switch r.Intn(4) {
				case 0:
					_ = c.Write(id)
				case 1:
					_, _ = c.Read(id)
				case 2:
					c.Reclaim(r.Intn(64) + 1)
				default:
					c.Flush()
				}
			}
		}(int64(g + 1))
	}
	wg.Wait()

	if c.Resident() > maxPages {
		t.Fatalf("并发后常驻页越界：%d > %d", c.Resident(), maxPages)
	}
	c.mu.RLock()
	seen := make(map[int]bool, len(c.index))
	for e := c.active.Front(); e != nil; e = e.Next() {
		id := e.Value.(*lruPage).id
		if seen[id] {
			t.Fatalf("页 %d 在 LRU 中重复", id)
		}
		seen[id] = true
		if c.index[id] != e {
			t.Fatalf("页 %d 索引与 active 节点不一致", id)
		}
	}
	for e := c.inact.Front(); e != nil; e = e.Next() {
		id := e.Value.(*lruPage).id
		if seen[id] {
			t.Fatalf("页 %d 在双列间重复", id)
		}
		seen[id] = true
		if c.index[id] != e {
			t.Fatalf("页 %d 索引与 inactive 节点不一致", id)
		}
	}
	if len(seen) != len(c.index) {
		t.Fatalf("索引大小 %d 与实际页数 %d 不符", len(c.index), len(seen))
	}
	c.mu.RUnlock()
}

// ---- 回收时延：64MiB 规模（16384 页 × 4KiB）整列回收须在 1 秒内 ----

func TestReclaimWithinOneSecond(t *testing.T) {
	const maxPages, pageSize = 16384, 4096 // 恰好 64MiB
	c := New(Config{MaxPages: maxPages, PageSize: pageSize, ReclaimBatch: maxPages})
	for id := 0; id < maxPages; id++ {
		if _, err := c.Read(id); err != nil {
			t.Fatal(err)
		}
	}
	if c.MemoryBytes() != maxPages*pageSize {
		t.Fatalf("初始内存应为 64MiB，实际 %d", c.MemoryBytes())
	}

	start := time.Now()
	first := c.Reclaim(maxPages) // 首轮只摘 fresh 标记
	second := c.Reclaim(maxPages)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("两轮全量回收耗时 %v 超过 1 秒", elapsed)
	}
	if first != 0 {
		t.Fatalf("首轮应只给第二次机会，实际驱逐 %d", first)
	}
	if second == 0 {
		t.Fatal("次轮应真正回收干净冷页")
	}
	if c.MemoryBytes() > maxPages*pageSize {
		t.Fatal("回收后内存越界")
	}
}

// ---- 冷启动边界：刚装入的页被立刻回收时，命中率不骤降 ----

func TestColdStartNoCliff(t *testing.T) {
	const n = 256
	c := New(Config{MaxPages: n, PageSize: 4096, ReclaimBatch: n})
	for id := 0; id < n; id++ {
		if _, err := c.Read(id); err != nil {
			t.Fatal(err)
		}
	}

	// 冷启动后立刻回收：所有页都是 fresh，一个都不能丢
	if ev := c.Reclaim(n); ev != 0 {
		t.Fatalf("冷启动边界回收驱逐了 %d 个新页", ev)
	}
	c.ResetStats()
	for id := 0; id < n; id++ {
		hit, err := c.Read(id)
		if err != nil || !hit {
			t.Fatalf("冷启动回收后重读页 %d 应全部命中：hit=%v err=%v", id, hit, err)
		}
	}
	if hr := c.HitRate(); hr != 1.0 {
		t.Fatalf("冷启动边界命中率应保持 1.0，实际 %.3f", hr)
	}
}

// ---- 偏斜负载下的命中率与读放大验收 ----
//
// 固定种子的 Zipf 访问流：热点集中在少部分页。双列 LRU 应把热页护在 active，
// 对照实现（naive FIFO，回收不看冷热）会把热页一起丢掉，放大磁盘读。

const (
	workloadN      = 300  // 不同页数
	workloadOps    = 8000 // 访问次数
	workloadCap    = 160  // 缓存容量
	workloadBatch  = 80   // 每轮回收量
	workloadPeriod = 200  // 每隔多少次访问回收一轮
)

// workloadSeeds 跨种子验证，避免验收结论依赖单次随机序列。
var workloadSeeds = []int64{1, 7, 42, 99, 2026}

func zipfStream(seed int64) []int {
	r := rand.New(rand.NewSource(seed))
	z := rand.NewZipf(r, 1.2, 1, workloadN-1)
	keys := make([]int, workloadOps)
	for i := range keys {
		keys[i] = int(z.Uint64())
	}
	return keys
}

func TestHitRateAndReadAmplification(t *testing.T) {
	var minLRU, maxFIFO float64 = 1.0, 0.0
	var lruReads, fifoReads int64
	for _, seed := range workloadSeeds {
		stream := zipfStream(seed)

		// 本实现：双列 LRU + 干净冷页回收
		c := New(Config{MaxPages: workloadCap, PageSize: 4096, ReclaimBatch: workloadBatch})
		for i, id := range stream {
			if _, err := c.Read(id); err != nil {
				t.Fatal(err)
			}
			if (i+1)%workloadPeriod == 0 {
				c.Reclaim(workloadBatch)
			}
		}
		st := c.Snapshot()
		if st.Resident > workloadCap {
			t.Fatalf("常驻页越界：%d", st.Resident)
		}
		hr := c.HitRate()
		if hr < 0.85 {
			t.Fatalf("种子 %d：双列 LRU 命中率 %.3f 低于验收线 0.85", seed, hr)
		}
		if hr < minLRU {
			minLRU = hr
		}
		lruReads = st.DiskReads

		// 对照：朴素 FIFO，回收时不区分冷热（题目里「脏页热页一起丢」的同类错误）
		naive := newNaiveFIFO(workloadCap)
		fifoHits := 0
		for i, id := range stream {
			if _, ok := naive.present[id]; ok {
				fifoHits++
			}
			naive.read(id)
			if (i+1)%workloadPeriod == 0 {
				naive.reclaim(workloadBatch)
			}
		}
		fifoRate := float64(fifoHits) / float64(workloadOps)
		if fifoRate > maxFIFO {
			maxFIFO = fifoRate
		}
		fifoReads = naive.diskReads

		if naive.diskReads <= st.DiskReads {
			t.Fatalf("种子 %d：对照实验无效，朴素 FIFO 磁盘读 %d 未高于双列 LRU %d", seed, naive.diskReads, st.DiskReads)
		}
		t.Logf("种子 %4d：LRU 命中率=%.3f 磁盘读=%d | FIFO 命中率=%.3f 磁盘读=%d 放大=%.2fx",
			seed, hr, st.DiskReads, fifoRate, naive.diskReads,
			float64(naive.diskReads)/float64(st.DiskReads))
	}

	// 最差种子下 LRU 仍要显著优于最好种子下的 FIFO，证明收益不来自偶然序列。
	if minLRU-maxFIFO < 0.15 {
		t.Fatalf("双列 LRU 优势不足：LRU 最差 %.3f vs FIFO 最好 %.3f", minLRU, maxFIFO)
	}
	amp := float64(fifoReads) / float64(lruReads)
	if amp < 1.5 {
		t.Fatalf("双列 LRU 对读放大的改善不足：仅 %.2fx", amp)
	}
	t.Logf("读放大（末次种子）=%.2fx，LRU 命中率全部达标 0.85", amp)
}

// naiveFIFO 是测试内的错误示范回收器：容量满或周期性回收时直接淘汰最老页，
// 不看访问热度，用来量化题目描述的读放大。
type naiveFIFO struct {
	cap       int
	order     []int
	present   map[int]struct{}
	diskReads int64
}

func newNaiveFIFO(capacity int) *naiveFIFO {
	return &naiveFIFO{cap: capacity, present: make(map[int]struct{})}
}

func (f *naiveFIFO) read(id int) {
	if _, ok := f.present[id]; ok {
		return // 命中：FIFO 顺序不动，这正是它与 LRU 的差距
	}
	f.diskReads++
	if len(f.order) >= f.cap {
		f.reclaim(1)
	}
	f.order = append(f.order, id)
	f.present[id] = struct{}{}
}

func (f *naiveFIFO) reclaim(n int) {
	for n > 0 && len(f.order) > 0 {
		victim := f.order[0]
		f.order = f.order[1:]
		delete(f.present, victim)
		n--
	}
}
