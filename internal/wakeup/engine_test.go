package wakeup

import (
	"sync"
	"testing"

	"gosched/internal/model"
)

// 验收阈值（题面）。
const (
	limitTotalus   = 10   // 单次唤醒总耗时 ≤ 10µs
	limitRunqShare = 0.30 // 队列占比 < 30%
	limitBizP99us  = 10000
	limitMemBytes  = 8 * 1024 * 1024 // 8MB
)

// TestBaselineLegacy 固定旧路径基线：37µs、队列占 81%，与题面一致。
func TestBaselineLegacy(t *testing.T) {
	l := &LegacyEngine{}
	smp, err := l.Wake(Task{ID: 1})
	if err != nil {
		t.Fatalf("旧路径唤醒失败：%v", err)
	}
	if smp.Total() != 37 {
		t.Fatalf("旧路径总耗时应为 37µs：%d", smp.Total())
	}
	win := l.Window(1)
	share := win.RunqShare()
	if share < 0.80 || share > 0.82 {
		t.Fatalf("旧路径队列占比应为 81%%：%.2f", share)
	}
}

// TestAcceptanceSingleWake 单次唤醒：总耗时 ≤10µs 且队列占比 <30%。
func TestAcceptanceSingleWake(t *testing.T) {
	e := NewEngine(8, 512)
	smp, err := e.Wake(Task{ID: 1, CPU: -1, Tok: 5000})
	if err != nil {
		t.Fatalf("唤醒失败：%v", err)
	}
	if smp.Total() > limitTotalus {
		t.Fatalf("总耗时 %dµs 超出 %dµs", smp.Total(), limitTotalus)
	}
	share := float64(smp.Runqus) / float64(smp.Total())
	if share >= limitRunqShare {
		t.Fatalf("队列占比 %.2f 未降到 30%% 以下", share)
	}
	// 空队列首唤醒：队列段只剩 1µs 固定入队成本。
	if smp.Runqus != optEnqueueus {
		t.Fatalf("空队列入队应只剩固定成本 %dµs，实际 %dµs", optEnqueueus, smp.Runqus)
	}
}

// TestAcceptanceMemory 内存上界不超过 8MB（按环形常驻内存保守估算）。
func TestAcceptanceMemory(t *testing.T) {
	e := NewEngine(16, 4096)
	if got := e.MemBytes(); got > limitMemBytes {
		t.Fatalf("内存 %d 字节超过 8MB（%d）", got, limitMemBytes)
	}
}

// TestEmptyQueue 空队列端：TryPop 快速路径不产生任务、不阻塞，排空安全。
func TestEmptyQueue(t *testing.T) {
	e := NewEngine(4, 128)
	if _, ok := e.shards[0].TryPop(); ok {
		t.Fatal("空队列弹出应返回 ok=false")
	}
	if e.Pending() != 0 {
		t.Fatalf("新引擎排队数应为 0：%d", e.Pending())
	}
	if e.Steal() {
		t.Fatal("全空时不应发生任务转移")
	}
	// 越界分片安全返回空。
	if got := e.Drain(-1); got != nil {
		t.Fatalf("非法分片应返回 nil：%v", got)
	}
	if got := e.Drain(99); got != nil {
		t.Fatalf("越界分片应返回 nil：%v", got)
	}
}

// TestConcurrentWake 并发唤醒端：64 个生产者各唤醒一批，任务不丢、不重、
// 不溢出，所有分片最终都能排空。
func TestConcurrentWake(t *testing.T) {
	// 8 分片 × 4096 = 32768 容量，大于 12800 个并发任务，保证不溢出。
	e := NewEngine(8, 4096)
	const producers, perP = 64, 200
	var wg sync.WaitGroup
	errs := make(chan error, producers)
	for p := 0; p < producers; p++ {
		base := p * perP
		wg.Add(1)
		go func(from int) {
			defer wg.Done()
			for k := 0; k < perP; k++ {
				if _, err := e.Wake(Task{ID: from + k, CPU: -1}); err != nil {
					errs <- err
					return
				}
			}
		}(base)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("并发唤醒出错：%v", err)
	}

	want := producers * perP
	if got := e.Pending(); got != want {
		t.Fatalf("排队任务数应为 %d，实际 %d（存在丢失/重复）", want, got)
	}
	seen := make(map[int]bool, want)
	for cpu := 0; cpu < e.cpus; cpu++ {
		for _, task := range e.Drain(cpu) {
			if seen[task.ID] {
				t.Fatalf("任务 %d 被重复入队", task.ID)
			}
			seen[task.ID] = true
		}
	}
	if len(seen) != want {
		t.Fatalf("消费到的唯一任务应为 %d，实际 %d", want, len(seen))
	}
	if e.Pending() != 0 {
		t.Fatalf("排空后应无残留：%d", e.Pending())
	}
}

// TestSpillAndFull 分片打满后向其它分片转移；全满时明确报错而不是丢唤醒。
func TestSpillAndFull(t *testing.T) {
	// 两分片各 4 槽，总容量 8；钉死分片 0，打满后应 spill 到分片 1。
	e := NewEngine(2, 4)
	for i := 0; i < 6; i++ {
		if _, err := e.Wake(Task{ID: i, CPU: 0}); err != nil {
			t.Fatalf("spill 场景不应失败：%v", err)
		}
	}
	if e.Pending() != 6 {
		t.Fatalf("应排进 6 个任务：%d", e.Pending())
	}
	if e.shards[0].Depth() != 4 || e.shards[1].Depth() != 2 {
		t.Fatalf("应呈现 4/2 分布：%d/%d", e.shards[0].Depth(), e.shards[1].Depth())
	}
	// 填满剩余两槽后，再入队必须返回 ErrFull，调用方据此重试。
	for i := 6; i < 8; i++ {
		if _, err := e.Wake(Task{ID: i, CPU: 0}); err != nil {
			t.Fatalf("剩余容量内应成功：%v", err)
		}
	}
	if _, err := e.Wake(Task{ID: 100, CPU: 0}); err != model.ErrFull {
		t.Fatalf("全满应返回 ErrFull，实际：%v", err)
	}
}

// TestSteal 忙分片向空闲分片转移，空队列端对得上。
func TestSteal(t *testing.T) {
	e := NewEngine(3, 64)
	for i := 0; i < 5; i++ {
		if _, err := e.Wake(Task{ID: i, CPU: 0}); err != nil {
			t.Fatal(err)
		}
	}
	if !e.Steal() {
		t.Fatal("有忙有闲时应发生转移")
	}
	if e.Pending() != 5 {
		t.Fatalf("转移不应丢任务：%d", e.Pending())
	}
	for cpu := 0; cpu < e.cpus; cpu++ {
		e.Drain(cpu)
	}
	if e.Steal() {
		t.Fatal("排空后不应再转移")
	}
}

// TestAcceptanceStress 高并发持续压测：逐窗核对四项指标，占比与 p99 不反弹。
func TestAcceptanceStress(t *testing.T) {
	e := NewEngine(8, 512)
	stats, err := Stress(e, StressConfig{
		Producers: 32,
		PerWindow: 20000,
		Windows:   5,
		Serviceus: 5000,
	})
	if err != nil {
		t.Fatalf("压测参数非法：%v", err)
	}
	if len(stats) != 5 {
		t.Fatalf("应产出 5 个窗口：%d", len(stats))
	}
	for i, st := range stats {
		if st.Wakes != 20000 {
			t.Fatalf("窗口 %d 唤醒数应为 20000：%d", i, st.Wakes)
		}
		if st.Lost != 0 {
			t.Fatalf("窗口 %d 出现 %d 次入队失败（丢唤醒）", i, st.Lost)
		}
		if st.Consumed != 20000 {
			t.Fatalf("窗口 %d 消费数应为 20000，实际 %d（任务丢失）", i, st.Consumed)
		}
		if st.Avgus > limitTotalus {
			t.Fatalf("窗口 %d 单次唤醒均值 %dµs 超出 %dµs", i, st.Avgus, limitTotalus)
		}
		if st.RunqShare >= limitRunqShare {
			t.Fatalf("窗口 %d 队列占比 %.2f 反弹到 30%% 以上", i, st.RunqShare)
		}
		if st.BizP99us > limitBizP99us {
			t.Fatalf("窗口 %d 业务 p99 %dµs 超出 10ms", i, st.BizP99us)
		}
		// 主动背压必须把分片深度压在水线的两倍以内，这是占比不反弹的机制保证。
		if st.MaxDepth > backlogWaterline*2 {
			t.Fatalf("窗口 %d 最大深度 %d 失控（背压失效）", i, st.MaxDepth)
		}
	}
	if e.MemBytes() > limitMemBytes {
		t.Fatalf("压测后内存估算 %d 超过 8MB", e.MemBytes())
	}
	if e.Pending() != 0 {
		t.Fatalf("压测结束应全部排空：%d", e.Pending())
	}
}

// TestPercentileAndBiz 分位与业务延迟工具函数的边界。
func TestPercentileAndBiz(t *testing.T) {
	if Percentile(nil, 99) != 0 {
		t.Fatal("空切片分位应为 0")
	}
	xs := make([]int, 100)
	for i := range xs {
		xs[i] = i + 1
	}
	if got := Percentile(xs, 99); got != 99 {
		t.Fatalf("p99 应为 99：%d", got)
	}
	if got := BizLatency(Sample{IRQus: 3, Runqus: 1, Switchus: 3}, 5000); got != 5007 {
		t.Fatalf("业务延迟应为 5007µs：%d", got)
	}
}
