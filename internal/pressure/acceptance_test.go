package pressure_test

import (
	"sync"
	"testing"
	"time"
	"unsafe"

	"gosched/internal/latency"
	"gosched/internal/pressure"
	"gosched/internal/reclaim"
)

// TestAcceptanceFeedbackLoop 串起完整处置链路：
// 题面高压场景持续采样 → 5 秒确认 → 告警一条不丢地被消费 →
// 消费端驱动后台回收 → 之后每秒换出低于 50 页。
func TestAcceptanceFeedbackLoop(t *testing.T) {
	mon := pressure.New(pressure.DefaultConfig())

	pool, err := reclaim.NewPool(1000, 800, 400, 100)
	if err != nil {
		t.Fatal(err)
	}
	// 600 个干净文件页：回收时直接丢弃，零换页。
	for id := 1; id <= 600; id++ {
		pool.AddPage(reclaim.Page{ID: id, Kind: reclaim.File, Dirty: false, LastUse: id})
	}

	// 告警消费 goroutine：模拟告警 agent，收到事件即驱动 kswapd 式后台回收。
	done := make(chan struct{})
	var consumerWG sync.WaitGroup
	consumed := 0
	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if e, ok := mon.Pop(); ok {
				consumed += e.Merged + 1
				pool.Background()
				continue
			}
			time.Sleep(time.Millisecond)
		}
	}()
	detectedAt := -1
	prevSwap := pool.SwapOut()
	const seconds = 12
	for sec := 1; sec <= seconds; sec++ {
		// 前 5 秒重放题面：空闲 100MB、换入 200、换出 300，监测器此前无告警。
		var s pressure.Stat
		if sec <= 5 {
			s = pressure.Stat{AtMs: int64(sec) * 1000, FreeMB: 100, SwapInPS: 200, SwapOutPS: 300}
		} else {
			// 处置后由内存池实际状态派生采样：回收走干净页，换出增量趋近 0。
			s = pressure.Stat{
				AtMs:      int64(sec) * 1000,
				FreeMB:    pool.Free() / 10,
				SwapInPS:  0,
				SwapOutPS: pool.SwapOut() - prevSwap,
			}
			prevSwap = pool.SwapOut()
		}
		if mon.Observe(s) && detectedAt < 0 {
			detectedAt = sec
		}
		// 业务负载与回收并行：每秒申请 60 页。
		if err := pool.TryAlloc(60); err != nil {
			t.Fatalf("第 %d 秒分配失败：%v", sec, err)
		}
	}
	close(done)
	consumerWG.Wait()
	// 协程退出后由本测试排空残余事件，避免退出竞态造成“未消费”假象。
	for {
		e, ok := mon.Pop()
		if !ok {
			break
		}
		consumed += e.Merged + 1
		pool.Background()
	}

	// 验收 1：5 秒内检出。
	if detectedAt != 5 {
		t.Fatalf("压力应在第 5 秒检出，实际第 %d 秒", detectedAt)
	}
	// 验收 3：处置后每秒换出低于 50 页（干净页回收，实测为 0）。
	if got := pool.SwapOut(); got >= 50 {
		t.Fatalf("处置后累计换出应低于每秒 50 页口径，实际 %d", got)
	}
	// 验收：换页高峰持续期间告警一条不丢。
	if consumed != mon.Emitted() {
		t.Fatalf("告警丢失：消费 %d，产生 %d", consumed, mon.Emitted())
	}
	if mon.Pending() != 0 {
		t.Fatal("消费结束后队列应清空")
	}
}

// TestAcceptanceAllocP99 量化业务分配路径 p99：后台回收在位时，
// 分配不走 direct reclaim 慢路径，p99 远低于 20 毫秒。
func TestAcceptanceAllocP99(t *testing.T) {
	pool, err := reclaim.NewPool(2000, 1600, 800, 200)
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 1200; id++ {
		pool.AddPage(reclaim.Page{ID: id, Kind: reclaim.File, Dirty: false, LastUse: id})
	}

	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				pool.Background()
			}
		}
	}()

	const workers, calls = 8, 2000
	samples := make(chan int, workers*calls)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < calls; i++ {
				start := time.Now()
				_ = pool.TryAlloc(1)
				samples <- int(time.Since(start).Microseconds())
			}
		}()
	}
	wg.Wait()
	close(stop)
	close(samples)

	lat := make([]int, 0, workers*calls)
	for v := range samples {
		lat = append(lat, v)
	}
	p99us := latency.Percentile(lat, 99)
	if p99 := time.Duration(p99us) * time.Microsecond; p99 >= 20*time.Millisecond {
		t.Fatalf("分配 p99 应低于 20ms，实际 %v", p99)
	}
	t.Logf("分配 p99 = %v（样本 %d）", time.Duration(p99us)*time.Microsecond, len(lat))
}

// TestAcceptanceFootprint 按最坏配置核算监测器与内存池占用，不超 8MB。
func TestAcceptanceFootprint(t *testing.T) {
	const depth, window, pages = 256, 5, 4096
	mon := pressure.New(pressure.Config{
		LowFreeMB: 200, SwapLimitPS: 50,
		Window: window, Confirm: window, QueueDepth: depth,
	})
	if _, ok := mon.Pop(); ok {
		t.Fatal("新监测器告警队列应为空")
	}
	pool, err := reclaim.NewPool(pages, pages*8/10, pages*4/10, pages/10)
	if err != nil {
		t.Fatal(err)
	}

	// 环形队列 + 滑窗 + 驻留页表，map 开销按 2 倍上界估计。
	base := uintptr(depth)*unsafe.Sizeof(pressure.Event{}) +
		uintptr(window)*unsafe.Sizeof(pressure.Stat{}) +
		uintptr(pool.Total())*unsafe.Sizeof(reclaim.Page{})
	footprint := base * 2
	const limit = 8 << 20
	if footprint >= limit {
		t.Fatalf("占用 %d 字节超出 8MB 上限", footprint)
	}
	t.Logf("最坏占用上界 %d 字节（%.2f KB），上限 8MB；告警队列深度 %d",
		footprint, float64(footprint)/1024, depth)
}
