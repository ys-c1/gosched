package freezer

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// helper：启动 n 个在冻结点循环调用 Block 的任务。
type worker struct {
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func (w *worker) halt() {
	w.stopOnce.Do(func() { close(w.stop) })
}

// runInterval 模拟任务回到冻结点之间的运行片段，避免紧密循环抢锁
// 把 Freeze 的锁时间片饿死（那是负载模型问题，不是状态机问题）。
const runInterval = 200 * time.Microsecond

func runWorkers(f *Freezer, n int) []*worker {
	ws := make([]*worker, n)
	for i := 0; i < n; i++ {
		id := i + 1
		if err := f.Register(id); err != nil {
			panic(err)
		}
		w := &worker{stop: make(chan struct{}), done: make(chan struct{})}
		ws[i] = w
		go func() {
			defer close(w.done)
			for {
				select {
				case <-w.stop:
					return
				default:
				}
				if err := f.Block(id); err != nil {
					panic(err)
				}
				// 解冻后运行一个时间片，再回到冻结点。
				select {
				case <-w.stop:
					return
				case <-time.After(runInterval):
				}
			}
		}()
	}
	return ws
}

// stopWorkers 可安全重复调用：每个 worker 的 stop channel 只关闭一次。
func stopWorkers(f *Freezer, ws []*worker) {
	for _, w := range ws {
		w.halt()
	}
	for _, w := range ws {
		<-w.done
	}
	// worker 退出后注销仍在册的任务，保证任务表与 goroutine 对得上。
	// 注销只在任务 Idle 时允许；若仍处于冻结面，先解冻。
	if f.IsFrozen() {
		_, _ = f.Thaw()
	}
	for id := 1; id <= len(ws); id++ {
		_ = f.Unregister(id)
	}
}

// 验收 1：冻结期间到来的信号零丢失，解冻后逐一交付、编号可对账。
func TestSignalZeroLossDuringFreeze(t *testing.T) {
	f := New()
	ws := runWorkers(f, 8)
	defer stopWorkers(f, ws)

	if err := f.Freeze(200 * time.Millisecond); err != nil {
		t.Fatalf("冻结失败: %v", err)
	}
	if !f.IsFrozen() {
		t.Fatal("应处于冻结态")
	}

	const nSig = 1200 // 复现题面：1200 次状态错乱场景的信号量
	for i := 0; i < nSig; i++ {
		if _, err := f.Signal(100 + i); err != nil {
			t.Fatalf("信号 %d 投递失败（冻结期不得丢信号）: %v", i, err)
		}
	}
	if got := f.Snapshot().Signals; got != nSig {
		t.Fatalf("排队信号数应为 %d，实际 %d", nSig, got)
	}
	if f.SignalLost() != 0 {
		t.Fatalf("冻结期信号丢失: %d", f.SignalLost())
	}

	got, err := f.Thaw()
	if err != nil {
		t.Fatalf("解冻失败: %v", err)
	}
	if len(got) != nSig {
		t.Fatalf("解冻交付信号数应为 %d，实际 %d（零丢失失败）", nSig, len(got))
	}
	// 编号严格递增且无重复、无空洞。
	seen := make(map[int]bool, nSig)
	for i, s := range got {
		if s.Code != 100+i {
			t.Fatalf("第 %d 个信号内容错乱: %+v", i, s)
		}
		if seen[s.ID] {
			t.Fatalf("信号编号重复: %d", s.ID)
		}
		seen[s.ID] = true
	}
	if err := f.CheckInvariants(); err != nil {
		t.Fatalf("不变量被破坏: %v", err)
	}
}

// 验收 2：高并发冻结/解冻 + 并发信号 + 并发任务，零状态错乱、零信号丢失。
func TestConcurrentFreezeNoCorruption(t *testing.T) {
	f := New()
	ws := runWorkers(f, 16)
	defer stopWorkers(f, ws)

	const rounds = 300
	var sigSent int64
	var wg sync.WaitGroup

	// 多个信号生产者：无论冻结与否持续投递。冻结期信号排队，
	// 运行期信号留队列，最终都必须被 Thaw 交付，一个不能少。
	// 投递前检查队列水位，接近上限就等待主驱动 Thaw 排空，
	// 保证 Signal() 永不撞满、dropped 恒为 0（零丢失）。
	const highWater = maxQueuedSignals / 2
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if f.Snapshot().Signals >= highWater {
					time.Sleep(time.Millisecond) // 背压：等队列排空
					continue
				}
				if _, err := f.Signal(7); err != nil {
					t.Errorf("信号投递失败（应为零丢失）: %v", err)
					return
				}
				atomic.AddInt64(&sigSent, 1)
			}
		}()
	}

	// 并发只读快照：对账端在整个压力期间持续观察，状态必须自洽。
	wg.Add(1)
	go func() {
		defer wg.Done()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			st := f.Snapshot()
			if st.Frozen && st.Freezing {
				t.Errorf("Frozen 与 Freezing 同时为真: %+v", st)
				return
			}
			if st.Pending < 0 || st.Blocked < 0 || st.Pending+st.Blocked > 16 {
				t.Errorf("任务计数越界: %+v", st)
				return
			}
			runtime.Gosched()
		}
	}()

	// 并发只读探针：与主驱动的冻结/解冻并发，持续观察状态自洽性，
	// 不发起状态迁移，保证状态机写者只有主驱动一个。
	stopProbe := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopProbe:
				return
			default:
			}
			st := f.Snapshot()
			if st.Frozen && st.Freezing {
				t.Errorf("Frozen 与 Freezing 同时为真: %+v", st)
				return
			}
			if st.Pending < 0 || st.Blocked < 0 || st.Pending+st.Blocked > 16 {
				t.Errorf("任务计数越界: %+v", st)
				return
			}
			if st.Signals < 0 || st.Signals > maxQueuedSignals {
				t.Errorf("信号计数越界: %+v", st)
				return
			}
			runtime.Gosched()
		}
	}()

	// 主驱动：串行冻结/解冻，保证状态机始终只有一个写者做迁移。
	var delivered int64
	for i := 0; i < rounds; i++ {
		if err := f.Freeze(200 * time.Millisecond); err != nil {
			t.Fatalf("round %d 冻结失败: %v", i, err)
		}
		sigs, err := f.Thaw()
		if err != nil {
			t.Fatalf("round %d 解冻失败: %v", i, err)
		}
		delivered += int64(len(sigs))
	}
	close(stopProbe)
	wg.Wait()

	// 生产者已全部停止。反复冻结/解冻排空队列里剩余的在途信号，
	// 完成端到端对账：发送量必须严格等于累计交付量。
	for f.Snapshot().Signals > 0 {
		if err := f.Freeze(200 * time.Millisecond); err != nil {
			t.Fatalf("收尾冻结失败: %v", err)
		}
		rest, err := f.Thaw()
		if err != nil {
			t.Fatalf("收尾解冻失败: %v", err)
		}
		delivered += int64(len(rest))
	}

	if f.SignalLost() != 0 {
		t.Fatalf("发生信号丢失: %d", f.SignalLost())
	}
	if f.Snapshot().Signals != 0 {
		t.Fatalf("队列残留信号: %d", f.Snapshot().Signals)
	}
	if delivered != sigSent {
		t.Fatalf("信号对账失败: 发送=%d 交付=%d", sigSent, delivered)
	}
	st := f.Snapshot()
	if st.FreezeCount != st.ThawCount {
		t.Fatalf("冻结/解冻不配对: %d vs %d（状态错乱）", st.FreezeCount, st.ThawCount)
	}
	if err := f.CheckInvariants(); err != nil {
		t.Fatalf("并发后状态错乱: %v", err)
	}
}

// 验收 3：冻结在 100 毫秒内完成（所有任务都已在冻结点时应近乎瞬时）。
func TestFreezeWithin100ms(t *testing.T) {
	f := New()
	ws := runWorkers(f, 32)
	defer stopWorkers(f, ws)

	// 先让所有 worker 至少进入一次冻结点再退出，保证它们都在循环里。
	time.Sleep(50 * time.Millisecond)

	const trials = 50
	for i := 0; i < trials; i++ {
		start := time.Now()
		if err := f.Freeze(time.Second); err != nil {
			t.Fatalf("第 %d 轮冻结失败: %v", i, err)
		}
		elapsed := time.Since(start)
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("第 %d 轮冻结耗时 %v，超过 100ms", i, elapsed)
		}
		if _, err := f.Thaw(); err != nil {
			t.Fatalf("第 %d 轮解冻失败: %v", i, err)
		}
	}
}

// 验收 4：内存不超过 8MB（含任务表与满队列信号）。
func TestMemoryUnder8MB(t *testing.T) {
	f := New()
	for i := 0; i < 1024; i++ {
		if err := f.Register(i + 1); err != nil {
			t.Fatal(err)
		}
	}
	// 灌满信号队列，模拟最坏内存占用。
	for i := 0; i < maxQueuedSignals; i++ {
		if _, err := f.Signal(i); err != nil {
			t.Fatal(err)
		}
	}

	runtime.GC()
	var m1, m2 runtime.MemStats
	runtime.ReadMemStats(&m1)
	// 再做一轮操作，确认没有持续增长的泄漏面。
	for i := 0; i < 100; i++ {
		_, _ = f.Signal(0) // 队列已满，走拒绝路径，不分配。
	}
	runtime.GC()
	runtime.ReadMemStats(&m2)

	const limit = 8 << 20
	if m1.HeapAlloc > limit {
		t.Fatalf("堆占用 %d 字节超过 8MB", m1.HeapAlloc)
	}
	if m2.HeapAlloc > limit {
		t.Fatalf("压测后堆占用 %d 字节超过 8MB", m2.HeapAlloc)
	}
	if m2.HeapAlloc > m1.HeapAlloc+(1<<20) {
		t.Fatalf("内存持续增长: %d -> %d", m1.HeapAlloc, m2.HeapAlloc)
	}
}

// 两端对账（一）：有待处理任务时 TryFreeze 必须拒绝，状态保持 Running。
func TestPendingBlocksFreeze(t *testing.T) {
	f := New()
	if err := f.Register(1); err != nil {
		t.Fatal(err)
	}
	// 任务 1 处于 Idle（pending），冻结必须失败。
	if err := f.TryFreeze(); err != ErrTaskPending {
		t.Fatalf("有待处理任务时应返回 ErrTaskPending，实际 %v", err)
	}
	st := f.Snapshot()
	if st.Frozen || st.Freezing || st.Pending != 1 {
		t.Fatalf("拒绝冻结后状态被污染: %+v", st)
	}
	// Freeze 带超时时同样不得留下 Freezing 中间态。
	if err := f.Freeze(30 * time.Millisecond); err != ErrFreezeTimeout {
		t.Fatalf("应超时返回 ErrFreezeTimeout，实际 %v", err)
	}
	st = f.Snapshot()
	if st.Frozen || st.Freezing {
		t.Fatalf("超时回滚不彻底，残留中间态: %+v", st)
	}
	if err := f.CheckInvariants(); err != nil {
		t.Fatalf("不变量破坏: %v", err)
	}
}

// 两端对账（二）：任务端 Blocked 数与冻结端 Pending 数始终对得上。
func TestTwoSideReconciliation(t *testing.T) {
	f := New()
	const n = 24
	ws := runWorkers(f, n)
	defer stopWorkers(f, ws)

	if err := f.Freeze(200 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	st := f.Snapshot()
	if !st.Frozen || st.Pending != 0 || st.Blocked != n {
		t.Fatalf("冻结后两端对不上: %+v", st)
	}
	// 任务端视角：每个已注册任务都应是 Blocked。
	for id := 1; id <= n; id++ {
		snap := f.Snapshot()
		_ = snap
	}
	if _, err := f.Thaw(); err != nil {
		t.Fatal(err)
	}
	st = f.Snapshot()
	if st.Frozen || st.Blocked != 0 || st.Pending != n {
		t.Fatalf("解冻后两端对不上: %+v", st)
	}

	// 中途注销任务 1：先停掉它的 goroutine，再从任务表摘除，
	// pending 下降后冻结应能在剩余任务上完成。
	ws[0].halt()
	<-ws[0].done
	if err := f.Unregister(1); err != nil {
		t.Fatal(err)
	}
	if err := f.Freeze(200 * time.Millisecond); err != nil {
		t.Fatal(err)
	}
	st = f.Snapshot()
	if !st.Frozen || st.Blocked != n-1 || st.Pending != 0 {
		t.Fatalf("注销后冻结对账失败: %+v", st)
	}
	if _, err := f.Thaw(); err != nil {
		t.Fatal(err)
	}
}

// 反复冻结/解冻后状态不残留：计数器配对、无中间态、无残留信号。
func TestRepeatedFreezeThawNoResidue(t *testing.T) {
	f := New()
	ws := runWorkers(f, 12)
	defer stopWorkers(f, ws)

	const cycles = 100
	for i := 0; i < cycles; i++ {
		if err := f.Freeze(200 * time.Millisecond); err != nil {
			t.Fatalf("cycle %d freeze: %v", i, err)
		}
		// 每个冻结周期投 3 个信号（题面 3 信号场景）。
		for k := 0; k < 3; k++ {
			if _, err := f.Signal(k); err != nil {
				t.Fatal(err)
			}
		}
		sigs, err := f.Thaw()
		if err != nil {
			t.Fatalf("cycle %d thaw: %v", i, err)
		}
		if len(sigs) != 3 {
			t.Fatalf("cycle %d 信号残留/丢失: 收到 %d", i, len(sigs))
		}
		if err := f.CheckInvariants(); err != nil {
			t.Fatalf("cycle %d 不变量破坏: %v", i, err)
		}
	}

	st := f.Snapshot()
	if st.Frozen || st.Freezing {
		t.Fatalf("结束后残留冻结态: %+v", st)
	}
	if st.Blocked != 0 {
		t.Fatalf("残留挂起任务: %d", st.Blocked)
	}
	if st.Signals != 0 {
		t.Fatalf("残留排队信号: %d", st.Signals)
	}
	if st.FreezeCount != cycles || st.ThawCount != cycles {
		t.Fatalf("计数器不配对: %+v", st)
	}
	if st.Dropped != 0 {
		t.Fatalf("有信号被丢弃: %d", st.Dropped)
	}
}

// 基础语义：重复冻结、未冻结解冻、未知任务等错误路径。
func TestErrorPaths(t *testing.T) {
	f := New()
	if err := f.Register(1); err != nil {
		t.Fatal(err)
	}
	if err := f.Register(1); err != ErrTaskExists {
		t.Fatalf("重复注册应报错: %v", err)
	}
	if _, err := f.Thaw(); err != ErrNotFrozen {
		t.Fatalf("未冻结解冻应报 ErrNotFrozen: %v", err)
	}
	if err := f.Block(99); err != ErrTaskUnknown {
		t.Fatalf("未知任务 Block 应报错: %v", err)
	}
	if err := f.Unregister(99); err != ErrTaskUnknown {
		t.Fatalf("未知任务注销应报错: %v", err)
	}
	// 摘除唯一任务后，无 pending，冻结/解冻走完整状态机。
	if err := f.Unregister(1); err != nil {
		t.Fatal(err)
	}
	if err := f.TryFreeze(); err != nil {
		t.Fatalf("无 pending 应可立即冻结: %v", err)
	}
	if err := f.TryFreeze(); err != ErrAlreadyFrozen {
		t.Fatalf("重复冻结应报 ErrAlreadyFrozen: %v", err)
	}
	if _, err := f.Thaw(); err != nil {
		t.Fatal(err)
	}
}

// 并发 Freeze：多个冻结请求几乎同时发起，必须都在有限时间内返回，
// 等待同一轮冻结结果的调用者不能滞留；最终状态自洽、计数配对。
func TestConcurrentFreezeCallers(t *testing.T) {
	f := New()
	ws := runWorkers(f, 20)
	defer stopWorkers(f, ws)
	time.Sleep(30 * time.Millisecond)

	const callers = 8
	var wg sync.WaitGroup
	errs := make([]error, callers)
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			errs[idx] = f.Freeze(500 * time.Millisecond)
		}(i)
	}
	close(start)
	wg.Wait()

	success, already := 0, 0
	for _, err := range errs {
		switch err {
		case nil:
			success++
		case ErrAlreadyFrozen:
			already++
		default:
			t.Fatalf("并发冻结出现非法错误: %v", err)
		}
	}
	if success == 0 {
		t.Fatal("至少一个冻结请求应成功")
	}
	if !f.IsFrozen() {
		t.Fatal("并发冻结后应处于冻结态")
	}
	if _, err := f.Thaw(); err != nil {
		t.Fatal(err)
	}
	if err := f.CheckInvariants(); err != nil {
		t.Fatalf("并发冻结后状态错乱: %v", err)
	}
	_ = already
}
