package compact

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"gosched/internal/model"
	"gosched/internal/thp"
)

// baselineState 确定性构造题目基线：
// 1024MB 区，128MB 钉住，100MB 连续大页空闲块（约 10%），
// 300 个散落 1MB 空洞（碎片 300MB），其余为可迁移块。
func baselineState() []byte {
	n := 1024
	s := make([]byte, n)
	for i := range s {
		s[i] = Movable
	}
	for i := 0; i < 128; i++ {
		s[i] = Pinned
	}
	for i := 200; i < 300; i++ { // 100MB 连续空闲块
		s[i] = Free
	}
	freed := 0
	for i := 300; i < n && freed < 300; i += 2 { // 300 个 1MB 空洞
		s[i] = Free
		freed++
	}
	return s
}

// reclaimMovable 模拟直接回收：把前 n 个可迁移单元置为空闲。
func reclaimMovable(s []byte, n int) {
	for i := range s {
		if n == 0 {
			break
		}
		if s[i] == Movable {
			s[i] = Free
			n--
		}
	}
}

// TestAcceptance 验收四项同时成立：
// 大页占比 ≥ 40%、碎片 < 100MB、拿连续块 < 1s、模拟器内存 < 32MB。
func TestAcceptance(t *testing.T) {
	st := baselineState()
	// 题目基线：大页约 10%、碎片 300MB、直接回收要等约 8 秒。
	z, err := NewFromState(st)
	if err != nil {
		t.Fatalf("建区失败: %v", err)
	}
	before := z.Stat()
	if got := before.HugeRatio(); got >= 0.2 {
		t.Fatalf("基线大页占比应约 10%%: %.3f", got)
	}
	if before.FragmentMB != 300 {
		t.Fatalf("基线碎片应为 300MB: %d", before.FragmentMB)
	}
	if d := ReclaimLatency(before.FragmentMB); d < 7*time.Second || d > 9*time.Second {
		t.Fatalf("基线直接回收应约 8s: %v", d)
	}

	// 回收 64MB 可迁移块再规整，对应内核“先回收后规整”路径。
	reclaimMovable(st, 64)
	z, _ = NewFromState(st)
	moved := z.Compact()
	after := z.Stat()

	if got := after.HugeRatio(); got < 0.4 {
		t.Fatalf("验收1 大页占比应 ≥ 40%%: %.3f", got)
	}
	if after.FragmentMB >= 100 {
		t.Fatalf("验收2 碎片应 < 100MB: %d", after.FragmentMB)
	}
	if d := CompactLatency(moved); d >= time.Second {
		t.Fatalf("验收3 规整模拟耗时应 < 1s: %v", d)
	}
	// 墙钟：在已规整的区里申请 256MB 连续块，必须立即成功且远低于 1 秒。
	begin := time.Now()
	start, err := z.Alloc(256, false)
	elapsed := time.Since(begin)
	if err != nil {
		t.Fatalf("验收3 应能直接拿到 256MB 连续块: %v", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("验收3 拿连续块应 < 1s: %v", elapsed)
	}
	if start < 0 {
		t.Fatal("返回了非法起点")
	}
}

// TestFootprint 验收第四项：模拟 1GB 内存的元数据开销必须 < 32MB。
func TestFootprint(t *testing.T) {
	runtime.GC()
	var base, peak runtime.MemStats
	runtime.ReadMemStats(&base)

	const units = 64 * 1024 // 模拟 64GB 物理内存
	z, err := NewZone(units)
	if err != nil {
		t.Fatalf("建大区失败: %v", err)
	}
	// 打碎成大量小块，撑出最坏情况下的空闲链表与登记表开销。
	for i := 0; i < units; i += 2 {
		if _, err := z.Alloc(1, false); err != nil {
			t.Fatalf("填充失败 i=%d: %v", i, err)
		}
	}
	runtime.ReadMemStats(&peak)
	got := peak.HeapInuse - base.HeapInuse
	const limit = uint64(32 * 1024 * 1024)
	if got >= limit {
		t.Fatalf("模拟器内存开销应 < 32MB，实际 %dMB", got/1024/1024)
	}
}

// TestLongTermFragmentation 长期碎片化后仍能凑出大块。
func TestLongTermFragmentation(t *testing.T) {
	// 确定性构造长期碎片布局：低位一段钉住区（不可迁移），
	// 其余空间里 320MB 空闲被打散成 1~2 单元小洞，没有 256MB 连续块。
	const n = 1024
	st := make([]byte, n)
	for i := range st {
		switch {
		case i < 128:
			st[i] = Pinned // 连续钉住区，挡住向最低位的合并
		case i >= 128 && (i%4 == 0 || i%4 == 1):
			st[i] = Free // 约一半空闲，散落分布
		default:
			st[i] = Movable
		}
	}
	z, err := NewFromState(st)
	if err != nil {
		t.Fatalf("建区失败: %v", err)
	}
	before := z.Stat()
	if before.FreeMB < 300 {
		t.Fatalf("测试前提不成立，空闲应 ≥300MB: %+v", before)
	}
	// 规整前直接申请 256MB 必须失败，证明碎片确实阻断了大块分配。
	if _, err := z.Alloc(256, false); err == nil {
		t.Fatal("规整前不应存在 256MB 连续块")
	}

	moved := z.Compact()
	after := z.Stat()
	if after.FragmentMB >= 100 {
		t.Fatalf("长期碎片规整后碎片应 < 100MB: %d", after.FragmentMB)
	}
	// 规整后 256MB 连续块必须申请成功，且 1 秒内拿到。
	begin := time.Now()
	if _, err := z.Alloc(256, false); err != nil {
		t.Fatalf("长期碎片化规整后应能凑出 256MB 大块: %v moved=%d before=%+v after=%+v",
			err, moved, before, after)
	}
	if elapsed := time.Since(begin); elapsed >= time.Second {
		t.Fatalf("拿连续块应 < 1s: %v", elapsed)
	}
}

// TestConcurrentAlloc 并发分配两端对得上：无重叠、守恒、无数据竞争。
// 用 -race 跑可同时验证内部互斥正确性。
func TestConcurrentAlloc(t *testing.T) {
	const workers = 16
	z, _ := NewZone(4096)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]int, 0, 64)
			for i := 0; i < 200; i++ {
				start, err := z.Alloc(2, false)
				if err != nil {
					errCh <- err
					return
				}
				local = append(local, start)
			}
			for _, s := range local {
				if err := z.Free(s); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("并发分配出错: %v", err)
	}

	// 守恒：全部释放后应回到完全空闲，碎片为零（零碎片端点）。
	got := z.Stat()
	if got.FreeMB != 4096 || got.FragmentMB != 0 {
		t.Fatalf("并发分配后状态对不上: %+v", got)
	}
	if _, err := z.Alloc(4096, false); err != nil {
		t.Fatalf("零碎片端点应能一次拿满整个区: %v", err)
	}
}

// TestZeroFragment 零碎片端点：全空闲区和满区都不产生碎片。
func TestZeroFragment(t *testing.T) {
	z, _ := NewZone(256)
	if s := z.Stat(); s.FragmentMB != 0 || s.HugeMB != 256 {
		t.Fatalf("全空闲区应零碎片且整块大页: %+v", s)
	}
	// 全部钉住后没有空闲，碎片同样为零。
	starts := make([]int, 0, 256)
	for {
		s, err := z.Alloc(1, true)
		if err != nil {
			break
		}
		starts = append(starts, s)
	}
	if s := z.Stat(); s.FragmentMB != 0 || s.FreeMB != 0 {
		t.Fatalf("全占用区应零碎片: %+v", s)
	}
	// 规整全占用区是 no-op。
	if moved := z.Compact(); moved != 0 {
		t.Fatalf("无可迁移块时规整应返回 0: %d", moved)
	}
	for _, s := range starts {
		if err := z.Free(s); err != nil {
			t.Fatalf("释放失败: %v", err)
		}
	}
	if s := z.Stat(); s.FragmentMB != 0 || s.HugeMB != 256 {
		t.Fatalf("释放回零碎片端点失败: %+v", s)
	}
}

// TestBuddyInvariants 伙伴分配器的基本不变量。
func TestBuddyInvariants(t *testing.T) {
	z, _ := NewZone(64)
	a, err := z.Alloc(4, false) // 阶 2
	if err != nil {
		t.Fatal(err)
	}
	b, _ := z.Alloc(4, false)
	c, _ := z.Alloc(2, false) // 阶 1
	// 起点都按各自阶对齐。
	if a%4 != 0 || b%4 != 0 || c%2 != 0 {
		t.Fatalf("分配未按阶对齐: a=%d b=%d c=%d", a, b, c)
	}
	// 块之间不重叠。
	if a == b || intervalsOverlap(a, 4, b, 4) || intervalsOverlap(b, 4, c, 2) {
		t.Fatalf("分配块重叠: a=%d b=%d c=%d", a, b, c)
	}
	// 释放后伙伴逐级合并，最终应恢复整块。
	if err := z.Free(a); err != nil {
		t.Fatal(err)
	}
	_ = z.Free(c)
	_ = z.Free(b)
	s := z.Stat()
	if s.FreeMB != 64 || s.HugeMB != 64 || s.FragmentMB != 0 {
		t.Fatalf("全部释放后未恢复整块: %+v", s)
	}

	// 非法参数与越界释放。
	if _, err := NewZone(30); err != model.ErrBadOption {
		t.Fatalf("非 2 幂大小应报错: %v", err)
	}
	if _, err := z.Alloc(0, false); err != model.ErrBadOption {
		t.Fatalf("零申请应报错: %v", err)
	}
	if err := z.Free(999); err != model.ErrBadOption {
		t.Fatalf("越界释放应报错: %v", err)
	}
}

// TestTHPBridge 与 thp 包口径对得上。
func TestTHPBridge(t *testing.T) {
	z, _ := NewFromState(baselineState())
	s := z.Stat()
	ts := s.THPStat()
	if thp.HugeRatio(ts) < 0.09 || thp.HugeRatio(ts) > 0.11 {
		t.Fatalf("thp 口径大页占比应约 10%%: %v", thp.HugeRatio(ts))
	}
	if !thp.WorthMerging(ts, 200) {
		t.Fatal("300MB 碎片且大页不足应判值得合并")
	}
}

func intervalsOverlap(aStart, aSize, bStart, bSize int) bool {
	return aStart < bStart+bSize && bStart < aStart+aSize
}
