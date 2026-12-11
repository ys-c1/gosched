package steal

import (
	"math"
	"sync"
	"testing"
	"unsafe"
)

// approx 判断浮点是否在 tol 内。
func within(got, want, tol float64) bool { return math.Abs(got-want) <= tol }

func TestSteal(t *testing.T) {
	s := Sample{TotalMs: 1000, StealMs: 250}
	if Ratio(s) != 0.25 {
		t.Fatalf("占比应为 0.25：%v", Ratio(s))
	}
	if Effective(s) != 750 {
		t.Fatalf("可用应为 750：%d", Effective(s))
	}
	if Ratio(Sample{TotalMs: 100, StealMs: 200}) != 1 {
		t.Fatal("偷取超过总时应封顶为 1")
	}
	if Effective(Sample{TotalMs: 10, StealMs: 10}) != 0 {
		t.Fatal("全部被偷应返回 0")
	}
	// 两端检查：零偷取时占比为 0、可用等于总时。
	if r := Ratio(Sample{TotalMs: 1000, StealMs: 0}); r != 0 {
		t.Fatalf("零偷取占比应为 0：%v", r)
	}
	if e := Effective(Sample{TotalMs: 1000, StealMs: 0}); e != 1000 {
		t.Fatalf("零偷取可用应为总时：%d", e)
	}
	if e := Effective(Sample{TotalMs: -5, StealMs: 0}); e != 0 {
		t.Fatalf("非法总时应返回 0：%d", e)
	}
}

func TestDelta(t *testing.T) {
	d := Delta(Sample{1000, 200}, Sample{1400, 350})
	if d.TotalMs != 400 || d.StealMs != 150 {
		t.Fatalf("增量应为 400/150：%+v", d)
	}
	// 计数器重置：回落时按新周期处理，不得出现负增量。
	d = Delta(Sample{9000, 3000}, Sample{400, 100})
	if d.TotalMs != 400 || d.StealMs != 100 {
		t.Fatalf("重置后应取新读数：%+v", d)
	}
	if d = Delta(Sample{100, 50}, Sample{100, 50}); d.TotalMs != 0 || d.StealMs != 0 {
		t.Fatalf("无变化增量应为 0：%+v", d)
	}
}

func TestSamplerExactRatio(t *testing.T) {
	s := NewSampler(8)
	for i := 0; i < 1000; i++ {
		s.Record(Sample{TotalMs: 4, StealMs: 1}) // 每样本 25%
	}
	snap := s.Snapshot()
	if snap.Samples != 1000 {
		t.Fatalf("样本数应为 1000：%d", snap.Samples)
	}
	if !within(snap.Ratio(), 0.25, 0.0001) {
		t.Fatalf("全程占比应精确为 0.25：%v", snap.Ratio())
	}
	if snap.EffectiveMs() != 3000 {
		t.Fatalf("可用时间应为 3000：%d", snap.EffectiveMs())
	}
	if !within(snap.EffectiveRatio(), 0.75, 0.0001) {
		t.Fatalf("有效算力占比应为 0.75：%v", snap.EffectiveRatio())
	}
}

func TestSamplerMixesZeroSteal(t *testing.T) {
	// 一半样本零偷取、一半 50% 偷取：全程占比必须仍是 25%。
	s := NewSampler(4)
	for i := 0; i < 100; i++ {
		s.Record(Sample{TotalMs: 10, StealMs: 0})
		s.Record(Sample{TotalMs: 10, StealMs: 5})
	}
	if r := s.Snapshot().Ratio(); !within(r, 0.25, 1e-9) {
		t.Fatalf("混合零偷取后占比应仍为 0.25：%v", r)
	}
}

func TestSamplerLoadVarianceNoDrift(t *testing.T) {
	// 宿主机负载波动：采样间隔与每样本偷取量剧烈变化，
	// 全程占比不应漂移，窗口占比按时间加权同样稳定。
	var load = []Sample{
		{TotalMs: 100, StealMs: 25},
		{TotalMs: 4, StealMs: 1},
		{TotalMs: 1000, StealMs: 250},
		{TotalMs: 1, StealMs: 0}, // 空闲段，无偷取
		{TotalMs: 8, StealMs: 2},
	}
	s := NewSampler(5)
	for i := 0; i < 400; i++ {
		s.Record(load[i%len(load)])
	}
	snap := s.Snapshot()
	if !within(snap.Ratio(), 0.25, 0.001) {
		t.Fatalf("负载波动后全程占比漂移：%v", snap.Ratio())
	}
	// 窗口正好覆盖每种负载各一次：按时间加权的窗口占比应约为 25%。
	// 累计：总时 1113、偷取 278 → 24.98%。
	if !within(snap.WindowRatio(), 278.0/1113.0, 1e-9) {
		t.Fatalf("窗口占比应按时间加权：%v", snap.WindowRatio())
	}
}

func TestWindowRatioTimeWeighted(t *testing.T) {
	// 一个极短样本占比 100%，一个极长样本占比 0%：
	// 对占比求平均会得到 50%，时间加权才是接近真实的值。
	s := NewSampler(4)
	s.Record(Sample{TotalMs: 1, StealMs: 1})
	s.Record(Sample{TotalMs: 999, StealMs: 0})
	if r := s.Snapshot().WindowRatio(); !within(r, 0.001, 1e-9) {
		t.Fatalf("窗口应按时间加权，不应是样本平均 0.5：%v", r)
	}
}

func TestObserveAndReset(t *testing.T) {
	s := NewSampler(100)
	// 首次调用只建基线。
	if d := s.Observe(Sample{TotalMs: 1000, StealMs: 250}); d.TotalMs != 0 {
		t.Fatalf("首次 Observe 应只建基线：%+v", d)
	}
	if snap := s.Snapshot(); snap.Samples != 0 {
		t.Fatalf("基线阶段不应有样本：%d", snap.Samples)
	}
	d := s.Observe(Sample{TotalMs: 1200, StealMs: 300})
	if d.TotalMs != 200 || d.StealMs != 50 {
		t.Fatalf("第二次 Observe 增量应为 200/50：%+v", d)
	}
	if r := s.Snapshot().Ratio(); !within(r, 0.25, 1e-9) {
		t.Fatalf("占比应 0.25：%v", r)
	}
	// 计数器重置后仍按新周期累计。
	d = s.Observe(Sample{TotalMs: 10, StealMs: 0})
	if d.TotalMs != 10 || d.StealMs != 0 {
		t.Fatalf("重置后增量应为 10/0：%+v", d)
	}
	s.Reset()
	if snap := s.Snapshot(); snap.TotalMs != 0 || snap.WindowSamples != 0 {
		t.Fatalf("Reset 后计数应清零：%+v", snap)
	}
}

func TestConcurrentSampling(t *testing.T) {
	// 并发采样与串行采样必须给出同一占比。
	const workers, per = 8, 500
	s := NewSampler(64)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				s.Record(Sample{TotalMs: 20, StealMs: 5})
			}
		}()
	}
	wg.Wait()
	snap := s.Snapshot()
	if snap.Samples != workers*per {
		t.Fatalf("并发累计样本数应为 %d：%d", workers*per, snap.Samples)
	}
	if !within(snap.Ratio(), 0.25, 1e-9) {
		t.Fatalf("并发采样占比应仍为 0.25：%v", snap.Ratio())
	}
}

func TestConcurrentObserveNoDrift(t *testing.T) {
	// 多个采集器从同一组单调计数器读增量：总量守恒、占比不漂移。
	// 采样与 Observe 在同一把锁内完成，保证读到的快照单调递增，
	// 这正是真实采集器“读取 /proc/stat 后立即入样”的顺序。
	s := NewSampler(256)
	var mu sync.Mutex
	cur := Sample{TotalMs: 0, StealMs: 0}
	step := func() {
		mu.Lock()
		defer mu.Unlock()
		cur.TotalMs += 16
		cur.StealMs += 4
		s.Observe(cur)
	}
	step() // 基线
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				step()
			}
		}()
	}
	wg.Wait()
	snap := s.Snapshot()
	if !within(snap.Ratio(), 0.25, 1e-9) {
		t.Fatalf("并发 Observe 占比应仍为 0.25：%v", snap.Ratio())
	}
	if snap.TotalMs != 16000 || snap.StealMs != 4000 {
		t.Fatalf("并发 Observe 增量应守恒：total=%d steal=%d", snap.TotalMs, snap.StealMs)
	}
}

func TestJitterWithinFivePercent(t *testing.T) {
	// 稳态负载下逐窗口抖动的极差在 5% 以内；边界负载（0%、100%）也不越界。
	s := NewSampler(8)
	var ratios []float64
	for i := 0; i < 64; i++ {
		s.Record(Sample{TotalMs: 100, StealMs: 25})
		ratios = append(ratios, s.Snapshot().WindowRatio())
	}
	if j := RatioJitter(ratios); j > 0.05 {
		t.Fatalf("稳定负载抖动应 ≤5%%：%v", j)
	}
	if j := s.Snapshot().Jitter(); j > 0.05 {
		t.Fatalf("窗口与全程偏差应 ≤5%%：%v", j)
	}

	// 边界负载：全部偷取与零偷取两端都精确对得上。
	s2 := NewSampler(8)
	for i := 0; i < 10; i++ {
		s2.Record(Sample{TotalMs: 50, StealMs: 50})
	}
	if r := s2.Snapshot().Ratio(); r != 1 {
		t.Fatalf("满偷取占比应为 1：%v", r)
	}
	if e := s2.Snapshot().EffectiveMs(); e != 0 {
		t.Fatalf("满偷取可用应为 0：%d", e)
	}
	s3 := NewSampler(8)
	for i := 0; i < 10; i++ {
		s3.Record(Sample{TotalMs: 50, StealMs: 0})
	}
	if r := s3.Snapshot().Ratio(); r != 0 {
		t.Fatalf("零偷取占比应为 0：%v", r)
	}
	if e := s3.Snapshot().EffectiveMs(); e != 500 {
		t.Fatalf("零偷取可用应为 500：%d", e)
	}
}

func TestNormalizeOutOfRange(t *testing.T) {
	s := NewSampler(4)
	if s.Record(Sample{TotalMs: 0, StealMs: 10}) {
		t.Fatal("零总时样本应忽略")
	}
	if !s.Record(Sample{TotalMs: 100, StealMs: 300}) {
		t.Fatal("偷取超过总时应按总时封顶并计入")
	}
	if snap := s.Snapshot(); snap.StealMs != 100 || snap.Ratio() != 1 {
		t.Fatalf("超限偷取应封顶：%+v", snap)
	}
	// 负偷取按 0 处理，不应出现负占比。
	s2 := NewSampler(4)
	s2.Record(Sample{TotalMs: 100, StealMs: -50})
	if r := s2.Snapshot().Ratio(); r != 0 {
		t.Fatalf("负偷取应归零：%v", r)
	}
}

func TestMemoryBounded(t *testing.T) {
	for _, w := range []int{0, -1, DefaultWindow, MaxWindow, MaxWindow * 10} {
		cap := w
		if cap <= 0 {
			cap = DefaultWindow
		}
		if cap > MaxWindow {
			cap = MaxWindow
		}
		s := NewSampler(w)
		if got := s.Snapshot().WindowCap; got != cap {
			t.Fatalf("窗口容量应钳制到 %d：%d", cap, got)
		}
		b := s.MemoryBytes()
		if b <= 0 || b > MaxMemoryBytes {
			t.Fatalf("内存占用必须有界且 <8MB：%d", b)
		}
	}
	// 极端窗口下的内存上界远低于 8MB。
	s := NewSampler(MaxWindow)
	if b := s.MemoryBytes(); b > 8<<20 {
		t.Fatalf("最大窗口内存应 <8MB：%d", b)
	}
	elem := int(unsafe.Sizeof(Sample{}))
	if MaxWindow*elem > 8<<20 {
		t.Fatalf("窗口样本本身超过内存预算：%d", MaxWindow*elem)
	}
}

func TestReportShowsRealCapacity(t *testing.T) {
	// 场景：8 核、偷取 25%，面板在可用时间上看到 95% 利用率。
	s := NewSampler(8)
	for i := 0; i < 100; i++ {
		s.Record(Sample{TotalMs: 100, StealMs: 25})
	}
	r := NewReport(8, 0.95, s.Snapshot())
	if !within(r.StealRatio, 0.25, 1e-9) {
		t.Fatalf("偷取占比应 0.25：%v", r.StealRatio)
	}
	if !within(r.EffectiveRatio, 0.75, 1e-9) {
		t.Fatalf("有效算力应 0.75：%v", r.EffectiveRatio)
	}
	if !within(r.EffectiveCPUs, 6, 1e-9) {
		t.Fatalf("实际可用核数应 6：%v", r.EffectiveCPUs)
	}
	if !within(r.NominalUtil, 0.7125, 1e-9) {
		t.Fatalf("折算后名义利用率应 0.7125：%v", r.NominalUtil)
	}
}
