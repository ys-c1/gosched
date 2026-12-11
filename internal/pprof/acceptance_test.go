package pprof

import (
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"
)

// 验收口径 1：落盘期业务 p99 <= 10ms。
//
// 场景：8 个业务 worker 持续发压 500ms，期间 Manager 每 20ms 一轮
// 聚合+小块落盘到真实临时目录；计时区间包含业务计算与剖析钩子。
func TestAcceptanceFlushPeriodP99Under10ms(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.Interval = 20 * time.Millisecond
	cfg.Shards = 16
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}

	res := RunBusinessLoad(LoadConfig{
		Workers:        8,
		Duration:       500 * time.Millisecond,
		WorkIterations: 48,
		CostUs:         1,
		Seed:           20261212,
	}, m.Collector())

	m.Stop()

	snap := res.Hist.Snapshot()
	p99Upper := res.Hist.PercentileUpper(0.99)
	t.Logf("业务请求=%d p50=%v p99=%v(保守上界 %v) p999=%v max=%v >10ms桶=%d 落盘周期=%d",
		snap.Count, snap.P50, snap.P99, p99Upper, snap.P999, snap.Max, snap.Over, m.Stats().CyclesWritten)
	if p99Upper > 10*time.Millisecond {
		t.Fatalf("落盘期 p99 保守上界 %v 超过 10ms：%+v", p99Upper, snap)
	}
	if m.Stats().CyclesWritten < 3 {
		t.Fatalf("500ms 内应至少落盘 3 轮，实际 %d", m.Stats().CyclesWritten)
	}
	if m.Stats().FlushErrors != 0 {
		t.Fatalf("落盘错误：%d", m.Stats().FlushErrors)
	}
}

// 验收口径 2：单份文件 <= 32MiB（生产默认配置 + 有界基数重负载，真实落盘后逐文件 stat）。
func TestAcceptanceEveryFileUnder32MiB(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir) // MaxFileBytes=32MiB，基数上限 32768 键
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 模拟一个 10s 周期的重剖面：256 个热点名各千万级 hits，
	// 再灌 40000 个不同名字（超过 32768 基数上限，触发 overflow 折叠）。
	for i := 0; i < 256; i++ {
		m.Collector().Record(fmt.Sprintf("hot.fn.%03d", i), 50_000, 12)
	}
	for i := 0; i < 40_000; i++ {
		m.Collector().Record(fmt.Sprintf("cold.fn.%06d", i), 1, 1)
	}
	if err := m.FlushNow(); err != nil {
		t.Fatal(err)
	}
	infos := m.LastParts()
	if len(infos) == 0 {
		t.Fatal("应写出至少一个分片")
	}
	for _, info := range infos {
		if info.Bytes > DefaultMaxFileBytes {
			t.Fatalf("单份文件 %s = %d 字节，超过 32MiB", info.Path, info.Bytes)
		}
		if st, err := os.Stat(info.Path); err != nil || st.Size() > DefaultMaxFileBytes {
			t.Fatalf("stat 复核失败：%v", err)
		}
	}
	t.Logf("生产配置重负载：%d 个文件，最大 %.2f MiB，编码总量 %.2f MiB",
		len(infos), float64(maxBytes(infos))/1024/1024, float64(m.Stats().EncodedBytes)/1024/1024)
}

// 轮转硬边界：把单文件上限压到 256KiB，超长剖面必须切成多个合规分片，
// 且全部回读后 hits 总和与输入逐项对得上。
func TestAcceptanceRotationAtBoundaryReconciles(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		Dir: dir, MaxFileBytes: 256 << 10, ChunkBytes: 64 << 10,
		Shards: 4, MaxKeysPerShard: 4096, MaxNameLen: 200,
	}.withDefaultsMust(t)
	fs, err := NewFileSink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const n = 20_000
	ss := make([]Sample, n)
	var wantHits int64
	for i := range ss {
		ss[i] = Sample{Name: fmt.Sprintf("very.long.function.name.with.many.segments.%08d", i), Hits: 1, CostUs: 3}
		wantHits++
	}
	prof := BuildProfile(ss)
	parts, err := fs.WriteCycle(1, prof)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) < 4 {
		t.Fatalf("256KiB 上限下应切出至少 4 个分片，实际 %d（编码 %d 字节）", len(parts), profSize(prof))
	}
	for _, p := range parts {
		if p.Bytes > cfg.MaxFileBytes {
			t.Fatalf("分片 %s 越界：%d > %d", p.Path, p.Bytes, cfg.MaxFileBytes)
		}
	}
	all, infos, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	var gotHits int64
	for _, s := range all {
		gotHits += int64(s.Hits)
	}
	if gotHits != wantHits {
		t.Fatalf("轮转回读 hits=%d，期望 %d", gotHits, wantHits)
	}
	if len(infos) != len(parts) {
		t.Fatalf("目录文件数 %d 与返回分片数 %d 不一致", len(infos), len(parts))
	}
}

// 验收口径 3：剖析（Drain+归并排序+编码落盘整个周期）在 1 秒内完成。
func TestAcceptanceAnalyzeCycleUnder1Second(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 满基数 + 高计数：这是生产中一个 10s 周期可能遇到的最大有界剖面。
	for i := 0; i < cfg.maxKeys(); i++ {
		m.Collector().Record(fmt.Sprintf("fn.%06d", i), 1000+i%97, i%20)
	}
	start := time.Now()
	if err := m.FlushNow(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed >= time.Second {
		t.Fatalf("整周期剖析+落盘耗时 %v，超过 1s", elapsed)
	}
	if m.Stats().LastAnalyze >= time.Second {
		t.Fatalf("纯剖析聚合耗时 %v 超过 1s", m.Stats().LastAnalyze)
	}
	t.Logf("满基数 %d 键：整周期 %v，纯剖析 %v，写出 %d 片 / %.2f MiB",
		cfg.maxKeys(), elapsed, m.Stats().LastAnalyze, m.Stats().LastParts,
		float64(m.Stats().LastEncodedBytes)/1024/1024)
}

// 生产默认值必须与题目口径逐字对齐：10s 周期、32MiB 文件上限、32MiB 内存预算。
func TestProductionDefaultsMatchSpec(t *testing.T) {
	const want10s = 10 * time.Second
	if DefaultFlushInterval != want10s {
		t.Fatalf("默认落盘间隔常量应为 10s：%v", DefaultFlushInterval)
	}
	cfg := DefaultConfig(t.TempDir())
	if cfg.Interval != want10s {
		t.Fatalf("生产配置落盘间隔应为 10s：%v", cfg.Interval)
	}
	if cfg.MaxFileBytes != 32<<20 || DefaultMaxFileBytes != 32<<20 {
		t.Fatalf("单文件上限应为 32MiB：cfg=%d const=%d", cfg.MaxFileBytes, DefaultMaxFileBytes)
	}
	if cfg.MemoryBudget != 32<<20 || DefaultMemoryBudget != 32<<20 {
		t.Fatalf("内存预算应为 32MiB：cfg=%d const=%d", cfg.MemoryBudget, DefaultMemoryBudget)
	}
	if cfg.ChunkBytes != 256<<10 {
		t.Fatalf("分块应为 256KiB：%d", cfg.ChunkBytes)
	}
}

// 在真实的 32MiB 上限下制造超过上限的逻辑剖面（重复长名，内存不随行数膨胀），
// 验证轮转把它切成多个每个都 <=32MiB 的文件，且回读 hits 守恒。
func TestAcceptanceDefault32MiBCapRotatesLargeProfile(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir) // MaxFileBytes 仍是生产值 32MiB
	fs, err := NewFileSink(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const n = 320_000
	longName := "function.name.with.many.segments.that.is.long.enough." +
		"0123456789abcdef0123456789abcdef0123456789abcdef" // 约 110 字节，所有行共享同一底层字符串
	ss := make([]Sample, n)
	for i := range ss {
		ss[i] = Sample{Name: longName, Hits: 1, CostUs: 1}
	}
	start := time.Now()
	parts, err := fs.WriteCycle(1, Profile{Samples: ss, TotalHits: n})
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if len(parts) < 2 {
		t.Fatalf("超过 32MiB 的剖面应切成至少 2 片，实际 %d", len(parts))
	}
	var totalBytes int64
	for _, p := range parts {
		if p.Bytes > DefaultMaxFileBytes {
			t.Fatalf("分片越界：%s=%d", p.Path, p.Bytes)
		}
		totalBytes += p.Bytes
	}
	all, infos, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	var gotHits int64
	for _, s := range all {
		gotHits += int64(s.Hits)
	}
	if gotHits != n {
		t.Fatalf("32MiB 轮转后回读 hits=%d，期望 %d", gotHits, n)
	}
	t.Logf("32MiB 真实上限轮转：%d 片，总 %.1f MiB，最大 %.2f MiB，回读 %d hits，耗时 %v（文件数 %d）",
		len(parts), float64(totalBytes)/1024/1024,
		float64(maxBytes(parts))/1024/1024, gotHits, elapsed, len(infos))
}

// 验收口径 4：剖析子系统自记账内存不超 32MiB（满基数重负载后）。
func TestAcceptanceAccountedMemoryUnder32MiB(t *testing.T) {
	cfg := DefaultConfig("")
	col := NewCollector(cfg)
	for i := 0; i < 100_000; i++ { // 远超 32768 键上限，触发全部熔断路径
		col.Record(fmt.Sprintf("distinct.name.%08d", i), 1, 1)
	}
	used := col.AccountedBytes()
	if used > cfg.MemoryBudget {
		t.Fatalf("剖析记账内存 %.2f MiB 超过 32MiB 预算", float64(used)/1024/1024)
	}
	if peak, err := PeakRSSMiB(); err == nil {
		t.Logf("剖析子系统记账内存 %.2f MiB（预算 32MiB）；测试进程峰值 RSS=%.1f MiB",
			float64(used)/1024/1024, peak)
	} else {
		t.Logf("剖析子系统记账内存 %.2f MiB（预算 32MiB）", float64(used)/1024/1024)
	}
}

// 事故机制复现：旧形态 200MiB 单块突发的模型 p99 应在 40ms 附近；
// 新形态（有界聚合后的字节量 + 256KiB 分块）模型 p99 必须在 10ms 内。
func TestIncidentQueueModelContrast(t *testing.T) {
	legacy := ModelIncidentP99Ms()
	if legacy < 30 || legacy > 60 {
		t.Fatalf("事故旧形态模型 p99=%.2fms，应复现 ~40ms", legacy)
	}
	m := NewDiskQueueModel()
	// 新设计最坏有界编码量上界：maxKeys * (MaxNameLen + 32)。
	worstBytes := int64(DefaultShards*DefaultMaxKeysPerShard) * int64(DefaultMaxNameLen+32)
	newMs := m.BurstP99Wait(worstBytes, DefaultChunkBytes) * 1000
	if newMs >= 10 {
		t.Fatalf("新形态模型 p99=%.2fms 超过 10ms（worst=%d 字节）", newMs, worstBytes)
	}
	// 分块写的队列作业粒度必须远小于旧的 200MB 整块。
	if DefaultChunkBytes*16 >= IncidentLegacyBytes {
		t.Fatal("分块粒度设定未体现小块化")
	}
	t.Logf("队列模型：旧 200MiB 单块 p99=%.2fms（现场 40ms）；新最坏 %.1fMiB 分块 p99=%.2fms",
		legacy, float64(worstBytes)/1024/1024, newMs)
}

// 反复开关稳定性：16 轮 enable 发压 / disable 短路，每轮 p99 都在红线内，
// 每轮剖面 Top 完全一致，且开关本身不创建 goroutine。
func TestAcceptanceRepeatedToggleNoJitter(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.Interval = time.Hour // 测试中由 FlushNow 精确驱动每轮
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()

	names := []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"}
	runtime.GC()
	baseG := runtime.NumGoroutine()
	var firstTop string
	var maxP99 time.Duration
	for round := 0; round < 16; round++ {
		m.Enable()
		res := RunBusinessLoad(LoadConfig{
			Workers: 4, RequestsPerWorker: 3000, Names: names, WorkIterations: 24,
		}, m.Collector())
		p99 := res.Hist.PercentileUpper(0.99)
		if p99 > 10*time.Millisecond {
			t.Fatalf("第 %d 轮开启态 p99=%v 超过 10ms", round, p99)
		}
		if p99 > maxP99 {
			maxP99 = p99
		}
		// 关闭态发压：钩子必须短路，请求延迟同样受控。
		m.SetEnabled(false)
		off := RunBusinessLoad(LoadConfig{
			Workers: 4, RequestsPerWorker: 3000, Names: names, WorkIterations: 24,
		}, m.Collector())
		if off.Hist.PercentileUpper(0.99) > 10*time.Millisecond {
			t.Fatalf("第 %d 轮关闭态 p99 超限", round)
		}
		m.Enable()
		if err := m.FlushNow(); err != nil {
			t.Fatal(err)
		}
		parts := m.LastParts()
		last := parts[len(parts)-1]
		ss, _, _, err := ReadProfileFile(last.Path)
		if err != nil {
			t.Fatal(err)
		}
		got := Top(ss)
		if round == 0 {
			firstTop = got
		} else if got != firstTop {
			t.Fatalf("第 %d 轮 Top 漂移：%q vs 首轮 %q", round, got, firstTop)
		}
	}
	runtime.GC()
	if g := runtime.NumGoroutine(); g > baseG+2 {
		t.Fatalf("反复开关后 goroutine 数漂移：base=%d now=%d", baseG, g)
	}
	t.Logf("16 轮开关稳定：Top=%q，最大 p99 保守上界=%v，goroutine %d→%d",
		firstTop, maxP99, baseG, runtime.NumGoroutine())
}

func (c Config) withDefaultsMust(t *testing.T) Config {
	t.Helper()
	out, err := c.withDefaults()
	if err != nil {
		t.Fatalf("配置非法：%v", err)
	}
	return out
}

func maxBytes(parts []PartInfo) int64 {
	var m int64
	for _, p := range parts {
		if p.Bytes > m {
			m = p.Bytes
		}
	}
	return m
}

func profSize(p Profile) int {
	n := 0
	for _, s := range p.Samples {
		n += len(s.Name) + 24
	}
	return n
}
