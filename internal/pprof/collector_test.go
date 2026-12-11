package pprof

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig(t *testing.T, dir string) Config {
	t.Helper()
	c := DefaultConfig(dir)
	c.Interval = 20 * time.Millisecond
	c.Shards = 8
	c.MaxKeysPerShard = 64
	return c
}

// 骨架原有的 Top/Overhead 语义必须保持不变（pprof_test.go 已覆盖，这里补边界）。
func TestTopTieKeepsFirst(t *testing.T) {
	ss := []Sample{{Name: "a", Hits: 10}, {Name: "b", Hits: 10}}
	if got := Top(ss); got != "a" {
		t.Fatalf("同分应保留先出现者 a，得到 %q", got)
	}
}

func TestCollectorAggregatesAcrossShardsAndDrainOnce(t *testing.T) {
	c := NewCollector(mustConfig(t, Config{Shards: 4, MaxKeysPerShard: 16, MaxNameLen: 64}))
	for i := 0; i < 100; i++ {
		c.Record("foo", 1, 3)
		c.Record("bar", 2, 5)
	}
	d1 := BuildProfile(c.Drain())
	if d1.TotalHits != 300 { // 100*1 + 100*2
		t.Fatalf("首轮总 Hits 应为 300：%d", d1.TotalHits)
	}
	byName := map[string]Sample{}
	for _, s := range d1.Samples {
		byName[s.Name] = s
	}
	if byName["foo"].Hits != 100 || byName["foo"].CostUs != 300 {
		t.Fatalf("foo 聚合错误：%+v", byName["foo"])
	}
	if byName["bar"].Hits != 200 || byName["bar"].CostUs != 500 {
		t.Fatalf("bar 聚合错误：%+v", byName["bar"])
	}
	// Drain 后再取必须为空：每个样本只被取走一次。
	if p := BuildProfile(c.Drain()); p.TotalHits != 0 {
		t.Fatalf("Drain 后应为空，仍有 %d hits", p.TotalHits)
	}
}

func TestCardinalityCapFoldsOverflow(t *testing.T) {
	cfg, err := Config{Shards: 2, MaxKeysPerShard: 4, MaxNameLen: 64}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	c := NewCollector(cfg)
	// 每个分片 4 个名额；用哈希不好控制落片，直接灌 200 个不同名字。
	for i := 0; i < 200; i++ {
		c.Record(printfName(i), 1, 1)
	}
	led := c.Ledger()
	if led.OverflowKeys == 0 {
		t.Fatal("超基数的新名字应折叠进 overflow 桶")
	}
	p := BuildProfile(c.Drain())
	var overflow *Sample
	for i := range p.Samples {
		if p.Samples[i].Name == OverflowName {
			overflow = &p.Samples[i]
		}
	}
	if overflow == nil || overflow.Hits == 0 {
		t.Fatalf("结果中应有非空 overflow 桶：%+v", p.Samples)
	}
	// 守恒：所有接受的 hits 都在结果里（普通键 + overflow）。
	if p.TotalHits != int64(led.AcceptedHits) {
		t.Fatalf("聚合 hits %d 与账本 %d 不平", p.TotalHits, led.AcceptedHits)
	}
	// 内存记账必须在预算内。
	if b := c.AccountedBytes(); b > cfg.MemoryBudget {
		t.Fatalf("记账内存 %d 超过预算 %d", b, cfg.MemoryBudget)
	}
}

func TestNameTruncationBoundsLength(t *testing.T) {
	cfg, _ := Config{MaxNameLen: 16, Shards: 1}.withDefaults()
	c := NewCollector(cfg)
	long := "函数名-" + string(make([]byte, 200)) // 含多字节字符
	c.Record(long, 1, 1)
	p := BuildProfile(c.Drain())
	for _, s := range p.Samples {
		if len(s.Name) > 16 {
			t.Fatalf("名字未截断：len=%d", len(s.Name))
		}
	}
	if c.Ledger().Truncated == 0 {
		t.Fatal("应记录截断次数")
	}
}

func TestSamplingLedgerIdentity(t *testing.T) {
	cfg, _ := Config{SampleRate: 10, Shards: 2}.withDefaults()
	c := NewCollector(cfg)
	for i := 0; i < 1000; i++ {
		c.Observe("name", 1)
	}
	led := c.Ledger()
	// 每 10 次采 1 次：100 次进入聚合（余数序列 n%10==0 出现在 n=10..1000）。
	if led.AcceptedHits != 100 {
		t.Fatalf("采样后接受 hits 应为 100：%d", led.AcceptedHits)
	}
	if led.SampledOut != 900 {
		t.Fatalf("采样跳过应为 900：%d", led.SampledOut)
	}
	if led.Observations != led.AcceptedHits+led.SampledOut+led.DisabledCalls {
		t.Fatalf("账本恒等式不成立：%+v", led)
	}
}

func TestDisableRejectsAndEnableResumes(t *testing.T) {
	c := NewCollector(mustConfig(t, Config{Shards: 2}))
	c.Disable()
	if c.Observe("x", 1) {
		t.Fatal("关闭后 Observe 必须返回 false")
	}
	if c.Ledger().DisabledCalls != 1 || c.Ledger().AcceptedHits != 0 {
		t.Fatalf("关闭后不应记账接受：%+v", c.Ledger())
	}
	c.Enable()
	if !c.Observe("x", 1) {
		t.Fatal("重新开启后应接受")
	}
	if c.Ledger().AcceptedHits != 1 {
		t.Fatalf("重开后应接受 1：%+v", c.Ledger())
	}
}

// 并发业务写入：计数与聚合结果严格守恒，无 race（-race 下运行）。
func TestConcurrentObserveConservation(t *testing.T) {
	c := NewCollector(mustConfig(t, Config{Shards: 16, MaxKeysPerShard: 256}))
	const workers, per = 16, 1998 // 1998 能被 6 个名字整除，分布严格均匀
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			names := []string{"route", "parse", "db", "cache", "lock", "io"}
			for i := 0; i < per; i++ {
				c.Observe(names[i%len(names)], i%7)
			}
		}(w)
	}
	wg.Wait()
	led := c.Ledger()
	if led.AcceptedHits != int64(workers*per) {
		t.Fatalf("接受数应为 %d：%d", workers*per, led.AcceptedHits)
	}
	p := BuildProfile(c.Drain())
	if p.TotalHits != int64(workers*per) {
		t.Fatalf("落盘剖面 hits %d 与接受数不平", p.TotalHits)
	}
	// 6 个名字各应恰好 workers*per/6。
	if p.Keys != 6 {
		t.Fatalf("应只有 6 个键：%d", p.Keys)
	}
	wantEach := workers * per / 6
	for _, s := range p.Samples {
		if s.Hits != wantEach {
			t.Fatalf("名字 %s hits=%d，期望 %d", s.Name, s.Hits, wantEach)
		}
	}
}

// 端到端对账：并发业务 + 周期落盘 + 业务先结束再 Stop，
// 业务请求数 == 采集接受数 == 文件回读 hits 总和。
func TestPipelineReconcileBusinessToFiles(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManager(testConfig(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}

	const workers, per = 8, 4000
	var reqs atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			names := []string{"api", "auth", "query", "render"}
			for i := 0; i < per; i++ {
				m.Collector().Observe(names[(w+i)%4], 2)
				reqs.Add(1)
			}
		}(w)
	}
	wg.Wait()
	m.Stop()

	all, infos, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) == 0 {
		t.Fatal("应有周期分片文件")
	}
	var fileHits int64
	for _, s := range all {
		fileHits += int64(s.Hits)
	}
	stats := m.Stats()
	if fileHits != stats.Ledger.AcceptedHits {
		t.Fatalf("文件 hits=%d 与采集账本=%d 对不上", fileHits, stats.Ledger.AcceptedHits)
	}
	if fileHits != reqs.Load() {
		t.Fatalf("业务请求数=%d 与文件 hits=%d 对不上", reqs.Load(), fileHits)
	}
	// 每个文件都必须满足 32MiB 硬上限（本场景远小于上限）。
	for _, info := range infos {
		if info.Bytes > DefaultMaxFileBytes {
			t.Fatalf("文件 %s 超限：%d", info.Path, info.Bytes)
		}
	}
	// Stop 后再写必须全部被拒，且不产生新文件。
	before := len(infos)
	for i := 0; i < 500; i++ {
		m.Collector().Observe("after-stop", 1)
	}
	time.Sleep(120 * time.Millisecond)
	_, after, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != before {
		t.Fatalf("关闭后不应新增文件：before=%d after=%d", before, len(after))
	}
	if m.Stats().Ledger.DisabledCalls != 500 {
		t.Fatalf("关闭后调用应计入 DisabledCalls=500：%d", m.Stats().Ledger.DisabledCalls)
	}
	// Stop 幂等。
	m.Stop()
}

// 关闭与并发业务同时发生：Stop 返回后 accepted 冻结，文件总量与账本严格相等。
func TestConcurrentBusinessAndStopReconcile(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Interval = 10 * time.Millisecond
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			names := []string{"a", "b", "c", "d", "e"}
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				m.Collector().Observe(names[i%len(names)], 1)
				i++
			}
		}(w)
	}
	time.Sleep(120 * time.Millisecond)
	m.Stop() // 与业务并发关闭
	close(stop)
	wg.Wait()

	stats := m.Stats()
	all, _, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	var fileHits int64
	for _, s := range all {
		fileHits += int64(s.Hits)
	}
	if fileHits != stats.Ledger.AcceptedHits {
		t.Fatalf("并发关闭对账不平：文件=%d 账本=%d", fileHits, stats.Ledger.AcceptedHits)
	}
	if stats.FlushErrors != 0 {
		t.Fatalf("不应有落盘错误：%d", stats.FlushErrors)
	}
}

// 反复 Start/Stop：goroutine 不泄漏，重开后仍能完整对账。
func TestRepeatedStartStopNoGoroutineLeak(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir)
	cfg.Interval = 5 * time.Millisecond
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	baseG := runtime.NumGoroutine()

	for round := 0; round < 12; round++ {
		if err := m.Start(); err != nil {
			t.Fatalf("round %d Start: %v", round, err)
		}
		for i := 0; i < 2000; i++ {
			m.Collector().Observe("k", 1)
		}
		if err := m.FlushNow(); err != nil {
			t.Fatalf("round %d FlushNow: %v", round, err)
		}
		m.Stop()
	}
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	runtime.GC()
	nowG := runtime.NumGoroutine()
	if nowG > baseG+3 {
		t.Fatalf("反复开关后 goroutine 泄漏：base=%d now=%d", baseG, nowG)
	}
	all, infos, err := ReadDirProfiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	var fileHits int64
	for _, s := range all {
		fileHits += int64(s.Hits)
	}
	// 每轮 2000 次，共 12 轮；每轮 FlushNow 后 Stop 的最后一轮为空（已被 FlushNow 抽走）。
	if fileHits != int64(12*2000) {
		t.Fatalf("12 轮应落 24000 hits：文件=%d infos=%d", fileHits, len(infos))
	}
}

func mustConfig(t *testing.T, c Config) Config {
	t.Helper()
	out, err := c.withDefaults()
	if err != nil {
		t.Fatalf("配置非法：%v", err)
	}
	return out
}

func printfName(i int) string {
	return "name-" + strconv.Itoa(i) + "-" + strconv.FormatInt(int64(i*2654435761&0xffffffff), 16)
}
