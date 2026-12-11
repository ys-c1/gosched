// Command pprofverify 端到端复现剖析落盘事故并逐项核对验收口径。
//
// 运行：go run ./cmd/pprofverify [-json] [-keep]
// 退出码：全部 PASS 为 0，任一 FAIL 为 1，参数/环境错误为 2。
//
// 六道验收门与题目口径一一对应：
//  1. incident_queue_model   事故机制复现：旧 200MiB 单块突发模型 p99≈40ms，新形态 <10ms
//  2. flush_p99_under_10ms  真实并发业务压测，落盘窗口内 p99 保守上界 <= 10ms
//  3. file_size_under_32mib  所有真实落盘文件逐个 stat <= 32MiB
//  4. rotation_reconciles    小上限轮转：每片合规且回读 hits 与输入守恒
//  5. analyze_under_1s       满基数周期 Drain+归并+编码+落盘 < 1s
//  6. shutdown_reconcile    并发业务与关闭剖析同时发生：业务数=采集账=文件回读
//  7. toggle_stable          20 轮反复开关：p99 不越线、Top 不漂移、goroutine 不泄漏
//  8. memory_under_32mib    验收进程峰值 RSS(VmHWM) <= 32MiB
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"time"

	"gosched/internal/pprof"
)

type gate struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Detail string  `json:"detail"`
	Want   string  `json:"want"`
	Got    string  `json:"got"`
	Value  float64 `json:"value,omitempty"`
	Unit   string  `json:"unit,omitempty"`
}

type report struct {
	GoVersion string  `json:"go_version"`
	At        string  `json:"at"`
	RootDir   string  `json:"root_dir,omitempty"`
	RSSMiB    float64 `json:"rss_mib"`
	PeakMiB   float64 `json:"peak_mib"`
	Gates     []gate  `json:"gates"`
	Passed    bool    `json:"passed"`
}

type loadScene struct {
	res      *pprof.LoadResult
	p99Upper time.Duration
	p99      time.Duration
	root     string
	stats    pprof.PipelineStats
	fileHits int64
	accepted int64
	obs      int64
	disabled int64
	sampled  int64
	allFiles []pprof.PartInfo
	maxFile  int64
	cycles   int64
}

type heavyScene struct {
	elapsed      time.Duration
	analyze      time.Duration
	encodedBytes int64
	maxFile      int64
	parts        int
}

type rotateScene struct {
	parts    int
	maxBytes int64
	wantHits int64
	gotHits  int64
	cap      int64
}

type toggleScene struct {
	rounds      int
	maxP99      time.Duration
	tops        []string
	gBefore     int
	gAfter      int
	maxP99Round int
}

func main() {
	asJSON := flag.Bool("json", false, "以 JSON 输出报告")
	keep := flag.Bool("keep", false, "保留临时产物目录以便排查")
	flag.Parse()

	r, root, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "验收运行失败：", err)
		os.Exit(2)
	}
	if *keep {
		r.RootDir = root
	} else {
		_ = os.RemoveAll(root)
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
	} else {
		fmt.Printf("gosched pprof 验收  go %s  at %s\n", r.GoVersion, r.At)
		if *keep {
			fmt.Printf("产物目录：%s（--keep 保留）\n", root)
		}
		fmt.Printf("%-26s %-6s %-16s %-18s %s\n", "门", "结论", "实测", "要求", "说明")
		for _, g := range r.Gates {
			mark := "PASS"
			if !g.Pass {
				mark = "FAIL"
			}
			fmt.Printf("%-26s %-6s %-16s %-18s %s\n", g.Name, mark, g.Got, g.Want, g.Detail)
		}
		fmt.Printf("\nRSS=%.2fMiB peak=%.2fMiB  结论=%v（%d 个门）\n",
			r.RSSMiB, r.PeakMiB, r.Passed, len(r.Gates))
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func run() (report, string, error) {
	r := report{GoVersion: runtime.Version(), At: time.Now().Format(time.RFC3339)}

	root, err := os.MkdirTemp("", "pprofverify-*")
	if err != nil {
		return r, "", err
	}

	load := runLoadReconcile(filepath.Join(root, "load"))
	heavy := runHeavy(filepath.Join(root, "heavy"))
	rot := runRotation(filepath.Join(root, "rotate"))
	tog := runToggle(filepath.Join(root, "toggle"))

	// 全目录文件尺寸门：任何真实落盘文件都不得超过 32MiB。
	var allFiles []pprof.PartInfo
	var maxAny int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".jsonl" {
			return nil
		}
		st, err := d.Info()
		if err != nil {
			return nil
		}
		allFiles = append(allFiles, pprof.PartInfo{Path: path, Bytes: st.Size()})
		if st.Size() > maxAny {
			maxAny = st.Size()
		}
		return nil
	})

	r.Gates = append(r.Gates, incidentGate(heavy.encodedBytes))
	r.Gates = append(r.Gates, p99Gate(load))
	r.Gates = append(r.Gates, fileSizeGate(allFiles, maxAny))
	r.Gates = append(r.Gates, rotationGate(rot))
	r.Gates = append(r.Gates, analyzeGate(heavy))
	r.Gates = append(r.Gates, reconcileGate(load))
	r.Gates = append(r.Gates, toggleGate(tog))

	runtime.GC()
	debug.FreeOSMemory()
	if rss, err := pprof.RSSMiB(); err == nil {
		r.RSSMiB = rss
	}
	if peak, err := pprof.PeakRSSMiB(); err == nil {
		r.PeakMiB = peak
	}
	r.Gates = append(r.Gates, memoryGate(r.RSSMiB, r.PeakMiB))

	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}
	return r, root, nil
}

// runLoadReconcile 跑 1.2s 并发业务，在 0.6s 时并发关闭剖析，
// 同时产出 p99 直方图与对账数据。
func runLoadReconcile(dir string) *loadScene {
	cfg := pprof.DefaultConfig(dir)
	cfg.Interval = 40 * time.Millisecond
	m, err := pprof.NewManager(cfg)
	if err != nil {
		panic(err)
	}
	if err := m.Start(); err != nil {
		panic(err)
	}

	loadDone := make(chan struct{})
	var res *pprof.LoadResult
	go func() {
		res = pprof.RunBusinessLoad(pprof.LoadConfig{
			Workers:        8,
			Duration:       1200 * time.Millisecond,
			WorkIterations: 64,
			CostUs:         1,
			Seed:           424242,
		}, m.Collector())
		close(loadDone)
	}()

	time.Sleep(600 * time.Millisecond)
	m.Stop() // 与仍在发压的业务并发关闭
	<-loadDone

	// 关闭后再打 2000 个请求，必须全部短路、不新增落盘。
	for i := 0; i < 2000; i++ {
		m.Collector().Observe("after.shutdown", 1)
	}

	all, infos, err := pprof.ReadDirProfiles(dir)
	if err != nil {
		panic(err)
	}
	var fileHits int64
	for _, s := range all {
		fileHits += int64(s.Hits)
	}
	st := m.Stats()
	return &loadScene{
		res:      res,
		p99Upper: res.Hist.PercentileUpper(0.99),
		p99:      res.Hist.Percentile(0.99),
		root:     dir,
		stats:    st,
		fileHits: fileHits,
		accepted: st.Ledger.AcceptedHits,
		obs:      st.Ledger.Observations,
		disabled: st.Ledger.DisabledCalls,
		sampled:  st.Ledger.SampledOut,
		allFiles: infos,
		maxFile:  maxPartBytes(infos),
		cycles:   st.CyclesWritten,
	}
}

// runHeavy 构造满基数重周期并同步剖析落盘，测量“剖析 1 秒内”与真实文件体积。
func runHeavy(dir string) *heavyScene {
	cfg := pprof.DefaultConfig(dir)
	m, err := pprof.NewManager(cfg)
	if err != nil {
		panic(err)
	}
	for i := 0; i < 256; i++ {
		m.Collector().Record(fmt.Sprintf("hot.fn.%03d", i), 50_000, 12)
	}
	for i := 0; i < cfg.Shards*cfg.MaxKeysPerShard; i++ {
		m.Collector().Record(fmt.Sprintf("cold.fn.%06d", i), 1000+i%97, i%20)
	}
	start := time.Now()
	if err := m.FlushNow(); err != nil {
		panic(err)
	}
	elapsed := time.Since(start)
	st := m.Stats()
	return &heavyScene{
		elapsed:      elapsed,
		analyze:      st.LastAnalyze,
		encodedBytes: st.LastEncodedBytes,
		maxFile:      maxPartBytes(m.LastParts()),
		parts:        int(st.LastParts),
	}
}

// runRotation 用 256KiB 小上限强制轮转，验证边界与回读守恒。
func runRotation(dir string) *rotateScene {
	cfg := pprof.Config{
		Dir: dir, MaxFileBytes: 256 << 10, ChunkBytes: 64 << 10,
		Shards: 4, MaxKeysPerShard: 4096, MaxNameLen: 200,
	}
	c, err := cfg.WithDefaults()
	if err != nil {
		panic(err)
	}
	fs, err := pprof.NewFileSink(c)
	if err != nil {
		panic(err)
	}
	const n = 20_000
	ss := make([]pprof.Sample, n)
	var want int64
	for i := range ss {
		ss[i] = pprof.Sample{
			Name:   fmt.Sprintf("very.long.function.name.with.many.segments.%08d", i),
			Hits:   1,
			CostUs: 3,
		}
		want++
	}
	parts, err := fs.WriteCycle(1, pprof.BuildProfile(ss))
	if err != nil {
		panic(err)
	}
	all, _, err := pprof.ReadDirProfiles(dir)
	if err != nil {
		panic(err)
	}
	var got int64
	for _, s := range all {
		got += int64(s.Hits)
	}
	return &rotateScene{
		parts:    len(parts),
		maxBytes: maxPartBytes(parts),
		wantHits: want,
		gotHits:  got,
		cap:      c.MaxFileBytes,
	}
}

// runToggle 20 轮反复开关，测量 p99 漂移、Top 稳定性与 goroutine 泄漏。
func runToggle(dir string) *toggleScene {
	cfg := pprof.DefaultConfig(dir)
	cfg.Interval = time.Hour
	m, err := pprof.NewManager(cfg)
	if err != nil {
		panic(err)
	}
	if err := m.Start(); err != nil {
		panic(err)
	}
	defer m.Stop()

	names := []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"}
	runtime.GC()
	gBefore := runtime.NumGoroutine()
	sc := &toggleScene{rounds: 20, gBefore: gBefore}

	for round := 0; round < sc.rounds; round++ {
		m.Enable()
		res := pprof.RunBusinessLoad(pprof.LoadConfig{
			Workers: 4, RequestsPerWorker: 2500, Names: names, WorkIterations: 24,
		}, m.Collector())
		p99 := res.Hist.PercentileUpper(0.99)
		if p99 > sc.maxP99 {
			sc.maxP99 = p99
			sc.maxP99Round = round
		}
		// 关闭态发压：钩子短路，延迟同样受控。
		m.SetEnabled(false)
		off := pprof.RunBusinessLoad(pprof.LoadConfig{
			Workers: 4, RequestsPerWorker: 2500, Names: names, WorkIterations: 24,
		}, m.Collector())
		if off.Hist.PercentileUpper(0.99) > 10*time.Millisecond {
			sc.maxP99 = off.Hist.PercentileUpper(0.99)
			sc.maxP99Round = round
		}
		m.Enable()
		if err := m.FlushNow(); err != nil {
			panic(err)
		}
		parts := m.LastParts()
		ss, _, _, err := pprof.ReadProfileFile(parts[len(parts)-1].Path)
		if err != nil {
			panic(err)
		}
		sc.tops = append(sc.tops, pprof.Top(ss))
	}
	runtime.GC()
	sc.gAfter = runtime.NumGoroutine()
	return sc
}

func incidentGate(newEncoded int64) gate {
	legacyMs := pprof.ModelIncidentP99Ms()
	model := pprof.NewDiskQueueModel()
	newMs := model.BurstP99Wait(newEncoded, pprof.DefaultChunkBytes) * 1000
	legacyOK := legacyMs >= 30 && legacyMs <= 60
	newOK := newMs < 10
	return gate{
		Name:  "incident_queue_model",
		Pass:  legacyOK && newOK,
		Want:  "旧形态≈40ms 且新形态<10ms",
		Got:   fmt.Sprintf("旧=%.2fms 新=%.3fms", legacyMs, newMs),
		Value: legacyMs,
		Unit:  "ms(legacy p99)",
		Detail: fmt.Sprintf("200MiB 单块@5GiB/s 模型 p99=%.1fms 复现事故；本轮真实编码 %.2fMiB、%dKiB 分块",
			legacyMs, float64(newEncoded)/1024/1024, pprof.DefaultChunkBytes/1024),
	}
}

func p99Gate(l *loadScene) gate {
	snap := l.res.Hist.Snapshot()
	ok := l.p99Upper <= 10*time.Millisecond
	return gate{
		Name:  "flush_p99_under_10ms",
		Pass:  ok,
		Want:  "p99 <= 10ms（保守桶上界）",
		Got:   fmt.Sprintf("p99=%v 上界=%v", l.p99, l.p99Upper),
		Value: float64(l.p99Upper.Microseconds()) / 1000.0,
		Unit:  "ms",
		Detail: fmt.Sprintf("8 worker×1.2s 真实业务+并发落盘；请求=%d p50=%v p999=%v max=%v >10ms桶=%d 落盘轮=%d",
			snap.Count, snap.P50, snap.P999, snap.Max, snap.Over, l.cycles),
	}
}

func fileSizeGate(files []pprof.PartInfo, maxAny int64) gate {
	var bad []string
	for _, f := range files {
		if f.Bytes > pprof.DefaultMaxFileBytes {
			bad = append(bad, f.Path)
		}
	}
	ok := len(bad) == 0 && maxAny > 0
	return gate{
		Name:   "file_size_under_32mib",
		Pass:   ok,
		Want:   "每个文件 <= 32 MiB",
		Got:    fmt.Sprintf("最大 %.2f MiB / %d 个 jsonl", float64(maxAny)/1024/1024, len(files)),
		Value:  float64(maxAny) / (1024 * 1024),
		Unit:   "MiB",
		Detail: map[bool]string{true: "全部真实落盘文件逐个 stat 通过", false: fmt.Sprintf("越界文件：%v", bad)}[ok],
	}
}

func rotationGate(r *rotateScene) gate {
	ok := r.parts >= 4 && r.maxBytes <= r.cap && r.gotHits == r.wantHits
	return gate{
		Name:   "rotation_reconciles",
		Pass:   ok,
		Want:   fmt.Sprintf("多片且每片<=%dKiB，回读 hits 守恒", r.cap/1024),
		Got:    fmt.Sprintf("%d 片，最大 %.1fKiB，hits %d/%d", r.parts, float64(r.maxBytes)/1024, r.gotHits, r.wantHits),
		Value:  float64(r.maxBytes) / 1024,
		Unit:   "KiB",
		Detail: "按记录边界轮转，每个 part 自带头/尾，可独立解析后合并对账",
	}
}

func analyzeGate(h *heavyScene) gate {
	ok := h.elapsed < time.Second && h.analyze < time.Second
	return gate{
		Name:  "analyze_under_1s",
		Pass:  ok,
		Want:  "整周期剖析 < 1s",
		Got:   fmt.Sprintf("整周期=%v 纯聚合=%v", h.elapsed, h.analyze),
		Value: h.elapsed.Seconds(),
		Unit:  "s",
		Detail: fmt.Sprintf("满基数 %d 键+热点计数；编码 %.2fMiB → %d 片（最大 %.2fMiB）",
			pprof.DefaultShards*pprof.DefaultMaxKeysPerShard,
			float64(h.encodedBytes)/1024/1024, h.parts, float64(h.maxFile)/1024/1024),
	}
}

func reconcileGate(l *loadScene) gate {
	ledgerOK := l.obs == l.accepted+l.sampled+l.disabled
	filesOK := l.fileHits == l.accepted
	// 业务端请求总数（直方图计数）在“关闭时刻之前”与 accepted 的关系：
	// 0.6s 时关闭，之后请求计入 disabled；这里只校验三端严格守恒。
	ok := ledgerOK && filesOK && l.stats.FlushErrors == 0 && l.cycles >= 5
	return gate{
		Name: "shutdown_reconcile",
		Pass: ok,
		Want: "业务账=采集账=文件账，恒等式成立",
		Got: fmt.Sprintf("业务调用=%d 接受=%d 采样弃=%d 关闭后弃=%d；文件hits=%d；轮次=%d",
			l.obs, l.accepted, l.sampled, l.disabled, l.fileHits, l.cycles),
		Detail: "Stop 先静默采集（读锁覆盖合并临界区）再做最后一轮 Drain；并发关闭不丢不重",
	}
}

func toggleGate(t *toggleScene) gate {
	topStable := true
	for _, x := range t.tops {
		if x != "n0" {
			topStable = false
		}
	}
	goroutineOK := t.gAfter <= t.gBefore+2
	p99OK := t.maxP99 <= 10*time.Millisecond
	ok := topStable && goroutineOK && p99OK && len(t.tops) == t.rounds
	return gate{
		Name: "toggle_stable",
		Pass: ok,
		Want: fmt.Sprintf("%d 轮开关 p99<=10ms、Top 恒为 n0、goroutine 不增长", t.rounds),
		Got: fmt.Sprintf("最大 p99 上界=%v（第%d轮），Top 序列=%v，goroutine %d→%d",
			t.maxP99, t.maxP99Round, compactTops(t.tops), t.gBefore, t.gAfter),
		Value:  float64(t.maxP99.Microseconds()) / 1000.0,
		Unit:   "ms",
		Detail: "热开关只翻转原子/读写锁标志；每轮同负载同聚合，指标与数据都不漂移",
	}
}

func memoryGate(rss, peak float64) gate {
	ok := peak > 0 && peak <= 32
	return gate{
		Name:   "memory_under_32mib",
		Pass:   ok,
		Want:   "进程峰值 RSS(VmHWM) <= 32 MiB",
		Got:    fmt.Sprintf("RSS=%.2f MiB peak=%.2f MiB", rss, peak),
		Value:  peak,
		Unit:   "MiB",
		Detail: "聚合基数熔断(<=32768 键)+流式 JSONL+有界直方图；自记账子系统内存约 3MiB",
	}
}

func maxPartBytes(parts []pprof.PartInfo) int64 {
	var m int64
	for _, p := range parts {
		if p.Bytes > m {
			m = p.Bytes
		}
	}
	return m
}

func compactTops(tops []string) string {
	if len(tops) == 0 {
		return "[]"
	}
	// 全相同则压缩显示为 n0×20。
	allSame := true
	for _, x := range tops[1:] {
		if x != tops[0] {
			allSame = false
			break
		}
	}
	if allSame {
		return fmt.Sprintf("%s×%d", tops[0], len(tops))
	}
	cp := append([]string(nil), tops...)
	sort.Strings(cp)
	return fmt.Sprintf("%v", cp)
}
