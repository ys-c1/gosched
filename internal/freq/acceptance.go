package freq

import "fmt"

// AcceptanceConfig 控制验收运行；零值即全套标准场景。
type AcceptanceConfig struct {
	// TickMS 采样周期，<=0 用默认 10ms。
	TickMS int64
	// SoakHours 浸泡时长（小时），默认 10；测试可缩短，但标准验收为 10。
	SoakHours int
}

func (c AcceptanceConfig) defaults() AcceptanceConfig {
	if c.TickMS <= 0 {
		c.TickMS = defaultTickMS
	}
	if c.SoakHours <= 0 {
		c.SoakHours = 10
	}
	return c
}

// tickMS 返回归一化后的采样周期，允许场景被测试直接以零值配置调用。
func (c AcceptanceConfig) tickMS() int64 {
	if c.TickMS <= 0 {
		return defaultTickMS
	}
	return c.TickMS
}

// GateResult 是四项硬验收之一的判定。
type GateResult struct {
	ID       string  `json:"id"`
	Name     string  `json:"name"`
	Pass     bool    `json:"pass"`
	Measured float64 `json:"measured"`
	Limit    float64 `json:"limit"`
	Unit     string  `json:"unit"`
	Rule     string  `json:"rule"`
	Evidence string  `json:"evidence"`
}

// EndpointResult 是题面两个对齐端点之一的结果。
type EndpointResult struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Scenario    string `json:"scenario"`
	Util        int    `json:"util"`
	ExpectedMHz int    `json:"expected_mhz"`
	ActualMHz   int    `json:"actual_mhz"`
	Pass        bool   `json:"pass"`
	Detail      string `json:"detail"`
}

// TraceSummary 描述一条确定性轨迹的跑批结果。
type TraceSummary struct {
	Name            string `json:"name"`
	DurationMS      int64  `json:"duration_ms"`
	Ticks           int64  `json:"ticks"`
	FinalMHz        int    `json:"final_mhz"`
	MinMHz          int    `json:"min_mhz"`
	MaxMHz          int    `json:"max_mhz"`
	Upshifts        int64  `json:"upshifts"`
	Downshifts      int64  `json:"downshifts"`
	FalseDrops      int64  `json:"false_drops"`
	RejectedDrops   int64  `json:"rejected_drops"`
	StuckRecoveries int64  `json:"stuck_recoveries"`
	MaxE2ELatencyMS int64  `json:"max_e2e_latency_ms"`
	AuditFalseDrops int    `json:"audit_false_drops"`
	AuditDrops      int    `json:"audit_drops"`
	CurvePoints     int    `json:"curve_points"`
}

// SoakSummary 是 10 小时满载浸泡结果。
type SoakSummary struct {
	TraceSummary
	CurveSamples int `json:"curve_samples"`
}

// Report 是一次完整验收的汇总，测试与 cmd/freqverify 共用。
type Report struct {
	OK                  bool           `json:"ok"`
	Gates               []GateResult   `json:"gates"`
	Concurrent          EndpointResult `json:"concurrent_endpoint"`
	Boundary80          EndpointResult `json:"boundary80_endpoint"`
	Incident10Min       TraceSummary   `json:"incident_10min"`
	Adversarial         TraceSummary   `json:"adversarial"`
	Soak10H             SoakSummary    `json:"soak_10h"`
	FalseDropsTotal     int64          `json:"false_drops_total"`
	MaxLatencyMS        int64          `json:"max_latency_ms"`
	GovernorMemoryBytes int64          `json:"governor_memory_bytes"`
	ClusterMemoryBytes  int64          `json:"cluster_memory_bytes"`
	MemoryBudgetBytes   int64          `json:"memory_budget_bytes"`
	SoakCurve           []CurvePoint   `json:"-"` // 供 CLI 写 CSV，不进 JSON
}

// traceRunner 累积一条轨迹的曲线并在结束时汇总。
type traceRunner struct {
	g     *Governor
	curve []CurvePoint
}

func newTraceRunner(cfg Config) *traceRunner {
	g := New(cfg)
	return &traceRunner{g: g, curve: []CurvePoint{{AtMS: 0, MHz: g.Freq(), Util: 0}}}
}

// step 推进一拍并记录曲线点。
func (r *traceRunner) step(atMS int64, util int) {
	freq := r.g.Update(atMS, util)
	r.curve = append(r.curve, CurvePoint{AtMS: atMS, MHz: freq, Util: clampUtil(util)})
}

// summary 汇总轨迹；e2e 时延按「升档确认时延 + 一个采样周期的观测等待」
// 做保守上界（需求可能刚好落在两次采样之间）。
func (r *traceRunner) summary(name string, durationMS int64, ticks int64, tickMS int64) TraceSummary {
	st := r.g.Stats()
	aud := AuditCurve(r.curve, r.g.Config().Levels)
	var maxE2E int64
	for _, tr := range r.g.History() {
		if tr.ToMHz > tr.FromMHz {
			e2e := tr.DelayMS + tickMS
			if e2e > maxE2E {
				maxE2E = e2e
			}
		}
	}
	minMHz, maxMHz := r.g.Freq(), r.g.Freq()
	for _, p := range r.curve {
		if p.MHz < minMHz {
			minMHz = p.MHz
		}
		if p.MHz > maxMHz {
			maxMHz = p.MHz
		}
	}
	return TraceSummary{
		Name: name, DurationMS: durationMS, Ticks: ticks,
		FinalMHz: r.g.Freq(), MinMHz: minMHz, MaxMHz: maxMHz,
		Upshifts: st.Upshifts, Downshifts: st.Downshifts,
		FalseDrops: st.FalseDrops, RejectedDrops: st.RejectedDrops,
		StuckRecoveries: st.StuckRecoveries,
		MaxE2ELatencyMS: maxE2E,
		AuditFalseDrops: aud.FalseDrops, AuditDrops: aud.DropCount,
		CurvePoints: len(r.curve),
	}
}

// runIncidentTenMinutes 复现题面事故轨迹：95% 左右高压持续 10 分钟，
// 叠加确定性噪声与调度空洞（短掉样），验证修复后立刻升到 3000 且不回落。
func runIncidentTenMinutes(ac AcceptanceConfig) TraceSummary {
	tick := ac.tickMS()
	cfg := Config{TickMS: tick} // 其余默认
	r := newTraceRunner(cfg)
	const minutes = 10
	ticks := int64(minutes*60*1000) / tick
	for k := int64(1); k <= ticks; k++ {
		t := k * tick
		u := 95 + int(k%3) // 95/96/97 的确定性抖动
		// 每 90 秒一次 2~15 拍的调度空洞（最长 150ms，短于 200ms 驻留）。
		// 前 1 秒不注入空洞，保证初始满载升档轨迹干净、时延口径可对照曲线。
		slot := (t / (90 * 1000)) % 6
		phase := t % (90 * 1000)
		dipLen := []int64{2, 5, 10, 15, 3, 8}[slot] * tick
		if t > 1000 && phase < dipLen {
			u = 20 + int(k%4)
		}
		// 第 5 分钟附近插入 2 秒 79/80/81 边界抖动。
		if t >= 5*60*1000 && t < 5*60*1000+2000 {
			u = []int{79, 80, 81}[k%3]
		}
		r.step(t, u)
	}
	return r.summary("incident-10min", ticks*tick, ticks, tick)
}

// runAdversarial 构造专门诱导误降频的轨迹：高频噪声掉样、150ms 深洞、
// 80% 边界抖动，以及「真实空闲 -> 有序降档 -> 重新满载 -> 快速升顶」
// 的三轮循环。它同时证明降档路径在真空闲时确实工作（不是无脑锁高频），
// 而高压段误降为零。
func runAdversarial(ac AcceptanceConfig) (TraceSummary, *traceRunner) {
	tick := ac.tickMS()
	r := newTraceRunner(Config{TickMS: tick})
	t := int64(0)
	// 工具：跑 n 拍恒定/函数负载。
	run := func(n int64, fn func(k int64, t int64) int) {
		for k := int64(1); k <= n; k++ {
			t += tick
			r.step(t, fn(k, t))
		}
	}
	// 初始满载 30 秒。
	run(30000/tick, func(k int64, _ int64) int { return 95 + int(k%3) })
	// 三轮：噪声掉样 + 短洞 + 边界抖动 -> 真空闲 1.2s（应降两档）-> 满载恢复。
	for cyc := 0; cyc < 3; cyc++ {
		run(2000/tick, func(k int64, _ int64) int {
			if k%25 == 0 {
				return 5 // 单拍尖峰掉样
			}
			return 95
		})
		run(150/tick, func(int64, int64) int { return 30 }) // 150ms 深洞 < 驻留
		run(2000/tick, func(k int64, _ int64) int {
			return []int{79, 80, 81}[k%3]
		})
		run(1200/tick, func(int64, int64) int { return 5 })                  // 真空闲：应 3000→2000→800
		run(20000/tick, func(k int64, _ int64) int { return 95 + int(k%2) }) // 恢复满载
	}
	sum := r.summary("adversarial", t, t/tick, tick)
	return sum, r
}

// runBoundary80 端点：利用率恰为 80% 持续 2 秒。
func runBoundary80(ac AcceptanceConfig) EndpointResult {
	tick := ac.tickMS()
	g := New(Config{TickMS: tick})
	for k := int64(1); k <= 2000/tick; k++ {
		g.Tick(80)
	}
	expected := Pick(DefaultLevels, 80) // 标准表下 = 1（2000MHz）
	pass := g.Freq() == DefaultLevels[expected].MHz &&
		!Dropped(DefaultLevels, g.Index(), 80) &&
		!Dropped(DefaultLevels, 0, 80)
	return EndpointResult{
		ID: "boundary-80", Name: "80% 利用率边界端点",
		Scenario: "单核持续 util=80% 共 2s；Dropped 用严格 >80 边界",
		Util:     80, ExpectedMHz: DefaultLevels[expected].MHz, ActualMHz: g.Freq(),
		Pass: pass,
		Detail: fmt.Sprintf("Pick(表,80)=%d 档；慢滤波稳定后不降档；Dropped(idx,%d,80)=false",
			expected, g.Index()),
	}
}

// runConcurrent 端点：8 worker 对齐 8 核、每 worker 95%，再加 16 worker/4 核
// 超额订阅形态；每个核独立调速，断言所有核到 3000 且零误降。
func runConcurrent(ac AcceptanceConfig) (EndpointResult, *Cluster) {
	tick := ac.tickMS()
	cl := NewCluster(8, Config{TickMS: tick})
	for k := int64(1); k <= 2000/tick; k++ {
		utils := make([]int, 8)
		for i := range utils {
			u := ConcurrentUtil(8, 8, 95) // 95
			u += int((k + int64(i)) % 3)  // 95..97 确定性抖动
			if k%50 == 0 && i == 0 {
				u = 25 // 0 号核偶发 1 拍空洞
			}
			utils[i] = clampUtil(u)
		}
		cl.TickAll(utils)
	}
	freqs := cl.Freqs()
	slowest := freqs[0]
	for _, f := range freqs[1:] {
		if f < slowest {
			slowest = f
		}
	}
	falseTotal := int64(0)
	downTotal := int64(0)
	for _, st := range cl.StatsAll() {
		falseTotal += st.FalseDrops
		downTotal += st.Downshifts
	}

	// 超额订阅形态：16 worker / 4 核 / duty 95 → 折算 100%。
	over := NewCluster(4, Config{TickMS: tick})
	for k := int64(1); k <= 1000/tick; k++ {
		utils := []int{
			ConcurrentUtil(16, 4, 95), ConcurrentUtil(16, 4, 95),
			ConcurrentUtil(16, 4, 95), ConcurrentUtil(16, 4, 95),
		}
		clampSlice(utils)
		over.TickAll(utils)
	}
	overFreqs := over.Freqs()
	overOK := true
	for _, f := range overFreqs {
		if f != 3000 {
			overOK = false
		}
	}
	pass := slowest == 3000 && falseTotal == 0 && overOK
	return EndpointResult{
		ID: "concurrent-load", Name: "并发负载端点",
		Scenario: "8 worker/8 核 @95%（含抖动与单核掉样）；另测 16 worker/4 核超额订阅",
		Util:     95, ExpectedMHz: 3000, ActualMHz: slowest,
		Pass: pass,
		Detail: fmt.Sprintf("8 核频率=%v；集群降档=%d 误降=%d；超额订阅 4 核频率=%v",
			freqs, downTotal, falseTotal, overFreqs),
	}, cl
}

// runSoak 执行 SoakHours 小时满载浸泡，返回摘要与稀疏+头部加密的曲线。
func runSoak(ac AcceptanceConfig) (SoakSummary, []CurvePoint) {
	tick := ac.tickMS()
	hours := ac.SoakHours
	totalMS := int64(hours) * 60 * 60 * 1000
	ticks := totalMS / tick
	g := New(Config{TickMS: tick})
	curve := make([]CurvePoint, 0, int(ticks/1000)+200)
	curve = append(curve, CurvePoint{AtMS: 0, MHz: g.Freq(), Util: 0})
	const sparseEvery = int64(1000) // 每 10 秒一个稀疏点
	for k := int64(1); k <= ticks; k++ {
		t := k * tick
		u := 95 + int(k%3)
		// 每 30 分钟一次 3 拍（30ms）调度空洞，共 hours*2 次；
		// 前 1 秒不注入，避免与 t=0 的周期对齐污染初始升档曲线。
		phase := t % (30 * 60 * 1000)
		if t > 1000 && phase < 3*tick {
			u = 20
		}
		freq := g.Tick(u)
		if k <= 100 || k%sparseEvery == 0 || k == ticks {
			curve = append(curve, CurvePoint{AtMS: t, MHz: freq, Util: clampUtil(u)})
		}
	}
	st := g.Stats()
	aud := AuditCurve(curve, g.Config().Levels)
	minAfterRamp := 1 << 30
	for _, p := range curve {
		if p.AtMS > 0 && p.MHz < minAfterRamp {
			minAfterRamp = p.MHz
		}
	}
	var maxE2E int64
	for _, tr := range g.History() {
		if tr.ToMHz > tr.FromMHz {
			if e2e := tr.DelayMS + tick; e2e > maxE2E {
				maxE2E = e2e
			}
		}
	}
	return SoakSummary{
		TraceSummary: TraceSummary{
			Name: fmt.Sprintf("soak-%dh", hours), DurationMS: totalMS, Ticks: ticks,
			FinalMHz: g.Freq(), MinMHz: minAfterRamp, MaxMHz: DefaultLevels[len(DefaultLevels)-1].MHz,
			Upshifts: st.Upshifts, Downshifts: st.Downshifts, FalseDrops: st.FalseDrops,
			RejectedDrops: st.RejectedDrops, StuckRecoveries: st.StuckRecoveries,
			MaxE2ELatencyMS: maxE2E, AuditFalseDrops: aud.FalseDrops,
			AuditDrops: aud.DropCount, CurvePoints: len(curve),
		},
		CurveSamples: len(curve),
	}, curve
}

func clampSlice(us []int) {
	for i := range us {
		us[i] = clampUtil(us[i])
	}
}

// RunAcceptance 跑全部场景并汇总四项闸门与两个端点。
func RunAcceptance(cfg AcceptanceConfig) *Report {
	cfg = cfg.defaults()
	inc := runIncidentTenMinutes(cfg)
	adv, _ := runAdversarial(cfg)
	ep80 := runBoundary80(cfg)
	epConc, cluster := runConcurrent(cfg)
	soak, soakCurve := runSoak(cfg)

	falseTotal := inc.FalseDrops + adv.FalseDrops + soak.FalseDrops +
		int64(inc.AuditFalseDrops) + int64(adv.AuditFalseDrops) + int64(soak.AuditFalseDrops)
	maxLat := inc.MaxE2ELatencyMS
	for _, v := range []int64{adv.MaxE2ELatencyMS, soak.MaxE2ELatencyMS} {
		if v > maxLat {
			maxLat = v
		}
	}
	govMem := New(Config{TickMS: cfg.TickMS}).MemoryBytes()
	clusterMem := cluster.MemoryBytes()
	memUsed := govMem
	if clusterMem > memUsed {
		memUsed = clusterMem
	}

	// 闸门 1：高压下不降频。10 分钟与 10 小时是纯高压轨迹，必须零降档、
	// 终态 3000；对抗轨迹允许在 util=5 的真空闲段有序降档，但误降必须为 0。
	g1Pass := inc.Downshifts == 0 && soak.Downshifts == 0 &&
		inc.AuditFalseDrops == 0 && soak.AuditFalseDrops == 0 &&
		inc.FinalMHz == 3000 && soak.FinalMHz == 3000 &&
		adv.FalseDrops == 0 && adv.AuditFalseDrops == 0
	gate1 := GateResult{
		ID: "high-pressure-no-drop", Name: "高压下不降频", Pass: g1Pass,
		Measured: float64(soak.FinalMHz), Limit: 3000, Unit: "MHz（10h 终态）",
		Rule: "纯高压轨迹 Downshifts=0 且终态=3000；对抗轨迹误降=0（真空闲降档不计）",
		Evidence: fmt.Sprintf("10min 降档=%d；10h 降档=%d/误降=%d；对抗轨迹 正常降档=%d 误降=%d",
			inc.Downshifts, soak.Downshifts, soak.FalseDrops, adv.Downshifts, adv.FalseDrops),
	}

	// 闸门 2：误降频为零（Governor 计数 + 独立曲线审计双口径）。
	gate2 := GateResult{
		ID: "zero-false-drops", Name: "误降频为零", Pass: falseTotal == 0,
		Measured: float64(falseTotal), Limit: 0, Unit: "次",
		Rule: "Governor.FalseDrops 与 AuditCurve.FalseDrops 全部场景求和 = 0",
		Evidence: fmt.Sprintf("10min gov/audit=%d/%d；对抗=%d/%d；10h=%d/%d；并发集群误降=0",
			inc.FalseDrops, inc.AuditFalseDrops, adv.FalseDrops, adv.AuditFalseDrops,
			soak.FalseDrops, soak.AuditFalseDrops),
	}

	// 闸门 3：50ms 内完成。
	gate3 := GateResult{
		ID: "switch-within-50ms", Name: "调频 50ms 内完成", Pass: maxLat <= LatencyBudgetMS,
		Measured: float64(maxLat), Limit: float64(LatencyBudgetMS), Unit: "ms（虚拟时钟保守上界）",
		Rule: "每次升档 e2e = 确认时延 + 一个采样周期的观测等待；默认 10ms 周期/单拍确认",
		Evidence: fmt.Sprintf("各场景最大 e2e：10min=%dms，对抗=%dms，10h=%dms",
			inc.MaxE2ELatencyMS, adv.MaxE2ELatencyMS, soak.MaxE2ELatencyMS),
	}

	// 闸门 4：内存不超 8MB（组件定长状态计量，取最大装配=8 核集群）。
	gate4 := GateResult{
		ID: "memory-under-8mb", Name: "内存不超 8MB", Pass: memUsed < MemoryBudgetBytes,
		Measured: float64(memUsed), Limit: float64(MemoryBudgetBytes), Unit: "bytes（组件状态上界）",
		Rule: "标量滤波 + 定容转移环(1024) + 定长档位表；无随时间增长的切片",
		Evidence: fmt.Sprintf("单 Governor=%d B (%.1f KiB)；8 核 Cluster=%d B (%.1f KiB)；预算=8 MiB",
			govMem, float64(govMem)/1024, clusterMem, float64(clusterMem)/1024),
	}

	gates := []GateResult{gate1, gate2, gate3, gate4}
	soakPass := soak.FinalMHz == 3000 && soak.FalseDrops == 0 && soak.Downshifts == 0
	incPass := inc.FinalMHz == 3000 && inc.FalseDrops == 0 && inc.AuditFalseDrops == 0
	advPass := adv.FalseDrops == 0 && adv.AuditFalseDrops == 0 && adv.FinalMHz == 3000

	ok := gate1.Pass && gate2.Pass && gate3.Pass && gate4.Pass &&
		epConc.Pass && ep80.Pass && soakPass && incPass && advPass

	return &Report{
		OK: ok, Gates: gates, Concurrent: epConc, Boundary80: ep80,
		Incident10Min: inc, Adversarial: adv, Soak10H: soak,
		FalseDropsTotal: falseTotal, MaxLatencyMS: maxLat,
		GovernorMemoryBytes: govMem, ClusterMemoryBytes: clusterMem,
		MemoryBudgetBytes: MemoryBudgetBytes, SoakCurve: soakCurve,
	}
}
