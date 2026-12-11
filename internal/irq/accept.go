package irq

import (
	"fmt"
	"runtime"
	"sync"
	"time"
)

// Metrics 是一次确定性收包仿真的汇总指标。
type Metrics struct {
	Label         string  `json:"label"`
	DurationMS    int     `json:"duration_ms"`
	IRQByCPU      []int   `json:"irq_by_cpu"`
	WindowIRQ     [][]int `json:"window_irq_by_cpu_per_second,omitempty"`
	TotalIRQs     int     `json:"total_irqs"`
	Imbalance     int     `json:"imbalance_abs"`
	MeanIRQ       float64 `json:"mean_irq"`
	SpreadRatio   float64 `json:"spread_ratio"`
	SpreadPct     float64 `json:"spread_pct"`
	MaxBacklog    int     `json:"max_backlog_packets"`
	BatchDrops    int64   `json:"batch_drops"`
	DroppedPkts   int64   `json:"dropped_packets"`
	EmittedPkts   int64   `json:"emitted_packets"`
	ProcessedPkts int64   `json:"processed_packets"`
	PeakMemBytes  int64   `json:"peak_mem_bytes"`
	PeakMemMiB    float64 `json:"peak_mem_mib"`
	LedgerOK      bool    `json:"ledger_ok"`
	LedgerDetail  string  `json:"ledger_detail"`
}

// AcceptFour 判定验收四项是否同时成立：
// 中断量极差低于一成、积压不超 maxBacklog、零整批丢弃、内存不超 maxMemMB。
func (m Metrics) AcceptFour(spreadLimitPct float64, maxBacklog, maxMemMB int) bool {
	return m.SpreadPct < spreadLimitPct &&
		m.MaxBacklog <= maxBacklog &&
		m.BatchDrops == 0 &&
		m.DroppedPkts == 0 &&
		m.PeakMemBytes <= int64(maxMemMB)<<20
}

// CoreAcceptance 用题面默认门限判定四项同时成立。
func (m Metrics) CoreAcceptance() bool {
	return m.AcceptFour(SpreadLimitPct, DefMaxBacklog, DefMaxMemMB)
}

// scheduledEvent 是某个 1ms 节拍上的一次中断。
type scheduledEvent struct {
	cpu int
	n   int
}

// RunCounts 按“每秒每核中断批次数” counts 跑 durationMS 毫秒的确定性仿真。
// 每个秒窗口内事件均匀落拍（tick = 窗口起点 + floor(k*1000/n)），
// 每个节拍先收中断批次，再推进一次软中断 poll。
func RunCounts(counts []int, cfg Config, durationMS int) Metrics {
	cfg = cfg.Normalize()
	if durationMS <= 0 {
		durationMS = DefDurationMS
	}
	windows := durationMS / 1000
	if windows <= 0 {
		windows = 1
		durationMS = 1000
	}
	p := NewPipeline(cfg)

	schedule := make([][]scheduledEvent, durationMS)
	windowIRQ := make([][]int, windows)
	for w := 0; w < windows; w++ {
		windowIRQ[w] = make([]int, len(counts))
		for cpu, n := range counts {
			if n <= 0 {
				continue
			}
			for k := 0; k < n; k++ {
				tick := w*1000 + (k*1000)/n
				if tick >= durationMS {
					tick = durationMS - 1
				}
				schedule[tick] = append(schedule[tick], scheduledEvent{cpu: cpu, n: cfg.BatchPackets})
				windowIRQ[w][cpu]++
			}
		}
	}

	for tick := 0; tick < durationMS; tick++ {
		for _, ev := range schedule[tick] {
			p.IngestPackets(ev.cpu, ev.n, tick)
		}
		p.Tick()
	}
	p.DrainAll()

	st := p.Stats()
	return metricsFromStats(fmt.Sprintf("counts=%v", counts), durationMS, windowIRQ, st)
}

func metricsFromStats(label string, durationMS int, windows [][]int, st PipelineStats) Metrics {
	counts := make([]int, len(st.CPUs))
	for i, c := range st.CPUs {
		counts[i] = c.IRQs
	}
	loads := LoadsFromCounts(counts)
	m := Metrics{
		Label:         label,
		DurationMS:    durationMS,
		IRQByCPU:      counts,
		WindowIRQ:     windows,
		TotalIRQs:     st.TotalIRQs,
		Imbalance:     Imbalance(loads),
		MeanIRQ:       0,
		SpreadRatio:   SpreadRatio(loads),
		SpreadPct:     SpreadPct(loads),
		MaxBacklog:    st.PeakBacklog,
		BatchDrops:    st.BatchDrops,
		DroppedPkts:   int64(st.DroppedPackets),
		EmittedPkts:   int64(st.EmittedPackets),
		ProcessedPkts: int64(st.ProcessedPackets),
		PeakMemBytes:  st.PeakMemBytes,
		PeakMemMiB:    float64(st.PeakMemBytes) / (1 << 20),
		LedgerOK:      st.LedgerOK,
		LedgerDetail:  st.LedgerDetail,
	}
	if len(counts) > 0 {
		m.MeanIRQ = float64(m.TotalIRQs) / float64(len(counts))
	}
	return m
}

// RunIncidentBaseline 复现题面事故：[1000,100,100] 的中断分布、
// 0 号核软中断被饿死、约 42000 积压与偶发整批丢弃。
func RunIncidentBaseline() Metrics {
	return RunCounts([]int{IncidentCPU0Hits, IncidentOtherHits, IncidentOtherHits}, LegacyConfig(), 1000)
}

// RunRemediated 运行修复后的验收场景；scale=1 为正常流量（总量 1200/s），
// scale=2 为流量翻倍异常（总量 2400/s），分布由均衡器重分配为每核相等。
func RunRemediated(scale int) Metrics {
	if scale <= 0 {
		scale = 1
	}
	total := NominalIRQPerSec * scale
	counts := RedistributeCounts(total, DefCPUs)
	m := RunCounts(counts, DefaultConfig(), 1000)
	m.Label = fmt.Sprintf("remediated-%dx(total=%d/s)", scale, total)
	return m
}

// RunLongRun 跑 10 秒稳态，按秒窗口检查分布不漂移、门限不反弹。
func RunLongRun() Metrics {
	counts := RedistributeCounts(NominalIRQPerSec, DefCPUs) // 每核 400/s
	m := RunCounts(counts, DefaultConfig(), 10000)
	m.Label = "remediated-long-10s"
	return m
}

// WindowsBalanced 检查每个秒窗口内各核中断量的极差比例都低于门限。
func (m Metrics) WindowsBalanced(limitPct float64) (bool, int, float64) {
	bad := 0
	worst := 0.0
	for _, w := range m.WindowIRQ {
		pct := SpreadPct(LoadsFromCounts(w))
		if pct > worst {
			worst = pct
		}
		if pct >= limitPct { // 门限是“低于一成”，等于也算不达标
			bad++
		}
	}
	return bad == 0, bad, worst
}

// ConsistencyResult 描述一条收包路径的两端对账结果。
type ConsistencyResult struct {
	Kind             string  `json:"kind"`
	OK               bool    `json:"ok"`
	Producers        int     `json:"producers,omitempty"`
	BatchesPerProd   int     `json:"batches_per_producer,omitempty"`
	PacketsPerBatch  int     `json:"packets_per_batch"`
	TotalPackets     int64   `json:"total_packets"`
	ProcessedPackets int64   `json:"processed_packets"`
	DroppedPackets   int64   `json:"dropped_packets"`
	BatchDrops       int64   `json:"batch_drops"`
	HardIRQByCPU     []int   `json:"hard_irq_by_cpu,omitempty"`
	IRQByCPU         []int   `json:"irq_or_softirq_by_cpu"`
	ProcessedByCPU   []int64 `json:"processed_by_cpu"`
	SpreadPct        float64 `json:"spread_pct"`
	LedgerOK         bool    `json:"ledger_ok"`
	Detail           string  `json:"detail"`
	ElapsedMS        float64 `json:"elapsed_ms"`
}

// StressConfig 用于并发对账压测：关闭队列/内存准入帽，使结果只反映并发
// 收发的账目正确性；有界配置下的零丢弃保证由 RunRemediated 确定性场景覆盖。
func StressConfig() Config {
	c := DefaultConfig()
	c.MaxQueuePackets = 0 // 不限每核队列
	c.MaxMemBytes = -1    // 不限内存上限
	return c
}

// ConcurrentReceiveCheck 用真实 goroutine 并发收包：多个生产者同时向三个核的
// 软中断队列投递批次，三个消费者并发 poll，最后核对账目、序号区间与分布。
// 对应验收要求“并发收包与单网卡两端都要对得上”中的并发收包一端。
// 这里使用放宽准入帽的 StressConfig，使对账结论只取决于并发收发的正确性；
// 有界配置（16MiB/1000 积压门）在真实节拍速率下的零丢弃由 RunRemediated
// 确定性场景与 TestConcurrentReceivePacedBounded 共同保证。
func ConcurrentReceiveCheck() ConsistencyResult {
	return concurrentReceive(StressConfig(), 8, 250, 32)
}

func concurrentReceive(cfg Config, producers, batchesPerProd, packetsPerBatch int) ConsistencyResult {
	p := NewPipeline(cfg)

	stop := make(chan struct{})
	var consumers sync.WaitGroup
	for cpu := 0; cpu < cfg.CPUs; cpu++ {
		consumers.Add(1)
		go func(cpu int) {
			defer consumers.Done()
			for {
				if p.Poll(cpu, 256) > 0 {
					continue
				}
				select {
				case <-stop:
					return
				default:
				}
				runtime.Gosched() // 空闲即让出，不睡眠，避免突发期间消费者停摆
			}
		}(cpu)
	}

	start := time.Now()
	var producersWG sync.WaitGroup
	for g := 0; g < producers; g++ {
		producersWG.Add(1)
		go func(g int) {
			defer producersWG.Done()
			for i := 0; i < batchesPerProd; i++ {
				// 交错选择目标核，制造真正的并发入队。
				cpu := (g + i) % cfg.CPUs
				p.IngestPackets(cpu, packetsPerBatch, i)
			}
		}(g)
	}
	producersWG.Wait()
	p.DrainAll()
	close(stop)
	consumers.Wait()
	elapsed := time.Since(start).Seconds() * 1000

	st := p.Stats()
	total := int64(producers * batchesPerProd * packetsPerBatch)
	processedByCPU := make([]int64, len(st.CPUs))
	for i, c := range st.CPUs {
		processedByCPU[i] = c.ProcessedPackets
	}
	spread := SpreadPct(LoadsFromCounts(IRQCounts(st)))
	ok := st.BatchDrops == 0 &&
		int64(st.DroppedPackets) == 0 &&
		int64(st.ProcessedPackets) == total &&
		st.LedgerOK &&
		spread < SpreadLimitPct
	detail := fmt.Sprintf("并发 %d 生产者 × %d 批 × %d 包；处理 %d/%d，丢弃 %d 批/%d 包；%s",
		producers, batchesPerProd, packetsPerBatch,
		st.ProcessedPackets, total, st.BatchDrops, st.DroppedPackets, st.LedgerDetail)
	if !st.LedgerOK {
		detail += "；对账失败：" + st.LedgerDetail
	}
	return ConsistencyResult{
		Kind:             "concurrent_rx",
		OK:               ok,
		Producers:        producers,
		BatchesPerProd:   batchesPerProd,
		PacketsPerBatch:  packetsPerBatch,
		TotalPackets:     total,
		ProcessedPackets: int64(st.ProcessedPackets),
		DroppedPackets:   int64(st.DroppedPackets),
		BatchDrops:       st.BatchDrops,
		IRQByCPU:         IRQCounts(st),
		ProcessedByCPU:   processedByCPU,
		SpreadPct:        spread,
		LedgerOK:         st.LedgerOK,
		Detail:           detail,
		ElapsedMS:        elapsed,
	}
}

// IRQCounts 从快照取每核中断计数。
func IRQCounts(st PipelineStats) []int {
	out := make([]int, len(st.CPUs))
	for i, c := range st.CPUs {
		out[i] = c.IRQs
	}
	return out
}

// SingleNICCheck 验证单网卡（单 RX 队列/单中断线）场景：硬中断只能亲和到
// 0 号核，修复手段是 RPS——在软中断层按轮询把批次分发到三核 backlog，
// 且每个 1ms 节拍都推进 poll，与真实收包时序一致。
// 这里核对 NIC 收包端与软中断消费端的总量、序号区间完全一致，且处理分布均匀。
func SingleNICCheck() ConsistencyResult {
	const (
		batches         = NominalIRQPerSec // 1200 个中断批次
		packetsPerBatch = DefBatchPackets  // 64 包/批 -> 76800 包
	)
	cfg := DefaultConfig()
	p := NewPipeline(cfg)

	hardIRQ := make([]int, cfg.CPUs)
	hardIRQ[0] = batches // 单中断线：硬中断全部落在亲和核 0

	// 1200 批在 1 秒内均匀到达；RPS 按批次序号轮询到三核（均匀流等价于哈希均衡）。
	schedule := make([][]int, 1000)
	for i := 0; i < batches; i++ {
		tick := (i * 1000) / batches
		schedule[tick] = append(schedule[tick], i%cfg.CPUs)
	}

	start := time.Now()
	for tick := 0; tick < 1000; tick++ {
		for _, cpu := range schedule[tick] {
			p.IngestPackets(cpu, packetsPerBatch, tick)
		}
		p.Tick()
	}
	p.DrainAll()
	elapsed := time.Since(start).Seconds() * 1000

	st := p.Stats()
	total := int64(batches * packetsPerBatch)
	processedByCPU := make([]int64, len(st.CPUs))
	for i, c := range st.CPUs {
		processedByCPU[i] = c.ProcessedPackets
	}
	softIRQ := IRQCounts(st)
	spread := SpreadPct(LoadsFromCounts(softIRQ))
	procSpread := SpreadPct(int64Loads(processedByCPU))
	ok := st.BatchDrops == 0 &&
		int64(st.DroppedPackets) == 0 &&
		int64(st.ProcessedPackets) == total &&
		st.LedgerOK &&
		spread < SpreadLimitPct &&
		procSpread < SpreadLimitPct
	detail := fmt.Sprintf("单网卡单队列：硬中断 %v 全在 CPU0；RPS 后软中断批次 %v，处理包 %d/%d，%s；处理分布极差 %.2f%%",
		hardIRQ, softIRQ, st.ProcessedPackets, total, st.LedgerDetail, procSpread)
	return ConsistencyResult{
		Kind:             "single_nic_rps",
		OK:               ok,
		PacketsPerBatch:  packetsPerBatch,
		TotalPackets:     total,
		ProcessedPackets: int64(st.ProcessedPackets),
		DroppedPackets:   int64(st.DroppedPackets),
		BatchDrops:       st.BatchDrops,
		HardIRQByCPU:     hardIRQ,
		IRQByCPU:         softIRQ,
		ProcessedByCPU:   processedByCPU,
		SpreadPct:        procSpread,
		LedgerOK:         st.LedgerOK,
		Detail:           detail,
		ElapsedMS:        elapsed,
	}
}

func int64Loads(v []int64) []Load {
	out := make([]Load, len(v))
	for i, x := range v {
		out[i] = Load{CPU: i, Hits: int(x)}
	}
	return out
}

// Gate 是一条验收门的结果。
type Gate struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Want   string `json:"want"`
	Got    string `json:"got"`
	Detail string `json:"detail,omitempty"`
}

// Report 是端到端验收报告，供 cmd/irqverify 与 Go 测试共用。
type Report struct {
	GoVersion  string            `json:"go_version"`
	Incident   Metrics           `json:"incident_baseline"`
	Nominal    Metrics           `json:"nominal_1x"`
	Doubled    Metrics           `json:"doubled_2x"`
	LongRun    Metrics           `json:"long_10s"`
	Concurrent ConsistencyResult `json:"concurrent_rx"`
	SingleNIC  ConsistencyResult `json:"single_nic_rps"`
	Actions    []FixAction       `json:"remediation_actions"`
	RSSMiB     float64           `json:"rss_mib,omitempty"`
	Gates      []Gate            `json:"gates"`
	Passed     bool              `json:"passed"`
}

// RunAcceptance 跑完全部场景并组装验收门；不含进程 RSS 门（由 cmd 补充）。
func RunAcceptance() *Report {
	r := &Report{
		GoVersion:  runtime.Version(),
		Incident:   RunIncidentBaseline(),
		Nominal:    RunRemediated(1),
		Doubled:    RunRemediated(2),
		LongRun:    RunLongRun(),
		Concurrent: ConcurrentReceiveCheck(),
		SingleNIC:  SingleNICCheck(),
		Actions:    RemediationPlan(IncidentLoads(), DefCPUs),
	}
	r.Gates = BuildGates(r)
	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}
	return r
}

// DefaultRingMemMiB 返回默认三条 RX 环预留的记账内存（MiB）。
func DefaultRingMemMiB() float64 {
	return float64(DefCPUs*DefRingDescs*DefPacketBytes) / (1 << 20)
}

// BuildGates 把题面四项验收、翻倍异常、两端对账与事故复现组织成门列表。
func BuildGates(r *Report) []Gate {
	var gs []Gate

	// 0) 事故基线必须被模型复现：旧配置确实不达标（证明门有区分度）。
	inc := r.Incident
	incOK := inc.IRQByCPU[0] == IncidentCPU0Hits &&
		inc.IRQByCPU[1] == IncidentOtherHits &&
		inc.Imbalance == IncidentCPU0Hits-IncidentOtherHits &&
		!SpreadPass(LoadsFromCounts(inc.IRQByCPU)) &&
		inc.MaxBacklog >= IncidentBacklog*95/100 &&
		inc.BatchDrops > 0 &&
		inc.PeakMemBytes > int64(DefMaxMemMB)<<20
	gs = append(gs, Gate{
		Name: "incident_baseline_reproduced",
		Pass: incOK,
		Want: fmt.Sprintf("向量[%d,%d,%d] 极差%d 积压≈%d 有整批丢弃 内存>%dMiB",
			IncidentCPU0Hits, IncidentOtherHits, IncidentOtherHits,
			IncidentCPU0Hits-IncidentOtherHits, IncidentBacklog, DefMaxMemMB),
		Got: fmt.Sprintf("向量%v 极差%d(%.0f%%) 峰值积压%d 整批丢弃%d 峰值内存%.1fMiB",
			inc.IRQByCPU, inc.Imbalance, inc.SpreadPct, inc.MaxBacklog, inc.BatchDrops, inc.PeakMemMiB),
		Detail: "旧亲和/旧软中断配置在同一仿真中复现题面全部症状",
	})

	// 1-4) 四项验收在正常流量与翻倍异常下同时成立。
	for _, m := range []Metrics{r.Nominal, r.Doubled} {
		tag := m.Label
		gs = append(gs, Gate{
			Name: fmt.Sprintf("irq_spread_under_10pct[%s]", tag),
			Pass: m.SpreadPct < SpreadLimitPct,
			Want: "极差/均值 < 10%",
			Got:  fmt.Sprintf("%.2f%%（极差 %d，均值 %.0f，计数 %v）", m.SpreadPct, m.Imbalance, m.MeanIRQ, m.IRQByCPU),
		})
		gs = append(gs, Gate{
			Name: fmt.Sprintf("softirq_backlog_le_1000[%s]", tag),
			Pass: m.MaxBacklog <= DefMaxBacklog,
			Want: fmt.Sprintf("峰值积压 <= %d 包", DefMaxBacklog),
			Got:  fmt.Sprintf("%d 包", m.MaxBacklog),
		})
		gs = append(gs, Gate{
			Name: fmt.Sprintf("zero_whole_batch_drop[%s]", tag),
			Pass: m.BatchDrops == 0 && m.DroppedPkts == 0,
			Want: "整批丢弃 0、丢包 0",
			Got:  fmt.Sprintf("整批丢弃 %d 次、丢包 %d", m.BatchDrops, m.DroppedPkts),
		})
		gs = append(gs, Gate{
			Name: fmt.Sprintf("receive_memory_le_16mib[%s]", tag),
			Pass: m.PeakMemBytes <= int64(DefMaxMemMB)<<20,
			Want: fmt.Sprintf("收包路径峰值内存 <= %d MiB", DefMaxMemMB),
			Got:  fmt.Sprintf("%.2f MiB（三条 RX 环预留 %.2f MiB）", m.PeakMemMiB, DefaultRingMemMiB()),
		})
	}

	// 5) 10 秒长运行逐秒窗口不漂移。
	lr := r.LongRun
	winOK, badWin, worst := lr.WindowsBalanced(SpreadLimitPct)
	longOK := winOK && lr.CoreAcceptance()
	gs = append(gs, Gate{
		Name: "long_run_window_balance_no_drift",
		Pass: longOK,
		Want: "10 个秒窗口每窗极差 < 10%，四项门持续成立",
		Got: fmt.Sprintf("越界窗口 %d/10，最差窗 %.2f%%；峰值积压 %d，丢弃 %d，内存 %.2fMiB",
			badWin, worst, lr.MaxBacklog, lr.BatchDrops, lr.PeakMemMiB),
	})

	// 6) 并发收包两端对账。
	cc := r.Concurrent
	gs = append(gs, Gate{
		Name: "concurrent_rx_two_ends_match",
		Pass: cc.OK && cc.LedgerOK,
		Want: "并发收包：收包端=消费端，序号区间无重漏，零丢弃，分布<10%",
		Got: fmt.Sprintf("处理 %d/%d 包，丢弃 %d 批，分布 %.2f%%，账本=%v，耗时 %.2fms",
			cc.ProcessedPackets, cc.TotalPackets, cc.BatchDrops, cc.SpreadPct, cc.LedgerOK, cc.ElapsedMS),
		Detail: cc.Detail,
	})

	// 7) 单网卡两端对账（RPS）。
	sn := r.SingleNIC
	gs = append(gs, Gate{
		Name: "single_nic_two_ends_match",
		Pass: sn.OK && sn.LedgerOK,
		Want: "单网卡：硬中断在 CPU0，RPS 后三核消费对齐，总量/序号一致，零丢弃",
		Got: fmt.Sprintf("硬中断 %v；软中断分布 %v（处理分布 %.2f%%）；处理 %d/%d，账本=%v",
			sn.HardIRQByCPU, sn.IRQByCPU, sn.SpreadPct, sn.ProcessedPackets, sn.TotalPackets, sn.LedgerOK),
		Detail: sn.Detail,
	})

	// 8) 队列亲和规划器本身的均衡性：6 条异构队列经 LPT 绑定后恰好 400/400/400。
	sources := []IRQSource{
		{ID: 0, Rate: 300}, {ID: 1, Rate: 300},
		{ID: 2, Rate: 200}, {ID: 3, Rate: 200},
		{ID: 4, Rate: 100}, {ID: 5, Rate: 100},
	}
	plan := PlanAffinity(sources, DefCPUs)
	planned := plan.Loads(sources, DefCPUs)
	pinAll := []Load{{CPU: 0, Hits: 1200}, {CPU: 1, Hits: 0}, {CPU: 2, Hits: 0}}
	plannerOK := SpreadPass(planned) && Overloaded(planned, 2) == nil && !SpreadPass(pinAll)
	gs = append(gs, Gate{
		Name: "affinity_planner_balances_queues",
		Pass: plannerOK,
		Want: "LPT 绑定后每核速率极差 < 10% 且无核超均值 2 倍；旧的全钉 CPU0 必须不达标",
		Got: fmt.Sprintf("绑定 %v -> 每核 %v（均值 %.0f/s，极差 %.2f%%；全钉 CPU0 时极差 %.0f%%）",
			plan, planned, avgHits(planned), SpreadPct(planned), SpreadPct(pinAll)),
	})

	return gs
}

func avgHits(ls []Load) float64 {
	if len(ls) == 0 {
		return 0
	}
	s := 0
	for _, l := range ls {
		s += l.Hits
	}
	return float64(s) / float64(len(ls))
}
