package irq

import (
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestIrq 是基线骨架自带的分析函数测试，必须始终保持通过。
// （原 irq_test.go 中的 TestIrq 已覆盖同一组断言，这里不再重复。）

// TestAcceptanceFourGates 主验收：正常流量（1200 中断/秒）下四项同时成立，
// 且账目两端对得上。
func TestAcceptanceFourGates(t *testing.T) {
	m := RunRemediated(1)
	if !m.CoreAcceptance() {
		t.Fatalf("正常流量四项验收应同时成立：spread=%.2f%% backlog=%d drops=%d mem=%.2fMiB",
			m.SpreadPct, m.MaxBacklog, m.BatchDrops, m.PeakMemMiB)
	}
	if got, want := m.IRQByCPU, []int{400, 400, 400}; !equalInts(got, want) {
		t.Fatalf("均衡后每核中断应为 %v，实际 %v", want, got)
	}
	if m.Imbalance != 0 {
		t.Fatalf("轮询均分后极差应为 0，实际 %d", m.Imbalance)
	}
	if m.MaxBacklog > DefMaxBacklog {
		t.Fatalf("峰值积压 %d 超过 %d", m.MaxBacklog, DefMaxBacklog)
	}
	if m.BatchDrops != 0 || m.DroppedPkts != 0 {
		t.Fatalf("不应有整批丢弃：批次 %d 包 %d", m.BatchDrops, m.DroppedPkts)
	}
	if m.PeakMemBytes > int64(DefMaxMemMB)<<20 {
		t.Fatalf("内存 %.2fMiB 超过 %dMiB", m.PeakMemMiB, DefMaxMemMB)
	}
	if !m.LedgerOK || m.ProcessedPkts != m.EmittedPkts {
		t.Fatalf("两端账目应对得上：%s；processed=%d emitted=%d",
			m.LedgerDetail, m.ProcessedPkts, m.EmittedPkts)
	}
}

// TestAcceptanceDoubledTraffic 流量翻倍（2400 中断/秒）这一异常情形下，
// 分布仍均匀，四项验收依旧同时成立。
func TestAcceptanceDoubledTraffic(t *testing.T) {
	m := RunRemediated(2)
	if got, want := m.IRQByCPU, []int{800, 800, 800}; !equalInts(got, want) {
		t.Fatalf("翻倍后每核应为 %v，实际 %v", want, got)
	}
	if m.SpreadPct >= SpreadLimitPct {
		t.Fatalf("翻倍后极差 %.2f%% 仍应低于一成", m.SpreadPct)
	}
	if !m.CoreAcceptance() {
		t.Fatalf("翻倍流量四项验收应同时成立：%+v", m)
	}
	if m.MaxBacklog > DefMaxBacklog || m.BatchDrops != 0 {
		t.Fatalf("翻倍后积压=%d 丢弃=%d，应满足门限", m.MaxBacklog, m.BatchDrops)
	}
}

// TestIncidentBaselineReproduced 旧配置必须在同一仿真里复现题面事故，
// 且明确不通过验收——保证验收门不是恒真。
func TestIncidentBaselineReproduced(t *testing.T) {
	ls := IncidentLoads()
	if Imbalance(ls) != 900 {
		t.Fatalf("题面种子极差应为 900：%d", Imbalance(ls))
	}
	if got := Overloaded(ls, 2); len(got) != 1 || got[0] != 0 {
		t.Fatalf("应只判 0 号核过载：%v", got)
	}

	b := RunIncidentBaseline()
	if !equalInts(b.IRQByCPU, []int{1000, 100, 100}) {
		t.Fatalf("事故中断向量应为 [1000 100 100]：%v", b.IRQByCPU)
	}
	if b.Imbalance != 900 || b.SpreadPct <= 10 {
		t.Fatalf("事故极差应显著超过一成：abs=%d pct=%.1f", b.Imbalance, b.SpreadPct)
	}
	if b.MaxBacklog < IncidentBacklog*95/100 {
		t.Fatalf("事故积压应在 42000 量级：%d", b.MaxBacklog)
	}
	if b.BatchDrops == 0 {
		t.Fatal("事故基线应出现整批丢弃")
	}
	if b.PeakMemBytes <= int64(DefMaxMemMB)<<20 {
		t.Fatalf("事故路径内存应超过 16MiB：%.1f", b.PeakMemMiB)
	}
	if b.CoreAcceptance() {
		t.Fatal("事故旧配置不应通过验收")
	}
	if !b.LedgerOK {
		t.Fatalf("即使有丢弃，收/弃/处理区间也应能对账：%s", b.LedgerDetail)
	}
	// 丢的批次与处理的包合计必须等于收包总量。
	if b.ProcessedPkts+b.DroppedPkts != b.EmittedPkts {
		t.Fatalf("账目不平：processed=%d dropped=%d emitted=%d",
			b.ProcessedPkts, b.DroppedPkts, b.EmittedPkts)
	}
}

// TestLongRunWindowBalance 10 秒长跑的每个秒窗口分布都不漂移、门限不反弹。
func TestLongRunWindowBalance(t *testing.T) {
	m := RunLongRun()
	if len(m.WindowIRQ) != 10 {
		t.Fatalf("应有 10 个秒窗口：%d", len(m.WindowIRQ))
	}
	ok, bad, worst := m.WindowsBalanced(SpreadLimitPct)
	if !ok {
		t.Fatalf("存在 %d 个越界窗口，最差 %.2f%%", bad, worst)
	}
	if !m.CoreAcceptance() {
		t.Fatalf("长跑四项门应持续成立：backlog=%d drops=%d mem=%.2f",
			m.MaxBacklog, m.BatchDrops, m.PeakMemMiB)
	}
}

// TestConcurrentReceiveReconciles 并发收包：多生产者/多消费者下总量与序号
// 区间两端对得上，零丢弃，分布均匀；重复多轮排除调度偶发。
func TestConcurrentReceiveReconciles(t *testing.T) {
	for round := 0; round < 5; round++ {
		c := ConcurrentReceiveCheck()
		if !c.OK {
			t.Fatalf("第 %d 轮并发对账失败：%s", round, c.Detail)
		}
		if c.ProcessedPackets != c.TotalPackets {
			t.Fatalf("第 %d 轮处理量 %d != 总量 %d", round, c.ProcessedPackets, c.TotalPackets)
		}
	}
}

// TestConcurrentReceivePacedBounded 在真实有界验收配置（16MiB 内存帽、
// 每核队列帽）下，以接近仿真节拍的限速跑多生产者/多消费者并发收包，
// 验证有界流水线在并发下零整批丢弃、账实相符、内存不越界。
// 限速只可能让生产者更慢，因此在高负载机器上也不会因调度抖动误报。
func TestConcurrentReceivePacedBounded(t *testing.T) {
	for round := 0; round < 3; round++ {
		cfg := DefaultConfig()
		p := NewPipeline(cfg)
		stop := make(chan struct{})
		var consumers sync.WaitGroup
		for cpu := 0; cpu < cfg.CPUs; cpu++ {
			consumers.Add(1)
			go func(cpu int) {
				defer consumers.Done()
				for {
					if p.Poll(cpu, 64) > 0 {
						continue
					}
					select {
					case <-stop:
						return
					default:
					}
					runtime.Gosched()
				}
			}(cpu)
		}

		const producers, perProducer, packetsPerBatch = 4, 60, 64
		var producersWG sync.WaitGroup
		for g := 0; g < producers; g++ {
			producersWG.Add(1)
			go func(g int) {
				defer producersWG.Done()
				for i := 0; i < perProducer; i++ {
					p.IngestPackets((g+i)%cfg.CPUs, packetsPerBatch, i)
					time.Sleep(200 * time.Microsecond) // 按节拍限速，入线远低于消费能力
				}
			}(g)
		}
		producersWG.Wait()
		p.DrainAll()
		close(stop)
		consumers.Wait()

		st := p.Stats()
		total := int64(producers * perProducer * packetsPerBatch)
		if st.BatchDrops != 0 || st.DroppedPackets != 0 {
			t.Fatalf("第 %d 轮有界并发出现丢弃：%d 批/%d 包", round, st.BatchDrops, st.DroppedPackets)
		}
		if int64(st.ProcessedPackets) != total || !st.LedgerOK {
			t.Fatalf("第 %d 轮账目不平：processed=%d total=%d ledger=%v %s",
				round, st.ProcessedPackets, total, st.LedgerOK, st.LedgerDetail)
		}
		if st.PeakMemBytes > int64(DefMaxMemMB)<<20 {
			t.Fatalf("第 %d 轮并发内存越界：%.2fMiB", round, float64(st.PeakMemBytes)/(1<<20))
		}
	}
}

// TestSingleNICTwoEndsMatch 单网卡单中断线：硬中断在 CPU0，RPS 分发后
// 三核软中断消费与 NIC 收包端总量/序号完全一致。
func TestSingleNICTwoEndsMatch(t *testing.T) {
	c := SingleNICCheck()
	if !c.OK {
		t.Fatalf("单网卡两端应对得上：%s", c.Detail)
	}
	if !equalInts(c.HardIRQByCPU, []int{1200, 0, 0}) {
		t.Fatalf("单中断线硬中断应全在 CPU0：%v", c.HardIRQByCPU)
	}
	if !equalInts(c.IRQByCPU, []int{400, 400, 400}) {
		t.Fatalf("RPS 后软中断批次应三核均分：%v", c.IRQByCPU)
	}
	if c.ProcessedPackets != c.TotalPackets || !c.LedgerOK {
		t.Fatalf("单网卡账目不平：processed=%d total=%d ledger=%v",
			c.ProcessedPackets, c.TotalPackets, c.LedgerOK)
	}
}

// TestAffinityPlanner 覆盖亲和规划与均衡数学的关键性质。
func TestAffinityPlanner(t *testing.T) {
	// 异构队列 LPT 装箱后恰好均衡到 400/400/400。
	sources := []IRQSource{
		{ID: 0, Rate: 300}, {ID: 1, Rate: 300},
		{ID: 2, Rate: 200}, {ID: 3, Rate: 200},
		{ID: 4, Rate: 100}, {ID: 5, Rate: 100},
	}
	plan := PlanAffinity(sources, 3)
	if len(plan) != len(sources) {
		t.Fatalf("每条源都应被绑定：plan=%v", plan)
	}
	loads := plan.Loads(sources, 3)
	if !SpreadPass(loads) {
		t.Fatalf("规划结果应均匀：%v spread=%.2f", loads, SpreadPct(loads))
	}
	if got := Overloaded(loads, 2); len(got) != 0 {
		t.Fatalf("规划后不应有核超均值 2 倍：%v", got)
	}
	// 全钉 CPU0 的旧拓扑必须不达标。
	pinAll := []Load{{CPU: 0, Hits: 1200}, {CPU: 1, Hits: 0}, {CPU: 2, Hits: 0}}
	if SpreadPass(pinAll) {
		t.Fatal("全钉单核不应通过一成门限")
	}
	// 边界：核数 <=0 返回空计划；单核算不产生极差。
	if len(PlanAffinity(sources, 0)) != 0 {
		t.Fatal("cpus=0 应返回空计划")
	}
	if r := RedistributeCounts(7, 3); !equalInts(r, []int{3, 2, 2}) {
		t.Fatalf("余数应分给靠前的核：%v", r)
	}
	if r := RedistributeCounts(0, 3); !equalInts(r, []int{0, 0, 0}) {
		t.Fatalf("零总量应全 0：%v", r)
	}
	if SpreadPct(nil) != 0 || SpreadRatio(nil) != 0 {
		t.Fatal("空集合离散度应为 0")
	}
	// RPS 哈希确定性：同流同核，且分布覆盖全部核。
	seen := map[int]bool{}
	for f := uint64(0); f < 300; f++ {
		seen[SteeringCPU(f, 3)] = true
		if SteeringCPU(f, 3) != SteeringCPU(f, 3) {
			t.Fatal("同流哈希必须确定")
		}
	}
	if len(seen) != 3 {
		t.Fatalf("哈希应覆盖三核：%v", seen)
	}
}

// TestBatchAdmissionAtCap 验证整批准入是原子的：容量不足时整批拒绝并记账，
// 已准入批次不受影响，序号区间仍可对账。
func TestBatchAdmissionAtCap(t *testing.T) {
	cfg := Config{CPUs: 1, BatchPackets: 4, PacketBytes: 1, MaxMemBytes: -1, MaxQueuePackets: 6, ServiceBPS: []int{0}}
	p := NewPipeline(cfg)
	if _, dropped := p.IngestPackets(0, 4, 0); dropped {
		t.Fatal("首批 4 包应准入（帽 6）")
	}
	if _, dropped := p.IngestPackets(0, 4, 1); !dropped {
		t.Fatal("第二批 4 包会使队列到 8>6，应整批拒绝")
	}
	if got := p.Stats(); got.PeakBacklog != 4 || got.BatchDrops != 1 || got.DroppedPackets != 4 {
		t.Fatalf("准入/丢弃计数错误：%+v", got)
	}
	p.DrainAll()
	st := p.Stats()
	if !st.LedgerOK || st.ProcessedPackets != 4 || st.DroppedPackets != 4 || st.EmittedPackets != 8 {
		t.Fatalf("原子拒绝后账目应可对账：%+v %s", st, st.LedgerDetail)
	}
}

// TestVerifyRangesPartition 直接覆盖序号区间校验的无重漏判定。
func TestVerifyRangesPartition(t *testing.T) {
	ok, _ := VerifyRanges([]SeqRange{{Start: 0, Count: 3}, {Start: 3, Count: 2}}, 5)
	if !ok {
		t.Fatal("相邻区间应覆盖 [0,5)")
	}
	if ok, _ := VerifyRanges([]SeqRange{{Start: 1, Count: 2}}, 5); ok {
		t.Fatal("缺口应判失败")
	}
	if ok, _ := VerifyRanges([]SeqRange{{Start: 0, Count: 3}, {Start: 2, Count: 2}}, 5); ok {
		t.Fatal("重叠应判失败")
	}
}

// TestRunAcceptanceReport 端到端报告必须全部门通过——cmd/irqverify 与
// 外部验收脚本运行的是同一份门逻辑。
func TestRunAcceptanceReport(t *testing.T) {
	r := RunAcceptance()
	if !r.Passed {
		var fails []string
		for _, g := range r.Gates {
			if !g.Pass {
				fails = append(fails, g.Name+": "+g.Got)
			}
		}
		t.Fatalf("端到端验收报告存在失败门：\n%s", strings.Join(fails, "\n"))
	}
	if len(r.Gates) < 12 {
		t.Fatalf("验收门数量应覆盖全部口径：%d", len(r.Gates))
	}
	// 报告里必须同时出现四项口径与两类两端对账。
	names := map[string]bool{}
	for _, g := range r.Gates {
		names[g.Name] = true
	}
	for _, want := range []string{
		"incident_baseline_reproduced",
		"concurrent_rx_two_ends_match",
		"single_nic_two_ends_match",
		"affinity_planner_balances_queues",
		"long_run_window_balance_no_drift",
	} {
		if !names[want] {
			t.Fatalf("缺少验收门 %s", want)
		}
	}
}

// BenchmarkRunRemediated 覆盖翻倍场景的整轮仿真，供 bench 与脚本抽查。
func BenchmarkRunRemediated(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = RunRemediated(2)
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
