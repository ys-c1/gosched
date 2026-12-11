package freq

import (
	"sync"
	"testing"
)

// 题面事故的最小复现：95% 高压从 t=0 开始，第一个采样窗口结束（t=10ms）
// 调速器就必须把核从 800 拉到 3000，端到端 10ms，远小于 50ms 预算。
func TestIncidentRampFrom800To3000(t *testing.T) {
	g := New(Config{})
	// 负载在 t=0 拉满；采样点是每个 10ms 窗口的结束时刻。
	if got := g.Update(10, 95); got != 3000 {
		t.Fatalf("首个高压采样应直达 3000MHz，实际 %d（idx=%d）", got, g.Index())
	}
	if g.Freq() != 3000 || g.Index() != 2 {
		t.Fatalf("频率/档位不对：freq=%d idx=%d", g.Freq(), g.Index())
	}
	st := g.Stats()
	if st.StuckRecoveries != 1 || st.Upshifts != 1 {
		t.Fatalf("应记录一次卡死自愈升档：%+v", st)
	}
	// 曲线口径的端到端时延 = 到顶时刻 - 负载起点 0。
	if latency := g.History()[0].AtMS - 0; latency > LatencyBudgetMS {
		t.Fatalf("升频耗时 %dms 超过 %dms 预算", latency, LatencyBudgetMS)
	}
}

// 80% 利用率端点：标准三档表下应稳定在 2000MHz；边界判定用严格 >80，
// 恰为 80 不得被判为降频过度。
func TestBoundary80Endpoint(t *testing.T) {
	ls := DefaultLevels
	if Pick(ls, 80) != 1 || ls[Pick(ls, 80)].MHz != 2000 {
		t.Fatalf("util=80 应选 2000 档，Pick=%d", Pick(ls, 80))
	}
	if Dropped(ls, 1, 80) {
		t.Fatal("util 恰为 80、当前 2000 档不应判降频过度")
	}
	if Dropped(ls, 0, 80) {
		t.Fatal("util 恰为 80 时严格边界不应触发 Dropped")
	}

	g := New(Config{})
	for i := 0; i < 200; i++ { // 2 秒，10ms 一拍
		g.Tick(80)
	}
	if g.Freq() != 2000 {
		t.Fatalf("80%% 稳态应停在 2000MHz，实际 %d（slow=%d）", g.Freq(), g.SlowUtil())
	}
	if st := g.Stats(); st.Downshifts != 0 || st.FalseDrops != 0 {
		t.Fatalf("80%% 端点不应降档：%+v", st)
	}

	// 81% 且仍停在 800 档：Dropped 命中，立即脱离最低档（到 2000，
	// 因为顶档进入阈值是 90）。
	g2 := New(Config{})
	if got := g2.Update(10, 81); got != 2000 {
		t.Fatalf("81%% + 800 档应自愈到 2000，实际 %d", got)
	}
	if g2.Stats().StuckRecoveries != 1 {
		t.Fatal("应记录卡死自愈")
	}
}

// 高压下夹杂调度空洞/抖动：10 分钟轨迹零降档、零误降，终态 3000。
func TestHighPressureWithDipsNoDrop(t *testing.T) {
	sum := runIncidentTenMinutes(AcceptanceConfig{})
	if sum.FinalMHz != 3000 {
		t.Fatalf("10 分钟事故轨迹终态应为 3000，实际 %d", sum.FinalMHz)
	}
	if sum.Downshifts != 0 {
		t.Fatalf("纯高压轨迹不应有任何降档，Downshifts=%d", sum.Downshifts)
	}
	if sum.FalseDrops != 0 || sum.AuditFalseDrops != 0 {
		t.Fatalf("误降频必须为零：gov=%d audit=%d", sum.FalseDrops, sum.AuditFalseDrops)
	}
	if sum.MaxE2ELatencyMS > LatencyBudgetMS {
		t.Fatalf("最大升频时延 %dms 超预算", sum.MaxE2ELatencyMS)
	}
	if sum.Ticks != 60000 {
		t.Fatalf("10 分钟@10ms 应为 60000 拍，实际 %d", sum.Ticks)
	}
}

// 真空闲时降档路径必须真实工作：3000→2000→800 每次一档、经过驻留；
// 重新满载后快速回顶，且全程误降为零。这保证「不降频」是高压策略而非
// 无脑锁高频。
func TestGenuineIdleDownshiftsOrderlyAndRecover(t *testing.T) {
	g := New(Config{})
	g.Update(10, 95) // 到 3000
	for k := int64(1); k <= 500; k++ {
		g.Update(10+k*10, 5) // 5 秒真空闲
	}
	st := g.Stats()
	if g.Freq() != 800 {
		t.Fatalf("持续空闲应回到 800，实际 %d", g.Freq())
	}
	if st.Downshifts != 2 {
		t.Fatalf("应逐档降两次（3000→2000→800），实际 %d", st.Downshifts)
	}
	if st.FalseDrops != 0 {
		t.Fatalf("真实空闲降档不算误降，但审计计数异常：%d", st.FalseDrops)
	}
	// 重新满载：首个高压采样经卡死自愈直达 3000。
	for k := int64(1); k <= 10; k++ {
		g.Update(5010+k*10, 95)
	}
	if g.Freq() != 3000 {
		t.Fatalf("恢复满载应回到 3000，实际 %d", g.Freq())
	}
	if g.Stats().FalseDrops != 0 {
		t.Fatal("恢复阶段不应产生误降")
	}
}

// 对抗轨迹：掉样尖峰、150ms 深洞、80 边界抖动、真实空闲循环三轮，
// 误降频（Governor 口径 + 曲线审计口径）必须双零。
func TestAdversarialZeroFalseDrops(t *testing.T) {
	sum, _ := runAdversarial(AcceptanceConfig{})
	if sum.FalseDrops != 0 || sum.AuditFalseDrops != 0 {
		t.Fatalf("对抗轨迹误降非零：gov=%d audit=%d（审计降档事件 %d 次）",
			sum.FalseDrops, sum.AuditFalseDrops, sum.AuditDrops)
	}
	if sum.FinalMHz != 3000 {
		t.Fatalf("对抗循环结束应回到 3000，实际 %d", sum.FinalMHz)
	}
	// 三轮真实空闲各降两档 = 6 次正常降档。
	if sum.Downshifts != 6 {
		t.Fatalf("三轮真空闲应产生 6 次逐档降档，实际 %d", sum.Downshifts)
	}
	if sum.MaxE2ELatencyMS > LatencyBudgetMS {
		t.Fatalf("对抗轨迹升频时延 %dms 超预算", sum.MaxE2ELatencyMS)
	}
}

// 确认拍数与时延预算的关系：UpConfirm=5 时保守 e2e 上界恰为 50ms；
// UpConfirm=6 即 60ms，超出题面预算——参数约束由此被测试钉住。
func TestLatencyBudgetConfirmationBoundary(t *testing.T) {
	g := New(Config{TickMS: 10, UpConfirm: 5})
	for k := int64(1); k <= 5; k++ {
		g.Update(k*10, 70) // 五拍确认后 800→2000
	}
	if g.Freq() != 2000 {
		t.Fatalf("前置档位准备失败：freq=%d", g.Freq())
	}
	for k := int64(1); k <= 5; k++ {
		g.Update(1000+k*10, 95) // 2000→3000 五拍确认
	}
	if g.Freq() != 3000 {
		t.Fatalf("五拍确认后应到 3000，实际 %d", g.Freq())
	}
	e2e := g.Stats().MaxUpDelayMS + 10
	if e2e > LatencyBudgetMS {
		t.Fatalf("UpConfirm=5 的保守 e2e=%dms 超 50ms", e2e)
	}

	g2 := New(Config{TickMS: 10, UpConfirm: 6})
	for k := int64(1); k <= 6; k++ {
		g2.Update(k*10, 70)
	}
	for k := int64(1); k <= 6; k++ {
		g2.Update(1000+k*10, 95)
	}
	if e2e6 := g2.Stats().MaxUpDelayMS + 10; e2e6 <= LatencyBudgetMS {
		t.Fatalf("UpConfirm=6 的 e2e=%dms 不应被允许满足 50ms 预算", e2e6)
	}
}

// 并发负载端点：8 核 Cluster 各跑 95% 并发负载（含抖动与单核掉样），
// 所有核都必须到 3000，集群误降为零。
func TestConcurrentClusterEndpoint(t *testing.T) {
	ep, cl := runConcurrent(AcceptanceConfig{})
	if !ep.Pass {
		t.Fatalf("并发端点未通过：%s | %s", ep.Detail, ep.Scenario)
	}
	for i, f := range cl.Freqs() {
		if f != 3000 {
			t.Fatalf("核 %d 频率=%d，应为 3000", i, f)
		}
	}
	for i, st := range cl.StatsAll() {
		if st.FalseDrops != 0 {
			t.Fatalf("核 %d 误降=%d", i, st.FalseDrops)
		}
	}
	if mem := cl.MemoryBytes(); mem >= MemoryBudgetBytes {
		t.Fatalf("8 核集群内存 %d 超过 8MB 预算", mem)
	}
}

// 真实 goroutine 并发喂 Meter：race 检测器下验证并发安全与计数正确。
func TestConcurrentMeterUnderRace(t *testing.T) {
	m := &Meter{}
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				m.Add(8, 10) // 每个观测 80% 忙
			}
		}(w)
	}
	wg.Wait()
	// 32*200 次 × (8/10)：累计利用率应约 80%（四舍五入）。
	if u := m.Util(); u != 80 {
		t.Fatalf("并发累加后利用率应为 80，实际 %d", u)
	}
	if u := m.Take(); u != 80 {
		t.Fatalf("Take 利用率应为 80，实际 %d", u)
	}
	if u := m.Util(); u != 0 {
		t.Fatalf("Take 清零后应为 0，实际 %d", u)
	}
}

// 审计器必须能独立抓出高压回落与矛盾回落，且对干净曲线不误报。
func TestAuditCurveFalseDropDetection(t *testing.T) {
	bad := []CurvePoint{
		{AtMS: 0, MHz: 800, Util: 0},
		{AtMS: 10, MHz: 3000, Util: 95},
		{AtMS: 20, MHz: 2000, Util: 92}, // 高压下回落 → 误降
		{AtMS: 30, MHz: 3000, Util: 95}, // 很快又升回（矛盾）
	}
	a := AuditCurve(bad, DefaultLevels)
	if a.FalseDrops < 1 || a.HighPressureDrops != 1 {
		t.Fatalf("应审计出高压误降：%+v", a)
	}
	good := []CurvePoint{
		{AtMS: 0, MHz: 3000, Util: 95},
		{AtMS: 100, MHz: 3000, Util: 70},
		{AtMS: 200, MHz: 3000, Util: 55},
		{AtMS: 300, MHz: 2000, Util: 40}, // 真实空闲降档（相邻采样均不高压）
		{AtMS: 400, MHz: 2000, Util: 10},
		{AtMS: 500, MHz: 800, Util: 5},
	}
	ag := AuditCurve(good, DefaultLevels)
	if ag.FalseDrops != 0 || ag.DropCount != 2 {
		t.Fatalf("真实空闲降档不应判误降：%+v", ag)
	}
}

// 四项验收 + 两端点 + 10 小时浸泡的总闸门。
func TestAcceptanceAllFourGates(t *testing.T) {
	rep := RunAcceptance(AcceptanceConfig{})
	for _, g := range rep.Gates {
		t.Logf("闸门 %-28s pass=%-5v measured=%.0f%s limit=%.0f | %s",
			g.ID, g.Pass, g.Measured, g.Unit, g.Limit, g.Evidence)
		if !g.Pass {
			t.Errorf("验收闸门失败：%s（%s）", g.ID, g.Evidence)
		}
	}
	if !rep.Concurrent.Pass {
		t.Errorf("并发端点失败：%s", rep.Concurrent.Detail)
	}
	if !rep.Boundary80.Pass {
		t.Errorf("80%% 端点失败：%s", rep.Boundary80.Detail)
	}
	soak := rep.Soak10H
	if soak.Ticks != 3_600_000 || soak.DurationMS != 36_000_000 {
		t.Fatalf("10 小时浸泡刻度不对：ticks=%d duration=%d", soak.Ticks, soak.DurationMS)
	}
	if soak.FinalMHz != 3000 || soak.Downshifts != 0 || soak.FalseDrops != 0 {
		t.Fatalf("10h 曲线回落/计数异常：final=%d down=%d false=%d",
			soak.FinalMHz, soak.Downshifts, soak.FalseDrops)
	}
	if len(rep.SoakCurve) < 3600 {
		t.Fatalf("浸泡曲线采样点过少：%d", len(rep.SoakCurve))
	}
	// 曲线级口径：首个 3000MHz 点必须在 50ms 内，且此后曲线不回落。
	firstMaxAt := int64(-1)
	for _, p := range rep.SoakCurve {
		if p.MHz == 3000 {
			firstMaxAt = p.AtMS
			break
		}
	}
	if firstMaxAt < 0 || firstMaxAt > LatencyBudgetMS {
		t.Fatalf("10h 曲线首次到顶时刻=%dms，超出 %dms 预算", firstMaxAt, LatencyBudgetMS)
	}
	for _, p := range rep.SoakCurve {
		if p.AtMS >= firstMaxAt && p.MHz < 3000 {
			t.Fatalf("10h 曲线在 %dms 回落到 %dMHz", p.AtMS, p.MHz)
		}
	}
	if rep.MaxLatencyMS > LatencyBudgetMS {
		t.Errorf("最大升频时延 %dms 超预算", rep.MaxLatencyMS)
	}
	if rep.ClusterMemoryBytes >= MemoryBudgetBytes {
		t.Errorf("集群内存 %d 超 8MB", rep.ClusterMemoryBytes)
	}
	if !rep.OK {
		t.Fatal("RunAcceptance 汇总 OK 应为 true")
	}
}

// 单拍决策开销基准：360 万拍 10h 浸泡在普通机器上应是亚秒级~秒级。
func BenchmarkGovernorTick(b *testing.B) {
	g := New(Config{})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g.Tick(95)
	}
}
