package cstate

import (
	"sync"
	"testing"
)

// 验收场景：1200 次/秒的请求（间隔约 833µs），空闲 2 秒后要求进入最深
// 可用档。四项验收同时成立：
//  1. 唤醒总延迟不超过 10µs；
//  2. 请求零超时（期限按 200µs 计，远宽于 1200 次/秒的间隔）；
//  3. 空闲驻留功耗相对激活档下降至少一成；
//  4. 内存固定，不随运行时间增长，远低于 8MB。

const (
	testRPS          = 1200
	testReqSpacingUs = 1_000_000 / testRPS // 833µs
	testDeadlineUs   = 200
	testSchedUs      = 2 // 中断、队列与切换开销

	usPerSecond = 1_000_000
)

func testGovernor(t *testing.T) *Governor {
	t.Helper()
	cfg := DefaultConfig()
	cfg.DeadlineUs = testDeadlineUs
	cfg.AssumedSchedUs = testSchedUs
	g, err := New(cfg, StandardStates())
	if err != nil {
		t.Fatalf("建治理器失败：%v", err)
	}
	return g
}

// TestAcceptanceFourCriteria 单线程完整模拟：空闲两秒、请求突发、再空闲，
// 逐项核对四项验收。
func TestAcceptanceFourCriteria(t *testing.T) {
	g := testGovernor(t)
	states := StandardStates()

	var maxWake int
	var timeouts int
	checkWake := func(d Decision) {
		if d.WakeUs > maxWake {
			maxWake = d.WakeUs
		}
		if d.Timeout {
			timeouts++
		}
		if d.OverBudget {
			t.Fatalf("唤醒 %dµs 超出 %dµs 预算", d.WakeUs, d.BudgetUs)
		}
		if d.Exited.Name == "C6" {
			t.Fatalf("退出到了超预算的 C6")
		}
	}

	// 阶段一：空闲 2 秒，之后必须处于预算内最深档，且没选 C6 这类超预算档。
	now := int64(0)
	for now < 2*usPerSecond {
		now += usPerSecond / 10
		g.Tick(now)
	}
	snap := g.Snapshot(now)
	if snap.State.Name != "C2" {
		t.Fatalf("空闲两秒后应进入 C2（退出 6µs），实际 %s", snap.State.Name)
	}
	if _, ok := Deepest(states, 0, testSchedUs); ok {
		t.Fatal("预算为 0 时不应有可用档")
	}
	if _, ok := Deepest(states, testSchedUs-1, testSchedUs); ok {
		t.Fatal("预算小于调度开销时不应有可用档")
	}
	if got, ok := Deepest(states, DefaultBudgetUs, testSchedUs); !ok || states[got].Name != "C2" {
		t.Fatalf("预算内最深档应为 C2，实际 %v/%v", states[got].Name, ok)
	}

	// 阶段二：一秒内 1200 次请求。每次唤醒都要在上限内，且零超时。
	for i := 0; i < testRPS; i++ {
		now += testReqSpacingUs
		checkWake(g.Wake(now, testSchedUs))
	}

	// 阶段二期间请求间隔 833µs，远短于 2 秒门限，档位必须停在浅档，
	// 超时来自上一阶段深档未及时退出。此处核对突发期间的状态。
	if st := g.Snapshot(now).State; st.Name != "C1" {
		t.Fatalf("1200 次/秒的突发期间应停在浅档 C1，实际 %s", st.Name)
	}

	// 阶段三：再次空闲到临界点之后，仍要能进深档。
	now += int64(2 * usPerSecond)
	g.Tick(now)
	if st := g.Snapshot(now).State; st.Name != "C2" {
		t.Fatalf("再次空闲后应回到 C2，实际 %s", st.Name)
	}

	// 验收一：唤醒延迟不超过 10µs。
	if maxWake > DefaultBudgetUs {
		t.Fatalf("最大唤醒 %dµs 超过 %dµs", maxWake, DefaultBudgetUs)
	}
	// 验收二：请求零超时。
	if timeouts != 0 {
		t.Fatalf("出现 %d 次超时", timeouts)
	}
	// 验收三：深档相对激活档降耗至少一成。
	if sr := SavingRatio(states[0], states[2]); sr < 0.10 {
		t.Fatalf("C2 相对 C0 只降耗 %.1f%%", sr*100)
	}
	active := states[0]
	if snap.State.PowerMW*10 > active.PowerMW*9 {
		t.Fatalf("深档功耗 %dmW 未低于激活档的九成 %dmW", snap.State.PowerMW, active.PowerMW)
	}
	// 验收四：固定缓冲，逻辑上限即内存上限。
	if cap(g.ring) != DefaultConfig().SampleCap || len(g.ring) != cap(g.ring) {
		t.Fatalf("唤醒样本缓冲应固定为 %d，实际 %d/%d", DefaultConfig().SampleCap, len(g.ring), cap(g.ring))
	}
	if int64(cap(g.ring))*8 > 8<<20 {
		t.Fatal("样本缓冲超过 8MB")
	}
}

// TestIdleThresholdBothSides 临界点两侧的状态与唤醒延迟都要稳：门限前
// 停在浅档，门限起进深档；两侧连续推进不来回跳；两侧唤醒都不超预算。
func TestIdleThresholdBothSides(t *testing.T) {
	g := testGovernor(t)
	th := DefaultConfig().IdleThresholdUs

	// 门限前 1µs：反复推进仍停在浅档。
	for i := 0; i < 100; i++ {
		g.Tick(th - 1)
		if st := g.Snapshot(th - 1).State; st.Name != "C1" {
			t.Fatalf("门限前应停在 C1，实际 %s", st.Name)
		}
	}
	if snap := g.Snapshot(th - 1); snap.IdleUs != th-1 {
		t.Fatalf("门限前空闲时长应为 %d，实际 %d", th-1, snap.IdleUs)
	}
	// 门限前唤醒：延迟要退化到浅档水平。
	d := g.Wake(th-1, testSchedUs)
	if d.Exited.Name != "C1" || d.WakeUs > DefaultBudgetUs {
		t.Fatalf("门限前唤醒应在 C1 且不超预算，实际 %s/%dµs", d.Exited.Name, d.WakeUs)
	}

	// 从刚才那次唤醒重新计空闲，门限当刻与门限后 1µs：进入深档并保持。
	base := th - 1 // 上一步唤醒发生的时刻
	for _, now := range []int64{base + th, base + th + 1} {
		g.Tick(now)
		if st := g.Snapshot(now).State; st.Name != "C2" {
			t.Fatalf("门限及之后应进入 C2，实际 %s（now=%d）", st.Name, now)
		}
	}
	d = g.Wake(base+th+1, testSchedUs)
	if d.Exited.Name != "C2" || d.WakeUs > DefaultBudgetUs {
		t.Fatalf("门限后唤醒应在 C2 且不超预算，实际 %s/%dµs", d.Exited.Name, d.WakeUs)
	}
}

// TestConcurrentWakesAndIdle 并发唤醒与 2 秒空闲两端对得上：计数一致、
// 每次唤醒都不超预算、并发结束后档位回到浅档；空闲临界点两侧在并发
// 下仍然稳定。
func TestConcurrentWakesAndIdle(t *testing.T) {
	g := testGovernor(t)
	th := DefaultConfig().IdleThresholdUs

	// 先空闲到门限后，全部 goroutine 都从同一个深档时刻开始唤醒。
	g.Tick(th)
	if st := g.Snapshot(th).State; st.Name != "C2" {
		t.Fatalf("空闲到门限后应进入 C2，实际 %s", st.Name)
	}

	const n = 64
	var wg sync.WaitGroup
	decisions := make([]Decision, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			decisions[i] = g.Wake(th, testSchedUs)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, d := range decisions {
		if d.WakeUs > DefaultBudgetUs || d.OverBudget || d.Timeout {
			t.Fatalf("并发唤醒 #%d 延迟 %dµs 超预算/超时", i, d.WakeUs)
		}
		if d.Next.Name != "C1" || d.Next.ExitLatency > 2 {
			t.Fatalf("并发唤醒后应回到浅档，实际 %s", d.Next.Name)
		}
	}
	// 并发唤醒全部计入，且每次都是独立决策。
	snap := g.Snapshot(th)
	if snap.Decisions != n {
		t.Fatalf("决策计数应为 %d，实际 %d", n, snap.Decisions)
	}
	if snap.Breaches != 0 || snap.Timeouts != 0 {
		t.Fatalf("预算违约 %d、超时 %d 都应为 0", snap.Breaches, snap.Timeouts)
	}

	// 并发唤醒结束后再空闲两秒，两端（临界点前后）都要稳定。
	g.Tick(th + 1)
	if st := g.Snapshot(th + 1).State; st.Name != "C1" {
		t.Fatalf("刚唤醒后不应立即进深档，实际 %s", st.Name)
	}
	g.Tick(th + 1 + th)
	if st := g.Snapshot(th + 1 + th).State; st.Name != "C2" {
		t.Fatalf("并发之后空闲两秒应进入 C2，实际 %s", st.Name)
	}
}

// TestBoundedMemory 稳态下每次推进与唤醒都不分配内存，运行期间内存不随
// 时间增长。
func TestBoundedMemory(t *testing.T) {
	g := testGovernor(t)
	now := int64(0)
	if allocs := testing.AllocsPerRun(1000, func() {
		now += 1000
		g.Tick(now)
	}); allocs != 0 {
		t.Fatalf("Tick 每次分配 %.1f 次，应为 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		now += 1000
		g.Wake(now, testSchedUs)
	}); allocs != 0 {
		t.Fatalf("Wake 每次分配 %.1f 次，应为 0", allocs)
	}
}

// TestNeverExceedsBudget 对一组预算与调度开销组合，选出的档位永远满足
// 退出延迟加调度开销不超过预算，且不会选到 C6。
func TestNeverExceedsBudget(t *testing.T) {
	states := StandardStates()
	for budget := 0; budget <= 400; budget += 4 {
		for sched := 0; sched <= 60; sched += 3 {
			i, ok := Deepest(states, budget, sched)
			if !ok {
				continue
			}
			if WakeLatency(states[i], sched) > budget {
				t.Fatalf("预算 %d、调度 %d 选到 %s，唤醒 %dµs 超预算",
					budget, sched, states[i].Name, WakeLatency(states[i], sched))
			}
			if states[i].Name == "C6" && budget < 300+sched {
				t.Fatalf("预算 %d、调度 %d 不应选 C6", budget, sched)
			}
		}
	}
}

// TestWakeMonotonicInput 早于上次唤醒的时间被按同时刻处理，空闲时长不会
// 变负，档位不会因此被误选为深档。
func TestWakeMonotonicInput(t *testing.T) {
	g := testGovernor(t)
	g.Tick(DefaultConfig().IdleThresholdUs) // 进深档
	d := g.Wake(1_000_000, testSchedUs)     // 时间早于已推进的空闲时长
	if d.Exited.Name != "C2" {
		t.Fatalf("应退出深档 C2，实际 %s", d.Exited.Name)
	}
	if d.WakeUs > DefaultBudgetUs {
		t.Fatalf("延迟 %dµs 超预算", d.WakeUs)
	}
	if snap := g.Snapshot(1_000_000); snap.IdleUs != 0 {
		t.Fatalf("乱序唤醒后空闲时长不应为负，实际 %d", snap.IdleUs)
	}
	if st := g.Snapshot(1_000_000).State; st.Name != "C1" {
		t.Fatalf("唤醒后应回浅档，实际 %s", st.Name)
	}
}
