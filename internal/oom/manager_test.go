package oom

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gosched/internal/model"
)

// 事故拓扑：100MB 的小进程评分最高，900MB 的进程评分次之，系统缺 900MB。
// 旧逻辑按评分只杀 100MB，仍缺 900MB，于是又连杀两个。
func accidentProcs() []Proc {
	return []Proc{
		{PID: 101, RSSMB: 100, Score: 100},
		{PID: 102, RSSMB: 600, Score: 90},
		{PID: 103, RSSMB: 400, Score: 80},
		{PID: 104, RSSMB: 300, Score: 10},
	}
}

func TestSelectSingleCanCoverPrefersScore(t *testing.T) {
	// 缺口 100MB：900MB 与 100MB 都能单杀覆盖，选评分最高的 101（100MB）。
	plan := Select(accidentProcs(), 100)
	if !plan.Feasible || len(plan.Victims) != 1 || plan.Victims[0].PID != 101 {
		t.Fatalf("单杀够用时应按评分命中 101：%+v", plan)
	}
	if plan.FreedMB != 100 {
		t.Fatalf("回收量应为 100：%d", plan.FreedMB)
	}
}

func TestSelectAvoidsChainKillAtAccidentDeficit(t *testing.T) {
	// 缺 1000MB：100MB 的小进程杀完仍不够，最少集合是 600+400。
	plan := Select(accidentProcs(), 1000)
	if !plan.Feasible || len(plan.Victims) != 2 || plan.Victims[0].PID != 102 || plan.Victims[1].PID != 103 {
		t.Fatalf("缺 1000 时应杀 102+103，而不是把小进程算进去：%+v", plan)
	}
	if plan.FreedMB < 1000 {
		t.Fatalf("回收量必须覆盖缺口：%d", plan.FreedMB)
	}
}

func TestSelectMultiMinimalThenScore(t *testing.T) {
	ps := []Proc{
		{PID: 1, RSSMB: 400, Score: 90},
		{PID: 2, RSSMB: 400, Score: 80},
		{PID: 3, RSSMB: 200, Score: 70},
	}
	// 缺 650：没有一个能单杀覆盖，最少要两个；按大小取 400+400。
	plan := Select(ps, 650)
	if !plan.Feasible || len(plan.Victims) != 2 {
		t.Fatalf("应恰好两个受害者：%+v", plan)
	}
	if plan.Victims[0].PID != 1 || plan.Victims[1].PID != 2 {
		t.Fatalf("两个 400 且评分高者在前：%+v", plan.Victims)
	}
	if plan.FreedMB != 800 {
		t.Fatalf("回收量应为 800：%d", plan.FreedMB)
	}
}

func TestSelectInfeasibleKillsNobody(t *testing.T) {
	plan := Select(accidentProcs(), 5000)
	if plan.Feasible || len(plan.Victims) != 0 {
		t.Fatalf("回收不足时不应产生受害者：%+v", plan)
	}
	if plan.Reason != ReasonInfeasible {
		t.Fatalf("原因应为不可行：%s", plan.Reason)
	}
}

func TestSelectSkipsProtectedAndZero(t *testing.T) {
	ps := []Proc{
		{PID: 1, RSSMB: 5000, Score: 0},
		{PID: 2, RSSMB: 5000, Score: -1},
		{PID: 3, RSSMB: 0, Score: 50},
		{PID: 4, RSSMB: 5000, Score: -20},
	}
	if plan := Select(ps, 100); plan.Feasible || len(plan.Victims) != 0 {
		t.Fatalf("不可杀进程不得入选：%+v", plan)
	}
	// 有可杀进程时，评分非正的进程也不能被选中。
	ps = append(ps, Proc{PID: 5, RSSMB: 200, Score: 1})
	plan := Select(ps, 100)
	if !plan.Feasible || plan.Victims[0].PID != 5 {
		t.Fatalf("应选唯一可杀的 5：%+v", plan)
	}
}

func TestSelectNoDeficit(t *testing.T) {
	for _, d := range []int{0, -1} {
		plan := Select(accidentProcs(), d)
		if !plan.Feasible || len(plan.Victims) != 0 {
			t.Fatalf("缺口 %d 不应杀进程：%+v", d, plan)
		}
	}
}

func TestSelectDeterministicUnderShuffle(t *testing.T) {
	base := []Proc{
		{PID: 10, RSSMB: 300, Score: 40},
		{PID: 11, RSSMB: 300, Score: 40},
		{PID: 12, RSSMB: 300, Score: 40},
		{PID: 13, RSSMB: 100, Score: 90},
	}
	want := Select(base, 700)
	if !want.Feasible || len(want.Victims) != 3 {
		t.Fatalf("应需三个 300：%+v", want)
	}
	// 所有排列都应给出同一组 PID（评分与大小全同，按 PID 升序兜底）。
	perms := [][]int{
		{3, 2, 1, 0}, {1, 3, 0, 2}, {2, 0, 3, 1}, {0, 2, 1, 3},
	}
	for _, perm := range perms {
		shuffled := make([]Proc, 0, len(base))
		for _, i := range perm {
			shuffled = append(shuffled, base[i])
		}
		got := Select(shuffled, 700)
		if !got.Feasible || len(got.Victims) != len(want.Victims) {
			t.Fatalf("排列 %v 结果不稳定：%+v", perm, got)
		}
		for i := range got.Victims {
			if got.Victims[i].PID != want.Victims[i].PID {
				t.Fatalf("排列 %v 命中顺序漂移：%v vs %v", perm, pids(got.Victims), pids(want.Victims))
			}
		}
	}
}

func TestSelectDoesNotMutateInput(t *testing.T) {
	ps := accidentProcs()
	before := append([]Proc(nil), ps...)
	_ = Select(ps, 900)
	for i := range ps {
		if ps[i] != before[i] {
			t.Fatalf("Select 修改了入参：%v", ps)
		}
	}
}

func TestVictimScoreOnly(t *testing.T) {
	ps := []Proc{{PID: 3, RSSMB: 100, Score: 5}, {PID: 2, RSSMB: 200, Score: 5}, {PID: 1, RSSMB: 200, Score: 9}}
	i, ok := Victim(ps)
	if !ok || ps[i].PID != 1 {
		t.Fatalf("应选评分最高的 1：%v", ps[i])
	}
	// 同分时与骨架原实现一致：保留先出现者。
	tie := []Proc{{PID: 3, Score: 5}, {PID: 2, Score: 5}}
	if i, ok := Victim(tie); !ok || tie[i].PID != 3 {
		t.Fatalf("同分应保留先出现者：%v", tie[i])
	}
	if _, ok := Victim(nil); ok {
		t.Fatal("空集合应返回 false")
	}
}

func pids(ps []Proc) []int {
	out := make([]int, len(ps))
	for i, p := range ps {
		out[i] = p.PID
	}
	return out
}

func mustManager(t *testing.T, total int) *Manager {
	t.Helper()
	m, err := NewManager(total)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestManagerReclaimOnceNotChain(t *testing.T) {
	// 进程登记即计入已用（合计 1400）；总内存另留 1200 便于制造缺口。
	m := mustManager(t, 2600)
	for _, p := range accidentProcs() {
		if err := m.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	if !m.Allocate(900) {
		t.Fatal("初始分配应成功")
	}
	// 已用 1400+900，可用 300；申请 1300 产生 1000 缺口，一次回收补足。
	ok, plan := m.AllocateOrReclaim(1300)
	if !ok {
		t.Fatalf("回收后应能完成分配：%+v", plan)
	}
	if len(plan.Victims) != 2 || plan.Victims[0].PID != 102 || plan.Victims[1].PID != 103 {
		t.Fatalf("应一次杀掉够用的两个大进程：%+v", plan)
	}
	if st := m.Stats(); st.Kills != 2 {
		t.Fatalf("杀灭数应等于受害者数：%d", st.Kills)
	}
	// 登记 1400 + 分配 900 = 2300；杀 600+400 后 used=1300，再分配 1300，
	// 总额度 2600 恰好用满。
	if m.Available() != 0 || m.Used() != 2600 {
		t.Fatalf("账本不平：used=%d avail=%d", m.Used(), m.Available())
	}
}

func TestManagerInfeasibleKeepsAccounting(t *testing.T) {
	m := mustManager(t, 1100)
	for _, p := range []Proc{{PID: 1, RSSMB: 100, Score: 9}} {
		if err := m.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	if !m.Allocate(950) {
		t.Fatal("初始分配应成功")
	}
	before := m.Used()
	ok, plan := m.AllocateOrReclaim(400)
	if ok || plan.Feasible {
		t.Fatalf("回收不足不应成功：%+v", plan)
	}
	if len(plan.Victims) != 0 || m.Used() != before || m.Available() != 50 {
		t.Fatalf("不可行时不得误杀或改账：plan=%+v used=%d avail=%d", plan, m.Used(), m.Available())
	}
	if st := m.Stats(); st.Kills != 0 {
		t.Fatalf("不应发生杀灭：%d", st.Kills)
	}
}

func TestManagerZeroAvailableRejectsEveryAllocation(t *testing.T) {
	m := mustManager(t, 128)
	if !m.Allocate(128) {
		t.Fatal("填满应成功")
	}
	if m.Available() != 0 {
		t.Fatalf("可用应为 0：%d", m.Available())
	}
	for _, n := range []int{1, 2, 128, 1 << 20} {
		if m.Allocate(n) {
			t.Fatalf("可用为 0 时 %d 应失败", n)
		}
		if m.Available() != 0 {
			t.Fatalf("失败分配不得透支：%d", m.Available())
		}
	}
	for _, n := range []int{0, -1} {
		if m.Allocate(n) {
			t.Fatalf("非法分配 %d 应失败", n)
		}
	}
}

func TestManagerRegisterValidation(t *testing.T) {
	m := mustManager(t, 1000)
	if err := m.Register(Proc{PID: 0}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("PID 非法应报错：%v", err)
	}
	if err := m.Register(Proc{PID: 1, RSSMB: 10}); err != nil {
		t.Fatal(err)
	}
	if err := m.Register(Proc{PID: 1, RSSMB: 20}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("PID 重复应报冲突：%v", err)
	}
	if _, err := NewManager(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("总内存非法应报错：%v", err)
	}
}

// 登记即记账：进程持有内存体现在 Used 里；放不下时拒绝登记且不记账。
func TestManagerRegisterChargesRSS(t *testing.T) {
	m := mustManager(t, 1000)
	if err := m.Register(Proc{PID: 1, RSSMB: 600, Score: 10}); err != nil {
		t.Fatal(err)
	}
	if m.Used() != 600 || m.Available() != 400 {
		t.Fatalf("登记应计入已用：used=%d avail=%d", m.Used(), m.Available())
	}
	if err := m.Register(Proc{PID: 2, RSSMB: 500, Score: 10}); !errors.Is(err, model.ErrFull) {
		t.Fatalf("放不下应报 ErrFull：%v", err)
	}
	if m.Used() != 600 || len(m.Processes()) != 1 {
		t.Fatalf("拒绝登记不得改账：used=%d procs=%v", m.Used(), m.Processes())
	}
}

// 并发分配：总成功量恰好等于总内存，从未超卖。
func TestManagerConcurrentAllocateNeverOversells(t *testing.T) {
	const total, workers, each = 1000, 64, 37
	m := mustManager(t, total)
	var wg sync.WaitGroup
	var mu sync.Mutex
	granted := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				if m.Allocate(3) {
					mu.Lock()
					granted += 3
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if granted != 999 && granted != 1000 {
		// 3 的倍数，最多 999。
		t.Fatalf("成功量异常：%d", granted)
	}
	if granted > total {
		t.Fatalf("超卖：granted=%d total=%d", granted, total)
	}
	if m.Used() != granted || m.Available() != total-granted {
		t.Fatalf("账本不平：used=%d granted=%d avail=%d", m.Used(), granted, m.Available())
	}
}

// 并发分配与可用内存为零两端：满账后并发分配全部失败，且无负数可用。
func TestManagerConcurrentAtZeroAvailable(t *testing.T) {
	m := mustManager(t, 64)
	if !m.Allocate(64) {
		t.Fatal("填满应成功")
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if m.Allocate(1) {
					mu.Lock()
					successes++
					mu.Unlock()
				}
				if m.Available() < 0 {
					t.Errorf("可用内存不应为负: %d", m.Available())
				}
			}
		}()
	}
	wg.Wait()
	if successes != 0 || m.Available() != 0 || m.Used() != 64 {
		t.Fatalf("满账后不应再分配：succ=%d used=%d avail=%d", successes, m.Used(), m.Available())
	}
}

// 并发回收：每个分配或回收后账本恒等式成立，且杀灭计数与即回收量一致。
func TestManagerConcurrentReclaimAccounting(t *testing.T) {
	m := mustManager(t, 3072)
	for pid := 1; pid <= 64; pid++ {
		if err := m.Register(Proc{PID: pid, RSSMB: 32, Score: pid}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				m.AllocateOrReclaim(48)
				m.Release(16)
			}
		}(i)
	}
	wg.Wait()
	used, avail := m.Used(), m.Available()
	if used < 0 || avail < 0 || used+avail != 3072 {
		t.Fatalf("账本恒等式破坏：used=%d avail=%d", used, avail)
	}
	st := m.Stats()
	// 只有分配失败时才会触发回收；统计只需自洽：每次杀灭都有回收记账。
	if st.Kills < 0 || st.FreedMB < 0 || st.Reclaims < 0 || st.Reclaims > 16*50 {
		t.Fatalf("计数异常：%+v", st)
	}
	if st.FreedMB != st.Kills*32 {
		t.Fatalf("回收量与杀灭数不一致：kills=%d freed=%d", st.Kills, st.FreedMB)
	}
	if st.Kills > 64 {
		t.Fatalf("杀灭数超出登记数：%d", st.Kills)
	}
}

// 恢复时延：单次回收在 1 秒预算内（真实墙钟）。
func TestManagerReclaimWithinOneSecond(t *testing.T) {
	m := mustManager(t, 1<<20)
	// 进程已占 1000*256MB = 256GiB，另留 2GiB 供分配。
	for pid := 1; pid <= 1000; pid++ {
		if err := m.Register(Proc{PID: pid, RSSMB: 256, Score: pid}); err != nil {
			t.Fatal(err)
		}
	}
	if !m.Allocate(1 << 19) {
		t.Fatal("初始分配应成功")
	}
	// 已用 256000+524288MB，可用 268288MB；申请 500000MB 超出可用额度，
	// 但缺口 233472MB 小于全部可回收量 256000MB，必须回收后才能成功。
	start := time.Now()
	ok, plan := m.AllocateOrReclaim(500_000)
	elapsed := time.Since(start)
	if !ok {
		t.Fatalf("应能回收后分配：%+v", plan)
	}
	if len(plan.Victims) == 0 {
		t.Fatal("应产生受害者")
	}
	if elapsed > time.Second {
		t.Fatalf("恢复耗时 %v 超出 1 秒预算", elapsed)
	}
}

// 触底反复：同一输入重复回收，结果稳定、不漂移。
func TestManagerRepeatedBottomStable(t *testing.T) {
	for round := 0; round < 10; round++ {
		m := mustManager(t, 2600)
		for _, p := range accidentProcs() {
			if err := m.Register(p); err != nil {
				t.Fatal(err)
			}
		}
		if !m.Allocate(900) {
			t.Fatal("初始分配应成功")
		}
		ok, plan := m.AllocateOrReclaim(1300)
		if !ok || len(plan.Victims) != 2 || plan.Victims[0].PID != 102 || plan.Victims[1].PID != 103 {
			t.Fatalf("第 %d 轮结果漂移：%+v", round, plan)
		}
	}
}

func ExampleSelect() {
	plan := Select([]Proc{
		{PID: 101, RSSMB: 100, Score: 100},
		{PID: 102, RSSMB: 900, Score: 50},
	}, 900)
	fmt.Println(len(plan.Victims), plan.Victims[0].PID, plan.FreedMB)
	// Output: 1 102 900
}

// 回收只移除受害者，账本与统计与受害者集合严格一致。
func TestManagerReclaimRemovesExactlyVictims(t *testing.T) {
	m := mustManager(t, 2600)
	for _, p := range accidentProcs() {
		if err := m.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	if !m.Allocate(900) {
		t.Fatal("初始分配应成功")
	}
	plan := m.Reclaim(1000)
	if !plan.Feasible || len(plan.Victims) == 0 {
		t.Fatalf("应给出可行计划：%+v", plan)
	}
	killed := map[int]bool{}
	sum := 0
	for _, v := range plan.Victims {
		killed[v.PID] = true
		sum += v.RSSMB
	}
	if plan.FreedMB != sum {
		t.Fatalf("计划回收量应等于受害者 RSS 之和：%d vs %d", plan.FreedMB, sum)
	}
	left := m.Processes()
	if len(left) != len(accidentProcs())-len(plan.Victims) {
		t.Fatalf("剩余进程数不对：%v", left)
	}
	for _, p := range left {
		if killed[p.PID] {
			t.Fatalf("受害者仍在账本：%d", p.PID)
		}
	}
	st := m.Stats()
	if st.Kills != len(plan.Victims) || st.FreedMB != sum {
		t.Fatalf("统计与受害者不一致：%+v kills=%d", st, len(plan.Victims))
	}
	if m.Used() != 1400+900-sum {
		t.Fatalf("账本未扣除回收量：used=%d", m.Used())
	}
}

// 无可杀进程时分配失败且不产生任何杀灭。
func TestManagerNoCandidates(t *testing.T) {
	m := mustManager(t, 100)
	if !m.Allocate(90) {
		t.Fatal("初始分配应成功")
	}
	ok, plan := m.AllocateOrReclaim(50)
	if ok || plan.Feasible || len(plan.Victims) != 0 {
		t.Fatalf("无候选不应成功：%+v", plan)
	}
	if m.Used() != 90 || m.Available() != 10 || m.Stats().Kills != 0 {
		t.Fatalf("账本被改动：used=%d avail=%d", m.Used(), m.Available())
	}
}
