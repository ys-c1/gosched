package oom

import (
	"sync"
	"sync/atomic"
	"testing"
)

// 旧逻辑：只按评分挑一个，不管这一刀够不够。
func legacyPick(ps []Proc) (Proc, bool) {
	best := -1
	for i, p := range ps {
		if best < 0 || p.Score > ps[best].Score {
			best = i
		}
	}
	if best < 0 {
		return Proc{}, false
	}
	return ps[best], true
}

// 事故基线：缺 900MB 时旧逻辑按评分先杀 100MB，仍不济，再连杀两个。
func TestIncidentLegacyChainsThreeKills(t *testing.T) {
	procs := accidentProcs()
	deficit := 1000
	freed, kills := 0, 0
	remaining := append([]Proc(nil), procs...)
	for freed < deficit && len(remaining) > 0 {
		v, ok := legacyPick(remaining)
		if !ok {
			break
		}
		freed += v.RSSMB
		kills++
		for i := range remaining {
			if remaining[i].PID == v.PID {
				remaining = append(remaining[:i], remaining[i+1:]...)
				break
			}
		}
	}
	if kills != 3 || freed != 1100 {
		t.Fatalf("应复现旧逻辑连杀三个：kills=%d freed=%d", kills, freed)
	}

	// 新逻辑：最少两个 500+400 覆盖缺口，不再先杀 100MB 小进程。
	plan := Select(procs, deficit)
	if !plan.Feasible || len(plan.Victims) != 2 || plan.FreedMB < deficit {
		t.Fatalf("新逻辑应一次杀够：%+v", plan)
	}
	for _, v := range plan.Victims {
		if v.PID == 101 {
			t.Fatalf("不应选中回收不够的 100MB 小进程：%+v", plan)
		}
	}
}

// 命中率：缺口能由单杀覆盖时，必须选中评分最高的够用进程。
func TestHoldsScoreHitForAllSingleFeasible(t *testing.T) {
	procs := accidentProcs()
	// 缺口 1..100：四个进程都能单杀覆盖，选评分最高的 101。
	for deficit := 1; deficit <= 100; deficit++ {
		plan := Select(procs, deficit)
		if !plan.Feasible || len(plan.Victims) != 1 || plan.Victims[0].PID != 101 {
			t.Fatalf("缺口 %d 应命中评分最高的 101：%+v", deficit, plan)
		}
	}
	// 缺口 101..400：101 不够；102(600)、103(400) 都够，选评分高的 102。
	for deficit := 101; deficit <= 400; deficit++ {
		plan := Select(procs, deficit)
		if !plan.Feasible || len(plan.Victims) != 1 || plan.Victims[0].PID != 102 {
			t.Fatalf("缺口 %d 应命中够用里评分最高的 102：%+v", deficit, plan)
		}
	}
	// 缺口 401..600：只有 102(600) 能单杀覆盖。
	for deficit := 401; deficit <= 600; deficit++ {
		plan := Select(procs, deficit)
		if !plan.Feasible || len(plan.Victims) != 1 || plan.Victims[0].PID != 102 {
			t.Fatalf("缺口 %d 应命中唯一够用的 102：%+v", deficit, plan)
		}
	}
}

// 误杀守恒：任何输入下，受害者一定是可杀进程且总回收量 >= 缺口（可行时）。
func TestNoFalseKillInvariant(t *testing.T) {
	cases := []struct {
		ps      []Proc
		deficit int
	}{
		{accidentProcs(), 1000},
		{accidentProcs(), 5000},
		{accidentProcs(), 0},
		{[]Proc{{PID: 1, RSSMB: 10, Score: 0}}, 5},
		{[]Proc{{PID: 1, RSSMB: 10, Score: 1}, {PID: 2, RSSMB: 0, Score: 99}}, 10},
		{nil, 10},
	}
	for i, c := range cases {
		plan := Select(c.ps, c.deficit)
		if !plan.Feasible && len(plan.Victims) != 0 {
			t.Fatalf("case %d 不可行却选中了进程：%+v", i, plan)
		}
		freed := 0
		seen := map[int]bool{}
		for _, v := range plan.Victims {
			if !killable(v) {
				t.Fatalf("case %d 选中了不可杀进程：%+v", i, v)
			}
			if seen[v.PID] {
				t.Fatalf("case %d 重复选中 PID %d", i, v.PID)
			}
			seen[v.PID] = true
			freed += v.RSSMB
		}
		if plan.Feasible && c.deficit > 0 && freed < c.deficit {
			t.Fatalf("case %d 可行却回收不足：freed=%d deficit=%d", i, freed, c.deficit)
		}
	}
}

// 并发分配边界：成功与失败调用数对得上，且恰好填满时可用为 0。
func TestConcurrentAllocateBoundaryPairs(t *testing.T) {
	const total = 1024
	m := mustManager(t, total)
	var wg sync.WaitGroup
	var okN, failN int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 64; j++ {
				if m.Allocate(2) {
					atomic.AddInt64(&okN, 1)
				} else {
					atomic.AddInt64(&failN, 1)
				}
			}
		}()
	}
	wg.Wait()
	if okN+failN != 32*64 {
		t.Fatalf("调用数不平：%d+%d", okN, failN)
	}
	if okN*2 != total {
		t.Fatalf("成功量应恰好填满：ok=%d used=%d", okN, m.Used())
	}
	if m.Available() != 0 {
		t.Fatalf("恰好满账后可用应为 0：%d", m.Available())
	}
}

// 并发触底：多 goroutine 同时回收，选择结果与顺序始终一致。
func TestConcurrentBottomSelectionStable(t *testing.T) {
	const workers = 32
	plans := make([][]int, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			m, err := NewManager(2600)
			if err != nil {
				t.Error(err)
				return
			}
			for _, p := range accidentProcs() {
				if err := m.Register(p); err != nil {
					t.Error(err)
					return
				}
			}
			// 登记后已用 1400，可用 1200；再占 200，留 1000 缺口。
			if !m.Allocate(200) {
				t.Error("初始分配失败")
				return
			}
			plan := m.Reclaim(1000)
			got := make([]int, len(plan.Victims))
			for j, v := range plan.Victims {
				got[j] = v.PID
			}
			plans[i] = got
		}(i)
	}
	wg.Wait()
	for i := 1; i < workers; i++ {
		if len(plans[i]) != len(plans[0]) {
			t.Fatalf("worker %d 结果长度漂移：%v vs %v", i, plans[i], plans[0])
		}
		for j := range plans[i] {
			if plans[i][j] != plans[0][j] {
				t.Fatalf("worker %d 选择漂移：%v vs %v", i, plans[i], plans[0])
			}
		}
	}
}
