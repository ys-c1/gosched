// cmd/oomverify 端到端复现 OOM 事故并逐项核对验收口径。
//
// 运行：go run ./cmd/oomverify [-json]
// 退出码：全部 PASS 为 0，任一 FAIL 为 1，参数错误为 2。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gosched/internal/oom"
)

type gate struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Detail string  `json:"detail"`
	Want   string  `json:"want"`
	Got    string  `json:"got"`
	Value  float64 `json:"value,omitempty"`
}

type report struct {
	GoVersion string  `json:"go_version"`
	RSSMiB    float64 `json:"rss_mib"`
	PeakMiB   float64 `json:"peak_mib"`
	Gates     []gate  `json:"gates"`
	Passed    bool    `json:"passed"`
}

// 事故拓扑：100MB 小进程评分最高；系统缺 900MB。
func incidentProcs() []oom.Proc {
	return []oom.Proc{
		{PID: 101, RSSMB: 100, Score: 100},
		{PID: 102, RSSMB: 600, Score: 90},
		{PID: 103, RSSMB: 400, Score: 80},
		{PID: 104, RSSMB: 300, Score: 10},
	}
}

func main() {
	asJSON := flag.Bool("json", false, "以 JSON 输出报告")
	flag.Parse()

	r := run()

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
	} else {
		fmt.Printf("go %s\n", r.GoVersion)
		fmt.Printf("%-28s %-6s %-10s %s\n", "门", "结论", "实测", "要求")
		for _, g := range r.Gates {
			mark := "PASS"
			if !g.Pass {
				mark = "FAIL"
			}
			fmt.Printf("%-28s %-6s %-10s %s  (%s)\n", g.Name, mark, g.Got, g.Want, g.Detail)
		}
		fmt.Printf("\nRSS=%.2fMiB peak=%.2fMiB 结论=%v\n", r.RSSMiB, r.PeakMiB, r.Passed)
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func run() report {
	r := report{GoVersion: runtime.Version()}

	// 1) 事故复现：旧逻辑连杀三个仍不够；新逻辑一次杀够、零误杀。
	r.Gates = append(r.Gates, incidentGate())

	// 2) 按评分命中：所有可单杀覆盖的缺口里，命中评分最高的够用进程。
	r.Gates = append(r.Gates, scoreHitGate())

	// 3) 零误杀：不可行时一个不杀；可行时回收量 >= 缺口且只含可杀进程。
	r.Gates = append(r.Gates, noFalseKillGate())

	// 4) 恢复 1 秒内：满账后的单次回收（含真实墙钟）。
	r.Gates = append(r.Gates, recoveryGate())

	// 5) 并发分配与可用为零两端。
	r.Gates = append(r.Gates, concurrencyGate())

	// 6) 反复触底稳定。
	r.Gates = append(r.Gates, stabilityGate())

	r.RSSMiB, _ = oom.RSSMiB()
	r.PeakMiB, _ = oom.PeakRSSMiB()
	mem := gate{
		Name:   "memory_under_16mib",
		Pass:   r.RSSMiB > 0 && r.RSSMiB <= 16,
		Want:   "<= 16 MiB",
		Got:    fmt.Sprintf("%.2f MiB", r.RSSMiB),
		Detail: fmt.Sprintf("峰值 %.2f MiB", r.PeakMiB),
	}
	mem.Value = r.RSSMiB
	r.Gates = append(r.Gates, mem)

	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}
	return r
}

func incidentGate() gate {
	procs := incidentProcs()
	const deficit = 1000

	remaining := append([]oom.Proc(nil), procs...)
	freed, kills := 0, 0
	for freed < deficit && len(remaining) > 0 {
		best := 0
		for i := range remaining {
			if remaining[i].Score > remaining[best].Score {
				best = i
			}
		}
		freed += remaining[best].RSSMB
		kills++
		remaining = append(remaining[:best], remaining[best+1:]...)
	}
	legacyOK := kills == 3 && freed == 1100

	plan := oom.Select(procs, deficit)
	newOK := plan.Feasible && plan.FreedMB >= deficit && len(plan.Victims) == 2
	noSmall := true
	for _, v := range plan.Victims {
		if v.PID == 101 {
			noSmall = false
		}
	}
	return gate{
		Name:   "incident_reproduced_and_fixed",
		Pass:   legacyOK && newOK && noSmall,
		Want:   "旧=3杀/1100MB，新=2杀/>=1000MB且不选100MB",
		Got:    fmt.Sprintf("旧=%d杀/%dMB 新=%d杀/%dMB", kills, freed, len(plan.Victims), plan.FreedMB),
		Detail: "旧逻辑按评分先杀 100MB 小进程，再连杀两个；新逻辑一次杀够",
	}
}

func scoreHitGate() gate {
	procs := incidentProcs()
	fail := 0
	checked := 0
	for deficit := 1; deficit <= 600; deficit++ {
		plan := oom.Select(procs, deficit)
		checked++
		if !plan.Feasible || len(plan.Victims) != 1 {
			fail++
			continue
		}
		// 期望：能单杀覆盖缺口的进程里评分最高者。
		want := -1
		for i, p := range procs {
			if p.RSSMB < deficit {
				continue
			}
			if want < 0 || p.Score > procs[want].Score {
				want = i
			}
		}
		if plan.Victims[0].PID != procs[want].PID {
			fail++
		}
	}
	return gate{
		Name:   "score_hit",
		Pass:   fail == 0,
		Want:   "0 偏差",
		Got:    fmt.Sprintf("%d/%d 命中", checked-fail, checked),
		Detail: "缺口能单杀覆盖时，命中评分最高的够用进程",
	}
}

func noFalseKillGate() gate {
	procs := incidentProcs()
	bad := 0
	// 缺口超过可回收总量：必须一个都不杀。
	if plan := oom.Select(procs, 5000); plan.Feasible || len(plan.Victims) != 0 {
		bad++
	}
	// 含不可杀进程（Score<=0）：永不被选中。
	withProtected := append([]oom.Proc(nil), procs...)
	withProtected = append(withProtected, oom.Proc{PID: 999, RSSMB: 10000, Score: 0})
	if plan := oom.Select(withProtected, 1000); !plan.Feasible {
		bad++
	} else {
		for _, v := range plan.Victims {
			if v.Score <= 0 || v.PID == 999 {
				bad++
			}
		}
	}
	return gate{
		Name:   "zero_false_kill",
		Pass:   bad == 0,
		Want:   "0 次",
		Got:    fmt.Sprintf("%d 次", bad),
		Detail: "不可行不杀、评分非正不杀、回收量覆盖缺口",
	}
}

func recoveryGate() gate {
	m, err := oom.NewManager(1 << 20)
	if err != nil {
		return gate{Name: "recovery_under_1s", Pass: false, Detail: err.Error()}
	}
	// 进程登记即计入已用：2000×512MB = 1GiB 中的 1000GB。
	for pid := 1; pid <= 2000; pid++ {
		if err := m.Register(oom.Proc{PID: pid, RSSMB: 512, Score: pid}); err != nil {
			return gate{Name: "recovery_under_1s", Pass: false, Detail: err.Error()}
		}
	}
	// 再占满剩余额度的一半，之后申请量必须靠回收补足。
	if !m.Allocate(m.Available() / 2) {
		return gate{Name: "recovery_under_1s", Pass: false, Detail: "初始分配失败"}
	}
	start := time.Now()
	ok, plan := m.AllocateOrReclaim(m.Available() + 1)
	elapsed := time.Since(start)
	return gate{
		Name:   "recovery_under_1s",
		Pass:   ok && elapsed < time.Second,
		Want:   "< 1 s",
		Got:    elapsed.String(),
		Value:  elapsed.Seconds(),
		Detail: fmt.Sprintf("一次回收 %d 个进程后完成分配：%v", len(plan.Victims), ok),
	}
}

func concurrencyGate() gate {
	m, err := oom.NewManager(4096)
	if err != nil {
		return gate{Name: "concurrent_allocate_and_zero", Pass: false, Detail: err.Error()}
	}
	var okN, failN int64
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				if m.Allocate(1) {
					atomic.AddInt64(&okN, 1)
				} else {
					atomic.AddInt64(&failN, 1)
				}
			}
		}()
	}
	wg.Wait()
	// 恰好填满 4096 次成功，其余失败；账本无超卖、无负数。
	firstPass := okN == 4096 && failN == 64*500-4096 && m.Available() == 0

	// 可用为 0 后再并发分配，必须全部失败且可用不为负。
	var zeroSucc int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if m.Allocate(1) {
					atomic.AddInt64(&zeroSucc, 1)
				}
			}
		}()
	}
	wg.Wait()
	secondPass := zeroSucc == 0 && m.Available() == 0 && m.Used() == 4096

	return gate{
		Name:   "concurrent_allocate_and_zero",
		Pass:   firstPass && secondPass,
		Want:   "成功=4096、满账后成功=0、可用>=0",
		Got:    fmt.Sprintf("成功=%d 满账后=%d 可用=%d", okN, zeroSucc, m.Available()),
		Detail: "并发分配不超卖，可用为零后每次分配都失败",
	}
}

func stabilityGate() gate {
	var first []int
	stable := true
	for round := 0; round < 50; round++ {
		m, _ := oom.NewManager(2600)
		for _, p := range incidentProcs() {
			_ = m.Register(p)
		}
		_ = m.Allocate(900)
		ok, plan := m.AllocateOrReclaim(1300)
		if !ok {
			stable = false
			break
		}
		got := make([]int, len(plan.Victims))
		for i, v := range plan.Victims {
			got[i] = v.PID
		}
		sort.Ints(got)
		if round == 0 {
			first = got
		} else if !equalInts(first, got) {
			stable = false
		}
	}
	return gate{
		Name:   "stable_at_bottom",
		Pass:   stable,
		Want:   "50 轮一致",
		Got:    fmt.Sprintf("%v", first),
		Detail: "反复触底时选择结果稳定",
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
