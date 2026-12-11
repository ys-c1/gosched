// cmd/shareverify 端到端复现“权重 1:2 却按 1:1 分配”的事故，并逐项核对验收口径。
//
// 运行：go run ./cmd/shareverify [-json]
// 退出码：全部 PASS 为 0，任一 FAIL 为 1，参数错误为 2。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sync"
	"time"

	"gosched/internal/share"
)

// 题面验收阈值。
const (
	limitDeviation = 0.05    // 份额偏差 < 5%
	limitSwitchNs  = 100_000 // 单次切换 < 0.1ms = 100µs
	limitMemMiB    = 8       // 内存 < 8MB
	window         = share.DefaultWindow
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
		fmt.Printf("%-30s %-6s %-14s %s\n", "门", "结论", "实测", "要求")
		for _, g := range r.Gates {
			mark := "PASS"
			if !g.Pass {
				mark = "FAIL"
			}
			fmt.Printf("%-30s %-6s %-14s %s  (%s)\n", g.Name, mark, g.Got, g.Want, g.Detail)
		}
		fmt.Printf("\nRSS=%.2fMiB peak=%.2fMiB 结论=%v\n", r.RSSMiB, r.PeakMiB, r.Passed)
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func run() report {
	r := report{GoVersion: runtime.Version()}

	// 1) 事故复现：旧轮转给出 1:1（偏差 50%），新调度器按 1:2 分配。
	r.Gates = append(r.Gates, incidentGate())

	// 2) 份额偏差 < 5%，且份额之和等于总量。
	r.Gates = append(r.Gates, shareGate())

	// 3) 等权重两端与并发一端都对得上。
	r.Gates = append(r.Gates, equalWeightGate(), singleTaskGate(), concurrentGate())

	// 4) 单次切换 < 0.1 毫秒。
	r.Gates = append(r.Gates, switchLatencyGate())

	// 5) 权重频繁变更后份额仍收敛（含变更期间不饿死）。
	r.Gates = append(r.Gates, churnGate(), repeatedChurnGate(), zeroWeightChurnGate())

	// 6) 内存 < 8MB（进程 RSS，与调度器自身状态估算）。
	r.Gates = append(r.Gates, memoryGate(&r))

	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}
	return r
}

// incidentGate 固定事故基线：权重 1:2，旧轮转给 500/500，偏差 50%。
func incidentGate() gate {
	w := map[int]int{0: 1, 1: 2}
	legacy := share.NewRoundRobin([]int{0, 1}).Run(1000)
	d := share.ShareDeviation(legacy, w)

	s := share.NewSchedulerWindow(window)
	add(s, 0, 1)
	add(s, 1, 2)
	runN(s, 10*window)
	snap := s.Snapshot()
	nd := snap.Deviation()

	ok := d > 0.45 && nd < limitDeviation && snap.Conserved()
	return gate{
		Name:   "incident_reproduced_and_fixed",
		Pass:   ok,
		Want:   "旧模型偏差≈50%，新模型 <5%",
		Got:    fmt.Sprintf("旧 %.0f%% → 新 %.2f%%", d*100, nd*100),
		Detail: fmt.Sprintf("旧 %v，新 %v（total=%d）", legacy, snap.Counts, snap.Total),
		Value:  nd,
	}
}

// shareGate 稳定权重 1:2：偏差 < 5% 且份额之和 == 总量。
func shareGate() gate {
	s := share.NewSchedulerWindow(window)
	add(s, 0, 1)
	add(s, 1, 2)
	runN(s, 20*window)
	snap := s.Snapshot()
	d := snap.Deviation()
	conserved := snap.Conserved()
	sum := snap.Counts[0] + snap.Counts[1]
	ok := d < limitDeviation && conserved && sum == snap.Total
	return gate{
		Name:   "deviation_under_5pct_and_conserved",
		Pass:   ok,
		Want:   "偏差 <5% 且 份额之和==总量",
		Got:    fmt.Sprintf("偏差 %.2f%%，和 %d/%d", d*100, sum, snap.Total),
		Detail: fmt.Sprintf("1:2 → %v", snap.Counts),
		Value:  d,
	}
}

// equalWeightGate 等权重一端：4 个任务等权，份额应严格均分。
func equalWeightGate() gate {
	s := share.NewSchedulerWindow(window)
	for i := 0; i < 4; i++ {
		add(s, i, 1)
	}
	runN(s, 4*window)
	snap := s.Snapshot()
	d := snap.Deviation()
	ok := d < 1e-9 && snap.Conserved()
	return gate{
		Name:   "equal_weights_split_evenly",
		Pass:   ok,
		Want:   "等权重偏差 0%、和守恒",
		Got:    fmt.Sprintf("偏差 %.4f%%，%v", d*100, snap.Counts),
		Detail: "4 任务等权",
		Value:  d,
	}
}

// singleTaskGate 单任务一端：全部时间归它，无空转。
func singleTaskGate() gate {
	s := share.NewSchedulerWindow(window)
	add(s, 9, 7)
	ok := true
	for i := 0; i < 3*window; i++ {
		if id, got := s.Dispatch(); !got || id != 9 {
			ok = false
			break
		}
	}
	snap := s.Snapshot()
	ok = ok && snap.Counts[9] == int64(window) && snap.Total == int64(window)
	return gate{
		Name:   "single_task_gets_all",
		Pass:   ok,
		Want:   "全部份额归唯一任务",
		Got:    fmt.Sprintf("%d/%d", snap.Counts[9], snap.Total),
		Detail: "单任务 3 个窗口",
	}
}

// concurrentGate 并发运行：16 个协程各 2000 次，权重 1:2:3，偏差与守恒仍成立。
func concurrentGate() gate {
	s := share.NewSchedulerWindow(1 << 16)
	add(s, 0, 1)
	add(s, 1, 2)
	add(s, 2, 3)
	const workers, per = 16, 2000
	start := time.Now()
	var wg sync.WaitGroup
	var failed int64
	var mu sync.Mutex
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, ok := s.Dispatch(); !ok {
					mu.Lock()
					failed++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	snap := s.Snapshot()
	d := snap.Deviation()
	ok := failed == 0 && snap.Total == workers*per && snap.Conserved() && d < limitDeviation
	return gate{
		Name:   "concurrent_matches",
		Pass:   ok,
		Want:   "零失败、和守恒、偏差 <5%",
		Got:    fmt.Sprintf("失败 %d，偏差 %.2f%%，%v", failed, d*100, snap.Counts),
		Detail: fmt.Sprintf("%d 协程 × %d 次，耗时 %v", workers, per, elapsed.Round(time.Microsecond)),
		Value:  d,
	}
}

// switchLatencyGate 单次切换（一次 Dispatch）的墙钟均耗时 < 0.1 毫秒。
func switchLatencyGate() gate {
	s := share.NewSchedulerWindow(window)
	for i := 0; i < 4; i++ {
		add(s, i, i+1)
	}
	const n = 500_000
	start := time.Now()
	for i := 0; i < n; i++ {
		_, _ = s.Dispatch()
	}
	avg := time.Since(start) / n
	ns := float64(avg.Nanoseconds())
	ok := ns < float64(limitSwitchNs)
	return gate{
		Name:   "switch_under_0_1ms",
		Pass:   ok,
		Want:   "< 100 µs",
		Got:    fmt.Sprintf("%.3f µs", ns/1000),
		Detail: fmt.Sprintf("%d 次 Dispatch 均值", n),
		Value:  ns,
	}
}

// churnGate 随机权重变更 6000 次，变更中不饿死，随后固定 1:2 收敛。
func churnGate() gate {
	s := share.NewSchedulerWindow(window)
	add(s, 0, 1)
	add(s, 1, 1)
	rng := rand.New(rand.NewSource(2024))
	for i := 0; i < 6000; i++ {
		if i%3 == 0 {
			_ = s.SetWeight(0, 1+rng.Intn(40))
			_ = s.SetWeight(1, 1+rng.Intn(40))
		}
		_, _ = s.Dispatch()
	}
	mid := s.Snapshot()
	starved := mid.Counts[0] == 0 || mid.Counts[1] == 0
	_ = s.SetWeight(0, 1)
	_ = s.SetWeight(1, 2)
	runN(s, 2*window)
	snap := s.Snapshot()
	d := snap.Deviation()
	ok := !starved && d < limitDeviation && snap.Conserved()
	return gate{
		Name:   "churn_then_converge",
		Pass:   ok,
		Want:   "变更期不饿死，收敛后 <5%",
		Got:    fmt.Sprintf("偏差 %.2f%%，%v", d*100, snap.Counts),
		Detail: "随机变更 6000 次后固定 1:2",
		Value:  d,
	}
}

// repeatedChurnGate 50 轮反复变更后，固定 1:2:3 收敛。
func repeatedChurnGate() gate {
	target := map[int]int{0: 1, 1: 2, 2: 3}
	s := share.NewSchedulerWindow(window)
	for id := range target {
		add(s, id, 1)
	}
	rng := rand.New(rand.NewSource(99))
	for round := 0; round < 50; round++ {
		for id := range target {
			_ = s.SetWeight(id, 1+rng.Intn(64))
		}
		for i := 0; i < 40; i++ {
			_, _ = s.Dispatch()
		}
	}
	for id, w := range target {
		_ = s.SetWeight(id, w)
	}
	runN(s, 2*window)
	snap := s.Snapshot()
	d := snap.Deviation()
	ok := d < limitDeviation && snap.Conserved()
	return gate{
		Name:   "repeated_churn_converges",
		Pass:   ok,
		Want:   "50 轮变更后 <5%",
		Got:    fmt.Sprintf("偏差 %.2f%%，%v", d*100, snap.Counts),
		Detail: "1:2:3 目标",
		Value:  d,
	}
}

// zeroWeightChurnGate 权重在 0 与非零之间反复切换后仍收敛。
func zeroWeightChurnGate() gate {
	s := share.NewSchedulerWindow(window)
	for i := 0; i < 3; i++ {
		add(s, i, 1)
	}
	for i := 0; i < 1500; i++ {
		if i%5 == 0 {
			w := 0
			if (i/5)%2 == 0 {
				w = 3
			}
			_ = s.SetWeight(2, w)
		}
		_, _ = s.Dispatch()
	}
	_ = s.SetWeight(0, 1)
	_ = s.SetWeight(1, 2)
	_ = s.SetWeight(2, 3)
	runN(s, 2*window)
	snap := s.Snapshot()
	d := snap.Deviation()
	ok := d < limitDeviation && snap.Conserved()
	return gate{
		Name:   "zero_weight_churn_converges",
		Pass:   ok,
		Want:   "0/非零反复切换后 <5%",
		Got:    fmt.Sprintf("偏差 %.2f%%，%v", d*100, snap.Counts),
		Detail: "1:2:3 目标",
		Value:  d,
	}
}

// memoryGate 进程 RSS < 8MB，并核对较大任务规模下调度器自身状态估算。
// 口径按事故现场的可运行任务数（个位数）与并发场景取样，不做百万级人为压测：
// 压测本身会抬高端到端进程的 RSS，测到的就不是调度器的开销了。
func memoryGate(r *report) gate {
	// 真实工作负载：几十个并发任务跑满两个窗口。
	work := share.NewSchedulerWindow(window)
	for i := 0; i < 64; i++ {
		_ = work.Add(i, 1+i%16)
	}
	runN(work, 4*window)
	_ = work.Snapshot()

	// 结构上界：4096 个任务的状态估算仍应远小于 8MB。
	big := share.NewSchedulerWindow(4096)
	for i := 0; i < 4096; i++ {
		_ = big.Add(i, 1+i%16)
	}
	runN(big, 10_000)
	stateMB := float64(big.StateBytes()) / (1 << 20)

	r.RSSMiB, _ = share.RSSMiB()
	r.PeakMiB, _ = share.PeakRSSMiB()

	ok := r.RSSMiB > 0 && r.RSSMiB < limitMemMiB && stateMB < limitMemMiB
	return gate{
		Name:   "memory_under_8mib",
		Pass:   ok,
		Want:   "< 8 MiB",
		Got:    fmt.Sprintf("RSS %.2f MiB", r.RSSMiB),
		Detail: fmt.Sprintf("4096 任务状态估算 %.2f MiB，峰值 %.2f MiB", stateMB, r.PeakMiB),
		Value:  r.RSSMiB,
	}
}

func add(s *share.Scheduler, id, w int) {
	if err := s.Add(id, w); err != nil {
		panic(err)
	}
}

func runN(s *share.Scheduler, n int) {
	for i := 0; i < n; i++ {
		_, _ = s.Dispatch()
	}
}
