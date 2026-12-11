// Command burstverify 是 internal/burst 题目的端到端验收程序。
//
// 它按题面参数（容器组配额 100 + 突发 20，硬顶 120）重放事故场景：
// 合法用满后注入恰好 1200 次超发申请；再用 64 个并发容器对账；
// 逐批实测判定延迟；以 2 万个组窗口实测内存增量。四项门槛与两个对账
// 端点（并发容器、额度用尽边界）全部用运行时真实计数/计时判定，
// 任一不过则退出码为 1。
//
//	go run ./cmd/burstverify
package main

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"gosched/internal/burst"
)

const (
	quota      = 100
	burstLimit = 20
	hardLimit  = quota + burstLimit // 120
	overCalls  = 1200
	containers = 64
	opsPerCtr  = 1000
	memGroups  = 20000
	gateLat    = 10 * time.Microsecond
	gateMem    = 8 << 20
)

type gateResult struct {
	name   string
	passed bool
	detail string
}

func main() {
	gates := make([]gateResult, 0, 8)
	record := func(name string, passed bool, detail string) {
		gates = append(gates, gateResult{name: name, passed: passed, detail: detail})
	}

	// ---------- 场景 1：事故重放（确定性串行） ----------
	w := burst.New(quota, burstLimit)
	legal := []int{40, 30, 20, 10, 20} // 合计 120，合法填满
	for _, n := range legal {
		if !w.Charge(n) {
			fmt.Fprintf(os.Stderr, "合法填充 %v 在 n=%d 处被误拒\n", legal, n)
			os.Exit(2)
		}
	}
	var requestedOverUnits int64
	unexpectedGrants := 0
	for i := 0; i < overCalls; i++ {
		n := 1 + i%3 // 1/2/3 循环；1200 次合计 2400 单位
		if w.Charge(n) {
			unexpectedGrants++ // 硬顶已用时任何放行都是事故
		}
		requestedOverUnits += int64(n)
	}
	s := w.Snapshot()
	ledgerGap := s.Used - int(s.AcceptedUnits-s.ReleasedUnits)

	record("1_capacity_never_exceeds_quota_plus_burst",
		unexpectedGrants == 0 && s.Used == hardLimit && s.HardLimit == hardLimit && s.Remaining == 0,
		fmt.Sprintf("hard=%d used=%d remaining=%d unexpected_grants_in_storm=%d（旧事故实现累计放到 300 才拦）",
			s.HardLimit, s.Used, s.Remaining, unexpectedGrants))

	record("2_zero_overissue_every_decision_accounted",
		unexpectedGrants == 0 &&
			s.RejectedCalls == overCalls &&
			s.RejectedUnits == requestedOverUnits &&
			s.AcceptedUnits == hardLimit && ledgerGap == 0,
		fmt.Sprintf("overissue_calls=%d rejected_calls=%d rejected_units=%d/%d "+
			"accepted_units=%d used=%d ledger_gap=%d（旧实现 1200 次超发零记账）",
			overCalls, s.RejectedCalls, s.RejectedUnits, requestedOverUnits,
			s.AcceptedUnits, s.Used, ledgerGap))

	// ---------- 端点 2b：突发额度用尽的精确边界 ----------
	boundaryOK := w.BurstExhausted() && w.Exhausted() &&
		!w.Allow(1) && !w.Charge(1) && w.Snapshot().Used == hardLimit
	record("6_burst_exhaustion_boundary_exact_count", boundaryOK,
		fmt.Sprintf("used=%d BurstExhausted=true 后 Allow(1)=false Charge(1)=false", s.Used))

	// ---------- 场景 2：64 个并发容器同一组配额，分账对账 ----------
	cw := burst.New(quota, burstLimit)
	granted := make([]int64, containers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	waveBegin := time.Now()
	for c := 0; c < containers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			var units int64
			for i := 0; i < opsPerCtr; i++ {
				if cw.Charge(1) {
					units++
				}
			}
			granted[c] = units
		}(c)
	}
	close(start)
	wg.Wait()
	waveElapsed := time.Since(waveBegin)
	totalOps := int64(containers * opsPerCtr)
	var grantedSum int64
	for _, u := range granted {
		grantedSum += u
	}
	cs := cw.Snapshot()
	concOK := grantedSum == hardLimit &&
		int64(cs.Used) == grantedSum &&
		cs.AcceptedUnits == grantedSum &&
		cs.AcceptedCalls+cs.RejectedCalls == totalOps &&
		cs.RejectedCalls == totalOps-hardLimit
	record("5_concurrent_containers_books_reconcile", concOK,
		fmt.Sprintf("containers=%d ops=%d per_container_granted_sum=%d group_used=%d "+
			"accepted_calls=%d rejected_calls=%d",
			containers, totalOps, grantedSum, cs.Used, cs.AcceptedCalls, cs.RejectedCalls))
	meanWaveDecision := waveElapsed / time.Duration(totalOps)
	record("3a_concurrent_wave_mean_decision_under_10us", meanWaveDecision < gateLat,
		fmt.Sprintf("wave_elapsed=%s mean_decision=%s over %d decisions（64 路竞争）",
			waveElapsed, meanWaveDecision, totalOps))

	// ---------- 场景 3：单决策延迟（批计时硬口径） ----------
	lw := burst.New(1<<60, 0)
	for i := 0; i < 2000; i++ {
		lw.Charge(1)
	}
	const batchSize, batchCount = 2000, 500
	batchMeans := make([]time.Duration, batchCount)
	for b := 0; b < batchCount; b++ {
		t0 := time.Now()
		for i := 0; i < batchSize; i++ {
			lw.Charge(1)
		}
		batchMeans[b] = time.Since(t0) / batchSize
	}
	sorted := append([]time.Duration(nil), batchMeans...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	slowestBatch := sorted[batchCount-1]
	batchP99 := sorted[(batchCount-1)*99/100]
	var batchSum time.Duration
	for _, d := range batchMeans {
		batchSum += d
	}
	record("3b_single_decision_within_10us", slowestBatch < gateLat,
		fmt.Sprintf("batches=%d x %d ops; mean_batch_decision=%s p99=%s slowest_batch_mean=%s gate=%s",
			batchCount, batchSize, batchSum/batchCount, batchP99, slowestBatch, gateLat))

	// ---------- 场景 4：内存足迹（2 万个组窗口） ----------
	burstMemorySink = nil
	runtime.GC()
	runtime.GC()
	var mBefore runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	fleet := make([]*burst.Window, memGroups)
	for i := range fleet {
		fw := burst.New(quota, burstLimit)
		fw.Charge(quota)
		fw.Charge(burstLimit)
		fleet[i] = fw
	}
	burstMemorySink = fleet
	runtime.KeepAlive(fleet)
	runtime.GC()
	runtime.GC()
	var mAfter runtime.MemStats
	runtime.ReadMemStats(&mAfter)
	runtime.KeepAlive(fleet)
	memDelta := int64(mAfter.HeapAlloc) - int64(mBefore.HeapAlloc)
	memOK := memDelta > 0 && memDelta < gateMem
	record("4_enforcer_memory_under_8mb", memOK,
		fmt.Sprintf("groups=%d heap_delta=%.3fMiB per_group=%.1fB gate=8MiB",
			memGroups, float64(memDelta)/float64(1<<20), float64(memDelta)/float64(memGroups)))

	// ---------- 对照实验：基线旧模式（判定/记账分离）的确定性 TOCTOU 交错 ----------
	contrast := runNaiveContrast()

	// ---------- 输出验收报告 ----------
	fmt.Println("BURST_ACCEPTANCE_REPORT module=gosched/internal/burst " +
		"scenario=\"group quota=100 burst=20; incident used=300; 1200 unaccounted overissues\"")
	allPass := true
	for _, g := range gates {
		status := "PASS"
		if !g.passed {
			status = "FAIL"
			allPass = false
		}
		fmt.Printf("GATE %s  %-48s | %s\n", status, g.name, g.detail)
	}
	fmt.Printf("CONTRAST deterministic_TOCTOU_split_protocol: both_Allow_passed_before_commit=%d "+
		"naive_used=%d (cap=%d, 越顶 %.0f%%) | fixed_Charge first=%v second=%v fixed_used=%d\n",
		contrast.bothAuthorized, contrast.naiveUsed, hardLimit,
		100*float64(contrast.naiveUsed-hardLimit)/float64(hardLimit),
		contrast.fixedFirst, contrast.fixedSecond, contrast.fixedUsed)
	if allPass {
		fmt.Println("VERDICT=ALL_FOUR_GATES_AND_BOTH_RECONCILE_POINTS_PASS")
		return
	}
	fmt.Println("VERDICT=GATES_FAILED")
	os.Exit(1)
}

// burstMemorySink 与测试中的 sink 同理：保住内存舰队到测量之后。
var burstMemorySink []*burst.Window
