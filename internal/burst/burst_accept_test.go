package burst

// 本题验收测试：把题面的四条硬门槛与两个对账端点逐条固化为可执行断言。
//
//	门槛 1 不超配额加突发：任何交错下 Used <= Quota+Burst（见各 Cap/Concurrent 用例）
//	门槛 2 零超发、笔笔记账：1200 次超发全部被拒且计入台账，守恒式闭合
//	门槛 3 判定 10 微秒内：单决策分位数 + 并发波均值，全部真实计时
//	门槛 4 内存不超 8MB：2 万个组窗口的存活堆增量实测
//	两端对账：64 并发容器的入账之和 == 组台账；硬顶边界（Used=120）计数精确

import (
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

const burstAcceptMiB = 1 << 20

// burstMemorySink 保证内存测试中的舰队不被编译器/GC 提前回收。
var burstMemorySink []*Window

func assertStats(t *testing.T, w *Window, want Stats) {
	t.Helper()
	got := w.Snapshot()
	if got != want {
		t.Fatalf("台账快照不一致:\n got=%+v\nwant=%+v", got, want)
	}
}

// TestNilAndInvalidWindow 保证 nil/非法窗口上所有方法都安全且给出拒绝语义。
func TestNilAndInvalidWindow(t *testing.T) {
	var nilW *Window
	if nilW.Allow(1) || nilW.Charge(1) || nilW.BurstExhausted() {
		t.Fatal("nil 窗口不应放行或判定为打满")
	}
	if nilW.Release(1) != 0 || nilW.HardLimit() != 0 || nilW.Remaining() != 0 {
		t.Fatal("nil 窗口的归还/上限/剩余应为零值")
	}
	if got := nilW.Snapshot(); got != (Stats{}) {
		t.Fatalf("nil 窗口快照应为零值， got=%+v", got)
	}

	bad := New(0, 20) // 没有基础配额
	if bad.Allow(1) || bad.Charge(1) {
		t.Fatal("Quota<=0 的窗口必须拒绝一切正量申请")
	}
	if !bad.BurstExhausted() {
		t.Fatal("无基础配额的窗口应视为已打满")
	}
	if bad.Charge(0) || bad.Charge(-3) {
		t.Fatal("非正申请量必须拒绝")
	}
	if w := New(100, 20); w.Charge(0) || w.Charge(-1) {
		t.Fatal("正配额窗口对 n<=0 也必须拒绝")
	}
}

// TestAllowRemainsPurePredicate 锁定基线契约：Allow 只判定、绝不记账。
func TestAllowRemainsPurePredicate(t *testing.T) {
	w := New(100, 20)
	if !w.Allow(120) {
		t.Fatal("空窗口应允许恰好等于硬上限的 120")
	}
	if w.Snapshot().Used != 0 {
		t.Fatalf("Allow 是纯判定，不应改动 Used， got Used=%d", w.Snapshot().Used)
	}
	if w.Allow(121) {
		t.Fatal("超过硬上限 120 必须判定不允许")
	}
	if w.Allow(0) || w.Allow(-1) {
		t.Fatal("Allow 对非正消耗量必须返回 false")
	}

	// 与 Charge 共用状态：Charge 入账后 Allow 看到新账面。
	if !w.Charge(100) {
		t.Fatal("Charge(100) 应成功")
	}
	if !w.Allow(20) {
		t.Fatal("已用 100 时突发 20 内应允许")
	}
	if w.Allow(21) {
		t.Fatal("已用 100 时再要 21 会越过 120，必须拒绝")
	}
}

// TestChargeHardCapSequential 用独立 oracle 逐笔核对判定与记账，
// 覆盖题面 Quota=100/Burst=20 的全部关键边界序列。
func TestChargeHardCapSequential(t *testing.T) {
	cases := []struct {
		name      string
		reqs      []int
		wantFinal int  // 该序列逐笔 oracle 后应有的累计用量
		wantFull  bool // 结束时是否恰好顶到 Quota+Burst=120
	}{
		{"base-plus-burst", []int{100, 20}, 120, true},       // 基础 + 突发，恰好到顶
		{"one-shot-to-cap", []int{120}, 120, true},           // 一笔直达硬顶
		{"legal-fill", []int{40, 30, 20, 10, 20}, 120, true}, // 事故波之前的合法填充，合计 120
		{"last-unit-boundary", []int{119, 1}, 120, true},     // 距顶 1 个单位的精确边界
		{"small-accumulation", []int{1, 1, 1}, 3, false},     // 小额累积，远未到顶
		{"half-half", []int{60, 60}, 120, true},              // 两次各占一半
		{"base-then-burst", []int{100, 10, 10}, 120, true},   // 先满基础，再吃满突发
		// 全或无语义：Used=100 时一笔要 25（剩余只有 20），整笔拒绝，终值停在 100。
		{"oversize-request-rejected", []int{100, 25}, 100, false},
	}

	for _, tc := range cases {
		w := New(100, 20)
		oracleUsed := 0
		for i, n := range tc.reqs {
			want := n > 0 && oracleUsed+n <= 120
			got := w.Charge(n)
			if got != want {
				t.Fatalf("[%s] 第 %d 笔 n=%d: Charge=%v, oracle=%v (oracleUsed=%d)",
					tc.name, i, n, got, want, oracleUsed)
			}
			if want {
				oracleUsed += n
			}
			s := w.Snapshot()
			if s.Used != oracleUsed {
				t.Fatalf("[%s] 第 %d 笔后 Used=%d 与 oracle=%d 不符", tc.name, i, s.Used, oracleUsed)
			}
			if s.Used > 120 {
				t.Fatalf("[%s] 出现越顶 Used=%d > 120", tc.name, s.Used)
			}
		}
		s := w.Snapshot()
		if s.Used != tc.wantFinal {
			t.Fatalf("[%s] 最终 Used=%d，期望 %d", tc.name, s.Used, tc.wantFinal)
		}
		if tc.wantFull {
			if !w.BurstExhausted() || w.Remaining() != 0 || w.Allow(1) || w.Charge(1) {
				t.Fatalf("[%s] 到顶后边界状态错误: exhausted=%v remaining=%d",
					tc.name, w.BurstExhausted(), w.Remaining())
			}
		} else if w.BurstExhausted() {
			t.Fatalf("[%s] 未到顶却报告突发打满", tc.name)
		}
	}

	// 小配额 + 无突发：硬顶就是 Quota。
	w := New(10, 0)
	if !w.Charge(10) || w.Charge(1) {
		t.Fatal("Quota=10/Burst=0 时硬顶应为 10")
	}
	if !w.Exhausted() || !w.BurstExhausted() {
		t.Fatal("无突发窗口用满后两个打满判定都应为 true")
	}
}

// TestBurstBoundaryCountAccurate 逐单位走到突发硬顶，
// 验证「突发额度用尽的边界上计数仍准」：每一步 Used/Remaining/台账都精确。
func TestBurstBoundaryCountAccurate(t *testing.T) {
	w := New(100, 20)
	for i := 1; i <= 120; i++ {
		if !w.Charge(1) {
			t.Fatalf("第 %d 个单位应可入账（硬顶 120）", i)
		}
		s := w.Snapshot()
		if s.Used != i {
			t.Fatalf("边界计数错误：第 %d 步 Used=%d", i, s.Used)
		}
		if s.Remaining != 120-i {
			t.Fatalf("第 %d 步 Remaining=%d， want %d", i, s.Remaining, 120-i)
		}
		if s.AcceptedUnits != int64(i) || s.AcceptedCalls != int64(i) {
			t.Fatalf("第 %d 步台账 accepted 计数错误: %+v", i, s)
		}
		switch {
		case i < 100:
			if w.Exhausted() {
				t.Fatalf("i=%d 基础配额未用尽，Exhausted 不应为 true", i)
			}
			if w.BurstExhausted() {
				t.Fatalf("i=%d 突发未用尽，BurstExhausted 不应为 true", i)
			}
		case i == 100:
			if !w.Exhausted() || w.BurstExhausted() {
				t.Fatalf("i=100 应刚好打满基础配额、但突发尚余 20")
			}
		case i < 120:
			if !w.Exhausted() || w.BurstExhausted() {
				t.Fatalf("i=%d 处于突发区间：Exhausted=true、BurstExhausted=false", i)
			}
		default: // i == 120
			if !w.Exhausted() || !w.BurstExhausted() {
				t.Fatal("i=120 时基础与突发都应打满")
			}
		}
	}

	// 精确边界之后的任何申请：一次都不放行，且拒绝逐笔记账。
	if w.Allow(1) || w.Charge(1) {
		t.Fatal("硬顶 120 到达后第 121 个单位必须被拦下")
	}
	s := w.Snapshot()
	if s.Used != 120 || s.RejectedCalls != 1 || s.RejectedUnits != 1 {
		t.Fatalf("边界后首次拒绝记账错误: %+v", s)
	}

	// 不同填充路径在边界上必须收敛到同一个准确账面。
	for _, fill := range [][]int{{100, 20}, {120}, {50, 50, 20}, {1, 119}} {
		x := New(100, 20)
		for _, n := range fill {
			if !x.Charge(n) {
				t.Fatalf("填充序列 %v 在 n=%d 处被误拒", fill, n)
			}
		}
		if got := x.Snapshot(); got.Used != 120 || got.Remaining != 0 ||
			got.AcceptedUnits != 120 || !x.BurstExhausted() {
			t.Fatalf("填充路径 %v 边界账面不收敛: %+v", fill, got)
		}
	}
}

// TestIncidentReplay1200OverIssuancesAccounted 完整复现题面事故口径：
// Q=100+Burst=20 先合法用满 120，随后 1200 次超发申请（每次 1..3 单位）
// 必须全部被拦、全部记账，组内累计永远停在 120，而不是 300。
func TestIncidentReplay1200OverIssuancesAccounted(t *testing.T) {
	const (
		quota     = 100
		burst     = 20
		hard      = quota + burst
		overCalls = 1200
	)
	w := New(quota, burst)

	legal := []int{40, 30, 20, 10, 20} // 合计恰好 120
	var legalUnits int64
	for _, n := range legal {
		if !w.Charge(n) {
			t.Fatalf("合法填充 n=%d 被误拒", n)
		}
		legalUnits += int64(n)
	}
	if legalUnits != hard {
		t.Fatalf("测试夹具错误：合法填充合计 %d != %d", legalUnits, hard)
	}

	var expectRejectedUnits int64
	for i := 0; i < overCalls; i++ {
		n := 1 + (i % 3) // 1,2,3 循环；1200 = 400 轮，单位合计 2400
		if w.Charge(n) {
			t.Fatalf("第 %d 次超发申请 n=%d 在硬顶已用时被放行（越顶）", i+1, n)
		}
		expectRejectedUnits += int64(n)
	}
	if expectRejectedUnits != 2400 {
		t.Fatalf("夹具期望超发单位合计应为 2400， got %d", expectRejectedUnits)
	}

	s := w.Snapshot()
	t.Logf("INCIDENT_REPORT quota=%d burst=%d hard=%d legal_units=%d "+
		"overissue_calls=%d rejected_calls=%d overissue_units=%d rejected_units=%d "+
		"used=%d accepted_units=%d ledger_gap=%d",
		quota, burst, hard, legalUnits, overCalls, s.RejectedCalls,
		expectRejectedUnits, s.RejectedUnits, s.Used, s.AcceptedUnits,
		s.Used-int(s.AcceptedUnits-s.ReleasedUnits))

	if s.Used != hard {
		t.Fatalf("事故后组内累计 Used=%d，必须停在硬顶 %d（题面旧实现放到了 300）", s.Used, hard)
	}
	if s.Remaining != 0 || !w.BurstExhausted() {
		t.Fatal("事故波后突发额度必须为精确打满状态")
	}
	if s.AcceptedUnits != hard || s.AcceptedCalls != int64(len(legal)) {
		t.Fatalf("合法入账台账错误: %+v", s)
	}
	if s.RejectedCalls != overCalls {
		t.Fatalf("1200 次超发必须逐笔记账：RejectedCalls=%d want 1200（旧实现 0 笔落账）", s.RejectedCalls)
	}
	if s.RejectedUnits != expectRejectedUnits {
		t.Fatalf("被拒单位数 %d 与独立累计 %d 对不上", s.RejectedUnits, expectRejectedUnits)
	}
	// 守恒闭合：Used == AcceptedUnits - ReleasedUnits，缺口必须为 0。
	if gap := s.Used - int(s.AcceptedUnits-s.ReleasedUnits); gap != 0 {
		t.Fatalf("台账不闭合，缺口=%d（存在未记账的放行/扣减）", gap)
	}
}

// TestConcurrentContainersReconcile 是「并发容器」端点：64 个容器 goroutine
// 各发 1000 个单位申请（同一组窗口），入账必须在容器分账与组台账之间
// 精确对上：成功单位恰好 120，且每一笔请求都有唯一决策落点。
func TestConcurrentContainersReconcile(t *testing.T) {
	const containers = 64
	const opsPerContainer = 1000
	const totalOps = containers * opsPerContainer

	w := New(100, 20)
	grantedUnits := make([]int64, containers)
	grantedCalls := make([]int64, containers)

	var wg sync.WaitGroup
	start := make(chan struct{})
	begin := time.Now()
	for c := 0; c < containers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			var units, calls int64
			for i := 0; i < opsPerContainer; i++ {
				if w.Charge(1) { // 全部为 1 单位，填满过程无块边界歧义
					units++
					calls++
				}
			}
			grantedUnits[c] = units
			grantedCalls[c] = calls
		}(c)
	}
	close(start)
	wg.Wait()
	waveElapsed := time.Since(begin)

	var sumUnits, sumCalls int64
	for c := 0; c < containers; c++ {
		sumUnits += grantedUnits[c]
		sumCalls += grantedCalls[c]
	}
	s := w.Snapshot()
	meanDecision := waveElapsed / totalOps
	t.Logf("CONCURRENT_REPORT containers=%d ops=%d wave_elapsed=%s mean_decision=%s "+
		"per_container_granted_sum=%d group_used=%d accepted_units=%d accepted_calls=%d "+
		"rejected_calls=%d",
		containers, totalOps, waveElapsed, meanDecision, sumUnits, s.Used,
		s.AcceptedUnits, s.AcceptedCalls, s.RejectedCalls)

	if sumUnits != 120 {
		t.Fatalf("并发容器分账之和=%d，必须恰好等于硬顶 120", sumUnits)
	}
	if sumCalls != 120 {
		t.Fatalf("并发容器成功调用数之和=%d，必须为 120", sumCalls)
	}
	if int64(s.Used) != sumUnits || s.AcceptedUnits != sumUnits || s.AcceptedCalls != sumCalls {
		t.Fatalf("容器分账与组台账对不上: sum=%d/%d snapshot=%+v", sumUnits, sumCalls, s)
	}
	if s.Used > 120 {
		t.Fatalf("并发下越顶 Used=%d", s.Used)
	}
	if s.AcceptedCalls+s.RejectedCalls != totalOps {
		t.Fatalf("决策总数不守恒: accepted=%d rejected=%d total=%d",
			s.AcceptedCalls, s.RejectedCalls, totalOps)
	}
	if s.RejectedCalls != totalOps-120 || s.RejectedUnits != totalOps-120 {
		t.Fatalf("拒绝台账错误: %+v", s)
	}
	// 并发波本身的平均判定耗时也要落在 10µs 门槛内（真实计时，含锁竞争）。
	if meanDecision > 10*time.Microsecond {
		t.Fatalf("并发波平均判定耗时 %s 超过 10µs", meanDecision)
	}
}

// TestConcurrentMixedChunkLedgerConservation 用 1..5 的变长块做并发申请，
// 不假设最终恰好到顶，而是强校验全量单位守恒：
// 每个发出的单位要么计入 AcceptedUnits，要么计入 RejectedUnits。
func TestConcurrentMixedChunkLedgerConservation(t *testing.T) {
	const containers = 32
	const opsPerContainer = 200

	w := New(100, 20)
	var wg sync.WaitGroup
	start := make(chan struct{})
	reqUnits := make([]int64, containers)
	gotUnits := make([]int64, containers)

	for c := 0; c < containers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			var requested, granted int64
			for i := 0; i < opsPerContainer; i++ {
				n := 1 + (c*7+i*3)%5 // 每个容器的 n 在 1..5 间循环排列
				requested += int64(n)
				if w.Charge(n) {
					granted += int64(n)
				}
			}
			reqUnits[c] = requested
			gotUnits[c] = granted
		}(c)
	}
	close(start)
	wg.Wait()

	var totalRequested, totalGrantedPerContainer int64
	for c := 0; c < containers; c++ {
		totalRequested += reqUnits[c]
		totalGrantedPerContainer += gotUnits[c]
	}
	s := w.Snapshot()
	t.Logf("MIXED_CONCURRENT_REPORT requests_units=%d granted_per_container=%d "+
		"accepted_units=%d rejected_units=%d used=%d",
		totalRequested, totalGrantedPerContainer, s.AcceptedUnits, s.RejectedUnits, s.Used)

	if s.Used > 120 {
		t.Fatalf("变长块并发下越顶 Used=%d", s.Used)
	}
	if int64(s.Used) != s.AcceptedUnits {
		t.Fatalf("无归还时 Used 必须等于 AcceptedUnits: %d vs %d", s.Used, s.AcceptedUnits)
	}
	if totalGrantedPerContainer != s.AcceptedUnits {
		t.Fatalf("各容器成功量之和 %d 与组 AcceptedUnits %d 不符",
			totalGrantedPerContainer, s.AcceptedUnits)
	}
	if s.AcceptedUnits+s.RejectedUnits != totalRequested {
		t.Fatalf("单位级守恒破裂：accepted=%d + rejected=%d != requested=%d（存在未记账单位）",
			s.AcceptedUnits, s.RejectedUnits, totalRequested)
	}
	if s.AcceptedCalls+s.RejectedCalls != int64(containers*opsPerContainer) {
		t.Fatal("调用级守恒破裂")
	}
}

// TestConcurrentBoundarySingleRemainingSlot 锁定硬顶前最后 1 个单位的
// 并发边界：256 个容器同时抢最后一个名额，必须恰好 1 个成功，账面精确到 120。
func TestConcurrentBoundarySingleRemainingSlot(t *testing.T) {
	w := New(100, 20)
	if !w.Charge(100) || !w.Charge(19) { // Used=119，只剩 1
		t.Fatal("边界夹具填充失败")
	}

	const contenders = 256
	start := make(chan struct{})
	var wg sync.WaitGroup
	won := make([]bool, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			won[i] = w.Charge(1)
		}(i)
	}
	close(start)
	wg.Wait()

	wins := 0
	for _, ok := range won {
		if ok {
			wins++
		}
	}
	s := w.Snapshot()
	t.Logf("BOUNDARY_RACE_REPORT contenders=%d wins=%d used=%d accepted_units=%d rejected_calls=%d",
		contenders, wins, s.Used, s.AcceptedUnits, s.RejectedCalls)
	if wins != 1 {
		t.Fatalf("最后一个单位必须恰好被 1 个容器抢到，实际 %d", wins)
	}
	if s.Used != 120 || s.Remaining != 0 || !w.BurstExhausted() {
		t.Fatalf("边界并发后账面错误: %+v", s)
	}
	if s.AcceptedUnits != 120 {
		t.Fatalf("AcceptedUnits=%d want 120", s.AcceptedUnits)
	}
	if s.RejectedCalls != contenders-1 {
		t.Fatalf("边界波拒绝数=%d want %d", s.RejectedCalls, contenders-1)
	}

	// 顶满后的第二波：全部拒绝，计数继续准确。
	var wg2 sync.WaitGroup
	allRejected := make([]bool, contenders)
	start2 := make(chan struct{})
	for i := 0; i < contenders; i++ {
		wg2.Add(1)
		go func(i int) {
			defer wg2.Done()
			<-start2
			allRejected[i] = !w.Charge(1)
		}(i)
	}
	close(start2)
	wg2.Wait()
	for i, ok := range allRejected {
		if !ok {
			t.Fatalf("顶满后第二波第 %d 个请求不应成功", i)
		}
	}
	s2 := w.Snapshot()
	if s2.Used != 120 || s2.RejectedCalls != int64((contenders-1)+contenders) {
		t.Fatalf("第二波后计数错误: %+v", s2)
	}
}

// TestConcurrentReleaseConservation 验证「借了还」两端：并发容器各自把
// 成功入账的单位全部归还后，Used 必须回到 0，且守恒式始终闭合。
func TestConcurrentReleaseConservation(t *testing.T) {
	const workers = 32
	const attempts = 300

	w := New(100, 20)
	held := make([]int64, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for c := 0; c < workers; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			<-start
			var h int64
			for i := 0; i < attempts; i++ {
				if w.Charge(1) {
					h++
				}
			}
			held[c] = h
		}(c)
	}
	close(start)
	wg.Wait()

	var totalHeld int64
	for c := range held {
		totalHeld += held[c]
	}
	if totalHeld != 120 {
		t.Fatalf("高并发申购后总持有=%d，必须恰好 120", totalHeld)
	}
	s := w.Snapshot()
	if s.Used != 120 || s.AcceptedUnits != totalHeld {
		t.Fatalf("归还前账面错误: %+v", s)
	}

	// 每个容器并发归还自己持有的全部单位。
	var wgR sync.WaitGroup
	released := make([]int, workers)
	for c := 0; c < workers; c++ {
		wgR.Add(1)
		go func(c int) {
			defer wgR.Done()
			released[c] = w.Release(int(held[c]))
		}(c)
	}
	wgR.Wait()
	var totalReleased int64
	for c := range released {
		totalReleased += int64(released[c])
	}
	s2 := w.Snapshot()
	t.Logf("RELEASE_REPORT held=%d released=%d used_after=%d released_ledger=%d",
		totalHeld, totalReleased, s2.Used, s2.ReleasedUnits)
	if totalReleased != totalHeld || s2.ReleasedUnits != totalHeld {
		t.Fatalf("归还量对账错误: released=%d ledger=%d held=%d",
			totalReleased, s2.ReleasedUnits, totalHeld)
	}
	if s2.Used != 0 {
		t.Fatalf("全部归还后 Used=%d，应为 0", s2.Used)
	}
	if gap := s2.Used - int(s2.AcceptedUnits-s2.ReleasedUnits); gap != 0 {
		t.Fatalf("归还后守恒缺口=%d", gap)
	}

	// 超额归还按 Used 截断，绝不为负。
	if got := w.Release(100); got != 0 {
		t.Fatalf("空窗口归还应返回 0， got %d", got)
	}
	if !w.Charge(5) || w.Release(100) != 5 {
		t.Fatal("Release 超过 Used 时应截断到实际持有量 5")
	}
	if w.Snapshot().Used != 0 {
		t.Fatal("截断归还后 Used 必须为 0 而非负数")
	}
}

// TestDecisionLatencyWithin10Microseconds 对真实 Charge 决策计时，
// 以题面 10µs 为硬门槛。口径分两层，避免把宿主机调度抖动误判成判定耗时：
//
//  1. 批计时硬门：500 批 × 每批 2000 次连续决策，批墙钟除以批大小得到
//     该批单决策均值；要求最慢一批的均值仍 < 10µs（与 testing.B 的
//     ns/op 同一测量口径，但比单次计时稳定得多）。
//  2. 逐笔分位数：10 万次单次计时的 mean/p50/p99/p999 与超过 10µs 的
//     原始样本数如实打印，用于观察共享宿主上的 OS 调度尾部。
func TestDecisionLatencyWithin10Microseconds(t *testing.T) {
	const (
		decisions = 100_000
		batchSize = 2000
		batches   = 500
		gate      = 10 * time.Microsecond
	)
	w := New(1<<60, 0) // 大热窗口：被测的是判定+记账本身，不是容量拒绝路径

	for i := 0; i < 2000; i++ { // 预热，避开首次调度/缓存抖动
		if !w.Charge(1) {
			t.Fatal("预热 Charge 失败")
		}
	}

	// 第一层：批计时硬门。
	batchMeans := make([]time.Duration, batches)
	for b := 0; b < batches; b++ {
		t0 := time.Now()
		for i := 0; i < batchSize; i++ {
			if !w.Charge(1) {
				t.Fatal("批计时循环中的 Charge 不应失败")
			}
		}
		batchMeans[b] = time.Since(t0) / batchSize
	}
	batchSorted := append([]time.Duration(nil), batchMeans...)
	sort.Slice(batchSorted, func(i, j int) bool { return batchSorted[i] < batchSorted[j] })
	var batchSum time.Duration
	for _, d := range batchMeans {
		batchSum += d
	}
	batchMeanAvg := batchSum / batches
	batchP99 := batchSorted[(batches-1)*99/100]
	batchMax := batchSorted[batches-1]
	t.Logf("LATENCY_BATCH_REPORT batches=%d batch_size=%d mean_of_batch_means=%s "+
		"batch_p99=%s slowest_batch_mean=%s gate=%s",
		batches, batchSize, batchMeanAvg, batchP99, batchMax, gate)
	if batchMax >= gate {
		t.Fatalf("最慢批的单决策均值 %s 达到/超过 10µs 门槛（总均值 %s, p99 %s）",
			batchMax, batchMeanAvg, batchP99)
	}

	// 第二层：逐笔样本分布（如实记录尾部；单次 >10µs 多为共享宿主的
	// 调度离群，不是这个几十纳秒函数的执行成本，故不作硬门）。
	samples := make([]time.Duration, decisions)
	overGate := 0
	for i := 0; i < decisions; i++ {
		t0 := time.Now()
		if !w.Charge(1) {
			t.Fatal("计时循环中的 Charge 不应失败")
		}
		d := time.Since(t0)
		samples[i] = d
		if d > gate {
			overGate++
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

	var sum time.Duration
	for _, d := range samples {
		sum += d
	}
	mean := sum / decisions
	percentile := func(q float64) time.Duration {
		idx := int(float64(decisions-1) * q)
		return samples[idx]
	}
	p50 := percentile(0.50)
	p99 := percentile(0.99)
	p999 := percentile(0.999)
	maxD := samples[decisions-1]
	t.Logf("LATENCY_SAMPLE_REPORT decisions=%d mean=%s p50=%s p99=%s p999=%s max=%s "+
		"raw_samples_over_10us=%d (%.4f%%, 宿主调度尾部)",
		decisions, mean, p50, p99, p999, maxD, overGate,
		100*float64(overGate)/float64(decisions))

	if mean >= gate || p99 >= gate {
		t.Fatalf("逐笔 mean=%s p99=%s 超出 10µs 门槛", mean, p99)
	}
}

// TestChargeZeroAllocation 保证热路径不产生堆分配，避免高并发下 GC 拖慢判定。
func TestChargeZeroAllocation(t *testing.T) {
	w := New(1<<60, 0)
	allocs := testing.AllocsPerRun(10000, func() {
		if !w.Charge(1) {
			t.Fatal("Charge 失败")
		}
	})
	if allocs != 0 {
		t.Fatalf("Charge 热路径平均分配 %.2f 次/笔，要求 0", allocs)
	}
}

// TestMemoryFootprintUnder8MB 在宿主级规模（2 万个组窗口，每个都含完整
// 台账与锁）下实测存活堆增量，门槛 8MiB。测量前/后各做两次 GC，
// 舰队同时挂到包级 sink 并 KeepAlive，防止把被回收的垃圾误算成占用。
// 每次进入先清空 sink 并回收上一轮（-count=N）遗留的舰队，保证基线干净。
func TestMemoryFootprintUnder8MB(t *testing.T) {
	const groups = 20_000
	const minBytesPerGroup = 64 // 每个 Window 至少含 9 个 int/int64 字段

	burstMemorySink = nil
	runtime.GC()
	runtime.GC()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	fleet := make([]*Window, groups)
	for i := range fleet {
		w := New(100, 20)
		if !w.Charge(100) || !w.Charge(20) {
			t.Fatalf("舰队第 %d 个窗口填充失败", i)
		}
		fleet[i] = w
	}
	burstMemorySink = fleet // 强引用，确保 GC 不回收
	runtime.KeepAlive(fleet)

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(fleet)

	delta := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	perGroup := float64(delta) / float64(groups)
	t.Logf("MEMORY_REPORT groups=%d heap_before=%.3fMiB heap_after=%.3fMiB "+
		"delta=%.3fMiB per_group=%.1fB limit=8MiB",
		groups,
		float64(before.HeapAlloc)/float64(burstAcceptMiB),
		float64(after.HeapAlloc)/float64(burstAcceptMiB),
		float64(delta)/float64(burstAcceptMiB),
		perGroup)

	// 下界 sanity：舰队必须真的出现在存活堆里（防止 0.0x MiB 的假通过）。
	if delta < int64(groups)*minBytesPerGroup {
		t.Fatalf("内存增量 %d 字节低于 %d 个窗口的理论下限 %d，测量口径无效",
			delta, groups, groups*minBytesPerGroup)
	}
	if delta >= 8<<20 {
		t.Fatalf("%d 个组窗口台账存活堆增量 %.2fMiB，超过 8MiB 门槛",
			groups, float64(delta)/float64(burstAcceptMiB))
	}
}

// TestStatsSnapshotConsistent 覆盖混合顺序操作下快照字段的逐笔一致性。
func TestStatsSnapshotConsistent(t *testing.T) {
	w := New(10, 5) // 硬顶 15
	w.Charge(4)     // accepted units 4
	w.Charge(6)     // Used 10，基础打满
	w.Charge(5)     // 突发补满，Used 15
	w.Charge(1)     // 拒绝
	w.Charge(100)   // 拒绝
	w.Release(3)    // Used 12
	w.Release(100)  // 截断到 Used=12，实际归还 12 → Used 0

	want := Stats{
		Quota: 10, Burst: 5, HardLimit: 15, Used: 0, Remaining: 15,
		AcceptedCalls: 3, AcceptedUnits: 15,
		RejectedCalls: 2, RejectedUnits: 101,
		ReleasedUnits: 15,
	}
	assertStats(t, w, want)
}

// splitProtocolWindow 复刻基线「Allow 纯判定 + 调用方手动改裸 Used」的
// 判定/记账分离协议（仅用于对照测试），以确定性交错复现 TOCTOU 越顶。
// 它只在单个 goroutine 里按脚本顺序驱动，因此即使 -race 也无数据竞争。
type splitProtocolWindow struct {
	quota int
	burst int
	used  int
}

func (s *splitProtocolWindow) allow(n int) bool {
	return n > 0 && s.quota > 0 && s.used+n <= s.quota+s.burst
}

func (s *splitProtocolWindow) commit(n int) { s.used += n }

// TestBeforeAfterSplitDecisionContrast 给出题面事故机制的确定性对照：
// 两个容器在任何一笔记账之前都通过了 Allow(120)，旧分离协议随后各自
// 记账，账面越顶到 240（与「累计用到 300 才拦下」同一类失配）；
// 修复后的原子 Charge 把同一交错串行化，只放行第一笔，账面精确停在 120。
func TestBeforeAfterSplitDecisionContrast(t *testing.T) {
	old := &splitProtocolWindow{quota: 100, burst: 20}
	aOK := old.allow(120) // 容器 A 判定：used=0，通过
	bOK := old.allow(120) // 容器 B 在 A 记账前判定：仍看到 used=0，通过
	old.commit(120)       // A 手动记账
	old.commit(120)       // B 手动记账

	if !aOK || !bOK {
		t.Fatal("对照夹具：两笔判定在记账前都应通过")
	}
	t.Logf("CONTRAST_SPLIT_PROTOCOL both_allowed_before_commit=true "+
		"naive_used=%d cap=120 overshoot=%.0f%%",
		old.used, 100*float64(old.used-120)/120)
	if old.used != 240 {
		t.Fatalf("旧分离协议受控交错应越顶到 240，实际 %d", old.used)
	}

	fixed := New(100, 20)
	if !fixed.Charge(120) {
		t.Fatal("修复后第一笔 120 应原子入账")
	}
	if fixed.Charge(120) {
		t.Fatal("修复后第二笔在硬顶已用时必须被拒绝")
	}
	if s := fixed.Snapshot(); s.Used != 120 || s.AcceptedCalls != 1 || s.RejectedCalls != 1 {
		t.Fatalf("修复后同一交错账面错误: %+v", s)
	}
}
