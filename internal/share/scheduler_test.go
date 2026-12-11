package share

import (
	"sync"
	"testing"
	"time"

	"gosched/internal/model"
)

// 题面验收阈值。
const (
	limitDeviation  = 0.05            // 份额偏差 < 5%
	limitSwitchNs   = 100_000         // 切换 < 0.1 毫秒
	limitMemBytes   = 8 * 1024 * 1024 // 内存 < 8MB
	defaultWindow   = DefaultWindow   // 份额统计窗口
	incidentWeights = "1:2"           // 事故权重
)

// incidentCounts 是事故基线的分片数：1:1 轮转下权重 1 和 2 各拿一半。
func incidentCounts(total int64) map[int]int64 {
	return map[int]int64{0: total / 2, 1: total / 2}
}

// TestIncidentLegacyFiftyPercent 复现事故：旧轮转模型把 1:2 的分成 1:1，
// 份额偏差正好 50%。
func TestIncidentLegacyFiftyPercent(t *testing.T) {
	rr := NewRoundRobin([]int{0, 1})
	got := rr.Run(1000)
	if got[0] != 500 || got[1] != 500 {
		t.Fatalf("旧模型应各拿一半：%v", got)
	}
	w := map[int]int{0: 1, 1: 2}
	if d := ShareDeviation(got, w); d < 0.49 || d > 0.51 {
		t.Fatalf("旧模型份额偏差应为 50%%：%.3f", d)
	}
	if d := ShareDeviation(incidentCounts(1000), w); d < 0.49 || d > 0.51 {
		t.Fatalf("事故基线偏差应为 50%%：%.3f", d)
	}
}

// TestWeightedShareConverges 权重 1:2 时，新调度器的份额收敛到 1:2。
func TestWeightedShareConverges(t *testing.T) {
	s := NewScheduler()
	mustAdd(t, s, 0, 1)
	mustAdd(t, s, 1, 2)
	for i := 0; i < 10*defaultWindow; i++ {
		if _, ok := s.Dispatch(); !ok {
			t.Fatal("有可运行任务却调度失败")
		}
	}
	snap := s.Snapshot()
	if !snap.Conserved() {
		t.Fatalf("份额之和应等于总量 %d：%v", snap.Total, snap.Counts)
	}
	if snap.Total != int64(defaultWindow) {
		t.Fatalf("窗口应填满 %d 个分片：%d", defaultWindow, snap.Total)
	}
	if d := snap.Deviation(); d >= limitDeviation {
		t.Fatalf("份额偏差应低于 5%%：%.4f（%v）", d, snap.Counts)
	}
	// 1:2 应约等于 1/3 : 2/3。
	want0 := float64(snap.Total) / 3
	if diff := float64(snap.Counts[0]) - want0; diff > 2 || diff < -2 {
		t.Fatalf("1:2 的第一份应约为总量的 1/3：%v", snap.Counts)
	}
}

// TestEqualWeightsBothEnds 等权重一端：全 1 时严格均分；单任务时全拿。
func TestEqualWeightsBothEnds(t *testing.T) {
	s := NewScheduler()
	for i := 0; i < 4; i++ {
		mustAdd(t, s, i, 1)
	}
	for i := 0; i < 4*defaultWindow; i++ {
		_, _ = s.Dispatch()
	}
	snap := s.Snapshot()
	if d := snap.Deviation(); d != 0 {
		t.Fatalf("等权重应零偏差：%.6f %v", d, snap.Counts)
	}
	for i := 0; i < 4; i++ {
		if snap.Counts[i] != int64(defaultWindow)/4 {
			t.Fatalf("等权重应均分：%v", snap.Counts)
		}
	}

	single := NewScheduler()
	mustAdd(t, single, 7, 3)
	for i := 0; i < 100; i++ {
		id, ok := single.Dispatch()
		if !ok || id != 7 {
			t.Fatalf("单任务应稳定调度到它：id=%d ok=%v", id, ok)
		}
	}
	if got := single.Snapshot(); got.Counts[7] != 100 || got.Total != 100 {
		t.Fatalf("单任务应全拿：%+v", got)
	}
}

// TestZeroAndEmptyEdges 零权重、空调度器、非法参数。
func TestZeroAndEmptyEdges(t *testing.T) {
	s := NewScheduler()
	if _, ok := s.Dispatch(); ok {
		t.Fatal("空调度器不应派发任务")
	}
	if got := s.Snapshot(); got.Total != 0 || !got.Conserved() {
		t.Fatalf("空调度器快照应为零且守恒：%+v", got)
	}
	if err := s.Add(1, -1); err != model.ErrBadOption {
		t.Fatalf("负权重应拒绝：%v", err)
	}
	mustAdd(t, s, 1, 0)
	if _, ok := s.Dispatch(); ok {
		t.Fatal("全零权重不应派发任务")
	}
	if err := s.Add(1, 2); err != model.ErrConflict {
		t.Fatalf("重复 ID 应冲突：%v", err)
	}
	if err := s.SetWeight(99, 1); err != model.ErrNotFound {
		t.Fatalf("未知 ID 应报不存在：%v", err)
	}
	// 一个任务停止参与后，另一个应全拿。
	mustAdd(t, s, 2, 1)
	for i := 0; i < 200; i++ {
		_, _ = s.Dispatch()
	}
	snap := s.Snapshot()
	if snap.Counts[1] != 0 {
		t.Fatalf("零权重任务不应拿到分片：%v", snap.Counts)
	}
	if d := snap.Deviation(); d != 0 {
		t.Fatalf("零权重任务不参与偏差计算：%.6f", d)
	}
}

// TestSwitchLatency 单次切换（一次 Dispatch）的墙钟耗时应远低于 0.1 毫秒。
// 取多次调度的均值，避免个别调度被系统抢占拉高。
func TestSwitchLatency(t *testing.T) {
	s := NewScheduler()
	for i := 0; i < 4; i++ {
		mustAdd(t, s, i, i+1)
	}
	const n = 200_000
	start := time.Now()
	for i := 0; i < n; i++ {
		_, _ = s.Dispatch()
	}
	avg := time.Since(start) / n
	if avg >= time.Duration(limitSwitchNs) {
		t.Fatalf("单次切换均耗时 %v，超过 %v", avg, time.Duration(limitSwitchNs))
	}
	if snap := s.Snapshot(); snap.Switches == 0 {
		t.Fatal("多任务间应发生切换")
	}
	t.Logf("单次切换均耗时 %v（%.2f µs）", avg, float64(avg.Nanoseconds())/1000)
}

func mustAdd(t *testing.T, s *Scheduler, id, w int) {
	t.Helper()
	if err := s.Add(id, w); err != nil {
		t.Fatalf("Add(%d,%d) 失败：%v", id, w, err)
	}
}

// TestConcurrentDispatch 并发调度：份额守恒、每任务计数一致、无丢无重。
func TestConcurrentDispatch(t *testing.T) {
	s := NewSchedulerWindow(1 << 20) // 大窗口，便于核对累计计数
	mustAdd(t, s, 0, 1)
	mustAdd(t, s, 1, 2)
	mustAdd(t, s, 2, 3)

	const workers, per = 16, 500
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, ok := s.Dispatch(); !ok {
					t.Error("并发下调度失败")
					return
				}
			}
		}()
	}
	wg.Wait()

	snap := s.Snapshot()
	if snap.Total != workers*per {
		t.Fatalf("总分片数应为 %d：%d", workers*per, snap.Total)
	}
	if !snap.Conserved() {
		t.Fatalf("份额之和应等于总量：%v total=%d", snap.Counts, snap.Total)
	}
	if d := snap.Deviation(); d >= limitDeviation {
		t.Fatalf("并发下偏差应低于 5%%：%.4f %v", d, snap.Counts)
	}
	sum := snap.Counts[0] + snap.Counts[1] + snap.Counts[2]
	if sum != snap.Total {
		t.Fatalf("计数不守恒：%v", snap.Counts)
	}
}
