package share

import (
	"math/rand"
	"testing"
)

// 权重频繁变更后份额仍然收敛：变更期间不饿死任务、不变更后按新权重收敛。
func TestChurnThenConverge(t *testing.T) {
	cases := []struct {
		name string
		w    map[int]int
	}{
		{"1:2", map[int]int{0: 1, 1: 2}},
		{"1:2:3:4", map[int]int{0: 1, 1: 2, 2: 3, 3: 4}},
		{"1:1", map[int]int{0: 1, 1: 1}},
		{"1:7", map[int]int{0: 1, 1: 7}},
	}
	rng := rand.New(rand.NewSource(42))
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := NewSchedulerWindow(defaultWindow)
			ids := make([]int, 0, len(c.w))
			for id := range c.w {
				ids = append(ids, id)
				mustAdd(t, s, id, 1)
			}
			// 前 6000 次里每 3 次改一次权重，权重在 1..40 间随机。
			for i := 0; i < 6000; i++ {
				if i%3 == 0 {
					for _, id := range ids {
						if err := s.SetWeight(id, 1+rng.Intn(40)); err != nil {
							t.Fatalf("SetWeight 失败：%v", err)
						}
					}
				}
				_, _ = s.Dispatch()
			}
			// 变更结束，固定到目标权重，再跑满两个窗口让偏差收敛。
			for _, id := range ids {
				if err := s.SetWeight(id, c.w[id]); err != nil {
					t.Fatalf("SetWeight 失败：%v", err)
				}
			}
			for i := 0; i < 2*defaultWindow; i++ {
				_, _ = s.Dispatch()
			}
			snap := s.Snapshot()
			if !snap.Conserved() {
				t.Fatalf("份额不守恒：%v", snap.Counts)
			}
			if d := snap.Deviation(); d >= limitDeviation {
				t.Fatalf("变更收敛后偏差应低于 5%%：%.4f %v", d, snap.Counts)
			}
		})
	}
}

// 几十轮反复变更、每轮长度不同，变更结束后仍收敛。
func TestRepeatedChurnRounds(t *testing.T) {
	target := map[int]int{0: 1, 1: 2, 2: 3}
	s := NewSchedulerWindow(defaultWindow)
	for id := range target {
		mustAdd(t, s, id, 1)
	}
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 50; round++ {
		for id := range target {
			if err := s.SetWeight(id, 1+rng.Intn(64)); err != nil {
				t.Fatalf("SetWeight 失败：%v", err)
			}
		}
		for i := 0; i < 50+round; i++ {
			_, _ = s.Dispatch()
		}
	}
	for id, w := range target {
		if err := s.SetWeight(id, w); err != nil {
			t.Fatalf("SetWeight 失败：%v", err)
		}
	}
	for i := 0; i < 2*defaultWindow; i++ {
		_, _ = s.Dispatch()
	}
	snap := s.Snapshot()
	if d := snap.Deviation(); d >= limitDeviation {
		t.Fatalf("反复变更后偏差应低于 5%%：%.4f %v", d, snap.Counts)
	}
	// 三个任务应保持约 1:2:3（取整允许个位数误差）。
	unit := float64(snap.Total) / 6
	for id, want := range map[int]float64{0: unit, 1: 2 * unit, 2: 3 * unit} {
		if diff := float64(snap.Counts[id]) - want; diff > 2 || diff < -2 {
			t.Fatalf("任务 %d 应约为 %.2f：%v total=%d", id, want, snap.Counts, snap.Total)
		}
	}
}

// 变更期间不得饿死任何仍然有权重的任务：每个任务在任意足够长的窗口里都拿到分片。
func TestNoStarvationDuringChurn(t *testing.T) {
	s := NewSchedulerWindow(defaultWindow)
	const n = 4
	for id := 0; id < n; id++ {
		mustAdd(t, s, id, 1+id)
	}
	rng := rand.New(rand.NewSource(11))
	last := make([]int64, n)
	for i := 0; i < 5000; i++ {
		if i%2 == 0 {
			// 权重在极悬殊的区间里来回跳：1..200。
			for id := 0; id < n; id++ {
				if err := s.SetWeight(id, 1+rng.Intn(200)); err != nil {
					t.Fatalf("SetWeight 失败：%v", err)
				}
			}
		}
		id, ok := s.Dispatch()
		if !ok {
			t.Fatal("有可运行任务却调度失败")
		}
		last[id] = int64(i)
	}
	snap := s.Snapshot()
	for id := 0; id < n; id++ {
		if snap.Counts[id] == 0 {
			t.Fatalf("任务 %d 在变更期间被饿死：%v", id, snap.Counts)
		}
	}
}

// 权重在 0 与非零之间反复切换后，恢复权重即收敛。
func TestZeroWeightChurnThenConverge(t *testing.T) {
	s := NewSchedulerWindow(defaultWindow)
	mustAdd(t, s, 0, 1)
	mustAdd(t, s, 1, 1)
	mustAdd(t, s, 2, 1)
	for i := 0; i < 1500; i++ {
		if i%5 == 0 {
			w := 0
			if (i/5)%2 == 0 {
				w = 3
			}
			if err := s.SetWeight(2, w); err != nil {
				t.Fatalf("SetWeight 失败：%v", err)
			}
		}
		_, _ = s.Dispatch()
	}
	must2 := func(id, w int) {
		t.Helper()
		if err := s.SetWeight(id, w); err != nil {
			t.Fatalf("SetWeight 失败：%v", err)
		}
	}
	must2(0, 1)
	must2(1, 2)
	must2(2, 3)
	for i := 0; i < 2*defaultWindow; i++ {
		_, _ = s.Dispatch()
	}
	snap := s.Snapshot()
	if d := snap.Deviation(); d >= limitDeviation {
		t.Fatalf("零权重反复切换后偏差应低于 5%%：%.4f %v", d, snap.Counts)
	}
}
