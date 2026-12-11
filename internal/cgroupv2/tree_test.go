package cgroupv2

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"gosched/internal/model"
)

// 场景复现：父组限额 100、子组限额 200，
// 子组用到 100 就必须被拦下，一个单位也不许多。
func TestTreeParentCapsChild(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "parent", "", 100)
	mustAdd(t, tr, "child", "parent", 200)

	for i := 0; i < 10; i++ {
		if err := tr.Charge("child", 10); err != nil {
			t.Fatalf("第 %d 次申请 10 应成功：%v", i+1, err)
		}
	}
	if err := tr.Charge("child", 1); err != model.ErrFull {
		t.Fatalf("用到 100 后应被父组拦下，得到：%v", err)
	}
	if got := tr.Used("child"); got != 100 {
		t.Fatalf("子组用量应停在 100，实际 %d（超限 %d）", got, got-100)
	}
	if got := tr.Used("parent"); got != 100 {
		t.Fatalf("父组聚合用量应为 100，实际 %d", got)
	}
	if eff := tr.EffectiveLimit("child"); eff != 100 {
		t.Fatalf("生效限额应取父子较小值 100，实际 %d", eff)
	}
}

// 并发消耗：16 个 goroutine 抢 1000 额度，最终必须恰好 1000，零超限。
func TestTreeConcurrentCharge(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "parent", "", 1000)
	mustAdd(t, tr, "child", "parent", 100000)

	const workers = 16
	var wg sync.WaitGroup
	granted := make([]int, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for tr.Charge("child", 1) == nil {
				granted[w]++
			}
		}(w)
	}
	wg.Wait()

	total := 0
	for _, g := range granted {
		total += g
	}
	if total != 1000 {
		t.Fatalf("并发发放总额应恰好 1000，实际 %d", total)
	}
	if got := tr.Used("parent"); got != 1000 {
		t.Fatalf("父组聚合应为 1000，实际 %d（超限 %d）", got, got-1000)
	}
}

// 父组不设限：子组只受自身限额约束，两端口径一致。
func TestTreeUnlimitedParent(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "parent", "", 0) // 不限
	mustAdd(t, tr, "child", "parent", 150)

	const workers = 8
	var wg sync.WaitGroup
	granted := make([]int, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for tr.Charge("child", 1) == nil {
				granted[w]++
			}
		}(w)
	}
	wg.Wait()

	total := 0
	for _, g := range granted {
		total += g
	}
	if total != 150 {
		t.Fatalf("父不限时子组应发到自身限额 150，实际 %d", total)
	}
	if eff := tr.EffectiveLimit("child"); eff != 150 {
		t.Fatalf("父不限时生效限额应为自身 150，实际 %d", eff)
	}
	// 释放后全额可再申请，账目两端对得上。
	if err := tr.Release("child", 150); err != nil {
		t.Fatal(err)
	}
	if got := tr.Used("parent"); got != 0 {
		t.Fatalf("释放后父组聚合应归零，实际 %d", got)
	}
	if err := tr.Charge("child", 150); err != nil {
		t.Fatalf("释放后应能再申请 150：%v", err)
	}
}

// 层级频繁调整：限额改来改去、子树搬来搬去，
// 生效限额与聚合用量每次都和影子模型重算结果一致——不漂移。
func TestTreeEffectiveNoDrift(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "root", "", 0)
	mustAdd(t, tr, "a", "root", 0)
	mustAdd(t, tr, "b", "root", 0)
	mustAdd(t, tr, "leaf", "a", 0)

	// 影子模型：测试侧独立维护 parent/limit，现算期望值。
	parent := map[string]string{"root": "", "a": "root", "b": "root", "leaf": "a"}
	limit := map[string]int{"root": 0, "a": 0, "b": 0, "leaf": 0}

	wantEffective := func(name string) int {
		eff := 0
		for n := name; n != ""; n = parent[n] {
			if l := limit[n]; l > 0 && (eff == 0 || l < eff) {
				eff = l
			}
		}
		return eff
	}

	if err := tr.Charge("leaf", 5); err != nil {
		t.Fatal(err)
	}
	parents := []string{"a", "b", "root"}
	limits := []int{0, 1000, 640, 2000, 320}
	for i := 0; i < 500; i++ {
		// 随机化但确定性地调整限额与挂载点。
		nl := limits[i%len(limits)]
		if err := tr.SetLimit("leaf", nl); err != nil {
			t.Fatal(err)
		}
		limit["leaf"] = nl
		al := limits[(i+2)%len(limits)]
		if err := tr.SetLimit("a", al); err != nil {
			t.Fatal(err)
		}
		limit["a"] = al

		np := parents[i%len(parents)]
		if np == parent["leaf"] {
			np = parents[(i+1)%len(parents)]
		}
		if err := tr.Move("leaf", np); err != nil {
			t.Fatalf("第 %d 次挂载到 %s 失败：%v", i, np, err)
		}
		parent["leaf"] = np

		if got, want := tr.EffectiveLimit("leaf"), wantEffective("leaf"); got != want {
			t.Fatalf("第 %d 次调整后生效限额漂移：得 %d，应为 %d", i, got, want)
		}
		// 聚合账目不随搬迁漂移：root 始终背着全部 5 单位。
		if got := tr.Used("root"); got != 5 {
			t.Fatalf("第 %d 次调整后 root 聚合漂移：得 %d，应为 5", i, got)
		}
		if got := tr.Used("leaf"); got != 5 {
			t.Fatalf("第 %d 次调整后 leaf 用量漂移：得 %d，应为 5", i, got)
		}
	}
}

// 成环与越限搬迁都要被拒绝。
func TestTreeMoveGuards(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "root", "", 0)
	mustAdd(t, tr, "a", "root", 0)
	mustAdd(t, tr, "leaf", "a", 0)

	if err := tr.Move("a", "leaf"); err != model.ErrConflict {
		t.Fatalf("挂到自己后代下应拒绝，得到：%v", err)
	}
	if err := tr.Charge("leaf", 60); err != nil {
		t.Fatal(err)
	}
	mustAdd(t, tr, "tight", "root", 50)
	if err := tr.Move("leaf", "tight"); err != model.ErrFull {
		t.Fatalf("带着 60 用量搬进限额 50 的组应拒绝，得到：%v", err)
	}
	if got := tr.Used("tight"); got != 0 {
		t.Fatalf("被拒绝的搬迁不得改动账目，tight 聚合为 %d", got)
	}
}

// 判定延迟：深度 3 的链上连续 20 万次判定，平均必须在 10 微秒内。
func TestTreeChargeLatency(t *testing.T) {
	tr := NewTree()
	mustAdd(t, tr, "root", "", 0)
	mustAdd(t, tr, "mid", "root", 0)
	mustAdd(t, tr, "leaf", "mid", 0)

	const rounds = 200000
	start := time.Now()
	for i := 0; i < rounds; i++ {
		if err := tr.Charge("leaf", 1); err != nil {
			t.Fatal(err)
		}
	}
	avg := time.Since(start) / rounds
	if avg > 10*time.Microsecond {
		t.Fatalf("单次判定平均 %v，超过 10µs 上限", avg)
	}
	t.Logf("单次判定平均 %v", avg)
}

// 内存：1 万个节点的树，堆增量不得超过 8MB。
func TestTreeMemoryFootprint(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	tr := NewTree()
	mustAdd(t, tr, "root", "", 0)
	for i := 0; i < 10000; i++ {
		name := fmt.Sprintf("g%05d", i)
		if err := tr.Add(name, "root", 1000); err != nil {
			t.Fatal(err)
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	grew := after.HeapAlloc - before.HeapAlloc
	if grew > 8<<20 {
		t.Fatalf("1 万节点堆增量 %d 字节，超过 8MB", grew)
	}
	t.Logf("1 万节点堆增量 %d 字节", grew)
	runtime.KeepAlive(tr)
}

func mustAdd(t *testing.T, tr *Tree, name, parent string, limit int) {
	t.Helper()
	if err := tr.Add(name, parent, limit); err != nil {
		t.Fatalf("Add(%s): %v", name, err)
	}
}
