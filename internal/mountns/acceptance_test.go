package mountns

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gosched/internal/model"
)

// incidentFileCount 是事故规模：同一目标被挂两次，源里各有 300 个同名文件。
const incidentFileCount = 300

// incidentNames 生成 n 个有序文件名，两个源使用完全相同的名字集合。
func incidentNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("file-%04d.txt", i)
	}
	return names
}

// incidentSpec 构造事故规格：同一归一化目标 /data 的两条挂载，
// 两个源各携带 300 个同名文件（第二条还是 Shared 挂载）。
func incidentSpec(n int) []Mount {
	names := incidentNames(n)
	return []Mount{
		{Source: "/src/a", Target: "/data", Shared: false, Files: append([]string(nil), names...)},
		{Source: "/src/b", Target: "/data", Shared: true, Files: append([]string(nil), names...)},
	}
}

// writeRealFiles 在 dir 下写出 n 个普通文件（外加一个应被视图忽略的子目录）。
func writeRealFiles(t *testing.T, dir string, n int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "subdir"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("file-%04d.txt", i)
		if err := os.WriteFile(filepath.Join(dir, name), []byte("content-"+name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// 路径归一化：同一目标的各种写法必须落到同一键。
func TestNormalizeTarget(t *testing.T) {
	cases := map[string]string{
		"/data":        "/data",
		"/data/":       "/data",
		"//data//":     "/data",
		"/data/./":     "/data",
		"/mnt/../data": "/data",
		"/":            "/",
		"/a/b/../c":    "/a/c",
	}
	for in, want := range cases {
		if got := NormalizeTarget(in); got != want {
			t.Errorf("NormalizeTarget(%q)=%q want %q", in, got, want)
		}
	}
	if NormalizeTarget("") != "" {
		t.Fatal("空目标归一化应为空串，交由校验层报 ErrBadOption")
	}
}

// 启动前整批校验：归一化后重复目标被拒，且不修改入参写法。
func TestCheckRejectsNormalizedDuplicates(t *testing.T) {
	if err := Check([]Mount{{Source: "/a", Target: "/x"}, {Source: "/b", Target: "/y"}}); err != nil {
		t.Fatalf("不重复规格应通过：%v", err)
	}
	if err := Check(nil); err != nil {
		t.Fatalf("空规格应通过：%v", err)
	}
	dupVariants := [][2]string{
		{"/data", "/data"},
		{"/data", "/data/"},
		{"/data/", "//data/./"},
		{"/mnt/../data", "/data"},
		{"/", "/"},
	}
	for _, p := range dupVariants {
		ms := []Mount{{Source: "/a", Target: p[0]}, {Source: "/b", Target: p[1]}}
		if err := Check(ms); !errors.Is(err, model.ErrConflict) {
			t.Fatalf("目标 %q 与 %q 应判重复 ErrConflict，实际 %v", p[0], p[1], err)
		}
		if ms[0].Target != p[0] || ms[1].Target != p[1] {
			t.Fatal("Check 不应改写输入 Mount 的 Target")
		}
	}
	if err := Check([]Mount{{Source: "", Target: "/x"}}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空源应 ErrBadOption：%v", err)
	}
	if err := Check([]Mount{{Source: "/a", Target: ""}}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空目标应 ErrBadOption：%v", err)
	}
}

// 门 1：单条挂载端点对重复目标（含归一化等价写法）一律拒绝，先到挂载原样保留。
func TestDuplicateTargetRejectedViaSingleMount(t *testing.T) {
	tbl := New()
	first := Mount{Source: "/src/a", Target: "/data", Files: incidentNames(incidentFileCount)}
	if err := tbl.Mount(first); err != nil {
		t.Fatalf("首次挂载应成功：%v", err)
	}
	variants := []string{"/data", "/data/", "//data", "/data/./", "/mnt/../data"}
	for _, target := range variants {
		err := tbl.Mount(Mount{Source: "/src/b", Target: target, Files: incidentNames(incidentFileCount)})
		if !errors.Is(err, model.ErrConflict) {
			t.Fatalf("重复目标写法 %q 应返回 ErrConflict，实际 %v", target, err)
		}
	}
	if tbl.Len() != 1 {
		t.Fatalf("拒绝后挂载表应只有 1 条，实际 %d", tbl.Len())
	}
	got, ok := tbl.Get("/data/") // 用带尾斜杠的写法查询，验证同一键
	if !ok {
		t.Fatal("归一化查询应命中 /data")
	}
	if got.Source != "/src/a" || got.Target != "/data" || len(got.Files) != incidentFileCount {
		t.Fatalf("先到的挂载被改动：%+v", got)
	}
	// 返回副本与表内状态隔离。
	got.Files[0] = "tampered"
	again, _ := tbl.Get("/data")
	if again.Files[0] != "file-0000.txt" {
		t.Fatal("Get 返回的 Files 应是副本，修改不得污染表内状态")
	}
	if err := tbl.Mount(Mount{Source: "/s", Target: ""}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空目标应 ErrBadOption：%v", err)
	}
	if err := tbl.Unmount("/nope"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("卸载不存在目标应 ErrNotFound：%v", err)
	}
	if err := tbl.Unmount("/data/"); err != nil {
		t.Fatalf("按等价路径卸载应成功：%v", err)
	}
	if tbl.Len() != 0 {
		t.Fatal("卸载后表应为空")
	}
}

// 门 2 + 事故复现：朴素叠加视图产生 300 个重复文件；修复路径零重复。
func TestIncidentZeroDuplicateFiles(t *testing.T) {
	spec := incidentSpec(incidentFileCount)

	// 事故基线：旧视图把两条同目标挂载的清单拼接，600 条目里 300 个名字各两份。
	legacy := LegacyMergedView(spec, "/data")
	if len(legacy) != 2*incidentFileCount {
		t.Fatalf("事故基线应拼接出 %d 个条目，实际 %d", 2*incidentFileCount, len(legacy))
	}
	legacyDups := DuplicateNames(legacy)
	if len(legacyDups) != incidentFileCount {
		t.Fatalf("事故基线应有 %d 个重复文件名，实际 %d", incidentFileCount, len(legacyDups))
	}
	if ExtraCopies(legacy) != incidentFileCount {
		t.Fatalf("事故基线多余副本应为 %d，实际 %d", incidentFileCount, ExtraCopies(legacy))
	}
	if legacyDups[0] != "file-0000.txt" || legacyDups[incidentFileCount-1] != "file-0299.txt" {
		t.Fatalf("重复文件名集合异常：first=%q last=%q", legacyDups[0], legacyDups[incidentFileCount-1])
	}

	// 启动前预检直接拒绝整批重复规格。
	if err := Check(spec); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("重复规格预检应 ErrConflict：%v", err)
	}

	// 运行期容器启动：第一条登记成功，第二条被拒并进入报告。
	c := NewContainer("incident")
	rep := c.Start(spec)
	if rep.AppliedCount() != 1 || rep.RejectedCount() != 1 || rep.ConflictCount() != 1 {
		t.Fatalf("报告计数错误：applied=%d rejected=%d conflict=%d",
			rep.AppliedCount(), rep.RejectedCount(), rep.ConflictCount())
	}
	if rep.Rejected[0].Index != 1 || !errors.Is(rep.Rejected[0].Reason, model.ErrConflict) {
		t.Fatalf("被拒条目应为下标 1 且原因为 ErrConflict：%+v", rep.Rejected[0])
	}
	if c.Table.Len() != 1 {
		t.Fatalf("重复被拒后挂载表应只有 1 条：%d", c.Table.Len())
	}

	// 容器内文件视图：唯一源的 300 个文件，零重复。
	view := NewView(c.Table)
	names, err := view.List("/data/")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != incidentFileCount {
		t.Fatalf("容器内应看到 %d 个文件，实际 %d", incidentFileCount, len(names))
	}
	if dups := DuplicateNames(names); len(dups) != 0 {
		t.Fatalf("修复后不应有重复文件：%v", dups[:min(5, len(dups))])
	}
	if extra := ExtraCopies(names); extra != 0 {
		t.Fatalf("多余副本应为 0，实际 %d", extra)
	}
	visible, extra, err := view.Count("/data")
	if err != nil || visible != incidentFileCount || extra != 0 {
		t.Fatalf("视图计数错误：visible=%d extra=%d err=%v", visible, extra, err)
	}
}

// 真实目录端到端：300 个真实文件经 os.ReadDir 枚举，重复挂载被拒后视图无重复。
func TestRealDirectoryViewThreeHundredFiles(t *testing.T) {
	root := t.TempDir()
	dirA := filepath.Join(root, "src-a")
	dirB := filepath.Join(root, "src-b")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	writeRealFiles(t, dirA, incidentFileCount)
	writeRealFiles(t, dirB, incidentFileCount)

	namesA, err := ReadSourceFiles(dirA)
	if err != nil || len(namesA) != incidentFileCount {
		t.Fatalf("ReadSourceFiles 应读到 %d 个文件：n=%d err=%v", incidentFileCount, len(namesA), err)
	}

	tbl := New()
	if err := tbl.Mount(Mount{Source: dirA, Target: "/data"}); err != nil { // 不带 Files，走真实目录
		t.Fatal(err)
	}
	if err := tbl.Mount(Mount{Source: dirB, Target: "/data/"}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("第二源同目标应被拒：%v", err)
	}
	view := NewView(tbl)
	names, err := view.List("/data")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != incidentFileCount || names[0] != "file-0000.txt" || names[299] != "file-0299.txt" {
		t.Fatalf("真实目录视图内容错误：n=%d first=%q last=%q", len(names), names[0], names[len(names)-1])
	}
	if dups := DuplicateNames(names); len(dups) != 0 {
		t.Fatalf("真实文件视图出现重复：%v", dups)
	}
}

// 门 3：事故规模的完整启动（预检 + 登记 + 300 文件视图）必须在 1 秒内。
func TestStartupUnderOneSecond(t *testing.T) {
	spec := incidentSpec(incidentFileCount)
	var maxElapsed time.Duration
	for round := 0; round < 20; round++ {
		start := time.Now()
		_ = Check(spec) // 重复预检返回冲突，也是启动路径的一部分
		c := NewContainer("latency")
		rep := c.Start(spec)
		if rep.AppliedCount() != 1 {
			t.Fatalf("第 %d 轮启动成功数应为 1", round)
		}
		names, err := NewView(c.Table).List("/data")
		if err != nil || len(names) != incidentFileCount {
			t.Fatalf("第 %d 轮视图错误：n=%d err=%v", round, len(names), err)
		}
		_ = DuplicateNames(names)
		elapsed := time.Since(start)
		if elapsed > maxElapsed {
			maxElapsed = elapsed
		}
		if elapsed > time.Second {
			t.Fatalf("第 %d 轮启动耗时 %v 超过 1s 门限", round, elapsed)
		}
	}
	t.Logf("事故规模启动 20 轮，单轮最大耗时 %v（门限 1s）", maxElapsed)
}

// 规模余量：256 个目标 × 每源 300 文件（76800 个清单条目）的批量启动仍在 1s 内，
// 且所有不同目标全部成功——证明没有 O(n^2) 扫描或随规模退化。
func TestStartupScaleNoQuadratic(t *testing.T) {
	const targets = 256
	const filesPerMount = 300
	spec := make([]Mount, targets)
	names := incidentNames(filesPerMount)
	for i := range spec {
		spec[i] = Mount{
			Source: fmt.Sprintf("/src/%04d", i),
			Target: fmt.Sprintf("/mnt/%04d", i),
			Files:  append([]string(nil), names...),
		}
	}
	start := time.Now()
	tbl := New()
	rep := tbl.MountAll(spec)
	elapsed := time.Since(start)
	if rep.AppliedCount() != targets || rep.RejectedCount() != 0 {
		t.Fatalf("规模启动应全部成功：applied=%d rejected=%d", rep.AppliedCount(), rep.RejectedCount())
	}
	if tbl.Len() != targets {
		t.Fatalf("表条目应为 %d：%d", targets, tbl.Len())
	}
	if elapsed > time.Second {
		t.Fatalf("规模启动耗时 %v 超过 1s", elapsed)
	}
	t.Logf("%d 目标 × %d 文件批量启动耗时 %v", targets, filesPerMount, elapsed)
}

// 门（并发一致性）：顺序单条、顺序批量、并发批量三条端点对同一不重复规格
// 得到完全相同的挂载表快照。
func TestConcurrentAndSinglePathsAgree(t *testing.T) {
	const n = 256
	spec := make([]Mount, n)
	spelled := make([]Mount, n)
	for i := 0; i < n; i++ {
		m := Mount{
			Source: fmt.Sprintf("/src/%04d", i),
			Target: fmt.Sprintf("/c/%04d", i),
			Shared: i%2 == 0,
		}
		spec[i] = m
		// 同一批目标的等价写法（尾斜杠/冗余分隔符），归一化后应与 spec 同表。
		sm := m
		sm.Target = fmt.Sprintf("//c/%04d/", i)
		spelled[i] = sm
	}

	seq := New()
	repSeq := seq.MountAll(spec)
	snapSeq := seq.Snapshot()

	single := New()
	for _, m := range spec {
		if err := single.Mount(m); err != nil {
			t.Fatalf("单条挂载路径失败：%v", err)
		}
	}
	snapSingle := single.Snapshot()

	con := New()
	repCon := con.MountConcurrent(spec, 16)
	snapCon := con.Snapshot()

	spelledTbl := New()
	repSpelled := spelledTbl.MountConcurrent(spelled, 16)
	snapSpelled := spelledTbl.Snapshot()

	if repSeq.AppliedCount() != n || repSeq.RejectedCount() != 0 {
		t.Fatalf("顺序批量计数错误：%+v", repSeq)
	}
	if repCon.AppliedCount() != n || repCon.RejectedCount() != 0 {
		t.Fatalf("并发批量计数错误：applied=%d rejected=%d", repCon.AppliedCount(), repCon.RejectedCount())
	}
	if repSpelled.AppliedCount() != n {
		t.Fatalf("等价写法并发登记应全部成功：%d", repSpelled.AppliedCount())
	}
	if !reflect.DeepEqual(snapSeq, snapSingle) {
		t.Fatal("顺序批量与单条挂载的快照不一致")
	}
	if !reflect.DeepEqual(snapSeq, snapCon) {
		t.Fatal("并发启动与单条挂载的快照不一致")
	}
	if !reflect.DeepEqual(snapSeq, snapSpelled) {
		t.Fatal("归一化写法并发路径的快照与标准路径不一致")
	}
}

// 并发撞同一目标：无论多少 goroutine，归一化目标恰好一个成功，其余全部冲突。
func TestConcurrentSameTargetExactlyOneWinner(t *testing.T) {
	const n = 200
	spec := make([]Mount, n)
	for i := range spec {
		spec[i] = Mount{Source: fmt.Sprintf("/src/%03d", i), Target: "/same/"}
	}
	tbl := New()
	rep := tbl.MountConcurrent(spec, 32)
	if rep.AppliedCount() != 1 || rep.ConflictCount() != n-1 {
		t.Fatalf("同目标并发应 1 成功 %d 冲突：applied=%d conflict=%d", n-1, rep.AppliedCount(), rep.ConflictCount())
	}
	if tbl.Len() != 1 {
		t.Fatalf("并发后表应只有 1 条：%d", tbl.Len())
	}
	got, ok := tbl.Get("/same")
	if !ok {
		t.Fatal("获胜挂载应可按归一化键查询")
	}
	winnerValid := false
	for _, m := range spec {
		if m.Source == got.Source {
			winnerValid = true
		}
	}
	if !winnerValid {
		t.Fatalf("获胜来源 %q 不在规格中", got.Source)
	}

	// 顺序端点同样是 1 成功、n-1 冲突（顺序下获胜者确定为第一条）。
	seq := New()
	repSeq := seq.MountAll(spec)
	if repSeq.AppliedCount() != 1 || repSeq.ConflictCount() != n-1 {
		t.Fatalf("顺序同目标计数错误：%+v", repSeq)
	}
	if repSeq.Applied[0].Source != spec[0].Source {
		t.Fatal("顺序路径应让第一条挂载获胜")
	}
}

// 并发启动多个容器：每个容器独立挂载表，事故规格在每个容器内都恰好
// 1 条生效挂载、300 文件零重复——并发启动与单容器路径对得上。
func TestConcurrentContainersEachConsistent(t *testing.T) {
	const containers = 32
	spec := incidentSpec(incidentFileCount) // Mount 会拷贝 Files，多 goroutine 共享只读安全
	var failures int64
	var wg sync.WaitGroup
	for g := 0; g < containers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			c := NewContainer(fmt.Sprintf("container-%02d", g))
			rep := c.StartConcurrent(spec, 4)
			if rep.AppliedCount() != 1 || rep.RejectedCount() != 1 {
				atomic.AddInt64(&failures, 1)
				t.Errorf("容器 %d 报告计数错误：%+v", g, rep)
				return
			}
			names, err := NewView(c.Table).List("/data")
			if err != nil || len(names) != incidentFileCount || len(DuplicateNames(names)) != 0 {
				atomic.AddInt64(&failures, 1)
				t.Errorf("容器 %d 视图不一致：n=%d err=%v", g, len(names), err)
			}
			if c.Table.Len() != 1 {
				atomic.AddInt64(&failures, 1)
				t.Errorf("容器 %d 挂载表条目=%d", g, c.Table.Len())
			}
		}(g)
	}
	wg.Wait()
	if failures != 0 {
		t.Fatalf("并发容器出现 %d 个不一致", failures)
	}
}

// 门（重启不膨胀）：同一容器反复重启 200 轮，每轮表条目恒为 1、
// 视图恒为 300 文件零重复；RestartFresh（换新表）口径同样成立。
func TestRepeatedRestartsTableDoesNotGrow(t *testing.T) {
	spec := incidentSpec(incidentFileCount)
	c := NewContainer("restart")
	const rounds = 200
	for r := 0; r < rounds; r++ {
		rep := c.Restart(spec)
		if rep.AppliedCount() != 1 || rep.RejectedCount() != 1 {
			t.Fatalf("第 %d 次重启报告错误：applied=%d rejected=%d", r, rep.AppliedCount(), rep.RejectedCount())
		}
		if c.Table.Len() != 1 {
			t.Fatalf("第 %d 次重启后挂载表膨胀到 %d 条", r, c.Table.Len())
		}
		names, err := NewView(c.Table).List("/data")
		if err != nil || len(names) != incidentFileCount || ExtraCopies(names) != 0 {
			t.Fatalf("第 %d 次重启后视图错误：n=%d err=%v", r, len(names), err)
		}
	}
	if c.Restarts != rounds {
		t.Fatalf("重启计数应为 %d：%d", rounds, c.Restarts)
	}
	if c.Table.Len() != 1 {
		t.Fatalf("全部重启后表仍应只有 1 条：%d", c.Table.Len())
	}

	fresh := NewContainer("restart-fresh")
	for r := 0; r < 50; r++ {
		rep := fresh.RestartFresh(spec)
		if rep.AppliedCount() != 1 || fresh.Table.Len() != 1 {
			t.Fatalf("RestartFresh 第 %d 轮异常：%+v len=%d", r, rep, fresh.Table.Len())
		}
	}
	if fresh.Restarts != 50 || fresh.Table.Len() != 1 {
		t.Fatal("RestartFresh 计数或表大小错误")
	}
}

// 单表长期 churn：10 万次挂载/卸载循环，键空间只有 64 个目标，
// 表条目永远不超过键空间，计数始终自洽（长期运行不退化、不泄漏）。
func TestLongChurnNoTableBloat(t *testing.T) {
	tbl := New()
	const iterations = 100_000
	const targets = 64
	for i := 0; i < iterations; i++ {
		target := fmt.Sprintf("/vol/%d", i%targets)
		err := tbl.Mount(Mount{Source: "/src", Target: target})
		switch {
		case err == nil:
			if i%2 == 0 {
				if err := tbl.Unmount(target); err != nil {
					t.Fatal(err)
				}
			}
		case errors.Is(err, model.ErrConflict):
			if err := tbl.Unmount(target); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("第 %d 次挂载意外错误：%v", i, err)
		}
		if tbl.Len() > targets {
			t.Fatalf("第 %d 次迭代后表条目 %d 超过键空间 %d（疑似膨胀/泄漏）", i, tbl.Len(), targets)
		}
	}
	if tbl.Len() > targets {
		t.Fatalf("churn 结束后表条目 %d 超过 %d", tbl.Len(), targets)
	}
	runtime.GC()
	if rss, err := RSSMiB(); err == nil {
		t.Logf("10 万次 churn 后验收进程 VmRSS=%.2fMiB", rss)
	}
}

// 路径边界：父子挂载点可共存，兄弟前缀路径不判重。
func TestPathBoundaryAndCoexistence(t *testing.T) {
	cases := []struct {
		root, child string
		want        bool
	}{
		{"/a", "/a", true},
		{"/a", "/a/b", true},
		{"/a", "/a/b/c", true},
		{"/", "/anything", true},
		{"/a", "/ab", false},
		{"/a", "/ab/c", false},
		{"/a/b", "/a", false},
		{"/a", "/b", false},
	}
	for _, c := range cases {
		if got := WithinBoundary(c.root, c.child); got != c.want {
			t.Errorf("WithinBoundary(%q,%q)=%v want %v", c.root, c.child, got, c.want)
		}
	}
	tbl := New()
	pairs := [][2]string{{"/a", "/a/b"}, {"/a", "/ab"}, {"/ab", "/abc"}, {"/x", "/x/y/z"}}
	for _, p := range pairs {
		if err := tbl.Mount(Mount{Source: "/s", Target: p[0]}); err != nil && !errors.Is(err, model.ErrConflict) {
			t.Fatal(err)
		}
		if err := tbl.Mount(Mount{Source: "/s", Target: p[1]}); err != nil && !errors.Is(err, model.ErrConflict) {
			t.Fatal(err)
		}
	}
	if want := 6; tbl.Len() != want {
		t.Fatalf("边界挂载共存数应为 %d：%d", want, tbl.Len())
	}
}
