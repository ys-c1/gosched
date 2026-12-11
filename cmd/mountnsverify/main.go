// Command mountnsverify 端到端复现“同一目标双挂 → 300 个重复文件 / 启动 8 秒”
// 事故，并逐项核对题面四项硬门与并发、重启不膨胀约束。
//
// 运行：go run ./cmd/mountnsverify [-json]
// 退出码：全部 PASS 为 0，任一 FAIL 为 1，参数错误为 2。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gosched/internal/model"
	"gosched/internal/mountns"
)

const (
	fileCount     = 300
	startBudget   = time.Second
	memBudgetMiB  = 16.0
	restartRounds = 500
	churnIters    = 100_000
)

type gate struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Want   string  `json:"want"`
	Got    string  `json:"got"`
	Detail string  `json:"detail,omitempty"`
	Value  float64 `json:"value,omitempty"`
}

type report struct {
	GoVersion string  `json:"go_version"`
	RSSMiB    float64 `json:"rss_mib"`
	PeakMiB   float64 `json:"peak_mib"`
	HeapMiB   float64 `json:"heap_alloc_mib"`
	MaxStart  string  `json:"max_startup"`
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
		fmt.Printf("%-30s %-6s %-22s %s\n", "门", "结论", "实测", "要求/说明")
		for _, g := range r.Gates {
			mark := "PASS"
			if !g.Pass {
				mark = "FAIL"
			}
			fmt.Printf("%-30s %-6s %-22s %s\n", g.Name, mark, g.Got, g.Want)
			if g.Detail != "" {
				fmt.Printf("    └ %s\n", g.Detail)
			}
		}
		fmt.Printf("\n最大启动耗时=%s  RSS=%.2fMiB 峰值=%.2fMiB 活堆=%.2fMiB  结论=%v\n",
			r.MaxStart, r.RSSMiB, r.PeakMiB, r.HeapMiB, r.Passed)
	}
	if !r.Passed {
		os.Exit(1)
	}
}

// buildIncidentDirs 在临时目录造出两个各含 300 个同名文件的真实源目录。
func buildIncidentDirs() (root, dirA, dirB string, names []string, cleanup func(), err error) {
	root, err = os.MkdirTemp("", "mountns-verify-*")
	if err != nil {
		return "", "", "", nil, func() {}, err
	}
	cleanup = func() { _ = os.RemoveAll(root) }
	dirA = filepath.Join(root, "src-a")
	dirB = filepath.Join(root, "src-b")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			cleanup()
			return "", "", "", nil, cleanup, err
		}
		for i := 0; i < fileCount; i++ {
			name := fmt.Sprintf("file-%04d.txt", i)
			if werr := os.WriteFile(filepath.Join(d, name), []byte("content-"+name), 0o644); werr != nil {
				cleanup()
				return "", "", "", nil, cleanup, werr
			}
		}
	}
	names, err = mountns.ReadSourceFiles(dirA)
	if err != nil {
		cleanup()
		return "", "", "", nil, cleanup, err
	}
	namesB, err := mountns.ReadSourceFiles(dirB)
	if err != nil || !reflect.DeepEqual(names, namesB) {
		cleanup()
		return "", "", "", nil, cleanup, fmt.Errorf("两个源目录文件清单不一致")
	}
	return root, dirA, dirB, names, cleanup, nil
}

func incidentSpec(dirA, dirB string, names []string) []mountns.Mount {
	return []mountns.Mount{
		{Source: dirA, Target: "/data", Files: append([]string(nil), names...)},
		{Source: dirB, Target: "/data", Shared: true, Files: append([]string(nil), names...)},
	}
}

func run() report {
	r := report{GoVersion: runtime.Version(), Gates: []gate{}}

	_, dirA, dirB, names, cleanup, err := buildIncidentDirs()
	if err != nil {
		r.Gates = append(r.Gates, gate{Name: "setup_real_300_files", Pass: false, Want: "可建 300 文件源目录", Got: err.Error()})
		r.Passed = false
		return r
	}
	defer cleanup()
	spec := incidentSpec(dirA, dirB, names)

	// 门 1：重复目标被拒（预检 + 单条登记 + 归一化写法）。
	r.Gates = append(r.Gates, duplicateRejectedGate(spec))

	// 门 2：零重复文件（先复现事故基线，再核对修复视图与真实目录读法）。
	r.Gates = append(r.Gates, zeroDuplicateFilesGate(spec, dirA))

	// 门 3：启动 1 秒内（含 500 轮重启各自计时，取最大值）。
	maxStart := startupGate(spec)
	r.MaxStart = maxStart.String()
	r.Gates = append(r.Gates, gate{
		Name:   "startup_under_1s",
		Pass:   maxStart <= startBudget,
		Want:   "<= 1s",
		Got:    fmt.Sprintf("max=%s", maxStart),
		Detail: "口径=重复预检+容器批量登记+300 文件视图+重复统计；另含 500 轮重启单轮最大值",
		Value:  float64(maxStart.Milliseconds()),
	})

	// 门 5：并发启动与单条挂载两端对得上（先于内存门执行，内存最后统一测）。
	r.Gates = append(r.Gates, concurrencyConsistencyGate())

	// 门 6：反复重启挂载表不膨胀 + 单表 10 万次 churn。
	r.Gates = append(r.Gates, restartNoBloatGate(spec))

	// 门 4：内存不超 16MB（在全部负载之后测量，反映长期运行后的真实常驻）。
	runtime.GC()
	runtime.GC()
	r.RSSMiB, _ = mountns.RSSMiB()
	r.PeakMiB, _ = mountns.PeakRSSMiB()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.HeapMiB = float64(ms.HeapAlloc) / 1024 / 1024
	r.Gates = append(r.Gates, gate{
		Name:   "memory_under_16mib",
		Pass:   r.RSSMiB > 0 && r.RSSMiB <= memBudgetMiB,
		Want:   "<= 16 MiB (VmRSS)",
		Got:    fmt.Sprintf("RSS=%.2f MiB", r.RSSMiB),
		Detail: fmt.Sprintf("峰值 VmHWM=%.2f MiB；活堆 HeapAlloc=%.2f MiB（全部并发/重启/churn 负载后）", r.PeakMiB, r.HeapMiB),
		Value:  r.RSSMiB,
	})

	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}
	return r
}

func duplicateRejectedGate(spec []mountns.Mount) gate {
	preflight := mountns.Check(spec)
	preflightOK := preflight == model.ErrConflict
	tbl := mountns.New()
	firstErr := tbl.Mount(spec[0])
	secondErr := tbl.Mount(spec[1])
	normalizedErr := tbl.Mount(mountns.Mount{Source: spec[1].Source, Target: "/data/./"})
	countOK := tbl.Len() == 1
	firstPreserved, _ := tbl.Get("/data")
	preserved := firstPreserved.Source == spec[0].Source && len(firstPreserved.Files) == fileCount
	pass := preflightOK && firstErr == nil && secondErr == model.ErrConflict &&
		normalizedErr == model.ErrConflict && countOK && preserved
	return gate{
		Name: "duplicate_target_rejected",
		Pass: pass,
		Want: "预检 ErrConflict；第二次及归一化等价写法均 ErrConflict；表内仅 1 条且先到保留",
		Got: fmt.Sprintf("preflight=%v first=%v second=%v normalized=%v len=%d preserved=%v",
			preflight, firstErr, secondErr, normalizedErr, tbl.Len(), preserved),
		Detail: "归一化口径：/data、/data/、//data、/data/./、/mnt/../data 视为同一目标",
	}
}

func zeroDuplicateFilesGate(spec []mountns.Mount, realDir string) gate {
	// 事故基线：朴素叠加。
	legacy := mountns.LegacyMergedView(spec, "/data")
	legacyDups := mountns.DuplicateNames(legacy)
	baselineReproduced := len(legacy) == 2*fileCount && len(legacyDups) == fileCount &&
		mountns.ExtraCopies(legacy) == fileCount

	// 修复路径：容器启动报告 + 视图。
	c := mountns.NewContainer("verify")
	rep := c.Start(spec)
	names, err := mountns.NewView(c.Table).List("/data")
	fixedOK := err == nil && len(names) == fileCount && len(mountns.DuplicateNames(names)) == 0 &&
		mountns.ExtraCopies(names) == 0 && rep.AppliedCount() == 1 && rep.RejectedCount() == 1

	// 真实目录读法（Mount 不带 Files，View 走 os.ReadDir）。
	realTbl := mountns.New()
	if err := realTbl.Mount(mountns.Mount{Source: realDir, Target: "/real-data"}); err != nil {
		return gate{Name: "zero_duplicate_files", Pass: false, Want: "真实目录视图 300/0", Got: err.Error()}
	}
	realNames, err := mountns.NewView(realTbl).List("/real-data/")
	realOK := err == nil && len(realNames) == fileCount && len(mountns.DuplicateNames(realNames)) == 0

	pass := baselineReproduced && fixedOK && realOK
	return gate{
		Name: "zero_duplicate_files",
		Pass: pass,
		Want: fmt.Sprintf("事故基线 %d 重复名；修复后可见 %d 文件、0 重复；真实目录同口径", fileCount, fileCount),
		Got: fmt.Sprintf("基线条目=%d 重复名=%d 多余副本=%d；修复可见=%d 重复=%d；真实目录=%d",
			len(legacy), len(legacyDups), mountns.ExtraCopies(legacy),
			len(names), len(mountns.DuplicateNames(names)), len(realNames)),
		Detail: "重复目标在登记处被拒，视图只读到唯一源；300 个文件各出现一次",
	}
}

// startupGate 测量事故规模单次启动，并在 500 轮重启中逐轮测量取最大值。
func startupGate(spec []mountns.Mount) time.Duration {
	once := func() time.Duration {
		start := time.Now()
		_ = mountns.Check(spec)
		c := mountns.NewContainer("startup")
		rep := c.Start(spec)
		names, _ := mountns.NewView(c.Table).List("/data")
		_ = mountns.DuplicateNames(names)
		_ = rep
		return time.Since(start)
	}
	max := once()
	c := mountns.NewContainer("restart-timing")
	for i := 0; i < restartRounds; i++ {
		start := time.Now()
		rep := c.Restart(spec)
		names, _ := mountns.NewView(c.Table).List("/data")
		_ = mountns.DuplicateNames(names)
		elapsed := time.Since(start)
		if elapsed > max {
			max = elapsed
		}
		if rep.AppliedCount() != 1 || len(names) != fileCount {
			// 计数错误由 restartNoBloatGate 主责，这里不阻断计时。
			break
		}
	}
	return max
}

func concurrencyConsistencyGate() gate {
	const n = 256
	spec := make([]mountns.Mount, n)
	spelled := make([]mountns.Mount, n)
	for i := 0; i < n; i++ {
		m := mountns.Mount{Source: fmt.Sprintf("/src/%04d", i), Target: fmt.Sprintf("/c/%04d", i), Shared: i%2 == 0}
		spec[i] = m
		spelled[i] = mountns.Mount{Source: m.Source, Target: fmt.Sprintf("//c/%04d/", i), Shared: m.Shared}
	}

	seq := mountns.New()
	repSeq := seq.MountAll(spec)
	snapSeq := seq.Snapshot()

	single := mountns.New()
	singleOK := true
	for _, m := range spec {
		if err := single.Mount(m); err != nil {
			singleOK = false
		}
	}
	snapSingle := single.Snapshot()

	con := mountns.New()
	repCon := con.MountConcurrent(spec, 16)
	snapCon := con.Snapshot()

	spelledTbl := mountns.New()
	repSpelled := spelledTbl.MountConcurrent(spelled, 16)
	snapSpelled := spelledTbl.Snapshot()

	snapshotEqual := reflect.DeepEqual(snapSeq, snapSingle) &&
		reflect.DeepEqual(snapSeq, snapCon) && reflect.DeepEqual(snapSeq, snapSpelled)
	countsOK := repSeq.AppliedCount() == n && repSeq.RejectedCount() == 0 &&
		repCon.AppliedCount() == n && repCon.RejectedCount() == 0 && repSpelled.AppliedCount() == n && singleOK

	// 同目标 200 路并发：恰好 1 成功 / 199 冲突。
	const same = 200
	sameSpec := make([]mountns.Mount, same)
	for i := range sameSpec {
		sameSpec[i] = mountns.Mount{Source: fmt.Sprintf("/src/%03d", i), Target: "/same/"}
	}
	sameTbl := mountns.New()
	sameRep := sameTbl.MountConcurrent(sameSpec, 32)
	sameOK := sameRep.AppliedCount() == 1 && sameRep.ConflictCount() == same-1 && sameTbl.Len() == 1

	// 32 个容器并发启动同一事故规格，每个容器内部口径一致。
	incident := incidentSpecForConcurrency()
	var bad int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := mountns.NewContainer("concurrent-container")
			rep := c.StartConcurrent(incident, 4)
			names, err := mountns.NewView(c.Table).List("/data")
			if rep.AppliedCount() != 1 || rep.RejectedCount() != 1 || c.Table.Len() != 1 ||
				err != nil || len(names) != fileCount || len(mountns.DuplicateNames(names)) != 0 {
				atomic.AddInt64(&bad, 1)
			}
		}()
	}
	wg.Wait()
	containersOK := bad == 0

	pass := snapshotEqual && countsOK && sameOK && containersOK
	return gate{
		Name: "concurrent_single_consistent",
		Pass: pass,
		Want: "顺序批量=单条=并发=归一化写法快照完全一致；同目标 1 胜 199 拒；32 并发容器各自 300/0",
		Got: fmt.Sprintf("快照一致=%v 计数OK=%v 同目标(1/%d)=%v 并发容器异常=%d",
			snapshotEqual, countsOK, same-1, sameOK, bad),
	}
}

// restartNoBloatGate 500 轮重启逐轮核对表大小，再做 10 万次单表 churn。
func restartNoBloatGate(spec []mountns.Mount) gate {
	c := mountns.NewContainer("soak")
	for r := 0; r < restartRounds; r++ {
		rep := c.Restart(spec)
		if rep.AppliedCount() != 1 || rep.RejectedCount() != 1 || c.Table.Len() != 1 {
			return gate{Name: "restart_table_no_bloat", Pass: false,
				Want: fmt.Sprintf("%d 轮重启每轮表=1、报告 1 应用/1 拒绝", restartRounds),
				Got:  fmt.Sprintf("第 %d 轮异常 applied=%d rejected=%d len=%d", r, rep.AppliedCount(), rep.RejectedCount(), c.Table.Len())}
		}
	}
	restartOK := c.Restarts == restartRounds && c.Table.Len() == 1

	tbl := mountns.New()
	const keys = 64
	maxLen := 0
	for i := 0; i < churnIters; i++ {
		target := fmt.Sprintf("/vol/%d", i%keys)
		err := tbl.Mount(mountns.Mount{Source: "/src", Target: target})
		switch {
		case err == nil:
			if i%2 == 0 {
				_ = tbl.Unmount(target)
			}
		case err == model.ErrConflict:
			_ = tbl.Unmount(target)
		default:
			return gate{Name: "restart_table_no_bloat", Pass: false, Got: fmt.Sprintf("churn 第 %d 次意外错误 %v", i, err)}
		}
		if l := tbl.Len(); l > maxLen {
			maxLen = l
		}
		if tbl.Len() > keys {
			return gate{Name: "restart_table_no_bloat", Pass: false,
				Got: fmt.Sprintf("churn 第 %d 次后表条目 %d > 键空间 %d（膨胀）", i, tbl.Len(), keys)}
		}
	}
	churnOK := maxLen <= keys
	pass := restartOK && churnOK
	return gate{
		Name: "restart_table_no_bloat",
		Pass: pass,
		Want: fmt.Sprintf("%d 轮重启表恒为 1；%d 次 churn 表条目 <= %d 键", restartRounds, churnIters, keys),
		Got:  fmt.Sprintf("重启 %d 轮后 len=%d；churn 峰值 len=%d（上限 %d）", c.Restarts, c.Table.Len(), maxLen, keys),
	}
}

// incidentSpecForConcurrency 生成不依赖临时目录的事故规格（300 个清单名），
// 供并发容器对账使用；Mount 内部会拷贝 Files，多 goroutine 共享只读安全。
func incidentSpecForConcurrency() []mountns.Mount {
	names := make([]string, fileCount)
	for i := range names {
		names[i] = fmt.Sprintf("file-%04d.txt", i)
	}
	return []mountns.Mount{
		{Source: "/src/a", Target: "/data", Files: append([]string(nil), names...)},
		{Source: "/src/b", Target: "/data", Shared: true, Files: append([]string(nil), names...)},
	}
}
