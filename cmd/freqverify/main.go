// Command freqverify 运行 internal/freq 的四项验收闸门、两个端点与
// 10 小时浸泡，并把机器可读证据写入 artifacts/freq：
//
//	acceptance.json  完整验收报告（四项闸门/端点/场景计数/内存计量）
//	curve_10h.csv    10 小时满载频率曲线（头部 100 拍加密 + 每 10s 稀疏点）
//	wall_probe.json  真实 goroutine 并发负载 + /proc/stat 利用率的墙钟探针
//
// 用法：go run ./cmd/freqverify [输出目录]（默认 artifacts/freq）
// 任一确定性闸门不通过时进程以非零码退出。
package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"gosched/internal/freq"
)

// WallProbeReport 是真实墙钟探针结果（信息性证据，不参与确定性闸门判定）。
type WallProbeReport struct {
	Available     bool   `json:"available"`
	UtilSource    string `json:"util_source"`
	Workers       int    `json:"workers"`
	Samples       int    `json:"samples"`
	FinalUtil     int    `json:"final_util"`
	FinalFreqMHz  int    `json:"final_freq_mhz"`
	Reached3000   bool   `json:"reached_3000"`
	WallLatencyMS int64  `json:"wall_latency_ms"`
	Note          string `json:"note"`
	ProcessRSSKiB int64  `json:"process_rss_kib,omitempty"`
	HeapAllocKiB  uint64 `json:"heap_alloc_kib,omitempty"`
}

func main() {
	outDir := "artifacts/freq"
	if len(os.Args) > 1 && strings.TrimSpace(os.Args[1]) != "" {
		outDir = os.Args[1]
	}
	if err := run(outDir); err != nil {
		fmt.Fprintf(os.Stderr, "freqverify: 验收失败: %v\n", err)
		os.Exit(1)
	}
}

func run(outDir string) error {
	rep := freq.RunAcceptance(freq.AcceptanceConfig{})

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("创建输出目录: %w", err)
	}

	jsonBytes, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(outDir, "acceptance.json"), jsonBytes, 0o644); err != nil {
		return fmt.Errorf("写 acceptance.json: %w", err)
	}
	if err := writeCurveCSV(filepath.Join(outDir, "curve_10h.csv"), rep.SoakCurve); err != nil {
		return err
	}

	wall := runWallProbe()
	wall.HeapAllocKiB = memAfter.HeapAlloc / 1024
	if rss := readRSSKiB(); rss > 0 {
		wall.ProcessRSSKiB = rss
	}
	wallBytes, _ := json.MarshalIndent(wall, "", "  ")
	if err := os.WriteFile(filepath.Join(outDir, "wall_probe.json"), wallBytes, 0o644); err != nil {
		return fmt.Errorf("写 wall_probe.json: %w", err)
	}

	printReport(rep, wall, memAfter)

	if !rep.OK {
		return fmt.Errorf("存在未通过的验收项，详见 %s/acceptance.json", outDir)
	}
	fmt.Printf("\n[PASS] 四项验收同时成立，证据已写入 %s/\n", outDir)
	return nil
}

func writeCurveCSV(path string, curve []freq.CurvePoint) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write([]string{"at_ms", "mhz", "util"}); err != nil {
		return err
	}
	row := make([]string, 3)
	for _, p := range curve {
		row[0] = strconv.FormatInt(p.AtMS, 10)
		row[1] = strconv.Itoa(p.MHz)
		row[2] = strconv.Itoa(p.Util)
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

// runWallProbe 启动 GOMAXPROCS 个纯忙等 goroutine 制造真实并发负载，
// 每 10ms 从 /proc/stat 取系统利用率喂给一个全新 Governor，实测从探针
// 开始到频率到 3000MHz 的墙钟时间。/proc/stat 不可用时退回合成 95%。
func runWallProbe() WallProbeReport {
	rep := WallProbeReport{Workers: runtime.GOMAXPROCS(0)}
	if rep.Workers < 1 {
		rep.Workers = 1
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < rep.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// 纯算术忙等，保证占用一个核；不依赖编译器消除。
				x := 0
				for j := 0; j < 200000; j++ {
					x += j
				}
				if x == 1<<30 {
					runtime.KeepAlive(x)
				}
			}
		}()
	}

	g := freq.New(freq.Config{TickMS: 10})
	utilSource := "synthetic-95"
	last, statErr := readCPUStat()
	if statErr == nil {
		utilSource = "/proc/stat"
	} else {
		rep.Note = " /proc/stat 不可用（" + statErr.Error() + "），改用合成利用率"
	}
	addNote := func(s string) {
		if strings.TrimSpace(rep.Note) != "" {
			rep.Note += "；"
		}
		rep.Note += s
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	start := time.Now()
	deadline := start.Add(3 * time.Second)
	reached := false
	samples := 0
	finalUtil := 0

	for now := range ticker.C {
		u := 95
		if statErr == nil {
			cur, err := readCPUStat()
			if err == nil {
				u = cpuUtilDelta(last, cur)
				last = cur
			}
		}
		finalUtil = u
		samples++
		atMS := time.Since(start).Milliseconds()
		g.Update(atMS, u)
		if !reached && g.Freq() == 3000 {
			reached = true
			rep.WallLatencyMS = time.Since(start).Milliseconds()
		}
		if now.After(deadline) {
			break
		}
	}
	close(stop)
	wg.Wait()

	rep.Available = true
	rep.UtilSource = utilSource
	rep.Samples = samples
	rep.FinalUtil = finalUtil
	rep.FinalFreqMHz = g.Freq()
	rep.Reached3000 = reached
	switch {
	case reached && rep.WallLatencyMS <= freq.LatencyBudgetMS:
		addNote(fmt.Sprintf("真实墙钟升频 %dms ≤ %dms", rep.WallLatencyMS, freq.LatencyBudgetMS))
	case reached:
		addNote(fmt.Sprintf("真实墙钟升频 %dms 超过预算（信息性探针）", rep.WallLatencyMS))
	default:
		addNote("探针窗口内未到 3000（信息性探针，确定性闸门以虚拟时钟为准）")
	}
	return rep
}

type cpuStat struct {
	total uint64
	idle  uint64
}

func readCPUStat() (cpuStat, error) {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return cpuStat{}, err
	}
	first := strings.SplitN(string(b), "\n", 2)[0]
	fields := strings.Fields(first)
	if len(fields) < 5 || fields[0] != "cpu" {
		return cpuStat{}, fmt.Errorf("无法解析 /proc/stat 首行")
	}
	vals := make([]uint64, 0, len(fields)-1)
	for _, f := range fields[1:] {
		v, err := strconv.ParseUint(f, 10, 64)
		if err != nil {
			return cpuStat{}, err
		}
		vals = append(vals, v)
	}
	var total uint64
	for _, v := range vals {
		total += v
	}
	idle := vals[3] // idle
	if len(vals) > 4 {
		idle += vals[4] // iowait 计入空闲
	}
	return cpuStat{total: total, idle: idle}, nil
}

func cpuUtilDelta(prev, cur cpuStat) int {
	dt := cur.total - prev.total
	di := cur.idle - prev.idle
	if dt <= 0 {
		return 0
	}
	u := int((dt - di) * 100 / dt)
	if u < 0 {
		return 0
	}
	if u > 100 {
		return 100
	}
	return u
}

func readRSSKiB() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, err := strconv.ParseInt(fields[1], 10, 64)
				if err == nil {
					return v
				}
			}
		}
	}
	return 0
}

func printReport(rep *freq.Report, wp WallProbeReport, mem runtime.MemStats) {
	fmt.Println("================ freq 验收报告 ================")
	fmt.Printf("总体判定 OK=%v\n\n", rep.OK)
	fmt.Println("四项硬验收：")
	for _, g := range rep.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %-18s %-26s 实测 %.0f %s | 限 %.0f\n",
			mark, g.Name, g.ID, g.Measured, g.Unit, g.Limit)
		fmt.Printf("         %s\n", g.Evidence)
	}
	fmt.Println("\n两个对齐端点：")
	for _, e := range []freq.EndpointResult{rep.Concurrent, rep.Boundary80} {
		mark := "PASS"
		if !e.Pass {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %-16s util=%d%% 期望=%dMHz 实测=%dMHz\n",
			mark, e.Name, e.Util, e.ExpectedMHz, e.ActualMHz)
		fmt.Printf("         %s\n", e.Detail)
	}
	fmt.Println("\n场景计数：")
	fmt.Printf("  10 分钟事故轨迹 : ticks=%d 终态=%dMHz 升档=%d 降档=%d 误降(gov/audit)=%d/%d 最大e2e=%dms\n",
		rep.Incident10Min.Ticks, rep.Incident10Min.FinalMHz, rep.Incident10Min.Upshifts,
		rep.Incident10Min.Downshifts, rep.Incident10Min.FalseDrops, rep.Incident10Min.AuditFalseDrops,
		rep.Incident10Min.MaxE2ELatencyMS)
	fmt.Printf("  对抗抖动轨迹     : 终态=%dMHz 升档=%d 正常降档=%d 误降(gov/audit)=%d/%d\n",
		rep.Adversarial.FinalMHz, rep.Adversarial.Upshifts, rep.Adversarial.Downshifts,
		rep.Adversarial.FalseDrops, rep.Adversarial.AuditFalseDrops)
	fmt.Printf("  10 小时满载浸泡  : ticks=%d (%.0f 小时) 终态=%dMHz 降档=%d 误降=%d 曲线点=%d\n",
		rep.Soak10H.Ticks, float64(rep.Soak10H.DurationMS)/3.6e6,
		rep.Soak10H.FinalMHz, rep.Soak10H.Downshifts, rep.Soak10H.FalseDrops,
		rep.Soak10H.CurveSamples)
	fmt.Printf("  内存计量         : 单 Governor=%d B；8 核 Cluster=%d B（预算 %d B = 8MiB）\n",
		rep.GovernorMemoryBytes, rep.ClusterMemoryBytes, rep.MemoryBudgetBytes)
	fmt.Printf("  进程运行时       : HeapAlloc=%.1f MiB Sys=%.1f MiB RSS=%d KiB（含 Go 运行时，非组件预算口径）\n",
		float64(mem.HeapAlloc)/1024/1024, float64(mem.Sys)/1024/1024, wp.ProcessRSSKiB)
	fmt.Println("\n真实墙钟探针：")
	fmt.Printf("  source=%s workers=%d samples=%d finalUtil=%d%% finalFreq=%dMHz 到顶=%v 墙钟时延=%dms\n",
		wp.UtilSource, wp.Workers, wp.Samples, wp.FinalUtil, wp.FinalFreqMHz,
		wp.Reached3000, wp.WallLatencyMS)
	if wp.Note != "" {
		fmt.Printf("  note:%s\n", wp.Note)
	}
	fmt.Println("==============================================")
}
