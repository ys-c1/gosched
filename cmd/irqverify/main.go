// Command irqverify 端到端复现“网卡中断集中在 0 号核 + 软中断积压 42000 +
// 整批丢弃”的事故，并逐项核对题面验收四门、并发收包/单网卡两端对账与
// 流量翻倍均匀性。所有场景均为确定性仿真，不依赖真实网卡、端口或常驻服务。
//
// 运行：
//
//	go run ./cmd/irqverify          # 文本报告
//	go run ./cmd/irqverify -json    # JSON 报告
//
// 退出码：全部门 PASS 为 0；任一 FAIL 为 1；参数错误为 2。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"gosched/internal/irq"
)

func main() {
	asJSON := flag.Bool("json", false, "以 JSON 输出完整验收报告")
	flag.Parse()

	r := irq.RunAcceptance()

	// 进程级内存口径：仿真记账之外，再核对验收程序自身的 VmRSS 不超过 16MiB。
	if rss, err := irq.RSSMiB(); err == nil && rss > 0 {
		r.RSSMiB = rss
		r.Gates = append(r.Gates, irq.Gate{
			Name:   "verifier_process_rss_le_16mib",
			Pass:   rss <= irq.DefMaxMemMB,
			Want:   fmt.Sprintf("验收进程 VmRSS <= %d MiB", irq.DefMaxMemMB),
			Got:    fmt.Sprintf("%.2f MiB", rss),
			Detail: "收包路径（环+队列缓冲）峰值见 receive_memory 门，约 1.7MiB",
		})
	}
	r.Passed = true
	for _, g := range r.Gates {
		if !g.Pass {
			r.Passed = false
		}
	}

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r); err != nil {
			fmt.Fprintln(os.Stderr, "JSON 编码失败:", err)
			os.Exit(1)
		}
	} else {
		printText(r)
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func printText(r *irq.Report) {
	fmt.Printf("gosched/irq 网卡中断亲和与软中断分布验收（go %s）\n", r.GoVersion)
	fmt.Println("======================================================================")

	b := r.Incident
	fmt.Println("[事故复现] 旧配置（题面同口径）")
	fmt.Printf("  每核中断=%v  极差=%d(%.0f%%)  峰值积压=%d 包(题面 42000)\n",
		b.IRQByCPU, b.Imbalance, b.SpreadPct, b.MaxBacklog)
	fmt.Printf("  整批丢弃=%d 次/%d 包  峰值收包内存=%.2f MiB  账目=%v\n",
		b.BatchDrops, b.DroppedPkts, b.PeakMemMiB, b.LedgerOK)

	fmt.Println("[修复后场景] 四项口径")
	for _, m := range []irq.Metrics{r.Nominal, r.Doubled, r.LongRun} {
		kind := "正常 1x"
		irqShown := m.IRQByCPU
		extra := ""
		switch m.Label {
		case r.Doubled.Label:
			kind = "翻倍 2x"
		case r.LongRun.Label:
			kind = "长跑 10s"
			// IRQByCPU 是 10 秒累计，折算成每秒计数展示。
			perSec := make([]int, len(m.IRQByCPU))
			for i, v := range m.IRQByCPU {
				perSec[i] = v * 1000 / m.DurationMS
			}
			irqShown = perSec
			extra = fmt.Sprintf("（10s 累计 %v）", m.IRQByCPU)
		}
		fmt.Printf("  %-9s 中断/秒=%v%s 极差=%.2f%% 峰值积压=%d 整批丢弃=%d 内存=%.2fMiB 账目=%v\n",
			kind, irqShown, extra, m.SpreadPct, m.MaxBacklog, m.BatchDrops, m.PeakMemMiB, m.LedgerOK)
	}

	fmt.Println("[两端对账]")
	fmt.Printf("  并发收包：%s\n", r.Concurrent.Detail)
	fmt.Printf("  单网卡  ：%s\n", r.SingleNIC.Detail)

	fmt.Println("[热修动作]")
	for i, a := range r.Actions {
		fmt.Printf("  %d) %s\n     前：%s\n     后：%s\n     因：%s\n", i+1, a.Knob, a.Before, a.After, a.Reason)
	}

	fmt.Println("======================================================================")
	fmt.Printf("%-42s %-6s %s\n", "验收门", "结论", "实测 / 要求")
	passN := 0
	for _, g := range r.Gates {
		mark := "PASS"
		if g.Pass {
			passN++
		} else {
			mark = "FAIL"
		}
		fmt.Printf("%-42s %-6s %s | 要：%s\n", g.Name, mark, g.Got, g.Want)
		if g.Detail != "" && !g.Pass {
			fmt.Printf("    细节：%s\n", g.Detail)
		}
	}
	fmt.Println("----------------------------------------------------------------------")
	fmt.Printf("RSS=%.2f MiB（门限 %d MiB）  通过 %d/%d 门  总结论=%v\n",
		r.RSSMiB, irq.DefMaxMemMB, passN, len(r.Gates), r.Passed)
}
