package main

import "gosched/internal/burst"

// splitWindow 是基线 burst.Window 所暴露的「判定与记账分离」用法形态的
// 最小模型：Allow 是只读谓词，调用方随后在锁外手动累加裸字段 used，
// 没有原子的「判定+入账」，也没有台账。
//
// 它只用于验收程序里的修复前对照实验，不是生产实现；生产路径一律使用
// gosched/internal/burst.Window 的原子 Charge。
type splitWindow struct {
	quota int
	burst int
	used  int // 裸字段：基线里由调用方手动记账
}

func newSplitWindow(quota, burst int) *splitWindow {
	return &splitWindow{quota: quota, burst: burst}
}

func (w *splitWindow) hard() int { return w.quota + w.burst }

// allow 对应基线 Allow：读取当前 used 做纯判定，不记账。
func (w *splitWindow) allow(n int) bool {
	return n > 0 && w.quota > 0 && w.used+n <= w.hard()
}

// commit 对应事故用法里判定通过后的手动 `w.Used += n`。
func (w *splitWindow) commit(n int) { w.used += n }

// naiveContrastResult 记录确定性对照实验的结果。
type naiveContrastResult struct {
	// bothAuthorized 表示有多少笔申请在「任何一笔记账之前」通过了判定。
	bothAuthorized int
	// naiveUsed 是旧 split 协议在受控交错下的最终账面（必然越顶）。
	naiveUsed int
	// fixedFirst/fixedSecond 是同一交错经修复后两笔 Charge 的结果。
	fixedFirst  bool
	fixedSecond bool
	// fixedUsed 是修复后同一交错的最终账面（恰好硬顶）。
	fixedUsed int
}

// runNaiveContrast 用一个确定性的 TOCTOU 交错复现事故机制：
//
//	组配额 100+突发 20=120。两个容器各申请 120（一笔吃满硬顶）。
//	容器 A 先 Allow(120)：used=0，通过；
//	容器 B 在 A 记账之前也 Allow(120)：仍看到 used=0，通过；
//	A、B 随后各自手动 commit 120 → 旧模式账面 240（题面「放到 300
//	才拦下」正是同一类判定/记账失配）。
//
// 修复后的 Window.Charge 把判定与记账放在同一临界区：第一笔入账到 120，
// 第二笔在判定时看到 used=120 被拒，账面精确停在 120。
func runNaiveContrast() naiveContrastResult {
	old := newSplitWindow(quota, burstLimit)
	aOK := old.allow(hardLimit) // A 判定
	bOK := old.allow(hardLimit) // B 在 A 提交前判定（并发下就是这个交错）
	old.commit(hardLimit)       // A 记账
	old.commit(hardLimit)       // B 记账
	both := 0
	if aOK && bOK {
		both = 2
	}

	fixed := burst.New(quota, burstLimit)
	first := fixed.Charge(hardLimit)  // 原子判定+入账：成功，Used=120
	second := fixed.Charge(hardLimit) // 看到 Used=120：拒绝
	return naiveContrastResult{
		bothAuthorized: both,
		naiveUsed:      old.used,
		fixedFirst:     first,
		fixedSecond:    second,
		fixedUsed:      fixed.Snapshot().Used,
	}
}
