// Package oom 做 OOM 选择与评分。
//
// 事故复现：内存耗尽时只按评分选中了一个 100MB 的小进程，杀掉后仍缺
// 900MB，于是又连杀两个进程。根因是“只看评分、不看这一刀能回收多少”：
// 单次选择没有保证释放量覆盖缺口，回收失败后只能继续连杀。
//
// 本包的选择规则：
//  1. 先过滤不可杀进程（Score<=0 或 RSS<=0），这些永远不进入候选；
//  2. 缺口 <=0 时不杀任何进程；
//  3. 若存在单个进程的 RSS 就能覆盖缺口，则在“够用”的候选里按评分最高
//     选择——既满足按评分命中，也保证一刀恢复；
//  4. 否则按 RSS 从大到小取最少的进程数覆盖缺口（同样数量下评分高者优先），
//     从根上避免“小进程杀完仍不够、继续连杀”的链式误杀；
//  5. 可回收总量仍不够时返回不可行且不产生任何受害者，宁可不杀也不误杀。
//
// 所有排序都带 PID 兜底，输入相同则结果逐项一致，反复触底不会漂移。
package oom

import "sort"

// Proc 是一个进程。
//
// Score<=0 表示该进程不可杀（例如受保护或内核线程），不会被选为受害者；
// 字段保持骨架原有的三个，避免破坏按位置构造字面量的调用方。
type Proc struct {
	PID   int
	RSSMB int
	Score int
}

// 选择结果的原因。
const (
	ReasonNoDeficit   = "无需回收"
	ReasonNoCandidate = "无可选进程"
	ReasonInfeasible  = "可回收内存不足"
)

// Victim 返回评分最高的进程；评分相同时保留先出现者，空集合返回 false。
// 它只做“评分排序”这一件事，不做回收量校验；真正落地的选择用 Select。
func Victim(ps []Proc) (int, bool) {
	best := -1
	for i, p := range ps {
		if best < 0 || p.Score > ps[best].Score {
			best = i
		}
	}
	return best, best >= 0
}

// Plan 是一次 OOM 选择结果。
type Plan struct {
	Victims   []Proc // 按杀灭顺序排列：评分高者在前
	DeficitMB int    // 需要回收的内存
	FreedMB   int    // 计划回收的内存
	Feasible  bool   // 能否用这些受害者覆盖缺口
	Reason    string // 不可行或无需回收时的原因
}

// Select 计算覆盖 deficitMB 缺口的受害者集合，纯函数，不修改入参。
//
// 返回的 Victims 互不重复，且只包含可杀进程。Feasible 为 false 时
// Victims 为空：无法覆盖缺口时不产生误杀。
func Select(ps []Proc, deficitMB int) Plan {
	p := Plan{DeficitMB: deficitMB}
	if deficitMB <= 0 {
		p.Feasible = true
		p.Reason = ReasonNoDeficit
		return p
	}

	elig := make([]Proc, 0, len(ps))
	reclaimable := 0
	for _, q := range ps {
		if !killable(q) {
			continue
		}
		elig = append(elig, q)
		reclaimable += q.RSSMB
	}
	if len(elig) == 0 {
		p.Reason = ReasonNoCandidate
		return p
	}
	if reclaimable < deficitMB {
		p.Reason = ReasonInfeasible
		return p
	}

	// 单个进程就够：在够用的候选里按评分选最高者。
	if maxRSS(elig) >= deficitMB {
		best := -1
		for i, q := range elig {
			if q.RSSMB < deficitMB {
				continue
			}
			if best < 0 || prefer(q, elig[best]) {
				best = i
			}
		}
		p.Victims = []Proc{elig[best]}
		p.FreedMB = elig[best].RSSMB
		p.Feasible = true
		return p
	}

	// 需要多个：按占用从大到小取最少的进程数覆盖缺口。这是“最少连杀”
	// 的核心：选的是能一刀补足缺口的最小集合，而不是先杀评分最高的小进程。
	// 占用相同时按评分、再按 PID 兜底，保证结果确定。
	bySize := append([]Proc(nil), elig...)
	sort.Slice(bySize, func(i, j int) bool {
		if bySize[i].RSSMB != bySize[j].RSSMB {
			return bySize[i].RSSMB > bySize[j].RSSMB
		}
		return prefer(bySize[i], bySize[j])
	})
	freed := 0
	for _, q := range bySize {
		p.Victims = append(p.Victims, q)
		freed += q.RSSMB
		if freed >= deficitMB {
			break
		}
	}
	if freed < deficitMB {
		// 理论上不可达：reclaimable 已覆盖缺口。
		p.Victims = nil
		p.Reason = ReasonInfeasible
		return p
	}
	// 杀灭顺序按评分优先，便于观测与复现。
	sort.SliceStable(p.Victims, func(i, j int) bool { return prefer(p.Victims[i], p.Victims[j]) })
	p.FreedMB = freed
	p.Feasible = true
	return p
}

// killable 判定进程能否作为受害者：评分必须为正（<=0 视为受保护/内核
// 线程），占用必须为正（没有可回收内存）。
func killable(p Proc) bool {
	return p.Score > 0 && p.RSSMB > 0
}

// prefer 定义确定性的选择顺序：评分高 > 占用大 > PID 小。
func prefer(a, b Proc) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	if a.RSSMB != b.RSSMB {
		return a.RSSMB > b.RSSMB
	}
	return a.PID < b.PID
}

func maxRSS(ps []Proc) int {
	m := 0
	for _, p := range ps {
		if p.RSSMB > m {
			m = p.RSSMB
		}
	}
	return m
}

// Freed 返回释放后剩余内存。
func Freed(total, victimRSS int) int {
	if victimRSS >= total {
		return 0
	}
	return total - victimRSS
}
