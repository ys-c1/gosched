// Package burst 做配额突发与打满判定。
//
// 一个 Window 表示一个容器组的配额窗口：基础配额 Quota 加上可借用的突发
// 额度 Burst，硬上限 Hard = Quota + Burst。组内所有容器的申请都必须经过
// 同一个 Window 的 Charge：「能不能放」的判定与「入账多少」的记账在同一把
// 锁的临界区内一次完成。由此在任意并发交错下都成立：
//
//   - 已记账用量 Used 始终满足 0 <= Used <= Hard，不会出现累计越顶；
//   - 每一笔成功申请恰好把 n 计入 Used 与 AcceptedUnits 一次；
//   - 每一笔正量拒绝都计入 RejectedCalls/RejectedUnits，超发次数可直接对账，
//     不存在「放行了却没记账」的路径；
//   - 状态与台账在同一临界区更新，Snapshot 返回的是彼此一致的快照。
//
// 基线契约保持不变：Allow 仍是无副作用的纯判定（不记账），Exhausted 仍表示
// 基础配额 Quota 已用满（即进入突发区间），导出字段 Quota/Burst/Used 与
// `&Window{Quota: 100, Burst: 20}` 字面量用法继续可用；原有 burst_test.go
// 不改一行。
package burst

import "sync"

// Window 是带突发的配额窗口。
//
// Window 零值不可直接用于配额判定（Quota=0 时一切正量申请都会被拒），
// 请用 &Window{Quota: q, Burst: b} 或 New 构造。内部 mutex 零值即可用；
// Window 首次使用后不应被值拷贝（go vet 的 copylocks 会提示）。
type Window struct {
	// Quota 是基础配额，单位由调用方定义（令牌数、CPU 毫秒等）。
	Quota int

	// Burst 是基础配额之上允许的突发额度；<=0 表示没有突发。
	Burst int

	// Used 是当前已提交记账的用量。
	//
	// 保留为导出字段以兼容基线代码与外部只读对账；并发场景下对它的读写
	// 必须经过 Charge/Release/Snapshot 等方法，不要在锁外直接增减。
	Used int

	mu sync.Mutex

	// 以下台账字段全部只在 mu 临界区内更新。
	acceptedCalls int64 // 成功的 Charge 调用次数
	acceptedUnits int64 // 成功入账的单位总数（== 无归还时的 Used）
	rejectedCalls int64 // 因超出硬上限等原因被拒的正量申请次数
	rejectedUnits int64 // 被拒申请请求的单位总数
	releasedUnits int64 // 通过 Release 归还的单位总数
}

// Stats 是 Window 在某一时刻的一致台账快照，用于对账与验收。
type Stats struct {
	Quota         int
	Burst         int
	HardLimit     int
	Used          int
	Remaining     int
	AcceptedCalls int64
	AcceptedUnits int64
	RejectedCalls int64
	RejectedUnits int64
	ReleasedUnits int64
}

// New 创建一个配额窗口。
func New(quota, burst int) *Window {
	return &Window{Quota: quota, Burst: burst}
}

// hardLimit 返回 Quota+Burst 硬上限。Quota/Burst 构造后视为不可变，
// 因此该 helper 不需要加锁；调用方可能已持有 w.mu（不会重复加锁）。
func (w *Window) hardLimit() int {
	hard := w.Quota
	if w.Burst > 0 {
		hard += w.Burst
	}
	return hard
}

// HardLimit 返回配额加突发的硬上限 Quota+Burst；窗口无效（nil 或
// Quota<=0）时返回 0。
func (w *Window) HardLimit() int {
	if w == nil || w.Quota <= 0 {
		return 0
	}
	return w.hardLimit()
}

// Allow 判断 n 个单位此刻能否一次性放入窗口。
//
// 语义与基线完全一致：n<=0 或 Quota<=0 返回 false；判定式为
// Used+n <= Quota+Burst。Allow 只做判定、不记账、不改 Used，
// 但它与 Charge 共用同一把锁读取一致状态，可安全并发调用。
func (w *Window) Allow(n int) bool {
	if w == nil || n <= 0 || w.Quota <= 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Used+n <= w.hardLimit()
}

// Exhausted 报告基础配额是否已用满（Used >= Quota），即是否已经进入
// 突发区间。该语义与基线保持一致；突发额度本身是否打满见 BurstExhausted。
func (w *Window) Exhausted() bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Used >= w.Quota
}

// BurstExhausted 报告「配额加突发」的硬上限是否已经打满
// （Used >= Quota+Burst）。打满后任何正量 Charge/Allow 都不会通过，
// 这正是题目中「突发额度用尽的边界」的精确判定。
//
// 未配置基础配额（Quota<=0）的窗口没有任何可用额度，视为已打满；
// nil 窗口返回 false。
func (w *Window) BurstExhausted() bool {
	if w == nil {
		return false
	}
	if w.Quota <= 0 {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Used >= w.hardLimit()
}

// Charge 原子地完成一次「判定 + 记账」，是并发容器申请组配额的唯一入口。
//
//   - 成功条件：n>0、Quota>0 且 Used+n <= Quota+Burst。此时在同一临界区
//     内执行 Used += n、AcceptedCalls++、AcceptedUnits += n，返回 true。
//   - 拒绝条件：其余情况。Used 保持不变；对 n>0 的真实申请，在同一临界区
//     内执行 RejectedCalls++、RejectedUnits += n，返回 false。
//     n<=0 属于非法调用，直接返回 false，不进入资源台账。
//
// 因为判定与记账不可分割，两个并发调用不可能同时拿到同一笔剩余额度；
// 调用返回时，返回值与窗口账面状态必然一致。
func (w *Window) Charge(n int) bool {
	if w == nil || n <= 0 || w.Quota <= 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.Used+n > w.hardLimit() {
		w.rejectedCalls++
		w.rejectedUnits += int64(n)
		return false
	}

	w.Used += n
	w.acceptedCalls++
	w.acceptedUnits += int64(n)
	return true
}

// Release 归还 n 个已用单位（容器退出、任务结束或额度回收）。
//
// 返回实际归还的单位数；归还量按当前 Used 截断，Used 不会变成负数。
// 归还计入 ReleasedUnits，台账守恒关系为：
//
//	Used == AcceptedUnits - ReleasedUnits
//
// 在所有用量都经 Charge 入账的前提下始终成立。
func (w *Window) Release(n int) int {
	if w == nil || n <= 0 {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if n > w.Used {
		n = w.Used
	}
	if n == 0 {
		return 0
	}
	w.Used -= n
	w.releasedUnits += int64(n)
	return n
}

// Remaining 返回硬上限内尚未使用的单位数，恒 >= 0。
func (w *Window) Remaining() int {
	if w == nil || w.Quota <= 0 {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	remaining := w.hardLimit() - w.Used
	if remaining < 0 {
		return 0
	}
	return remaining
}

// Snapshot 返回当前用量与全部台账计数的一致副本，供对账、报表与验收使用。
func (w *Window) Snapshot() Stats {
	if w == nil {
		return Stats{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	hard := w.hardLimit()
	remaining := hard - w.Used
	if remaining < 0 {
		remaining = 0
	}
	return Stats{
		Quota:         w.Quota,
		Burst:         w.Burst,
		HardLimit:     hard,
		Used:          w.Used,
		Remaining:     remaining,
		AcceptedCalls: w.acceptedCalls,
		AcceptedUnits: w.acceptedUnits,
		RejectedCalls: w.rejectedCalls,
		RejectedUnits: w.rejectedUnits,
		ReleasedUnits: w.releasedUnits,
	}
}
