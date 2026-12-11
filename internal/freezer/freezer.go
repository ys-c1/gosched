// Package freezer 做冻结与信号语义检查。
//
// 语义模型（对照 Linux cgroup freezer / freezer cgroup v2）：
//   - Freezer 是一台显式状态机：Running -> Freezing -> Frozen -> Running，
//     所有迁移都在同一把互斥锁内完成，冻结/解冻可以并发调用而不产生错乱。
//   - 冻结期间到来的信号不丢弃，进入有界队列；解冻时一次性无损交付。
//   - 任务在冻结点调用 Block，进入 Blocked 并在解冻时被统一唤醒；
//     仍有未进入冻结点的任务时，冻结要么等待要么立即拒绝，绝不半冻结。
package freezer

import (
	"errors"
	"sync"
	"time"
)

// 信号队列容量。有界队列保证内存可估：单信号约 24B，4096 个约 96KB，
// 连同任务表远低于 8MB 的内存上限。队列满返回 ErrSignalQueueFull，
// 由调用方退避重试，而不是静默丢信号。
const maxQueuedSignals = 4096

// 常见错误。
var (
	ErrAlreadyFrozen   = errors.New("freezer: already frozen")
	ErrNotFrozen       = errors.New("freezer: not frozen")
	ErrTaskPending     = errors.New("freezer: tasks still pending")
	ErrFreezeTimeout   = errors.New("freezer: freeze timed out")
	ErrSignalQueueFull = errors.New("freezer: signal queue full")
	ErrTaskExists      = errors.New("freezer: task already registered")
	ErrTaskUnknown     = errors.New("freezer: task not registered")
)

// TaskState 是任务在冻结状态机中的位置。
type TaskState int

const (
	TaskIdle    TaskState = iota // 已注册，运行中
	TaskBlocked                  // 已在冻结点挂起
)

func (t TaskState) String() string {
	switch t {
	case TaskIdle:
		return "idle"
	case TaskBlocked:
		return "blocked"
	default:
		return "unknown"
	}
}

// Signal 是一个带编号的信号，编号用于端到端对账（发了多少、收了多少）。
type Signal struct {
	ID   int
	Code int
}

// State 是冻结器某一时刻的不可变快照，供两端对账使用。
type State struct {
	Frozen      bool // 是否处于 Frozen（Freezing 也算冻结面，见 Freezing）
	Freezing    bool // 正在等待任务进入冻结点
	Pending     int  // 尚未进入冻结点的任务数（Idle 任务）
	Blocked     int  // 已挂起的任务数
	Signals     int  // 队列中等待解冻交付的信号数
	Dropped     int  // 因队列满被拒绝的信号数（健康系统中恒为 0）
	FreezeCount int  // 累计完成冻结次数
	ThawCount   int  // 累计完成解冻次数
}

// Freezer 是并发安全的冻结器。
//
// 用两个条件变量隔离两类等待者，避免单 cond 上的惊群丢唤醒：
//   - freezeC：冻结侧等待「pending 归零 / 在睡者清空」，
//     仅任务进入 Blocked、退出 Block、注销时广播；
//   - thawC：任务侧等待「解冻」，仅 Thaw / 冻结超时回滚时广播。
//
// 两者共用同一把互斥锁，但通知互不串台。
//
// generation（冻结代号）与 parked（在睡计数）共同杜绝跨周期孤儿等待：
// 每轮 Thaw/回滚推进 generation 并广播 thawC，旧一轮睡在 thawC 上的
// 任务发现代号已变就退出 Block；新一轮 Freeze 在 parked 归零前不会
// 开始，保证没有任何任务带着上一轮的等待进入新冻结面。
type Freezer struct {
	mu         sync.Mutex
	freezeC    *sync.Cond
	thawC      *sync.Cond
	frozen     bool
	freezing   bool
	generation uint64 // 每次 Thaw/回滚递增，用于失效旧的 thaw 等待
	parked     int    // 当前睡在 thawC 上的任务数
	tasks      map[int]TaskState
	signals    []Signal
	dropped    int
	freezeN    int
	thawN      int
	nextSig    int
}

// New 创建冻结器。
func New() *Freezer {
	f := &Freezer{tasks: make(map[int]TaskState)}
	f.freezeC = sync.NewCond(&f.mu)
	f.thawC = sync.NewCond(&f.mu)
	return f
}

// IsFrozen 返回是否已完全冻结。
func (f *Freezer) IsFrozen() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.frozen
}

// TryFreeze 尝试立即冻结：仍有 pending 任务时返回 ErrTaskPending，
// 状态保持 Running，不产生半冻结。
func (f *Freezer) TryFreeze() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.beginFreeze(false, 0)
}

// Freeze 发起冻结并等待所有任务进入冻结点。timeout<=0 表示无限等待。
// 超时返回 ErrFreezeTimeout 并回滚到 Running，状态机不残留 Freezing。
// 并发调用是安全的：已在冻结流程中时调用方阻塞等待同一轮冻结完成。
func (f *Freezer) Freeze(timeout time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.frozen {
		return ErrAlreadyFrozen
	}
	// 已经有一轮冻结在进行：等它结束，复用其结果，不另起状态机。
	if f.freezing {
		f.waitLocked(f.freezeC, func() bool { return f.freezing }, timeout)
		if f.freezing {
			return ErrFreezeTimeout
		}
		if f.frozen {
			return nil
		}
		return ErrTaskPending
	}

	// 新冻结面启动前，必须等上一轮所有在睡任务退出 Block。
	// 否则带着旧 thaw 等待的任务会成为孤儿，新冻结永远等不到它静默。
	if timedOut := f.waitLocked(f.freezeC, func() bool { return f.parked != 0 }, timeout); timedOut {
		return ErrFreezeTimeout
	}

	return f.beginFreeze(true, timeout)
}

// beginFreeze 在持锁状态下启动冻结。
// wait=true 时等待任务静默；false 时遇到 pending 立即拒绝。
func (f *Freezer) beginFreeze(wait bool, timeout time.Duration) error {
	if f.frozen {
		return ErrAlreadyFrozen
	}
	if !wait && f.pendingLocked() > 0 {
		return ErrTaskPending
	}

	f.freezing = true
	if wait {
		timedOut := f.waitLocked(f.freezeC, func() bool {
			return f.freezing && f.pendingLocked() > 0
		}, timeout)
		if timedOut {
			f.abortLocked()
			return ErrFreezeTimeout
		}
	}

	f.freezing = false
	f.frozen = true
	f.freezeN++
	// 通知并发等待同一轮冻结结果的其他 Freeze 调用者。
	f.freezeC.Broadcast()
	return nil
}

// abortLocked 处理冻结超时：推进代号唤醒所有在睡任务，回滚到 Running，
// 不留 Freezing 中间态。调用方持锁。
func (f *Freezer) abortLocked() {
	f.freezing = false
	f.generation++
	for id := range f.tasks {
		f.tasks[id] = TaskIdle
	}
	// 唤醒在睡任务，它们会在 Block 的循环里看到代号变化而退出。
	f.thawC.Broadcast()
	// 同时放行并发 Freeze 调用者，让它们观察到回滚结果。
	f.freezeC.Broadcast()
}

// Thaw 解冻，唤醒全部挂起任务，并返回冻结期间排队的所有信号。
// 信号随解冻一次性交付，调用方收到的切片长度与冻结期成功 Signal 的
// 次数严格相等——零丢失。未冻结时返回 ErrNotFrozen。
func (f *Freezer) Thaw() ([]Signal, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if !f.frozen && !f.freezing {
		return nil, ErrNotFrozen
	}

	queued := f.signals
	f.signals = nil
	f.freezing = false
	f.frozen = false
	f.thawN++
	f.generation++
	for id := range f.tasks {
		f.tasks[id] = TaskIdle
	}
	// 唤醒所有在 Block 中等待的任务。
	f.thawC.Broadcast()
	return queued, nil
}

// Signal 投递一个信号。冻结期间信号入队等待解冻交付；运行期间同样
// 入队，由下一轮 Thaw 统一收齐。队列满返回 ErrSignalQueueFull，
// 绝不静默丢弃（计入 dropped，CheckInvariants 会当场报错）。
func (f *Freezer) Signal(code int) (Signal, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if len(f.signals) >= maxQueuedSignals {
		f.dropped++
		return Signal{}, ErrSignalQueueFull
	}
	f.nextSig++
	sig := Signal{ID: f.nextSig, Code: code}
	f.signals = append(f.signals, sig)
	return sig, nil
}

// Register 注册任务。
func (f *Freezer) Register(taskID int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tasks[taskID]; ok {
		return ErrTaskExists
	}
	f.tasks[taskID] = TaskIdle
	return nil
}

// Unregister 注销任务。任务必须先处于 Idle（未挂起）。
func (f *Freezer) Unregister(taskID int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.tasks[taskID]
	if !ok {
		return ErrTaskUnknown
	}
	if st == TaskBlocked {
		return errors.New("freezer: cannot unregister blocked task, thaw first")
	}
	delete(f.tasks, taskID)
	// pending 减少可能使等待中的冻结满足条件。
	f.freezeC.Broadcast()
	return nil
}

// Block 是任务侧的冻结点：冻结面建立后任务在此挂起，解冻时唤醒。
// 运行中调用立即返回（非阻塞），任务保持 Idle。
//
// 任务在进入睡眠前记录当前代号 gen；thawC 被广播后重新检查代号，
// 代号变化说明本轮冻结已结束（Thaw 或超时回滚），于是退出。
// parked 计数让下一轮 Freeze 能等待所有旧等待者彻底离开，
// 杜绝跨周期孤儿等待。
func (f *Freezer) Block(taskID int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, ok := f.tasks[taskID]; !ok {
		return ErrTaskUnknown
	}
	if !f.frozen && !f.freezing {
		return nil
	}

	gen := f.generation
	f.tasks[taskID] = TaskBlocked
	f.parked++
	// 只通知冻结侧等待者：又一个任务静默了。不会唤醒其他 Block。
	f.freezeC.Broadcast()

	// 在 thawC 上循环等待本代号失效。谓词在锁内检查，thawC 仅由
	// Thaw / 超时回滚（二者都会推进 generation）广播。
	for gen == f.generation && (f.frozen || f.freezing) {
		f.thawC.Wait()
	}

	f.parked--
	// 退出冻结点：通知等待 parked 归零 / pending 变化的冻结侧。
	f.freezeC.Broadcast()
	return nil
}

// Snapshot 返回状态快照，用于并发冻结端与任务端的双向对账。
func (f *Freezer) Snapshot() State {
	f.mu.Lock()
	defer f.mu.Unlock()

	blocked := 0
	for _, st := range f.tasks {
		if st == TaskBlocked {
			blocked++
		}
	}
	return State{
		Frozen:      f.frozen,
		Freezing:    f.freezing,
		Pending:     len(f.tasks) - blocked,
		Blocked:     blocked,
		Signals:     len(f.signals),
		Dropped:     f.dropped,
		FreezeCount: f.freezeN,
		ThawCount:   f.thawN,
	}
}

// CheckInvariants 校验状态机不变量，任何一项被破坏即返回错误。
// 用于测试与线上巡检：状态错乱会在这里被当场抓到。
func (f *Freezer) CheckInvariants() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	blocked := 0
	for _, st := range f.tasks {
		if st != TaskIdle && st != TaskBlocked {
			return errors.New("freezer: task in illegal state")
		}
		if st == TaskBlocked {
			blocked++
		}
	}
	pending := len(f.tasks) - blocked

	switch {
	case f.frozen && f.freezing:
		return errors.New("freezer: frozen and freezing simultaneously")
	case f.frozen && pending != 0:
		return errors.New("freezer: frozen with pending tasks")
	case !f.frozen && !f.freezing && blocked != 0:
		return errors.New("freezer: blocked tasks while running")
	case f.parked < 0:
		return errors.New("freezer: parked count negative")
	case f.dropped != 0:
		return errors.New("freezer: signals were dropped")
	}
	return nil
}

// SignalLost 返回累计被拒绝（潜在丢失）的信号数。正确运行下恒为 0：
// 冻结期信号全部排队，解冻时随 Thaw 无损交付。
func (f *Freezer) SignalLost() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropped
}

// pendingLocked 报告未进入冻结点的任务数，调用方须持锁。
func (f *Freezer) pendingLocked() int {
	n := 0
	for _, st := range f.tasks {
		if st == TaskIdle {
			n++
		}
	}
	return n
}

// waitLocked 在持锁状态下等待 pred 变假，返回 true 表示超时。
// timeout<=0 表示无限等待。c 是本次等待要挂到的条件变量。
//
// 这是 sync.Cond 的标准谓词循环用法：pred 始终在持锁时求值，
// 广播只负责唤醒等待者重新检查谓词，因此即使广播发生在进入 Wait
// 之前也不会丢失——状态变化本身留在受锁保护的字段里，下一轮循环
// 立刻能看到。超时由 AfterFunc 到点抢锁广播来驱动，不依赖轮询。
func (f *Freezer) waitLocked(c *sync.Cond, pred func() bool, timeout time.Duration) bool {
	if !pred() {
		return false
	}
	if timeout <= 0 {
		for pred() {
			c.Wait()
		}
		return false
	}

	timedOut := false
	timer := time.AfterFunc(timeout, func() {
		f.mu.Lock()
		timedOut = true
		c.Broadcast()
		f.mu.Unlock()
	})
	defer timer.Stop()

	for pred() {
		c.Wait()
		if timedOut {
			return true
		}
	}
	return false
}
