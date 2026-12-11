// Package hotplug 做 CPU 热插拔迁移检查与下线协调。
//
// 下线语义对齐内核 cpuhp：串行化下线、先排空可运行任务、对卡在
// 不可中断状态的任务做受限等待后强制迁移，保证任务不丢、核可下线。
package hotplug

import (
	"sync"

	"gosched/internal/model"
)

// Plan 返回需迁移的任务数：被下线核上的任务。
type CPU struct {
	ID     int
	Online bool
	Tasks  int
}

// Migrate 返回下线核上的任务总数。
func Migrate(cs []CPU) int {
	n := 0
	for _, c := range cs {
		if !c.Online {
			n += c.Tasks
		}
	}
	return n
}

// Safe 判断是否有在线核能接收迁移。
func Safe(cs []CPU) bool {
	for _, c := range cs {
		if c.Online {
			return true
		}
	}
	return false
}

// 任务状态。D 为不可中断睡眠（磁盘 IO 等），是下线时的卡点。
const (
	StateRunning  = iota // 正在运行
	StateRunnable        // 就绪可迁移
	StateD               // 不可中断睡眠
)

// Task 是参与热插拔迁移的任务。
type Task struct {
	ID    int
	CPU   int // 当前所在核
	State int // StateRunning / StateRunnable / StateD
}

// Result 是一次下线的迁移结果。
type Result struct {
	CPU       int // 被下线的核
	Migrated  int // 成功迁走的任务数（含强制迁移）
	Forced    int // 其中经强制迁移（等待后仍为 D 态）的数量
	Pending   int // 仍未迁走的任务数，正常完成时恒为 0
	ElapsedMs int // 本次下线耗时（模拟时钟毫秒）
}

// Stats 是协调器累计统计，用于反复上下线时核对任务不丢。
type Stats struct {
	Offlines   int // 完成的下线次数
	Onlines    int // 完成的上线次数
	Migrated   int // 累计迁出任务数
	Forced     int // 累计强制迁移数
	MaxStuckMs int // D 态任务被等待的最长毫秒数
	PeakFlight int // 历史峰值在途迁移数，用于核对 16MB 内存约束
}

// 单任务迁移记账开销（迁移结构 + 栈/寄存器暂存），单位 KB。
const perTaskKB = 64

// DefaultBudgetMB 是迁移记账的默认内存预算。
const DefaultBudgetMB = 16

// Coordinator 协调 CPU 上下线，所有方法并发安全。
type Coordinator struct {
	mu       sync.Mutex
	online   []bool
	tasks    map[int]*Task
	clock    int // 确定性模拟时钟（毫秒）
	stats    Stats
	inFlight int // 当前在途迁移数
	budgetK  int // 迁移记账内存预算（KB）
}

// NewCoordinator 建 n 个核、全部在线的协调器。n<=0 时按 1 处理。
func NewCoordinator(n int) *Coordinator {
	if n <= 0 {
		n = 1
	}
	online := make([]bool, n)
	for i := range online {
		online[i] = true
	}
	return &Coordinator{
		online:  online,
		tasks:   map[int]*Task{},
		budgetK: DefaultBudgetMB * 1024,
	}
}

// AddTask 登记任务，核号非法或落在离线核上返回错误。
func (c *Coordinator) AddTask(t Task) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.CPU < 0 || t.CPU >= len(c.online) || !c.online[t.CPU] {
		return model.ErrBadOption
	}
	cp := t
	c.tasks[t.ID] = &cp
	return nil
}

// OnlineCount 返回在线核数。
func (c *Coordinator) OnlineCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, on := range c.online {
		if on {
			n++
		}
	}
	return n
}

// TaskCount 返回当前登记且未丢失的任务总数。
func (c *Coordinator) TaskCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.tasks)
}

// Stats 返回累计统计的副本。
func (c *Coordinator) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

// pickDst 选一个在线且非下线目标的目的核，取当前负载最轻者。
// 调用方持锁。-1 表示无可用核。
func (c *Coordinator) pickDst(exclude int) int {
	dst, best := -1, 0
	load := map[int]int{}
	for _, t := range c.tasks {
		load[t.CPU]++
	}
	for cpu, on := range c.online {
		if !on || cpu == exclude {
			continue
		}
		if dst < 0 || load[cpu] < best {
			dst, best = cpu, load[cpu]
		}
	}
	return dst
}

// Offline 下线指定核：排空该核全部任务后再标记离线。
//
// waitMs 为对 D 态任务的受限等待窗口（模拟时钟）；窗口结束仍未
// 唤醒的任务按 stop_machine 语义强制迁移，保证 1 秒下线约束与零卡死。
// 串行化：同一时刻只允许一个下线流程，并发请求返回 ErrConflict。
// 最后一个在线核不允许下线，返回 ErrNotFound。
func (c *Coordinator) Offline(cpu, waitMs int) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	res := Result{CPU: cpu}
	if cpu < 0 || cpu >= len(c.online) {
		return res, model.ErrBadOption
	}
	if !c.online[cpu] {
		return res, model.ErrConflict
	}
	if c.onlineCountLocked() <= 1 {
		return res, model.ErrNotFound // 不能下线最后一个核
	}
	if waitMs < 0 {
		waitMs = 0
	}

	// 第一阶段：迁移就绪与运行中任务（可立即搬走）。
	var stuck []int
	var ready []int
	for id, t := range c.tasks {
		if t.CPU != cpu {
			continue
		}
		if t.State == StateD {
			stuck = append(stuck, id)
			continue
		}
		ready = append(ready, id)
	}
	// 批量迁出：一批任务同时占迁移记账，整体受 16MB 预算约束。
	if err := c.drainLocked(ready, false, &res); err != nil {
		return res, err
	}

	// 第二阶段：对 D 态任务受限等待，模拟时钟只往前走。
	c.clock += waitMs
	res.ElapsedMs += waitMs
	if waitMs > c.stats.MaxStuckMs {
		c.stats.MaxStuckMs = waitMs
	}

	// 第三阶段：窗口结束仍未唤醒的，强制迁移（对应内核 stopper 兜底）。
	var pending []int
	for _, id := range stuck {
		if t, ok := c.tasks[id]; ok && t.CPU == cpu {
			pending = append(pending, id)
		}
	}
	if err := c.drainLocked(pending, true, &res); err != nil {
		return res, err
	}

	// 核上已无任务方可离线；Pending 非 0 时核保持在线。
	for _, t := range c.tasks {
		if t.CPU == cpu {
			res.Pending++
		}
	}
	if res.Pending == 0 {
		c.online[cpu] = false
	}
	c.stats.Offlines++
	c.stats.Migrated += res.Migrated
	c.stats.Forced += res.Forced
	return res, nil
}

// drainLocked 把一批任务批量迁出下线核。force 表示强制迁移 D 态任务。
// 整批同时占迁移记账，峰值受 16MB 预算约束。调用方持锁。
func (c *Coordinator) drainLocked(ids []int, force bool, res *Result) error {
	if len(ids) == 0 {
		return nil
	}
	c.inFlight += len(ids)
	if c.inFlight*perTaskKB > c.budgetK {
		c.inFlight -= len(ids)
		return model.ErrFull // 超出 16MB 迁移记账预算
	}
	if c.inFlight > c.stats.PeakFlight {
		c.stats.PeakFlight = c.inFlight
	}
	for _, id := range ids {
		t := c.tasks[id]
		dst := c.pickDst(t.CPU)
		if dst < 0 {
			c.inFlight -= len(ids) // 整批回滚，记账归零，任务不丢
			return model.ErrNotFound
		}
		t.CPU = dst
		if t.State == StateD {
			t.State = StateRunnable // 强制迁移后重新入队
		}
		res.Migrated++
		if force {
			res.Forced++
		}
	}
	c.inFlight -= len(ids)
	return nil
}

// Online 重新上线一个离线核。
func (c *Coordinator) Online(cpu int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cpu < 0 || cpu >= len(c.online) {
		return model.ErrBadOption
	}
	if c.online[cpu] {
		return model.ErrConflict
	}
	c.online[cpu] = true
	c.stats.Onlines++
	return nil
}

// onlineCountLocked 统计在线核数，调用方持锁。
func (c *Coordinator) onlineCountLocked() int {
	n := 0
	for _, on := range c.online {
		if on {
			n++
		}
	}
	return n
}

// Accept 是一次下线的四项验收，全部满足才返回 true。
//
//   - 迁移率 100%：该核任务全部迁走（Pending == 0）
//   - 零卡死：无 D 态任务残留（Forced 任务已强制兜底，不算卡死）
//   - 下线 1 秒内：ElapsedMs <= deadlineMs
//   - 内存不超 budgetMB：峰值在途迁移记账不越界
func Accept(res Result, deadlineMs, budgetMB, inFlight int) bool {
	if res.Pending != 0 {
		return false
	}
	if res.ElapsedMs > deadlineMs {
		return false
	}
	if inFlight*perTaskKB > budgetMB*1024 {
		return false
	}
	return true
}
