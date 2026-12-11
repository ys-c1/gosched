// Package wakeup 做唤醒延迟分解与唤醒路径优化。
//
// 旧路径把所有被唤醒任务排进一把全局锁保护的单一队列，入队临界区长，
// 37µs 的唤醒里 30µs（81%）耗在等上队列。优化路径改成每 CPU 一个分片
// 环形队列：唤醒只锁目标 CPU 的分片，临界区缩成一次环形写入，空队列走
// 快速路径，并支持忙分片向空闲分片转移任务。
package wakeup

import (
	"runtime"
	"sync"

	"gosched/internal/model"
)

// 优化路径各阶段的确定性成本（单位：模拟微秒）。
const (
	optIRQus     = 3 // 中断处理：中断进出 + 重调度判定
	optSwitchus  = 3 // 上下文切换：寄存器/栈/地址空间切换
	optEnqueueus = 1 // 分片环形入队的固定临界区成本（每 CPU 短锁）
	// 深度水线：每核队列在水线以内属于正常调度延迟，不产生额外排队成本；
	// 超过水线说明该核真的堆积，每个超额任务加 1µs 排队惩罚。
	depthWarnLine = 4
	optPerDepth   = 1
)

// Task 是一次待唤醒的任务。
type Task struct {
	ID  int
	CPU int // 偏好 CPU，<0 表示按 ID 散列
	Tok int // 业务服务时间（模拟微秒），用于 p99 估算
}

// Shard 是一个每 CPU 分片环形队列，一把短临界区锁保护环形槽。
type Shard struct {
	mu    sync.Mutex
	ring  []Task
	head  int // 下一个弹出位置
	tail  int // 下一个写入位置
	count int
}

// Engine 是优化后的唤醒引擎：n 个 CPU 分片替代单一全局队列。
type Engine struct {
	cpus    int
	ringCap int
	shards  []*Shard

	// 全局累计（模拟微秒与次数），用于持续压测的窗口统计。
	statMu sync.Mutex
	wakes  int
	irq    int
	runq   int
	sw     int
}

// NewEngine 建 n 个核、每核环形容量 ringCap 的唤醒引擎。
func NewEngine(n, ringCap int) *Engine {
	if n <= 0 {
		n = 1
	}
	if ringCap <= 0 {
		ringCap = 256
	}
	e := &Engine{cpus: n, ringCap: ringCap, shards: make([]*Shard, n)}
	for i := range e.shards {
		e.shards[i] = &Shard{ring: make([]Task, ringCap)}
	}
	return e
}

// pick 选择目标分片：偏好 CPU 合法就用它，否则按任务 ID 散列。
func (e *Engine) pick(t Task) *Shard {
	cpu := t.CPU
	if cpu < 0 || cpu >= e.cpus {
		cpu = t.ID % e.cpus
		if cpu < 0 {
			cpu += e.cpus
		}
	}
	return e.shards[cpu]
}

// push 往分片环形里写一个任务，满了返回 false（临界区只做环形写入）。
func (s *Shard) push(t Task) bool {
	s.mu.Lock()
	if s.count == len(s.ring) {
		s.mu.Unlock()
		return false
	}
	s.ring[s.tail] = t
	s.tail = (s.tail + 1) % len(s.ring)
	s.count++
	s.mu.Unlock()
	return true
}

// TryPop 从分片弹出一个任务，空队列走快速路径返回 ok=false。
func (s *Shard) TryPop() (Task, bool) {
	s.mu.Lock()
	if s.count == 0 {
		s.mu.Unlock()
		return Task{}, false
	}
	t := s.ring[s.head]
	s.ring[s.head] = Task{}
	s.head = (s.head + 1) % len(s.ring)
	s.count--
	s.mu.Unlock()
	return t, true
}

// Depth 返回分片当前排队深度。
func (s *Shard) Depth() int {
	s.mu.Lock()
	d := s.count
	s.mu.Unlock()
	return d
}

// Steal 从最满分片搬一个任务到空闲分片，返回是否发生。
// 空队列端对得上：没有空闲分片或没有可搬任务时不动数据。
func (e *Engine) Steal() bool {
	hi, lo := -1, -1
	for i, s := range e.shards {
		d := s.Depth()
		if d > 0 && (hi < 0 || d > e.shards[hi].Depth()) {
			hi = i
		}
		if d == 0 {
			lo = i
		}
	}
	if hi < 0 || lo < 0 || hi == lo {
		return false
	}
	t, ok := e.shards[hi].TryPop()
	if !ok {
		return false
	}
	if !e.shards[lo].push(t) {
		// 理论上不会发生：lo 刚判空；放回原分片兜底，避免丢唤醒。
		e.shards[hi].push(t)
		return false
	}
	return true
}

// Wake 唤醒一个任务并返回该次唤醒的延迟分解。
// 所有目标分片都满时返回 model.ErrFull，调用方应重试或限流。
func (e *Engine) Wake(t Task) (Sample, error) {
	if t.ID < 0 {
		return Sample{}, model.ErrBadOption
	}
	s := e.pick(t)
	depthBefore := s.Depth()
	if !s.push(t) {
		// 首选分片满：向其它分片转移，仍然不退回全局队列。
		if !e.spill(t, s) {
			return Sample{}, model.ErrFull
		}
	}
	return e.record(depthBefore), nil
}

// backlogWaterline 是主动背压线：入队前深度超过它就先等消费者排空，
// 保证高并发持续压测下分片深度有界、队列占比不随时间反弹。
const backlogWaterline = 16

// WakeBackpressure 是带主动背压的唤醒：目标分片深于水线时让出 CPU
// 重试，而不是任由队列堆积。重试仍失败（全满）才返回 model.ErrFull。
func (e *Engine) WakeBackpressure(t Task) (Sample, error) {
	if t.ID < 0 {
		return Sample{}, model.ErrBadOption
	}
	s := e.pick(t)
	for s.Depth() > backlogWaterline {
		runtime.Gosched()
	}
	depthBefore := s.Depth()
	if !s.push(t) {
		if !e.spill(t, s) {
			return Sample{}, model.ErrFull
		}
	}
	return e.record(depthBefore), nil
}

// record 按入队前深度计算延迟分解并累计到引擎统计。
func (e *Engine) record(depthBefore int) Sample {
	// 水线以内 runq 只剩固定入队成本；超过水线才为超额深度付排队惩罚，
	// 空队列与浅队列唤醒因此稳定在 7µs（3+1+3）。
	over := depthBefore - depthWarnLine
	if over < 0 {
		over = 0
	}
	runq := optEnqueueus + over*optPerDepth
	smp := Sample{IRQus: optIRQus, Runqus: runq, Switchus: optSwitchus}

	e.statMu.Lock()
	e.wakes++
	e.irq += smp.IRQus
	e.runq += smp.Runqus
	e.sw += smp.Switchus
	e.statMu.Unlock()
	return smp
}

// spill 把任务写进任一未满的分片。
func (e *Engine) spill(t Task, skip *Shard) bool {
	for _, s := range e.shards {
		if s == skip {
			continue
		}
		if s.push(t) {
			return true
		}
	}
	return false
}

// Drain 取走某个分片的全部任务（压测消费者与测试用）。
func (e *Engine) Drain(cpu int) []Task {
	if cpu < 0 || cpu >= e.cpus {
		return nil
	}
	s := e.shards[cpu]
	var out []Task
	for {
		t, ok := s.TryPop()
		if !ok {
			return out
		}
		out = append(out, t)
	}
}

// Pending 返回全引擎当前排队任务数。
func (e *Engine) Pending() int {
	n := 0
	for _, s := range e.shards {
		n += s.Depth()
	}
	return n
}

// MemBytes 返回引擎常驻内存的保守上界（字节）：分片环形槽 + 分片与引擎开销。
func (e *Engine) MemBytes() int {
	const taskSize = 48 // Task 三字段加对齐的保守估计
	const overhead = 256
	return e.cpus*(e.ringCap*taskSize+overhead) + overhead
}

// Snapshot 是某段时间窗内的累计统计。
type Snapshot struct {
	Wakes    int
	IRQus    int
	Runqus   int
	Switchus int
}

// Total 返回窗口内总唤醒耗时（模拟微秒）。
func (s Snapshot) Total() int { return s.IRQus + s.Runqus + s.Switchus }

// RunqShare 返回队列等待占比（0~1）。
func (s Snapshot) RunqShare() float64 {
	tot := s.Total()
	if tot == 0 {
		return 0
	}
	return float64(s.Runqus) / float64(tot)
}

// snapshot 取当前累计统计的快照。
func (e *Engine) snapshot() Snapshot {
	e.statMu.Lock()
	defer e.statMu.Unlock()
	return Snapshot{Wakes: e.wakes, IRQus: e.irq, Runqus: e.runq, Switchus: e.sw}
}

// Window 返回自 prev 之后新增的窗口统计；首轮传零值即可。
func (e *Engine) Window(prev Snapshot) Snapshot {
	cur := e.snapshot()
	return Snapshot{
		Wakes:    cur.Wakes - prev.Wakes,
		IRQus:    cur.IRQus - prev.IRQus,
		Runqus:   cur.Runqus - prev.Runqus,
		Switchus: cur.Switchus - prev.Switchus,
	}
}

// BizLatency 返回一次业务请求的端到端模拟延迟（微秒）：唤醒 + 服务时间。
func BizLatency(s Sample, serviceus int) int {
	if serviceus < 0 {
		serviceus = 0
	}
	return s.Total() + serviceus
}

// Percentile 返回 xs 的 p 分位（p 取 0~100），空切片返回 0。
func Percentile(xs []int, p int) int {
	if len(xs) == 0 {
		return 0
	}
	if p < 0 {
		p = 0
	}
	if p > 100 {
		p = 100
	}
	cp := append([]int(nil), xs...)
	// 插入排序在压测量级（每窗几万）足够，且与 lockcont 包风格一致。
	for i := 1; i < len(cp); i++ {
		for j := i; j > 0 && cp[j] < cp[j-1]; j-- {
			cp[j], cp[j-1] = cp[j-1], cp[j]
		}
	}
	idx := (len(cp)*p+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}
