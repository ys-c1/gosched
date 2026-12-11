package oom

import (
	"sort"
	"sync"

	"gosched/internal/model"
)

// Manager 是并发安全的内存与进程账本。
//
// 记账口径：Used 只统计已经成功分配、尚未释放的内存；Available 恒等于
// Total-Used 且不会为负。分配与回收在同一把锁内完成，并发分配不会超卖，
// 可用内存为零时每一次分配都恰好失败。
type Manager struct {
	mu    sync.Mutex
	total int
	used  int
	procs map[int]Proc

	kills    int
	freedMB  int
	reclaims int
	lastPlan Plan
}

// NewManager 创建总内存为 totalMB 的账本。
func NewManager(totalMB int) (*Manager, error) {
	if totalMB <= 0 {
		return nil, model.ErrBadOption
	}
	return &Manager{total: totalMB, procs: make(map[int]Proc)}, nil
}

// Register 登记一个可被 OOM 选择的进程；PID 重复返回 ErrConflict。
//
// 进程一旦列入账本，就代表它已持有 p.RSSMB 的内存：若这部分尚未计入 used，
// 就补记进去，保证 Available 反映真实剩余。已计入的重复登记不会二次记账。
func (m *Manager) Register(p Proc) error {
	if p.PID <= 0 || p.RSSMB < 0 || p.Score < 0 {
		return model.ErrBadOption
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.procs[p.PID]; ok {
		return model.ErrConflict
	}
	if p.RSSMB > m.total-m.used {
		return model.ErrFull
	}
	m.procs[p.PID] = p
	m.used += p.RSSMB
	return nil
}

// Allocate 申请 n 兆内存。成功返回 true；可用内存不足返回 false 且不改账。
func (m *Manager) Allocate(n int) bool {
	if n <= 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n > m.total-m.used {
		return false
	}
	m.used += n
	return true
}

// Release 归还 n 兆内存，最多归还已用量。
func (m *Manager) Release(n int) int {
	if n <= 0 {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n > m.used {
		n = m.used
	}
	m.used -= n
	return n
}

// Available 返回可用内存，不会为负。
func (m *Manager) Available() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.total - m.used
}

// Used 返回已分配内存。
func (m *Manager) Used() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.used
}

// Total 返回总内存。
func (m *Manager) Total() int { return m.total }

// Processes 返回按 PID 升序的进程快照，顺序确定。
func (m *Manager) Processes() []Proc {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

func (m *Manager) snapshotLocked() []Proc {
	out := make([]Proc, 0, len(m.procs))
	for _, p := range m.procs {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

// Stats 是一次回收后的可观测计数。
type Stats struct {
	Kills    int
	FreedMB  int
	Reclaims int
	Last     Plan
}

// Stats 返回计数快照。
func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Stats{Kills: m.kills, FreedMB: m.freedMB, Reclaims: m.reclaims, Last: clonePlan(m.lastPlan)}
}

// Reclaim 一次性算好并杀掉覆盖 deficitMB 的全部受害者。
//
// 与事故版本“先杀一个再说”不同，这里在同一临界区内完成选择与杀灭：
// 要么在需要回收时一次杀够，要么可回收总量不足时一个都不杀（零误杀）。
// 返回的 Plan.Victims 即本次杀掉的进程。
func (m *Manager) Reclaim(deficitMB int) Plan {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reclaimLocked(deficitMB)
}

func (m *Manager) reclaimLocked(deficitMB int) Plan {
	plan := Select(m.snapshotLocked(), deficitMB)
	m.reclaims++
	m.lastPlan = clonePlan(plan)
	if !plan.Feasible || len(plan.Victims) == 0 {
		return plan
	}
	for _, v := range plan.Victims {
		if cur, ok := m.procs[v.PID]; ok {
			delete(m.procs, v.PID)
			if cur.RSSMB > m.used {
				m.used = 0
			} else {
				m.used -= cur.RSSMB
			}
			m.freedMB += cur.RSSMB
			m.kills++
		}
	}
	return plan
}

// AllocateOrReclaim 先分配，失败时按缺口回收一次再重试。
//
// 返回是否最终分配成功、以及回收计划（未触发回收时为零值）。
// 单次回收即可覆盖总缺口，避免“先杀一个小进程再连杀两个”的链式误杀。
func (m *Manager) AllocateOrReclaim(n int) (bool, Plan) {
	if n <= 0 {
		return false, Plan{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n <= m.total-m.used {
		m.used += n
		return true, Plan{}
	}
	deficit := m.used + n - m.total
	plan := m.reclaimLocked(deficit)
	if !plan.Feasible || n > m.total-m.used {
		return false, plan
	}
	m.used += n
	return true, plan
}

// Kill 按 PID 杀掉一个进程（供外部显式操作），返回是否命中。
func (m *Manager) Kill(pid int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.procs[pid]
	if !ok {
		return false
	}
	delete(m.procs, pid)
	if cur.RSSMB > m.used {
		m.used = 0
	} else {
		m.used -= cur.RSSMB
	}
	m.freedMB += cur.RSSMB
	m.kills++
	return true
}

func clonePlan(p Plan) Plan {
	if p.Victims != nil {
		p.Victims = append([]Proc(nil), p.Victims...)
	}
	return p
}
