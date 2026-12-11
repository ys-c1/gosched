package mountns

import (
	"errors"
	"sort"
	"sync"

	"gosched/internal/model"
)

// Rejection 记录一批挂载中被拒绝的一条。
type Rejection struct {
	// Index 是该挂载在输入切片中的下标。
	Index int
	// Mount 是被拒绝的原始声明（Target 未改写）。
	Mount Mount
	// Reason 是拒绝原因，通常为 model.ErrConflict 或 model.ErrBadOption。
	Reason error
}

// Report 是一批挂载逐条登记后的结果，顺序与输入一致（Applied 按成功条目在
// 输入中的先后排列，Rejected 按下标升序），便于并发与单条两条路径对账。
type Report struct {
	Applied  []Mount
	Rejected []Rejection
}

// AppliedCount 返回成功登记数。
func (r Report) AppliedCount() int { return len(r.Applied) }

// RejectedCount 返回被拒绝数。
func (r Report) RejectedCount() int { return len(r.Rejected) }

// ConflictCount 返回因目标冲突被拒的条数。
func (r Report) ConflictCount() int {
	n := 0
	for _, rj := range r.Rejected {
		if errors.Is(rj.Reason, model.ErrConflict) {
			n++
		}
	}
	return n
}

// BadOptionCount 返回因参数非法被拒的条数。
func (r Report) BadOptionCount() int {
	n := 0
	for _, rj := range r.Rejected {
		if errors.Is(rj.Reason, model.ErrBadOption) {
			n++
		}
	}
	return n
}

// Table 是一个挂载命名空间内的挂载表：键为归一化后的目标路径，
// 登记/查询/卸载均为 O(1)，并由一把读写锁保护，可被多个 goroutine 并发使用。
//
// Table 只保存当前有效挂载：Unmount 删除条目，Reset 整体清空。
// 它不持有任何包级全局状态，因此“容器反复重启”只要重置或新建 Table，
// 表条目数就严格等于当前规格，不会跨重启膨胀。
type Table struct {
	mu     sync.RWMutex
	mounts map[string]Mount
}

// New 创建空挂载表。
func New() *Table {
	return &Table{mounts: make(map[string]Mount)}
}

// Manager 是 Table 的领域语义别名：挂载表即一个挂载命名空间的管理器，
// 与任务家族其它模块的 Manager 命名习惯保持一致（类型别名，二者完全相同）。
type Manager = Table

// MountTable 是 Table 的另一个语义别名，强调“挂载表”这一数据结构。
type MountTable = Table

// NewTable 是 New 的语义别名。
func NewTable() *Table { return New() }

// NewManager 是与任务家族其它模块一致的命名别名。
func NewManager() *Manager { return New() }

// NewMountTable 是 New 的命名别名。
func NewMountTable() *MountTable { return New() }

// Mount 登记单条挂载（“单条挂载”端点）。
//
//   - Source/Target 为空：model.ErrBadOption，表不变；
//   - 归一化目标已存在（含 /data 与 /data/ 这类等价写法）：model.ErrConflict，
//     后到的挂载被拒，先到的挂载（含其 Source、Shared、Files）原样保留；
//   - 成功：Target 以归一化键存入，返回 nil。
//
// 批量与并发启动路径都调用本方法，保证两条端点的判重与加锁语义完全一致。
func (t *Table) Mount(m Mount) error {
	if m.Source == "" || m.Target == "" {
		return model.ErrBadOption
	}
	key := NormalizeTarget(m.Target)
	m.Target = key
	m.Files = cloneStrings(m.Files)

	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.mounts[key]; exists {
		return model.ErrConflict
	}
	t.mounts[key] = m
	return nil
}

// Unmount 卸载目标挂载。Target 按归一化口径匹配（/data/ 可卸载 /data）；
// 目标不存在返回 model.ErrNotFound。
func (t *Table) Unmount(target string) error {
	key := NormalizeTarget(target)
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.mounts[key]; !ok {
		return model.ErrNotFound
	}
	delete(t.mounts, key)
	return nil
}

// Get 返回目标当前挂载的副本；不存在返回零值与 false。
// 返回的 Mount.Files 是副本，调用方修改不影响表内状态。
func (t *Table) Get(target string) (Mount, bool) {
	key := NormalizeTarget(target)
	t.mu.RLock()
	defer t.mu.RUnlock()
	m, ok := t.mounts[key]
	if !ok {
		return Mount{}, false
	}
	m.Files = cloneStrings(m.Files)
	return m, true
}

// Has 报告归一化目标是否已被占用。
func (t *Table) Has(target string) bool {
	key := NormalizeTarget(target)
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, ok := t.mounts[key]
	return ok
}

// Len 返回当前挂载条目数。
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.mounts)
}

// Count 是 Len 的语义别名。
func (t *Table) Count() int { return t.Len() }

// Keys 返回按字典序排序的全部归一化目标键。
func (t *Table) Keys() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	keys := make([]string, 0, len(t.mounts))
	for k := range t.mounts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Snapshot 返回按 Target 排序的全部挂载副本，用于并发/单条两条路径对账。
func (t *Table) Snapshot() []Mount {
	keys := t.Keys()
	out := make([]Mount, 0, len(keys))
	for _, k := range keys {
		m, _ := t.Get(k)
		out = append(out, m)
	}
	return out
}

// Reset 清空挂载表（容器重启语义）。清空后 Len 为 0，旧 map 不再被引用、
// 可被 GC 回收，长期反复重启不会残留条目。
func (t *Table) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.mounts = make(map[string]Mount)
}

// Close 释放挂载表，幂等。
func (t *Table) Close() error {
	t.Reset()
	return nil
}

// MountAll 按输入顺序逐条调用 Mount（顺序批量启动端点）。
// 单条被拒只记录该条，不中断其余挂载；返回逐字 Report。
func (t *Table) MountAll(ms []Mount) Report {
	rep := Report{Applied: make([]Mount, 0, len(ms)), Rejected: make([]Rejection, 0)}
	for i, m := range ms {
		if err := t.Mount(m); err != nil {
			rep.Rejected = append(rep.Rejected, Rejection{Index: i, Mount: m, Reason: err})
			continue
		}
		if got, ok := t.Get(NormalizeTarget(m.Target)); ok {
			rep.Applied = append(rep.Applied, got)
		}
	}
	return rep
}

// MountConcurrent 以至多 workers 个 goroutine 并发登记整批挂载（并发启动端点）。
// 每个条目仍调用同一个 Table.Mount 原语，因此归一化、互斥与冲突判定和单条
// 路径完全一致；结果按输入下标收集，Report 的排列与 MountAll 同口径，可直接对账。
// workers <= 0 时取 1（退化为顺序，但仍经过 Mount）。
func (t *Table) MountConcurrent(ms []Mount, workers int) Report {
	if workers <= 0 {
		workers = 1
	}
	type itemResult struct {
		err error
	}
	results := make([]itemResult, len(ms))
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for i := range ms {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[i] = itemResult{err: t.Mount(ms[i])}
		}(i)
	}
	wg.Wait()

	rep := Report{Applied: make([]Mount, 0, len(ms)), Rejected: make([]Rejection, 0)}
	for i, m := range ms {
		if err := results[i].err; err != nil {
			rep.Rejected = append(rep.Rejected, Rejection{Index: i, Mount: m, Reason: err})
			continue
		}
		if got, ok := t.Get(NormalizeTarget(m.Target)); ok {
			rep.Applied = append(rep.Applied, got)
		}
	}
	return rep
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	return append(make([]string, 0, len(in)), in...)
}
