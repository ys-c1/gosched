// Package reclaim 做双水位内存池与回收决策。
//
// 模拟内核 kswapd 的三条水位（以空闲页计，high > low > min）：
//   - free > high：正常；
//   - low < free <= high：后台回收，目标把空闲补回 high；
//   - free <= low：分配路径直接回收（direct reclaim），这是 p99 抖动来源；
//   - free <= min：紧急态。
//
// 回收顺序决定换页代价：干净文件页直接丢弃（零换页），
// 脏页回写、匿名页换出才计入 swap。先丢干净冷页可把换页率压到阈值以下。
package reclaim

import (
	"sort"
	"sync"

	"gosched/internal/model"
)

// Kind 是页类型。
type Kind int

const (
	File Kind = iota // 文件页：干净时可直接丢弃
	Anon             // 匿名页：回收通常需要换出
)

// Page 是驻留页。
type Page struct {
	ID      int
	Kind    Kind
	Dirty   bool
	LastUse int // 上次使用时刻，越小越冷
}

// State 是水位状态。
type State int

const (
	OK         State = iota // 空闲高于 high
	Background              // free 落入 (low, high]，后台回收
	Direct                  // free 落入 (min, low]，分配路径直接回收
	Emergency               // free <= min
)

func (s State) String() string {
	switch s {
	case Background:
		return "background"
	case Direct:
		return "direct"
	case Emergency:
		return "emergency"
	default:
		return "ok"
	}
}

// Classify 是纯函数的水位判定，边界用 <=：free 等于阈值即落入更低一档。
func Classify(free, high, low, min int) State {
	switch {
	case min > 0 && free <= min:
		return Emergency
	case low > 0 && free <= low:
		return Direct
	case high > 0 && free <= high:
		return Background
	default:
		return OK
	}
}

// cost 是回收代价档位：0 直接丢弃，1 回写，2 换出。
func cost(p Page) int {
	switch {
	case p.Kind == File && !p.Dirty:
		return 0
	case !p.Dirty:
		return 1
	default:
		return 2
	}
}

// Victims 按回收顺序返回页 ID，直到凑够 need 页；need <= 0 表示全部可回收页。
// 先按代价档位（零换页优先），同档按 LastUse 升序（最冷优先）。
func Victims(pages []Page, need int) []int {
	idx := make([]int, len(pages))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		x, y := pages[idx[a]], pages[idx[b]]
		if cx, cy := cost(x), cost(y); cx != cy {
			return cx < cy
		}
		return x.LastUse < y.LastUse
	})
	if need > 0 && need < len(idx) {
		idx = idx[:need]
	}
	out := make([]int, len(idx))
	for i, v := range idx {
		out[i] = pages[v].ID
	}
	return out
}

// Pool 是并发安全的内存池，单位为页。
type Pool struct {
	mu sync.Mutex

	total int
	free  int
	high  int
	low   int
	min   int

	pages map[int]Page

	swapOut        int // 累计换出页数
	reclaimed      int // 累计回收页数
	directReclaims int // 直接回收触发次数
	bgReclaims     int // 后台回收触发次数
	rejected       int // 容量不足拒绝次数
}

// NewPool 创建内存池并校验 total > high > low > min > 0。
func NewPool(total, high, low, min int) (*Pool, error) {
	if !(min > 0 && low > min && high > low && total > high) {
		return nil, model.ErrBadOption
	}
	return &Pool{
		total: total,
		free:  total,
		high:  high,
		low:   low,
		min:   min,
		pages: make(map[int]Page),
	}, nil
}

// State 返回当前水位状态。
func (p *Pool) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Classify(p.free, p.high, p.low, p.min)
}

// Free 返回当前空闲页数。
func (p *Pool) Free() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.free
}

// Total 返回总页数。
func (p *Pool) Total() int { return p.total }

// AddPage 登记一页驻留内存（测试与场景构造用）。
func (p *Pool) AddPage(pg Page) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pages[pg.ID] = pg
}

// TryAlloc 申请 n 页。
//
// 容量不足返回 model.ErrFull；申请后空闲将落入 low 及以下时，
// 先在当前路径执行直接回收把空闲补回 high，再完成分配。
// free 与阈值相等的边界按 Classify 的 <= 语义处理。
func (p *Pool) TryAlloc(n int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n <= 0 {
		return model.ErrBadOption
	}
	if n > p.free {
		p.rejected++
		return model.ErrFull
	}
	if Classify(p.free-n, p.high, p.low, p.min) >= Direct {
		p.directReclaims++
		p.reclaimLocked(p.high)
		if n > p.free {
			// 回收后仍不够（无可回收页），保持容量语义拒绝。
			p.rejected++
			return model.ErrFull
		}
	}
	p.free -= n
	return nil
}

// Background 模拟 kswapd 后台回收：处于 Background 及更低状态时，
// 把空闲补回 high。返回本次回收页数，0 表示无需动作。
func (p *Pool) Background() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if Classify(p.free, p.high, p.low, p.min) == OK {
		return 0
	}
	p.bgReclaims++
	before := p.reclaimed
	p.reclaimLocked(p.high)
	return p.reclaimed - before
}

// reclaimLocked 回收直到 free >= target 或无页可收。调用方持锁。
func (p *Pool) reclaimLocked(target int) int {
	if p.free >= target || len(p.pages) == 0 {
		return 0
	}
	pages := make([]Page, 0, len(p.pages))
	for _, pg := range p.pages {
		pages = append(pages, pg)
	}
	need := target - p.free
	done := 0
	for _, id := range Victims(pages, need) {
		if p.free >= target {
			break
		}
		pg := p.pages[id]
		if cost(pg) == 2 {
			p.swapOut++ // 匿名脏页必须换出
		}
		delete(p.pages, id)
		p.free++
		p.reclaimed++
		done++
	}
	return done
}

// Reclaim 是 reclaimLocked 的导出包装，供场景测试显式驱动。
func (p *Pool) Reclaim(target int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reclaimLocked(target)
}

// SwapOut 返回累计换出页数。
func (p *Pool) SwapOut() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.swapOut
}

// Stats 返回计数器快照。
type Stats struct {
	SwapOut        int
	Reclaimed      int
	DirectReclaims int
	BackgroundRuns int
	Rejected       int
	Resident       int
}

// Stats 返回全部计数器与驻留页数。
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		SwapOut:        p.swapOut,
		Reclaimed:      p.reclaimed,
		DirectReclaims: p.directReclaims,
		BackgroundRuns: p.bgReclaims,
		Rejected:       p.rejected,
		Resident:       len(p.pages),
	}
}
