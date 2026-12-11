// Package pagecache 做页缓存回收优先级与双列 LRU 模拟。
//
// 核心规则（对齐 Linux 页缓存回收）：
//   - 只回收「干净且冷」的页：脏页一律跳过，绝不丢弃（脏页必须先回写）；
//   - 双列 LRU：热页留在 active 列，冷页沉到 inactive 列，回收只扫 inactive 尾部；
//   - 新插入的页带 Fresh 标记，第一次回收扫到时先摘标记而不是驱逐，
//     保证冷启动边界上命中率不骤降（对应内核 referenced-bit 的两次机会）；
//   - 全部操作在同一把 RWMutex 下完成，并发读写与全脏页两种极端都安全。
package pagecache

import (
	"container/list"
	"sync"

	"gosched/internal/model"
)

// Page 是一个缓存页（策略函数用的纯数据视图）。
type Page struct {
	ID       int
	Dirty    bool
	Accessed bool
}

// Victims 返回可优先回收的页：干净且近期未访问（保留旧 API，纯函数）。
func Victims(ps []Page) []int {
	var out []int
	for _, p := range ps {
		if !p.Dirty && !p.Accessed {
			out = append(out, p.ID)
		}
	}
	return out
}

// Reclaimable 返回可回收页数占比。
func Reclaimable(ps []Page) float64 {
	if len(ps) == 0 {
		return 0
	}
	return float64(len(Victims(ps))) / float64(len(ps))
}

// Config 是缓存参数。零值不可用，请用 New 构造。
type Config struct {
	// MaxPages 常驻页上限，同时决定内存上限 = MaxPages * PageSize。
	MaxPages int
	// PageSize 单页字节数，仅用于内存计量。
	PageSize int
	// ReclaimBatch 一次回收最多驱逐的页数。
	ReclaimBatch int
	// ActiveRatio active 列占总容量的目标比例（0~1），超过则向 inactive 降级。
	ActiveRatio float64
}

// lruPage 是 LRU 节点里挂的真实页状态。
type lruPage struct {
	id     int
	dirty  bool
	active bool // true=在 active 列，false=在 inactive 列
	// fresh 为 true 表示本回收周期内新进来、还没被回收扫过第二次。
	fresh bool
}

// Cache 是并发安全的双列 LRU 页缓存。
type Cache struct {
	mu     sync.RWMutex
	cfg    Config
	active *list.List // 前端热、后端冷
	inact  *list.List // 前端热、后端冷（回收从这里取）
	index  map[int]*list.Element

	hits      int64
	misses    int64
	diskReads int64 // 每次未命中补页算一次磁盘读
	evicted   int64
}

// New 构造缓存，非法参数返回 nil。
func New(cfg Config) *Cache {
	if cfg.MaxPages <= 0 || cfg.PageSize <= 0 || cfg.ReclaimBatch <= 0 {
		return nil
	}
	if cfg.ActiveRatio <= 0 || cfg.ActiveRatio >= 1 {
		cfg.ActiveRatio = 0.5
	}
	return &Cache{
		cfg:    cfg,
		active: list.New(),
		inact:  list.New(),
		index:  make(map[int]*list.Element),
	}
}

// Read 读页：命中返回 (true, nil)；未命中从磁盘补页（计一次磁盘读），返回 (false, nil)。
// 缓存已满且没有任何可回收的干净冷页时返回 model.ErrFull，绝不驱逐脏页。
func (c *Cache) Read(id int) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.index[id]; ok {
		c.touch(e)
		c.hits++
		return true, nil
	}
	if err := c.insert(id, false); err != nil {
		return false, err
	}
	c.misses++
	c.diskReads++
	return false, nil
}

// Write 写页：命中则置脏并提升；未命中先从磁盘补页再置脏。
// 脏页不会被回收丢弃，必须等 Flush 回写变干净；全脏装满时返回 model.ErrFull。
func (c *Cache) Write(id int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.index[id]
	if !ok {
		if err := c.insert(id, true); err != nil {
			return err
		}
		c.misses++
		c.diskReads++
		return nil
	}
	e.Value.(*lruPage).dirty = true
	c.touch(e)
	c.hits++
	return nil
}

// Flush 回写所有脏页（模拟 writeback），返回回写页数。回写后页变干净、可被回收。
func (c *Cache) Flush() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	n := 0
	for e := c.active.Front(); e != nil; e = e.Next() {
		p := e.Value.(*lruPage)
		if p.dirty {
			p.dirty = false
			n++
		}
	}
	for e := c.inact.Front(); e != nil; e = e.Next() {
		p := e.Value.(*lruPage)
		if p.dirty {
			p.dirty = false
			n++
		}
	}
	return n
}

// Reclaim 回收最多 n 个「干净冷页」，返回实际驱逐数。
// 脏页与本周期新页一律不驱逐；没有合格页时返回 0 而不是写盘或阻塞。
func (c *Cache) Reclaim(n int) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	if n <= 0 {
		return 0
	}
	c.demote()
	return c.evictLocked(n)
}

// HitRate 返回累计命中率（无访问时为 0）。
func (c *Cache) HitRate() float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	total := c.hits + c.misses
	if total == 0 {
		return 0
	}
	return float64(c.hits) / float64(total)
}

// DiskReads 返回累计磁盘读次数，即读放大的分子。
func (c *Cache) DiskReads() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.diskReads
}

// Evicted 返回累计驱逐页数。
func (c *Cache) Evicted() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.evicted
}

// Resident 返回当前常驻页数。
func (c *Cache) Resident() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.active.Len() + c.inact.Len()
}

// MemoryBytes 返回当前常驻内存字节数。
func (c *Cache) MemoryBytes() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return (c.active.Len() + c.inact.Len()) * c.cfg.PageSize
}

// Stats 是计数器快照。
type Stats struct {
	Hits      int64
	Misses    int64
	DiskReads int64
	Evicted   int64
	Resident  int
}

// Snapshot 返回计数快照，便于并发场景下一次性取值。
func (c *Cache) Snapshot() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return Stats{
		Hits:      c.hits,
		Misses:    c.misses,
		DiskReads: c.diskReads,
		Evicted:   c.evicted,
		Resident:  c.active.Len() + c.inact.Len(),
	}
}

// ResetStats 清零访问计数（不清缓存内容）。
func (c *Cache) ResetStats() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hits, c.misses, c.diskReads, c.evicted = 0, 0, 0, 0
}

// touch 命中后把页提升到 active 列头部（热端）。
func (c *Cache) touch(e *list.Element) {
	p := e.Value.(*lruPage)
	if p.active {
		c.active.MoveToFront(e)
		return
	}
	c.inact.Remove(e)
	p.active = true
	c.index[p.id] = c.active.PushFront(p)
}

// insert 补页：先进 inactive 头部并带 fresh 标记；若已满先尽力回收。
// 满且一个干净冷页都收不出来（典型：全脏）时返回 model.ErrFull，内存不超限。
func (c *Cache) insert(id int, dirty bool) error {
	if c.active.Len()+c.inact.Len() >= c.cfg.MaxPages {
		// 补页路径上的被动回收：同样只驱逐干净冷页。
		c.demote()
		if c.evictLocked(c.cfg.ReclaimBatch) == 0 {
			return model.ErrFull
		}
	}
	p := &lruPage{id: id, dirty: dirty, fresh: true}
	c.index[id] = c.inact.PushFront(p)
	return nil
}

// demote 把 active 列超出目标比例的冷端页降级到 inactive 头部。
func (c *Cache) demote() {
	limit := int(float64(c.cfg.MaxPages) * c.cfg.ActiveRatio)
	for c.active.Len() > limit {
		e := c.active.Back()
		p := e.Value.(*lruPage)
		c.active.Remove(e)
		p.active = false
		c.index[p.id] = c.inact.PushFront(p)
	}
}

// evictLocked 从 inactive 冷端扫，驱逐至多 n 个干净冷页。调用方须已持锁并先 demote。
// 这是全模块唯一的驱逐点：主动回收与补页被动回收共用同一套规则，不会出现两套口径。
func (c *Cache) evictLocked(n int) int {
	freed := 0
	e := c.inact.Back()
	for e != nil && freed < n {
		prev := e.Prev()
		p := e.Value.(*lruPage)
		if p.dirty {
			// 脏页绝不丢：跳过，留给 writeback。
			e = prev
			continue
		}
		if p.fresh {
			// 新页的第二次机会：摘掉 fresh 标记，本轮先留着。
			p.fresh = false
			e = prev
			continue
		}
		c.remove(e)
		c.evicted++
		freed++
		e = prev
	}
	return freed
}

func (c *Cache) remove(e *list.Element) {
	p := e.Value.(*lruPage)
	delete(c.index, p.id)
	if p.active {
		c.active.Remove(e)
	} else {
		c.inact.Remove(e)
	}
}
