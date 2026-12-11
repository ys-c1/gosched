package cgroupv2

import (
	"sync"

	"gosched/internal/model"
)

// Tree 是一棵层级限额树。
//
// 用量沿祖先链向上聚合：子节点消耗 n，其所有祖先的 Used 都加 n。
// 因此父组限额天然约束所有后代——子组自身限额再高，也越不过父组。
// 生效限额不缓存，每次沿链现算，层级怎么调整都不会漂移。
type Tree struct {
	mu    sync.Mutex
	nodes map[string]*node
}

type node struct {
	name   string
	parent *node
	limit  int // <=0 表示不限
	used   int // 子树聚合用量
}

// NewTree 返回空树。
func NewTree() *Tree {
	return &Tree{nodes: make(map[string]*node)}
}

// Add 加入节点。parent 为空串表示挂在顶层。limit<=0 表示不限。
func (t *Tree) Add(name, parent string, limit int) error {
	if name == "" {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, dup := t.nodes[name]; dup {
		return model.ErrConflict
	}
	nd := &node{name: name, limit: limit}
	if parent != "" {
		p, ok := t.nodes[parent]
		if !ok {
			return model.ErrNotFound
		}
		nd.parent = p
	}
	t.nodes[name] = nd
	return nil
}

// SetLimit 调整限额，limit<=0 表示不限。立即生效，无需重算缓存。
func (t *Tree) SetLimit(name string, limit int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return model.ErrNotFound
	}
	nd.limit = limit
	return nil
}

// Move 把子树挂到新父节点下（newParent 为空串表示顶层）。
// 子树聚合用量随之从旧祖先链搬到新祖先链；若会使新链上某节点超限，
// 返回 ErrFull 且不做任何改动。禁止挂到自己的后代下（成环）。
func (t *Tree) Move(name, newParent string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return model.ErrNotFound
	}
	var np *node
	if newParent != "" {
		p, ok := t.nodes[newParent]
		if !ok {
			return model.ErrNotFound
		}
		np = p
	}
	// 成环检查：沿新父链向上走，撞到自己就拒绝。
	for a := np; a != nil; a = a.parent {
		if a == nd {
			return model.ErrConflict
		}
	}
	// 新祖先链容量预检：带上子树用量后不得超限。
	if nd.used > 0 {
		for a := np; a != nil; a = a.parent {
			if a.limit > 0 && a.used+nd.used > a.limit {
				return model.ErrFull
			}
		}
	}
	// 先摘后挂，聚合用量随子树迁移。
	if nd.used > 0 {
		for a := nd.parent; a != nil; a = a.parent {
			a.used -= nd.used
		}
		for a := np; a != nil; a = a.parent {
			a.used += nd.used
		}
	}
	nd.parent = np
	return nil
}

// Charge 申请 n 单位资源。从目标节点到根的每一级都检查
// used+n<=limit（limit>0 时），全部通过才沿链记账；
// 任何一级不够都返回 ErrFull，一个单位也不多记——零超限。
func (t *Tree) Charge(name string, n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return model.ErrNotFound
	}
	for a := nd; a != nil; a = a.parent {
		if a.limit > 0 && a.used+n > a.limit {
			return model.ErrFull
		}
	}
	for a := nd; a != nil; a = a.parent {
		a.used += n
	}
	return nil
}

// Release 释放 n 单位，沿祖先链向下回退，不会退成负数。
func (t *Tree) Release(name string, n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return model.ErrNotFound
	}
	if n > nd.used {
		n = nd.used
	}
	for a := nd; a != nil; a = a.parent {
		a.used -= n
	}
	return nil
}

// Used 返回节点的子树聚合用量。
func (t *Tree) Used(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return 0
	}
	return nd.used
}

// Limit 返回节点自身配置的限额（<=0 为不限）。
func (t *Tree) Limit(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return 0
	}
	return nd.limit
}

// EffectiveLimit 返回生效限额：沿祖先链所有正限额的最小值，
// 0 表示整条链都不限。现算不缓存，层级调整后不会漂移。
func (t *Tree) EffectiveLimit(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return 0
	}
	eff := 0
	for a := nd; a != nil; a = a.parent {
		if a.limit > 0 && (eff == 0 || a.limit < eff) {
			eff = a.limit
		}
	}
	return eff
}

// Headroom 返回生效限额下的剩余额度；不限时返回 -1。
func (t *Tree) Headroom(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	nd, ok := t.nodes[name]
	if !ok {
		return 0
	}
	eff := 0
	room := 0
	seen := false
	for a := nd; a != nil; a = a.parent {
		if a.limit <= 0 {
			continue
		}
		r := a.limit - a.used
		if r < 0 {
			r = 0
		}
		if eff == 0 || a.limit < eff {
			eff = a.limit
		}
		if !seen || r < room {
			room = r
		}
		seen = true
	}
	if !seen {
		return -1
	}
	return room
}
