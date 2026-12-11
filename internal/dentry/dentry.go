// Package dentry 做目录缓存回收判定与回收。
package dentry

import (
	"container/list"
	"sync"
)

// Entry 是目录缓存项。
type Entry struct {
	Name   string
	Refs   int
	IdleMs int
}

// Evictable 判断是否可回收：无引用且空闲够久。
func Evictable(e Entry, idleThreshold int) bool {
	if idleThreshold <= 0 {
		return false
	}
	return e.Refs == 0 && e.IdleMs >= idleThreshold
}

// Evict 返回可回收的项名。
func Evict(es []Entry, idleThreshold int) []string {
	var out []string
	for _, e := range es {
		if Evictable(e, idleThreshold) {
			out = append(out, e.Name)
		}
	}
	return out
}

// EntrySize 是单个目录项的内存占用（字节），含名字、inode 指针与链表节点。
// 120 万项 × 2560B ≈ 3GB，与现网堆积场景一致。
const EntrySize = 2560

// node 是缓存内部节点；elem 非空表示当前挂在空闲链表上。
type node struct {
	name string
	refs int
	elem *list.Element
}

// Cache 是带 LRU 回收与内存上限的目录缓存，并发安全。
type Cache struct {
	mu    sync.Mutex
	items map[string]*node
	idle  *list.List // 仅存放 refs==0 的项，队首最久未用
	max   int64      // 内存上限（字节），<=0 表示不限
	bytes int64      // 当前占用（项数 × EntrySize）
}

// NewCache 创建缓存；maxBytes<=0 表示不设上限。
func NewCache(maxBytes int64) *Cache {
	return &Cache{items: make(map[string]*node), idle: list.New(), max: maxBytes}
}

// Create 新建目录项或对已有项加引用，返回当前引用数。
// 若项原本空闲，会从空闲链表摘下；随后按上限驱逐最久未用的空闲项。
func (c *Cache) Create(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.items[name]; ok {
		n.refs++
		if n.refs == 1 && n.elem != nil {
			c.idle.Remove(n.elem)
			n.elem = nil
		}
		return n.refs
	}
	c.items[name] = &node{name: name, refs: 1}
	c.bytes += EntrySize
	c.enforceCap()
	return 1
}

// Release 释放一个引用；引用归零时项进入空闲链表等待回收。
func (c *Cache) Release(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n, ok := c.items[name]
	if !ok || n.refs <= 0 {
		return
	}
	n.refs--
	if n.refs == 0 {
		n.elem = c.idle.PushBack(n)
	}
}

// Shrink 回收全部空闲项，返回回收项数与释放字节数。
// 只遍历空闲链表，代价与空闲项数成正比，与总项数无关。
func (c *Cache) Shrink() (freed int, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.idle.Front(); el != nil; {
		next := el.Next()
		n := el.Value.(*node)
		delete(c.items, n.name)
		c.idle.Remove(el)
		c.bytes -= EntrySize
		freed++
		el = next
	}
	return freed, int64(freed) * EntrySize
}

// enforceCap 在占用超上限时从队首驱逐空闲项；有引用的项不可驱逐。
func (c *Cache) enforceCap() {
	for c.max > 0 && c.bytes > c.max {
		el := c.idle.Front()
		if el == nil {
			return // 全是有引用的项，无法再降
		}
		n := el.Value.(*node)
		delete(c.items, n.name)
		c.idle.Remove(el)
		c.bytes -= EntrySize
	}
}

// Count 返回缓存总项数。
func (c *Cache) Count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// Idle 返回当前空闲（无引用）项数。
func (c *Cache) Idle() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.idle.Len()
}

// Bytes 返回当前内存占用（字节）。
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}
