// Package compact 模拟伙伴分配器的内存碎片与内存规整（compaction）。
//
// 单元固定为 1MB：分配按 2 的幂阶对齐，空闲块挂在各阶空闲链表上；
// 规整把可迁移块搬到低位空洞，使高位空闲合并成连续大块。
// 所有方法自带互斥，可并发调用。
package compact

import (
	"math"
	"math/bits"
	"math/rand"
	"sync"
	"time"

	"gosched/internal/model"
	"gosched/internal/thp"
)

// 单元状态。
const (
	Free    = 0 // 空闲
	Movable = 1 // 已分配、可迁移
	Pinned  = 2 // 已分配、钉住不可迁移
)

// HugeOrder 是大页阶：2^2 个单元 = 4MB 起步算连续大块。
const HugeOrder = 2

// 时延模型参数：把碎片整理的现实代价压成确定的模拟时间，便于断言。
const (
	// reclaimPerMB 每个碎片 MB 在直接回收路径上的等待代价，
	// 300MB 碎片对应 7.8s，对齐“回收要等 8 秒”的基线。
	reclaimPerMB = 26 * time.Millisecond
	// compactPerUnit 每迁移一个单元的规整代价。
	compactPerUnit = 2 * time.Millisecond
)

// Zone 是一个伙伴分配器管理的内存区。
type Zone struct {
	mu      sync.Mutex
	units   int            // 单元总数，2 的幂
	maxOrd  int            // 最高阶
	state   []byte         // 每个单元的状态
	free    []map[int]bool // 各阶空闲块：起始单元
	freeAt  map[int]int    // 空闲块起始单元 -> 阶
	allocAt map[int]allocRec
}

type allocRec struct {
	order  int
	pinned bool
}

// NewZone 建一个 totalMB 单元的内存区，初始为一整块最高阶空闲块。
// totalMB 必须是正的 2 的幂，否则返回 ErrBadOption。
func NewZone(totalMB int) (*Zone, error) {
	if totalMB <= 0 || totalMB&(totalMB-1) != 0 {
		return nil, model.ErrBadOption
	}
	maxOrd := bits.TrailingZeros(uint(totalMB))
	z := &Zone{
		units:   totalMB,
		maxOrd:  maxOrd,
		state:   make([]byte, totalMB),
		free:    make([]map[int]bool, maxOrd+1),
		freeAt:  make(map[int]int),
		allocAt: make(map[int]allocRec),
	}
	for o := range z.free {
		z.free[o] = make(map[int]bool)
	}
	z.free[maxOrd][0] = true
	z.freeAt[0] = maxOrd
	return z, nil
}

// NewFromState 按每单元状态确定性建区，用来复现长期碎片化后的物理布局。
// state 长度必须是正的 2 的幂，取值只能是 Free/Movable/Pinned。
func NewFromState(state []byte) (*Zone, error) {
	n := len(state)
	if n <= 0 || n&(n-1) != 0 {
		return nil, model.ErrBadOption
	}
	for _, v := range state {
		if v != Free && v != Movable && v != Pinned {
			return nil, model.ErrBadOption
		}
	}
	maxOrd := bits.TrailingZeros(uint(n))
	z := &Zone{
		units:   n,
		maxOrd:  maxOrd,
		state:   append([]byte(nil), state...),
		free:    make([]map[int]bool, maxOrd+1),
		freeAt:  make(map[int]int),
		allocAt: make(map[int]allocRec),
	}
	for o := range z.free {
		z.free[o] = make(map[int]bool)
	}
	// 已分配单元按连续同状态段登记为整块。
	for i := 0; i < n; {
		if z.state[i] == Free {
			i++
			continue
		}
		v := z.state[i]
		j := i + 1
		for j < n && z.state[j] == v {
			j++
		}
		// 段 [i,j) 贪婪切成最大 2 幂块，保证阶对齐且互相不重叠。
		cur, end := i, j
		for cur < end {
			o := maxFitOrder(cur, end-cur)
			z.allocAt[cur] = allocRec{order: o, pinned: v == Pinned}
			cur += 1 << o
		}
		i = j
	}
	z.rebuildFreeLists()
	return z, nil
}

// SizeMB 返回内存区总大小。
func (z *Zone) SizeMB() int {
	return z.units
}

// Alloc 申请 units 个单元（向上取整到 2 的幂），pinned 为 true 时钉住。
// 空间不足返回 model.ErrFull，参数非法返回 model.ErrBadOption。
func (z *Zone) Alloc(units int, pinned bool) (int, error) {
	if units <= 0 {
		return 0, model.ErrBadOption
	}
	want := bits.Len(uint(units - 1)) // ceil(log2(units))
	z.mu.Lock()
	defer z.mu.Unlock()
	if want > z.maxOrd {
		return 0, model.ErrFull
	}
	o := want
	for ; o <= z.maxOrd; o++ {
		if len(z.free[o]) > 0 {
			break
		}
	}
	if o > z.maxOrd {
		return 0, model.ErrFull
	}
	var start int
	// 确定性地取该阶最左块，避免 map 迭代随机导致布局不可复现。
	start = math.MaxInt
	for s := range z.free[o] {
		if s < start {
			start = s
		}
	}
	delete(z.free[o], start)
	delete(z.freeAt, start)
	// 逐阶拆分：块 [start, start+2^o) 分成左右两半，
	// 右半 start+2^(o-1) 挂到当前阶链表，左半 start 继续向下拆。
	for o > want {
		o--
		right := start + (1 << o)
		z.free[o][right] = true
		z.freeAt[right] = o
	}
	v := byte(Movable)
	if pinned {
		v = Pinned
	}
	for i := start; i < start+(1<<want); i++ {
		z.state[i] = v
	}
	z.allocAt[start] = allocRec{order: want, pinned: pinned}
	return start, nil
}

// Free 释放从 start 开始的已分配块，并沿伙伴逐级合并。
func (z *Zone) Free(start int) error {
	z.mu.Lock()
	defer z.mu.Unlock()
	rec, ok := z.allocAt[start]
	if !ok {
		return model.ErrBadOption
	}
	delete(z.allocAt, start)
	size := 1 << rec.order
	for i := start; i < start+size; i++ {
		z.state[i] = Free
	}
	// 合并阶段 s 始终是按 o 对齐的块起点。
	o, s := rec.order, start
	for o < z.maxOrd {
		size := 1 << o
		buddy := s ^ size // 对齐起点的伙伴：左半得右、右半得左
		// 必须用 ok 区分“不存在”与“阶 0 块”，因为阶 0 正是零值。
		buddyOrder, ok := z.freeAt[buddy]
		if !ok || buddyOrder != o {
			break
		}
		delete(z.free[o], buddy)
		delete(z.freeAt, buddy)
		if buddy < s {
			s = buddy
		}
		o++
	}
	// 到最高阶或无伙伴可合，登记最终块；若该起点已在册说明状态损坏。
	if _, exists := z.freeAt[s]; exists {
		return model.ErrConflict
	}
	z.free[o][s] = true
	z.freeAt[s] = o
	return nil
}

// Compact 做内存规整：双指针把右端可迁移块搬进左端空洞，
// 钉住块原地不动，最后重建伙伴链表，使空闲合并成尽可能大的块。
// 返回迁移的单元数。
func (z *Zone) Compact() int {
	z.mu.Lock()
	defer z.mu.Unlock()

	hi := z.units - 1
	moved := 0
	for hi >= 0 {
		// 右端找最高位的可迁移块。
		for hi >= 0 && z.state[hi] != Movable {
			hi--
		}
		if hi < 0 {
			break
		}
		// 从 hi 向左找到它所属已分配块的起点。
		bStart := hi
		for bStart > 0 {
			if _, ok := z.allocAt[bStart]; ok {
				break
			}
			bStart--
		}
		rec, ok := z.allocAt[bStart]
		if !ok {
			break // 理论上不可达：hi 指向 Movable 必有登记块
		}
		bSize := 1 << rec.order

		// 左端找第一个装得下该块的空洞。
		lo := 0
		for lo < bStart {
			if z.state[lo] != Free {
				lo++
				continue
			}
			holeEnd := lo
			for holeEnd < z.units && z.state[holeEnd] == Free {
				holeEnd++
			}
			if holeEnd-lo >= bSize {
				break
			}
			lo = holeEnd
		}
		if lo >= bStart {
			// 左侧没有能容纳它的空洞，这个块搬不动，继续看更左边的块。
			hi = bStart - 1
			continue
		}
		for i := 0; i < bSize; i++ {
			z.state[lo+i] = Movable
			z.state[bStart+i] = Free
		}
		delete(z.allocAt, bStart)
		z.allocAt[lo] = rec
		moved += bSize
		hi = bStart - 1
	}

	z.rebuildFreeLists()
	return moved
}

// rebuildFreeLists 按最终状态把空闲单元切成最大的伙伴块并重建链表。
func (z *Zone) rebuildFreeLists() {
	for o := range z.free {
		z.free[o] = make(map[int]bool)
	}
	z.freeAt = make(map[int]int)
	i := 0
	for i < z.units {
		if z.state[i] != Free {
			i++
			continue
		}
		runEnd := i
		for runEnd < z.units && z.state[runEnd] == Free {
			runEnd++
		}
		// 把 [i, runEnd) 按对齐要求 greedily 切成最大的 2 幂块。
		cur := i
		for cur < runEnd {
			o := maxFitOrder(cur, runEnd-cur)
			z.free[o][cur] = true
			z.freeAt[cur] = o
			cur += 1 << o
		}
		i = runEnd
	}
}

// maxFitOrder 返回 start 处能放下、不越过 runLen 的最大阶。
func maxFitOrder(start, runLen int) int {
	o := 0
	for (1<<(o+1)) <= runLen && start&(1<<o) == 0 {
		o++
	}
	return o
}

// Stat 是内存区碎片统计。
type Stat struct {
	TotalMB    int
	HugeMB     int // 落在大页阶及以上空闲块里的内存
	FragmentMB int // 落在大页阶以下空闲块里的内存
	FreeMB     int
}

// Stat 汇总当前碎片统计，字段与 thp.Stat 对齐。
func (z *Zone) Stat() Stat {
	z.mu.Lock()
	defer z.mu.Unlock()
	s := Stat{TotalMB: z.units}
	for o, blocks := range z.free {
		size := 1 << o
		for range blocks {
			if o >= HugeOrder {
				s.HugeMB += size
			} else {
				s.FragmentMB += size
			}
			s.FreeMB += size
		}
	}
	return s
}

// HugeRatio 返回大页占总内存比例。
func (s Stat) HugeRatio() float64 {
	if s.TotalMB <= 0 {
		return 0
	}
	return float64(s.HugeMB) / float64(s.TotalMB)
}

// THPStat 转成 thp 包的统计类型，复用其占比与合并判定。
func (s Stat) THPStat() thp.Stat {
	return thp.Stat{TotalMB: s.TotalMB, HugeMB: s.HugeMB, FragmentMB: s.FragmentMB}
}

// ReclaimLatency 模拟直接回收的等待时间：碎片越多，凑大块越慢。
func ReclaimLatency(fragmentMB int) time.Duration {
	if fragmentMB <= 0 {
		return 0
	}
	return time.Duration(fragmentMB) * reclaimPerMB
}

// CompactLatency 模拟规整耗时，按迁移单元数计费。
func CompactLatency(migratedUnits int) time.Duration {
	if migratedUnits <= 0 {
		return 0
	}
	return time.Duration(migratedUnits) * compactPerUnit
}

// Churn 做确定性的长期碎片搅动：固定 seed 下反复分配/释放，
// pinnedRate 控制钉住块比例，结果可复现。
func (z *Zone) Churn(rounds int, seed int64, pinnedRate float64) {
	if rounds <= 0 {
		return
	}
	r := rand.New(rand.NewSource(seed))
	live := make([]int, 0, 64)
	for i := 0; i < rounds; i++ {
		if len(live) == 0 || r.Intn(10) < 6 {
			units := 1 << r.Intn(3) // 1~4 单元
			pinned := r.Float64() < pinnedRate
			start, err := z.Alloc(units, pinned)
			if err != nil {
				continue
			}
			live = append(live, start)
			continue
		}
		k := r.Intn(len(live))
		if err := z.Free(live[k]); err == nil {
			live[k] = live[len(live)-1]
			live = live[:len(live)-1]
		}
	}
}

// FreeAll 释放全部已分配块，回到全空闲。
func (z *Zone) FreeAll() {
	z.mu.Lock()
	starts := make([]int, 0, len(z.allocAt))
	for s := range z.allocAt {
		starts = append(starts, s)
	}
	z.mu.Unlock()
	for _, s := range starts {
		_ = z.Free(s)
	}
}
