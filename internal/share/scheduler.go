// Package share 做权重份额与实际占比对比，并按权重分配时间片。
package share

import (
	"sync"

	"gosched/internal/model"
)

// 时间片与权重标尺。
//
// 每次 Dispatch 交给任务一个固定长度的时间片（QuantumNs），因此“拿到多少
// 时间”严格等于“拿到多少个分片”，份额就是分片数之比。权重按 CFS 的标尺
// 折算：权重 WeightScale 对应一个完整时间片的虚拟时间增量，权重越大，
// 虚拟时间走得越慢，单位时间内拿到的分片就越多。
const (
	DefaultQuantumNs int64 = 1_000_000 // 时间片 1 毫秒
	WeightScale      int64 = 1024      // 权重 1024 为基准
	DefaultWindow          = 4096      // 份额统计的滑动窗口分片数
	// vruntimeLimit 是虚拟时间的平移水线，远小于 int64 上限。
	vruntimeLimit int64 = 1 << 60
)

// task 是调度器内部的任务状态。
type task struct {
	id       int
	idx      int // 在 Scheduler.all 中的下标
	weight   int64
	vruntime int64 // 虚拟运行时间，越小越优先
	count    int64 // 滑动窗口内的分片数
	pos      int   // 在堆中的下标，-1 表示不在堆里
}

// Scheduler 按权重份额分配时间片，并发安全。
//
// 选择用虚拟时间（WFQ/CFS 式）：每次取虚拟时间最小的任务，给它一个分片，
// 并把它推进 时间片×标尺/权重。每个任务拿到的分片数与其权重成正比，
// 分片总数恒等于调度次数，不丢不重。
//
// 份额统计走一个固定长度的滑动窗口（默认 4096 个分片），因此快照里的
// Counts 之和恒等于 Total；权重稳定后窗口很快被新分片填满，偏差随之收敛。
// 权重频繁变更时窗口反映最近一段时间的实际分配，权重稳定下来即按新比例收敛。
type Scheduler struct {
	mu   sync.Mutex
	all  []*task       // 按加入顺序保存全部任务
	byID map[int]*task // ID → 任务
	heap []*task       // 按 (vruntime, id) 排的小顶堆，只含 weight>0 的任务
	wsum int64         // 当前权重之和

	ring     []int // 滑动窗口：最近分片的任务 ID 在 all 中的下标
	head     int   // 下一个写入位置
	filled   int   // 已写入的分片数，最多 len(ring)
	total    int64 // 累计分片数（不随窗口回绕）
	switches int64 // 累计切换次数：相邻两个分片属于不同任务

	lastID   int
	haveLast bool
}

// NewScheduler 建一个默认窗口大小的空调度器。
func NewScheduler() *Scheduler { return NewSchedulerWindow(DefaultWindow) }

// NewSchedulerWindow 建一个指定滑动窗口分片数的空调度器。
func NewSchedulerWindow(window int) *Scheduler {
	if window <= 0 {
		window = DefaultWindow
	}
	return &Scheduler{byID: make(map[int]*task), ring: make([]int, window)}
}

// Add 加入一个任务。权重不能为负；同 ID 重复加入返回 ErrConflict。
// 新任务从当前最小虚拟时间起跑，不背历史欠账。
func (s *Scheduler) Add(id, weight int) error {
	if weight < 0 {
		return model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.byID[id]; ok {
		return model.ErrConflict
	}
	t := &task{id: id, idx: len(s.all), weight: int64(weight), pos: -1}
	t.vruntime = s.minVruntimeLocked()
	s.all = append(s.all, t)
	s.byID[id] = t
	s.wsum += t.weight
	if t.weight > 0 {
		s.pushLocked(t)
	}
	return nil
}

// SetWeight 调整已有任务的权重，未知 ID 返回 ErrNotFound。
// 权重为 0 表示暂停参与：它不再拿到分片，也不计入期望份额；
// 从 0 恢复为正值时从当前最小虚拟时间起跑，不会因暂停欠账而独占。
func (s *Scheduler) SetWeight(id, weight int) error {
	if weight < 0 {
		return model.ErrBadOption
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.byID[id]
	if !ok {
		return model.ErrNotFound
	}
	if t.weight == int64(weight) {
		return nil
	}
	wasActive := t.weight > 0
	s.wsum += int64(weight) - t.weight
	t.weight = int64(weight)
	switch {
	case wasActive && t.weight == 0:
		s.removeLocked(t)
	case !wasActive && t.weight > 0:
		t.vruntime = s.minVruntimeLocked()
		s.pushLocked(t)
	}
	return nil
}

// Weights 返回当前权重快照。
func (s *Scheduler) Weights() map[int]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int]int, len(s.all))
	for _, t := range s.all {
		out[t.id] = int(t.weight)
	}
	return out
}

// Dispatch 选出下一个任务并给出一个时间片，返回任务 ID 与是否成功。
// 没有可运行任务（空集或总权重为 0）时返回 false，且不记账。
func (s *Scheduler) Dispatch() (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dispatchLocked()
}

func (s *Scheduler) dispatchLocked() (int, bool) {
	if len(s.heap) == 0 || s.wsum <= 0 {
		return 0, false
	}
	t := s.popLocked()
	t.count++
	if s.filled == len(s.ring) {
		old := s.all[s.ring[s.head]]
		old.count--
	} else {
		s.filled++
	}
	s.ring[s.head] = t.idx
	s.head = (s.head + 1) % len(s.ring)
	s.total++
	if s.haveLast && t.id != s.lastID {
		s.switches++
	}
	s.lastID = t.id
	s.haveLast = true
	t.vruntime += s.sliceLocked(t.weight)
	s.pushLocked(t)
	if s.heap[0].vruntime >= vruntimeLimit {
		s.rebaseLocked()
	}
	return t.id, true
}

// sliceLocked 返回该权重下推进一个时间片对应的虚拟时间增量。
func (s *Scheduler) sliceLocked(weight int64) int64 {
	inc := DefaultQuantumNs * WeightScale / weight
	if inc < 1 {
		inc = 1
	}
	return inc
}

// minVruntimeLocked 返回当前可运行任务的最小虚拟时间；没有可运行任务时为 0。
func (s *Scheduler) minVruntimeLocked() int64 {
	if len(s.heap) == 0 {
		return 0
	}
	return s.heap[0].vruntime
}

// rebaseLocked 把所有虚拟时间平移到最小值为 0，保留相对次序。
func (s *Scheduler) rebaseLocked() {
	if len(s.heap) == 0 {
		return
	}
	min := s.heap[0].vruntime
	if min == 0 {
		return
	}
	for _, t := range s.all {
		if t.pos >= 0 {
			t.vruntime -= min
		}
	}
}

// Snapshot 是一次份额快照。Total 是滑动窗口内的分片总数，Counts 是每任务
// 在窗口内的分片数，因此 Counts 之和恒等于 Total。
type Snapshot struct {
	Total     int64
	CumTotal  int64 // 累计分片数
	Counts    map[int]int64
	Weights   map[int]int
	Switches  int64
	QuantumNs int64
}

// Snapshot 返回当前滑动窗口的份额与切换统计。
func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := Snapshot{
		Total:     int64(s.filled),
		CumTotal:  s.total,
		Counts:    make(map[int]int64, len(s.all)),
		Weights:   make(map[int]int, len(s.all)),
		Switches:  s.switches,
		QuantumNs: DefaultQuantumNs,
	}
	for _, t := range s.all {
		snap.Counts[t.id] = t.count
		snap.Weights[t.id] = int(t.weight)
	}
	return snap
}

// TimeNs 返回某任务窗口内累计拿到的模拟时间（纳秒）。
func (s Snapshot) TimeNs(id int) int64 {
	return s.Counts[id] * s.QuantumNs
}

// Conserved 报告快照里份额之和是否等于总量。
func (s Snapshot) Conserved() bool {
	sum := int64(0)
	for _, n := range s.Counts {
		sum += n
	}
	return sum == s.Total
}

// Deviation 返回各任务窗口份额相对按当前权重应得份额的最大相对偏差。
// 权重为 0 的任务不参与。题面口径：权重 1:2 却各拿一半时，偏差为 0.5。
func (s Snapshot) Deviation() float64 {
	return ShareDeviation(s.Counts, s.Weights)
}

// ShareDeviation 返回实际分片数相对按权重应得份额的最大相对偏差。
// 权重为 0 或总量为 0 时返回 0。结果与任务数量无关，只取决于比例。
func ShareDeviation(counts map[int]int64, weights map[int]int) float64 {
	total := int64(0)
	for _, n := range counts {
		total += n
	}
	sumW := int64(0)
	for _, w := range weights {
		if w > 0 {
			sumW += int64(w)
		}
	}
	if total <= 0 || sumW <= 0 {
		return 0
	}
	worst := 0.0
	for id, w := range weights {
		if w <= 0 {
			continue
		}
		expected := float64(w) / float64(sumW)
		actual := float64(counts[id]) / float64(total)
		d := actual/expected - 1
		if d < 0 {
			d = -d
		}
		if d > worst {
			worst = d
		}
	}
	return worst
}

// StateBytes 估算调度器状态占用的内存（字节），用于内存上限口径。
// 含任务表、ID 索引、堆与滑动窗口，不含 Go 运行时自身开销。
func (s *Scheduler) StateBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	const (
		taskBytes = 48 // id/weight/vruntime/count/pos + 对齐
		heapBytes = 8  // 每个堆槽一个指针
		mapBytes  = 64 // 每个 ID 的 map 桶摊销
		ringBytes = 8  // 每个窗口槽一个下标
	)
	return int64(len(s.all))*(taskBytes+mapBytes) +
		int64(cap(s.heap))*heapBytes +
		int64(len(s.ring))*ringBytes
}

// 下面是内部小顶堆：(vruntime, id) 字典序，id 兜底保证结果确定。

func (s *Scheduler) less(a, b *task) bool {
	if a.vruntime != b.vruntime {
		return a.vruntime < b.vruntime
	}
	return a.id < b.id
}

func (s *Scheduler) pushLocked(t *task) {
	t.pos = len(s.heap)
	s.heap = append(s.heap, t)
	s.upLocked(t.pos)
}

func (s *Scheduler) popLocked() *task {
	top := s.heap[0]
	last := len(s.heap) - 1
	if last == 0 {
		s.heap = s.heap[:0]
		top.pos = -1
		return top
	}
	s.heap[0] = s.heap[last]
	s.heap[last] = nil
	s.heap = s.heap[:last]
	s.heap[0].pos = 0
	s.downLocked(0)
	top.pos = -1
	return top
}

func (s *Scheduler) removeLocked(t *task) {
	if t.pos < 0 {
		return
	}
	i := t.pos
	last := len(s.heap) - 1
	if i != last {
		s.heap[i] = s.heap[last]
		s.heap[i].pos = i
		s.heap[last] = nil
		s.heap = s.heap[:last]
		s.downLocked(i)
		s.upLocked(i)
	} else {
		s.heap[last] = nil
		s.heap = s.heap[:last]
	}
	t.pos = -1
}

func (s *Scheduler) upLocked(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !s.less(s.heap[i], s.heap[p]) {
			return
		}
		s.swapLocked(i, p)
		i = p
	}
}

func (s *Scheduler) downLocked(i int) {
	n := len(s.heap)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && s.less(s.heap[r], s.heap[l]) {
			m = r
		}
		if !s.less(s.heap[m], s.heap[i]) {
			return
		}
		s.swapLocked(i, m)
		i = m
	}
}

func (s *Scheduler) swapLocked(i, j int) {
	s.heap[i], s.heap[j] = s.heap[j], s.heap[i]
	s.heap[i].pos = i
	s.heap[j].pos = j
}
