// Package steal 做虚拟化偷取时间核算。
//
// 与把 steal 摊进“利用率”的传统口径不同，本包把总时间和偷取时间分开累计：
// 占比来自单调累加的计数器，最近窗口只用于观察短期波动；因此宿主机负载、
// 采样间隔或并发采集方式变化时，全程占比不会漂移。采样窗口有固定上限，
// 内存占用有界（默认与最大窗口都远低于 8MB）。
package steal

import (
	"math"
	"sync"
	"unsafe"
)

// Sample 是一次采样，或两个累计计数器之间的增量。
// TotalMs 是名义上可分到的时间，StealMs 是其中被宿主机拿走的时间。
type Sample struct {
	TotalMs int
	StealMs int
}

// Ratio 返回偷取占比。
func Ratio(s Sample) float64 {
	if s.TotalMs <= 0 || s.StealMs <= 0 {
		return 0
	}
	if s.StealMs >= s.TotalMs {
		return 1
	}
	return float64(s.StealMs) / float64(s.TotalMs)
}

// Effective 返回实际可用时间。
func Effective(s Sample) int {
	if s.TotalMs <= 0 || s.StealMs >= s.TotalMs {
		return 0
	}
	if s.StealMs <= 0 {
		return s.TotalMs
	}
	return s.TotalMs - s.StealMs
}

// Delta 返回 prev 到 cur 两个累计计数器之间的增量。
// 任一计数器回落说明宿主机侧发生了重置，此时把 cur 当作新周期的增量，
// 避免把重置前后的读数拼在一起而产生负增量或统计漂移。
func Delta(prev, cur Sample) Sample {
	if cur.TotalMs < prev.TotalMs || cur.StealMs < prev.StealMs {
		return Sample{TotalMs: cur.TotalMs, StealMs: cur.StealMs}
	}
	return Sample{
		TotalMs: cur.TotalMs - prev.TotalMs,
		StealMs: cur.StealMs - prev.StealMs,
	}
}

const (
	// DefaultWindow 是最近采样窗口的默认样本数。
	DefaultWindow = 128
	// MaxWindow 是窗口样本数上限：4096 个样本的内存占用约 64KB。
	MaxWindow = 4096
	// MaxMemoryBytes 是单个采样器允许占用的内存上限。
	MaxMemoryBytes = 8 << 20
)

// Snapshot 是一次一致性快照，可并发读取。
// 全程口径（TotalMs/StealMs）单调累加，用于对外报数与容量核算；
// 窗口口径（WindowTotalMs/WindowStealMs）只覆盖最近 WindowCap 次采样。
type Snapshot struct {
	TotalMs int64
	StealMs int64
	Samples int64

	WindowTotalMs int64
	WindowStealMs int64
	WindowSamples int
	WindowCap     int
}

// Ratio 返回全程偷取占比。
func (s Snapshot) Ratio() float64 {
	if s.TotalMs <= 0 || s.StealMs <= 0 {
		return 0
	}
	if s.StealMs >= s.TotalMs {
		return 1
	}
	return float64(s.StealMs) / float64(s.TotalMs)
}

// EffectiveRatio 返回实际可用算力占比，即 1-Ratio。
func (s Snapshot) EffectiveRatio() float64 { return 1 - s.Ratio() }

// EffectiveMs 返回全程实际可用时间。
func (s Snapshot) EffectiveMs() int64 {
	if s.TotalMs <= 0 || s.StealMs >= s.TotalMs {
		return 0
	}
	if s.StealMs <= 0 {
		return s.TotalMs
	}
	return s.TotalMs - s.StealMs
}

// WindowRatio 返回最近窗口的偷取占比，窗口为空时返回 0。
// 窗口按时间加权（累加各样本的毫秒），而不是对各样本占比求平均，
// 因此采样间隔剧烈变化时不会被短样本放大。
func (s Snapshot) WindowRatio() float64 {
	if s.WindowTotalMs <= 0 || s.WindowStealMs <= 0 {
		return 0
	}
	if s.WindowStealMs >= s.WindowTotalMs {
		return 1
	}
	return float64(s.WindowStealMs) / float64(s.WindowTotalMs)
}

// Jitter 返回窗口占比相对全程占比的偏差，范围 0 到 1。
func (s Snapshot) Jitter() float64 {
	if s.WindowSamples == 0 {
		return 0
	}
	return math.Abs(s.WindowRatio() - s.Ratio())
}

// RatioJitter 返回一组占比的最大极差，用于验收短期抖动。
func RatioJitter(ratios []float64) float64 {
	if len(ratios) < 2 {
		return 0
	}
	min, max := ratios[0], ratios[0]
	for _, r := range ratios[1:] {
		if r < min {
			min = r
		}
		if r > max {
			max = r
		}
	}
	return max - min
}

// Sampler 并发安全地累计偷取时间。
//
// 全程计数只做加法，不依赖采样频率，因此宿主机负载波动不会改变长期占比；
// 最近窗口用固定长度环形缓冲，内存有界。多个 goroutine 可同时 Record/Observe。
type Sampler struct {
	mu      sync.Mutex
	total   int64
	steal   int64
	samples int64

	ring   []Sample
	pos    int
	filled int
	winTot int64
	winStl int64

	last    Sample // 上一次 Observe 看到的原始累计计数器
	hasLast bool
}

// NewSampler 创建采样器。window 是最近窗口的样本数，非正数取默认值，
// 超过 MaxWindow 会被截断，保证内存上限。
func NewSampler(window int) *Sampler {
	if window <= 0 {
		window = DefaultWindow
	}
	if window > MaxWindow {
		window = MaxWindow
	}
	return &Sampler{ring: make([]Sample, window)}
}

// MemoryBytes 返回采样器当前占用的字节数上界。
func (s *Sampler) MemoryBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int(unsafe.Sizeof(Sampler{})) + cap(s.ring)*int(unsafe.Sizeof(Sample{}))
}

// Record 记录一段增量。TotalMs 非正或偷取为负的样本会被规整：
// 无效时间不计入；偷取超过总时按总时封顶，保证占比落在 [0,1]。
// 返回是否计入了有效时间。
func (s *Sampler) Record(delta Sample) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recordLocked(delta)
}

// recordLocked 在已持锁的情况下记录一段增量。
func (s *Sampler) recordLocked(delta Sample) bool {
	total, steal := normalize(delta)
	if total == 0 {
		return false
	}

	s.total += int64(total)
	s.steal += int64(steal)
	s.samples++

	if len(s.ring) == 0 {
		return true
	}
	if s.filled == len(s.ring) {
		old := s.ring[s.pos]
		s.winTot -= int64(old.TotalMs)
		s.winStl -= int64(old.StealMs)
	} else {
		s.filled++
	}
	s.ring[s.pos] = Sample{TotalMs: total, StealMs: steal}
	s.winTot += int64(total)
	s.winStl += int64(steal)
	s.pos = (s.pos + 1) % len(s.ring)
	return true
}

// Observe 用一组累计计数器（如 /proc/stat 的 total 与 steal 字段）驱动采样：
// 第一次调用只记录基线，之后每次记录与上次读数之间的增量。
// 计数器重置时按新周期处理（见 Delta）。返回本次计入的增量。
func (s *Sampler) Observe(counters Sample) Sample {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.hasLast {
		s.last, s.hasLast = counters, true
		return Sample{}
	}
	d := Delta(s.last, counters)
	s.last = counters
	s.recordLocked(d)
	return d
}

// Snapshot 返回当前一致快照。
func (s *Sampler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.filled
	if n > len(s.ring) {
		n = len(s.ring)
	}
	return Snapshot{
		TotalMs:       s.total,
		StealMs:       s.steal,
		Samples:       s.samples,
		WindowTotalMs: s.winTot,
		WindowStealMs: s.winStl,
		WindowSamples: n,
		WindowCap:     len(s.ring),
	}
}

// Reset 清空累计与窗口计数，但保留窗口容量和 Observe 基线。
func (s *Sampler) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total, s.steal, s.samples = 0, 0, 0
	s.pos, s.filled, s.winTot, s.winStl = 0, 0, 0, 0
	for i := range s.ring {
		s.ring[i] = Sample{}
	}
}

func normalize(s Sample) (int, int) {
	if s.TotalMs <= 0 {
		return 0, 0
	}
	steal := s.StealMs
	if steal < 0 {
		steal = 0
	}
	if steal > s.TotalMs {
		steal = s.TotalMs
	}
	return s.TotalMs, steal
}

// clamp01 把比值限制在 [0,1]。
func clamp01(v float64) float64 {
	if v < 0 || math.IsNaN(v) {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// EffectiveCPUs 返回按标称算力折算的实际可用核数。
// 例如 8 核、偷取 25% 时为 6 核。
func EffectiveCPUs(nominalCPUs, stealRatio float64) float64 {
	if nominalCPUs <= 0 || math.IsNaN(nominalCPUs) {
		return 0
	}
	return nominalCPUs * (1 - clamp01(stealRatio))
}

// NominalUtil 把“可用算力上的利用率”折算为“标称算力上的利用率”。
// 监控面板若只看可用时间会报出 95%，折算后标称利用率应为
// 0.95×(1-0.25)=0.7125，与可用核数 6/8 一致。
func NominalUtil(utilOnEffective, stealRatio float64) float64 {
	return clamp01(utilOnEffective) * (1 - clamp01(stealRatio))
}

// Report 是监控面板的一次读数，同时给出全程口径与折算后的名义口径。
type Report struct {
	StealRatio      float64 // 全程偷取占比
	EffectiveRatio  float64 // 实际可用算力占比
	CPUs            float64 // 标称核数
	EffectiveCPUs   float64 // 实际可用核数
	UtilOnEffective float64 // 可用算力上的利用率（面板原始读数）
	NominalUtil     float64 // 折算到标称算力的利用率
}

// NewReport 汇总一次面板读数。utilOnEffective 是面板给出的、以可用时间为分母的利用率。
func NewReport(nominalCPUs, utilOnEffective float64, snap Snapshot) Report {
	r := snap.Ratio()
	return Report{
		StealRatio:      r,
		EffectiveRatio:  snap.EffectiveRatio(),
		CPUs:            nominalCPUs,
		EffectiveCPUs:   EffectiveCPUs(nominalCPUs, r),
		UtilOnEffective: clamp01(utilOnEffective),
		NominalUtil:     NominalUtil(utilOnEffective, r),
	}
}
