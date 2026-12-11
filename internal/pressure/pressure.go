// Package pressure 做窗口化回收压力检测与不丢事件的告警。
//
// 背景：swap.Pressure 只做单样本瞬时判定，采样抖动即漏报，也没有告警通道。
// 本包模拟 Linux PSI 的思路：采样进滑动窗口，连续 N 个压力样本才确认，
// 确认后每条采样都产生告警，事件进有界环形队列；队列满时合并到队尾并
// 累加计数，保证换页高峰持续时一条事件都不丢，且业务路径永不阻塞。
package pressure

import "sync"

// 默认参数：1 秒一个样本，5 个样本确认，对应“压力 5 秒内检出”。
const (
	DefaultWindow      = 5
	DefaultConfirm     = 5
	DefaultLowFreeMB   = 200
	DefaultSwapLimitPS = 50
	DefaultQueueDepth  = 256
)

// Stat 是一次内存采样。
type Stat struct {
	AtMs      int64 // 采样时刻（毫秒）
	FreeMB    int   // 空闲内存（MB）
	SwapInPS  int   // 每秒换入页数
	SwapOutPS int   // 每秒换出页数
}

// Config 是监测器配置。
type Config struct {
	LowFreeMB   int // 空闲低于该值视为内存紧张（判等见 IsPressure）
	SwapLimitPS int // 换入或换出超过该值视为换页活跃
	Window      int // 滑动窗口容量（样本数）
	Confirm     int // 连续多少个压力样本确认告警
	QueueDepth  int // 告警环形队列容量（事件条数）
}

// DefaultConfig 返回满足验收口径的默认配置。
func DefaultConfig() Config {
	return Config{
		LowFreeMB:   DefaultLowFreeMB,
		SwapLimitPS: DefaultSwapLimitPS,
		Window:      DefaultWindow,
		Confirm:     DefaultConfirm,
		QueueDepth:  DefaultQueueDepth,
	}
}

// Event 是一条压力告警，Merged 记录被合并进本条的同类事件数。
type Event struct {
	AtMs      int64
	FreeMB    int
	SwapInPS  int
	SwapOutPS int
	Merged    int
}

// IsPressure 是纯函数的单点压力判定，便于独立测试边界。
//
// 规则：空闲不高于阈值（等于阈值也算紧张，对应内核 watermark 的 <= 语义），
// 且换入或换出任一方向超过换页上限。两个条件取与，避免空闲充足时误报。
func IsPressure(s Stat, c Config) bool {
	if c.LowFreeMB <= 0 || c.SwapLimitPS < 0 {
		return false
	}
	low := s.FreeMB <= c.LowFreeMB
	swapping := s.SwapInPS > c.SwapLimitPS || s.SwapOutPS > c.SwapLimitPS
	return low && swapping
}

// Monitor 是并发安全的压力监测器。所有方法 O(1)，
// 业务采样路径只做一次加锁、环形写入和状态计数，不做 I/O。
type Monitor struct {
	mu      sync.Mutex
	cfg     Config
	window  []Stat // 环形窗口
	head    int    // 下一个写入位
	filled  int    // 窗口内有效样本数
	strike  int    // 窗口末尾连续压力样本数
	alarmed bool   // 当前是否处于已确认压力态
	queue   []Event
	qHead   int
	qLen    int
	emitted int // 累计产生的告警条数（含被合并的）
}

// New 创建监测器，非法参数回退到默认值。
func New(c Config) *Monitor {
	d := DefaultConfig()
	if c.Window <= 0 {
		c.Window = d.Window
	}
	if c.Confirm <= 0 || c.Confirm > c.Window {
		c.Confirm = c.Window
	}
	if c.LowFreeMB <= 0 {
		c.LowFreeMB = d.LowFreeMB
	}
	if c.SwapLimitPS < 0 {
		c.SwapLimitPS = d.SwapLimitPS
	}
	if c.QueueDepth <= 0 {
		c.QueueDepth = d.QueueDepth
	}
	return &Monitor{
		cfg:    c,
		window: make([]Stat, c.Window),
		queue:  make([]Event, c.QueueDepth),
	}
}

// Observe 录入一次采样并返回是否处于已确认压力态。
// 压力确认后，后续每次压力采样都产出一条告警（进入压力态与持续压力均上报）；
// 连续压力被打断则解除告警态，重新计数。
func (m *Monitor) Observe(s Stat) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. 写入环形窗口。
	m.window[m.head] = s
	m.head = (m.head + 1) % len(m.window)
	if m.filled < len(m.window) {
		m.filled++
	}

	// 2. 维护末尾连续压力计数。
	if IsPressure(s, m.cfg) {
		if m.strike < len(m.window) {
			m.strike++
		}
	} else {
		m.strike = 0
		m.alarmed = false
		return false
	}

	// 3. 达到确认条数即进入告警态，并为本次采样补一条事件。
	if !m.alarmed && m.strike >= m.cfg.Confirm {
		m.alarmed = true
	}
	if m.alarmed {
		m.pushLocked(s)
	}
	return m.alarmed
}

// pushLocked 投递告警；队列满时合并到队尾，绝不丢弃。
func (m *Monitor) pushLocked(s Stat) {
	m.emitted++
	if m.qLen == len(m.queue) {
		tail := (m.qHead + m.qLen - 1) % len(m.queue)
		m.queue[tail].Merged++
		return
	}
	idx := (m.qHead + m.qLen) % len(m.queue)
	m.queue[idx] = Event{AtMs: s.AtMs, FreeMB: s.FreeMB, SwapInPS: s.SwapInPS, SwapOutPS: s.SwapOutPS}
	m.qLen++
}

// Pop 取出一条告警，队列空返回 false。消费端可在独立 goroutine 轮询。
func (m *Monitor) Pop() (Event, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.qLen == 0 {
		return Event{}, false
	}
	e := m.queue[m.qHead]
	m.qHead = (m.qHead + 1) % len(m.queue)
	m.qLen--
	return e, true
}

// Pending 返回队列中待消费的告警条数。
func (m *Monitor) Pending() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.qLen
}

// Emitted 返回累计产生的告警条数（含合并进队列的事件）。
func (m *Monitor) Emitted() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.emitted
}

// Alarmed 返回当前是否处于已确认压力态。
func (m *Monitor) Alarmed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.alarmed
}

// Strike 返回窗口末尾连续压力样本数。
func (m *Monitor) Strike() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.strike
}

// Window 返回窗口内按时间顺序的样本副本，不含空位。
func (m *Monitor) Window() []Stat {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Stat, m.filled)
	start := (m.head - m.filled + len(m.window)) % len(m.window)
	for i := range out {
		out[i] = m.window[(start+i)%len(m.window)]
	}
	return out
}
