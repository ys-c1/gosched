package pprof

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrAlreadyRunning 表示对已在运行的 Manager 再次 Start。
var ErrAlreadyRunning = errors.New("pprof: 流水线已在运行")

// Sink 是周期剖面的落盘目的地。
type Sink interface {
	WriteCycle(cycle int64, p Profile) ([]PartInfo, error)
}

// NullSink 只聚合不落盘（内存测试/基准使用）。
type NullSink struct{}

// WriteCycle 丢弃剖面，返回 nil。
func (NullSink) WriteCycle(int64, Profile) ([]PartInfo, error) { return nil, nil }

// Manager 把 Collector、周期调度器与 Sink 组装成完整的剖析流水线。
//
// 生命周期：
//
//	m := NewManager(cfg)          // 构造即聚合器处于启用态
//	m.Start()                     // 启动每 Interval 一次的后台落盘 goroutine
//	m.SetEnabled(false)           // 热开关：业务钩子立即近乎零成本短路
//	m.FlushNow()                  // 不等周期，同步触发一轮（验收/测试用）
//	m.Stop()                      // 静默业务钩子 → 最后一轮 Drain+落盘 → 等 goroutine 退出
//
// Stop 可重复调用；Stop 后可再次 Start（同一目录继续按 cycle 编号写新文件），
// 用于“反复开关不泄漏、不漂移”的验收。
type Manager struct {
	cfg      Config
	col      *Collector
	sink     Sink
	fileSink *FileSink // 可能为 nil（NullSink）

	lifecycleMu sync.Mutex
	running     bool
	stopCh      chan struct{}
	doneCh      chan struct{}
	stopOnce    sync.Once

	cycle         atomic.Int64
	parts         atomic.Int64
	encodedBytes  atomic.Int64
	writtenBytes  atomic.Int64
	flushErrors   atomic.Int64
	cyclesWritten atomic.Int64

	lastAnalyzeNs atomic.Int64
	lastCycleNs   atomic.Int64
	lastParts     atomic.Int64
	lastEncoded   atomic.Int64

	partsMu       sync.Mutex
	lastPartsList []PartInfo
}

// NewManager 按配置创建流水线。cfg.Dir 非空时使用文件 sink，否则用 NullSink。
func NewManager(cfg Config) (*Manager, error) {
	c, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	m := &Manager{cfg: c, col: NewCollector(c)}
	if c.Dir != "" {
		fs, err := NewFileSink(c)
		if err != nil {
			return nil, err
		}
		m.sink = fs
		m.fileSink = fs
	} else {
		m.sink = NullSink{}
	}
	return m, nil
}

// Collector 暴露底层聚合器供业务钩子调用。
func (m *Manager) Collector() *Collector { return m.col }

// Dir 返回文件输出目录（NullSink 时为空）。
func (m *Manager) Dir() string {
	if m.fileSink != nil {
		return m.fileSink.Dir()
	}
	return ""
}

// Start 启动后台周期落盘循环。重复 Start 返回错误；Stop 之后可以重新 Start。
func (m *Manager) Start() error {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if m.running {
		return ErrAlreadyRunning
	}
	m.stopCh = make(chan struct{})
	m.doneCh = make(chan struct{})
	m.stopOnce = sync.Once{}
	m.running = true
	// 上一次 Stop 会静默采集；新一轮 Start 重新打开开关。
	m.col.Enable()
	go m.loop()
	return nil
}

// Stop 关闭剖析：先静默采集钩子（等待在途 Observe 结束），再通知循环
// 做最后一轮落盘并等待 goroutine 退出。可重复调用，第二次起直接返回。
func (m *Manager) Stop() {
	m.lifecycleMu.Lock()
	if !m.running {
		m.lifecycleMu.Unlock()
		return
	}
	stopCh := m.stopCh
	doneCh := m.doneCh
	m.running = false
	m.lifecycleMu.Unlock()

	// 先关采集入口：此后没有新样本进入，且所有在途 Observe 已结束。
	m.col.Disable()
	// 通知循环退出；循环在退出前执行最后一轮 Drain+WriteCycle。
	m.stopOnce.Do(func() { close(stopCh) })
	<-doneCh
}

// SetEnabled 热开关采集（不影响后台落盘循环）。
func (m *Manager) SetEnabled(on bool) { m.col.SetEnabled(on) }

// Enable / Disable 是 SetEnabled 的语义化别名。
func (m *Manager) Enable()  { m.col.Enable() }
func (m *Manager) Disable() { m.col.Disable() }

// Enabled 返回采集开关状态。
func (m *Manager) Enabled() bool { return m.col.Enabled() }

// loop 是唯一的落盘 goroutine：周期触发或收到停止信号后做最后一轮。
func (m *Manager) loop() {
	defer close(m.doneCh)
	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			m.flushOnce()
			return
		case <-ticker.C:
			m.flushOnce()
		}
	}
}

// FlushNow 同步执行一轮聚合落盘（供验收与测试精确驱动）。
func (m *Manager) FlushNow() error {
	return m.flushOnce()
}

// flushOnce 执行一轮：Drain → BuildProfile（剖析）→ 编码轮转落盘。
// 返回落盘错误（同时计入 FlushErrors）。
func (m *Manager) flushOnce() error {
	cycleStart := time.Now()
	drained := m.col.Drain()
	analyzeStart := time.Now()
	prof := BuildProfile(drained)
	analyzeNs := time.Since(analyzeStart)
	m.lastAnalyzeNs.Store(int64(analyzeNs))

	if prof.TotalHits == 0 {
		m.lastCycleNs.Store(int64(time.Since(cycleStart)))
		return nil
	}

	cycle := m.cycle.Add(1)
	parts, err := m.sink.WriteCycle(cycle, prof)
	if err != nil {
		m.flushErrors.Add(1)
		return err
	}
	m.cyclesWritten.Add(1)
	m.parts.Add(int64(len(parts)))
	var enc, written int64
	for _, p := range parts {
		enc += p.EncodedBytes
		written += p.Bytes
	}
	m.encodedBytes.Add(enc)
	m.writtenBytes.Add(written)
	m.lastParts.Store(int64(len(parts)))
	m.lastEncoded.Store(enc)
	m.lastCycleNs.Store(int64(time.Since(cycleStart)))

	m.partsMu.Lock()
	m.lastPartsList = append(m.lastPartsList, parts...)
	m.partsMu.Unlock()
	return nil
}

// PipelineStats 是流水线的累计观测口径。
type PipelineStats struct {
	Ledger            Ledger
	Running           bool
	CyclesWritten     int64
	Parts             int64
	EncodedBytes      int64
	WrittenBytes      int64
	FlushErrors       int64
	LastAnalyze       time.Duration
	LastCycle         time.Duration
	LastParts         int64
	LastEncodedBytes  int64
	AccountedMemBytes int64
}

// Stats 返回计数快照。
func (m *Manager) Stats() PipelineStats {
	m.lifecycleMu.Lock()
	running := m.running
	m.lifecycleMu.Unlock()
	return PipelineStats{
		Ledger:            m.col.Ledger(),
		Running:           running,
		CyclesWritten:     m.cyclesWritten.Load(),
		Parts:             m.parts.Load(),
		EncodedBytes:      m.encodedBytes.Load(),
		WrittenBytes:      m.writtenBytes.Load(),
		FlushErrors:       m.flushErrors.Load(),
		LastAnalyze:       time.Duration(m.lastAnalyzeNs.Load()),
		LastCycle:         time.Duration(m.lastCycleNs.Load()),
		LastParts:         m.lastParts.Load(),
		LastEncodedBytes:  m.lastEncoded.Load(),
		AccountedMemBytes: m.col.AccountedBytes(),
	}
}

// LastParts 返回最近所有周期写出的分片信息副本。
func (m *Manager) LastParts() []PartInfo {
	m.partsMu.Lock()
	defer m.partsMu.Unlock()
	out := make([]PartInfo, len(m.lastPartsList))
	copy(out, m.lastPartsList)
	return out
}
