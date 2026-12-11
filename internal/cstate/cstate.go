// Package cstate 做空闲状态与唤醒延迟评估。
//
// 空闲档位必须同时满足两个约束：一是唤醒总延迟（退出延迟加中断、
// 队列与切换开销）不超过预算；二是空闲够久时选到最深的可用档，以
// 降低驻留功耗。C3/C6 这类深档退出延迟可达数百微秒，默认 10 微秒
// 的预算会把它们排除在外，避免 1200 次/秒的请求在唤醒上超时。
package cstate

import (
	"sync"

	"gosched/internal/model"
)

// State 是空闲档。
type State struct {
	Name        string
	ExitLatency int // 退出延迟，单位微秒
	PowerMW     int // 驻留功耗，单位毫瓦
}

// 默认参数。与验收口径一致：唤醒不超过 10 微秒、空闲 2 秒后进入
// 预算内最深的档位、请求期限 200 微秒。
const (
	DefaultBudgetUs        = 10
	DefaultDeadlineUs      = 200
	DefaultIdleThresholdUs = int64(2_000_000)
	DefaultShallowExitUs   = 2
	DefaultAssumedSchedUs  = 2
	DefaultSampleCap       = 4096
)

// DefaultConfig 返回默认治理参数的可修改副本。
func DefaultConfig() Config {
	return Config{
		BudgetUs:        DefaultBudgetUs,
		DeadlineUs:      DefaultDeadlineUs,
		IdleThresholdUs: DefaultIdleThresholdUs,
		ShallowExitUs:   DefaultShallowExitUs,
		AssumedSchedUs:  DefaultAssumedSchedUs,
		SampleCap:       DefaultSampleCap,
	}
}

// StandardStates 返回常见空闲档的副本。功耗是相对模型：C0 为激活
// 驻留，C1 约降一成，档位越深越低。
func StandardStates() []State {
	return []State{
		{Name: "C0", ExitLatency: 0, PowerMW: 1500},
		{Name: "C1", ExitLatency: 2, PowerMW: 1350},
		{Name: "C2", ExitLatency: 6, PowerMW: 1050},
		{Name: "C3", ExitLatency: 50, PowerMW: 600},
		{Name: "C6", ExitLatency: 300, PowerMW: 300},
	}
}

// Deepest 选择退出延迟加调度延迟不超过 budget 的最深档位；同延迟时
// 取功耗更低者。无解返回 (-1, false)。
func Deepest(ss []State, budget, schedUs int) (int, bool) {
	if budget <= 0 || schedUs < 0 {
		return -1, false
	}
	avail := budget - schedUs
	if avail < 0 {
		return -1, false
	}
	best := -1
	for i, s := range ss {
		if s.ExitLatency < 0 || s.ExitLatency > avail {
			continue
		}
		if best < 0 || deeper(s, ss[best]) {
			best = i
		}
	}
	return best, best >= 0
}

// Pick 选择满足延迟预算的最深档位，调度延迟按 0 计。
func Pick(ss []State, budget int) (int, bool) {
	return Deepest(ss, budget, 0)
}

// deeper 判断 a 是否应优先于 b：延迟更深者优先，同延迟时功耗更低者
// 优先。
func deeper(a, b State) bool {
	if a.ExitLatency != b.ExitLatency {
		return a.ExitLatency > b.ExitLatency
	}
	return a.PowerMW < b.PowerMW
}

// Shallowest 返回退出延迟最小的档位下标，空集合返回 -1。延迟相同时
// 取功耗更低者，再相同取靠前者。
func Shallowest(ss []State) int {
	best := -1
	for i, s := range ss {
		if s.ExitLatency < 0 {
			continue
		}
		if best < 0 || s.ExitLatency < ss[best].ExitLatency ||
			(s.ExitLatency == ss[best].ExitLatency && s.PowerMW < ss[best].PowerMW) {
			best = i
		}
	}
	return best
}

// WakeLatency 返回唤醒总延迟：退出延迟加调度延迟。
func WakeLatency(s State, schedUs int) int {
	if s.ExitLatency < 0 || schedUs < 0 {
		return 0
	}
	return s.ExitLatency + schedUs
}

// SavingRatio 返回空闲档相对激活档的功耗下降比例。非下降时返回 0。
func SavingRatio(active, idle State) float64 {
	if active.PowerMW <= 0 || idle.PowerMW >= active.PowerMW {
		return 0
	}
	return float64(active.PowerMW-idle.PowerMW) / float64(active.PowerMW)
}

// Config 是空闲治理参数。
type Config struct {
	BudgetUs        int   // 唤醒总延迟预算，含退出与调度开销
	DeadlineUs      int   // 请求期限，0 表示不计超时
	IdleThresholdUs int64 // 允许进入深档所需的空闲时长
	ShallowExitUs   int   // 不足门限时空档的退出延迟上限
	AssumedSchedUs  int   // 尚无样本时的调度开销估计
	SampleCap       int   // 调度开销样本的固定容量
}

// Decision 是一次唤醒的结果。
type Decision struct {
	Next       State // 处理完唤醒后驻留的档位
	Exited     State // 本次唤醒退出的档位
	WakeUs     int   // 本次唤醒总延迟
	BudgetUs   int
	OverBudget bool // 唤醒超过了预算
	Timeout    bool // 唤醒超过了请求期限
}

// Snapshot 是治理器的一致性快照。
type Snapshot struct {
	State       State
	IdleUs      int64
	PeakSchedUs int
	BudgetUs    int
	Decisions   uint64
	Breaches    uint64
	Timeouts    uint64
}

// Governor 是并发安全的空闲档治理器。所有方法用同一把锁串行化，
// 唤醒样本用固定环形缓冲保存，运行期间不增长内存。
type Governor struct {
	mu     sync.Mutex
	cfg    Config
	states []State

	lastWakeUs int64
	cur        int
	initial    int

	ring     []int
	ringN    int
	ringNext int
	peak     int
	hasSched bool

	decisions uint64
	breaches  uint64
	timeouts  uint64
}

// New 校验参数并建立治理器。states 会被复制，调用方后续修改不影响
// 治理器。
func New(cfg Config, states []State) (*Governor, error) {
	if cfg.BudgetUs <= 0 || cfg.DeadlineUs < 0 || cfg.IdleThresholdUs <= 0 ||
		cfg.ShallowExitUs < 0 || cfg.AssumedSchedUs < 0 || cfg.SampleCap <= 0 {
		return nil, model.ErrBadOption
	}
	for _, s := range states {
		if s.ExitLatency < 0 || s.PowerMW < 0 {
			return nil, model.ErrBadOption
		}
	}
	if len(states) == 0 || Shallowest(states) < 0 {
		return nil, model.ErrBadOption
	}
	initial := Shallowest(states)
	g := &Governor{
		cfg:     cfg,
		states:  append([]State(nil), states...),
		cur:     initial,
		initial: initial,
		ring:    make([]int, cfg.SampleCap),
	}
	return g, nil
}

// Wake 记录一次唤醒并返回本次退出档、实际唤醒延迟以及下次驻留档。
// nowUs 为微秒级逻辑时间，schedUs 为退出之外的中断、队列与切换开销。
// 并发或乱序调用时把早于上次唤醒的时间按同时刻处理，避免空闲时长
// 为负。
func (g *Governor) Wake(nowUs int64, schedUs int) Decision {
	if schedUs < 0 {
		schedUs = 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if nowUs < g.lastWakeUs {
		nowUs = g.lastWakeUs
	}
	exited := g.states[g.cur]
	g.recordSchedLocked(schedUs)

	wake := WakeLatency(exited, schedUs)
	g.decisions++
	if wake > g.cfg.BudgetUs {
		g.breaches++
	}
	timeout := g.cfg.DeadlineUs > 0 && wake > g.cfg.DeadlineUs
	if timeout {
		g.timeouts++
	}

	g.lastWakeUs = nowUs
	g.cur = g.chooseLocked(0)
	return Decision{
		Next:       g.states[g.cur],
		Exited:     exited,
		WakeUs:     wake,
		BudgetUs:   g.cfg.BudgetUs,
		OverBudget: wake > g.cfg.BudgetUs,
		Timeout:    timeout,
	}
}

// Tick 在无唤醒发生的情况下推进逻辑时间，按空闲时长选择档位。空闲
// 达到门限时选预算内最深的档位，否则只进浅档；空闲时长单调增长，
// 因此门限两侧不会来回切换。
func (g *Governor) Tick(nowUs int64) State {
	g.mu.Lock()
	defer g.mu.Unlock()

	if nowUs < g.lastWakeUs {
		nowUs = g.lastWakeUs
	}
	g.cur = g.chooseLocked(nowUs - g.lastWakeUs)
	return g.states[g.cur]
}

// chooseLocked 按空闲时长与已观测调度开销挑选档位。预算约束先于功
// 耗约束：无论空闲多久，退出延迟加调度开销超过预算的档位都不会被
// 选中。
func (g *Governor) chooseLocked(idleUs int64) int {
	sched := g.cfg.AssumedSchedUs
	if g.hasSched {
		sched = g.peak
	}
	maxExit := g.cfg.BudgetUs - sched
	if maxExit < 0 {
		maxExit = 0
	}
	if idleUs < g.cfg.IdleThresholdUs && g.cfg.ShallowExitUs < maxExit {
		maxExit = g.cfg.ShallowExitUs
	}
	if i, ok := Deepest(g.states, maxExit, 0); ok {
		return i
	}
	return g.initial
}

// recordSchedLocked 把一次调度开销写入固定环形缓冲，并维护窗口内峰
// 值。窗口满后逐出旧样本；只有逐出的样本恰为峰值时才重新扫描。
func (g *Governor) recordSchedLocked(v int) {
	g.hasSched = true
	if g.ringN < len(g.ring) {
		g.ring[g.ringN] = v
		g.ringN++
		if v > g.peak {
			g.peak = v
		}
		return
	}
	old := g.ring[g.ringNext]
	g.ring[g.ringNext] = v
	g.ringNext = (g.ringNext + 1) % len(g.ring)
	if v > g.peak {
		g.peak = v
		return
	}
	if old == g.peak {
		g.peak = g.ring[0]
		for i := 1; i < g.ringN; i++ {
			if g.ring[i] > g.peak {
				g.peak = g.ring[i]
			}
		}
	}
}

// Snapshot 返回当前档位、空闲时长与累计计数的一致快照。
func (g *Governor) Snapshot(nowUs int64) Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()

	if nowUs < g.lastWakeUs {
		nowUs = g.lastWakeUs
	}
	sched := g.cfg.AssumedSchedUs
	if g.hasSched {
		sched = g.peak
	}
	return Snapshot{
		State:       g.states[g.cur],
		IdleUs:      nowUs - g.lastWakeUs,
		PeakSchedUs: sched,
		BudgetUs:    g.cfg.BudgetUs,
		Decisions:   g.decisions,
		Breaches:    g.breaches,
		Timeouts:    g.timeouts,
	}
}
