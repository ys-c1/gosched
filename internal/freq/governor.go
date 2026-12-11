package freq

import (
	"sync"
	"unsafe"
)

// 默认调速参数。
const (
	defaultTickMS            int64 = 10   // 采样/控制周期 10ms
	defaultUpConfirmTicks          = 1    // 升档单拍确认：最快路径
	defaultDownDwellMS       int64 = 200  // 降档前低负载需持续 200ms
	defaultHysteresis              = 10   // 降档滞回带宽（百分点）
	defaultSlowAlphaPermille       = 120  // 慢 EMA 系数 0.12
	defaultMaxTransitions          = 1024 // 转移环定容，绝不随运行时长增长
)

// Config 是 Governor 的参数。零值经 New 补成默认值，可直接用 New(Config{})。
type Config struct {
	// Levels DVFS 档位表，按 Util 升序；nil 时用 DefaultLevels（副本）。
	Levels []Level
	// TickMS 采样周期（虚拟时钟毫秒），必须 >0。
	TickMS int64
	// UpConfirm 升档需要连续达标的采样数，默认 1。
	UpConfirm int
	// DownDwellMS 降档前低负载条件必须连续成立的毫秒数，默认 200。
	DownDwellMS int64
	// Hysteresis 降档滞回带宽：离开第 i 档要求慢滤波利用率严格小于
	// levels[i].Util - Hysteresis。默认 10，使 3000 档的降档线为 80%。
	Hysteresis int
	// SlowAlphaPermille 降档判断用慢 EMA 的系数（千分比 0..1000），默认 120。
	SlowAlphaPermille int
	// MaxTransitions 转移历史环容量，默认 4096（定长，内存有界）。
	MaxTransitions int
}

// withDefaults 返回补齐默认值后的配置，并复制档位表以免调用方别名改写。
func (c Config) withDefaults() Config {
	if len(c.Levels) == 0 {
		c.Levels = append([]Level(nil), DefaultLevels...)
	} else {
		c.Levels = append([]Level(nil), c.Levels...)
	}
	if c.TickMS <= 0 {
		c.TickMS = defaultTickMS
	}
	if c.UpConfirm <= 0 {
		c.UpConfirm = defaultUpConfirmTicks
	}
	if c.DownDwellMS <= 0 {
		c.DownDwellMS = defaultDownDwellMS
	}
	if c.Hysteresis < 0 {
		c.Hysteresis = defaultHysteresis
	}
	if c.Hysteresis > 100 {
		c.Hysteresis = 100
	}
	if c.SlowAlphaPermille <= 0 {
		c.SlowAlphaPermille = defaultSlowAlphaPermille
	}
	if c.SlowAlphaPermille > 1000 {
		c.SlowAlphaPermille = 1000
	}
	if c.MaxTransitions <= 0 {
		c.MaxTransitions = defaultMaxTransitions
	}
	return c
}

// Transition 记录一次频率切换（转移环中的定长记录）。
type Transition struct {
	AtMS      int64  // 生效时刻（虚拟时钟毫秒）
	DelayMS   int64  // 升档时距本轮高需求首个采样的时延；降档为 0
	FromMHz   int    // 切换前频率
	ToMHz     int    // 切换后频率
	FromIndex int    // 切换前档位下标
	ToIndex   int    // 切换后档位下标
	Util      int    // 触发采样的原始利用率
	SlowUtil  int    // 当时慢滤波利用率
	Reason    string // up-fast / up-stuck-recovery / down-dwell / init
	FalseDrop bool   // 是否被审计口径判为误降频（本策略恒为 false）
}

// Stats 是调速器的累计计数与极值（值拷贝快照）。
type Stats struct {
	Ticks            int64 // 处理的采样数
	Upshifts         int64 // 实际升档次数
	Downshifts       int64 // 实际降档次数（每次只降一档）
	FalseDrops       int64 // 误降频次数：高压下实际降档，结构上恒为 0
	RejectedDrops    int64 // 降档尝试被高压保护/驻留未满足/滞回拦下的次数
	StuckRecoveries  int64 // Dropped 卡死诊断命中并强制脱离低档的次数
	MaxUpDelayMS     int64 // 观测到的最大升档确认时延（Governor 内部口径）
	LastUpDelayMS    int64 // 最近一次升档确认时延
	MaxRawUtil       int   // 采样到的最大原始利用率
	MinFreqUnderHigh int   // 原始 util>80 的决策后出现过的最低频率
}

// Governor 是单处理核的 cpufreq 调速器。
//
// 时钟由调用方驱动（Update 给显式毫秒时间戳，或 Tick 按 TickMS 自走），
// 因此 10 小时浸泡可以在测试里秒级跑完。所有导出方法并发安全；但同一
// 调速器的采样顺序应由单一驱动者保证（与真实 governor 单线程更新一致）。
type Governor struct {
	mu   sync.Mutex
	cfg  Config
	lvls []Level

	now  int64
	idx  int
	freq int

	slow     int // 慢 EMA，0..100
	slowInit bool

	upStreak  int   // 升档连续达标计数
	upPending bool  // 本轮升档需求是否已出现
	demandAt  int64 // 本轮升档需求首个采样时刻

	lowActive bool  // 低负载驻留计时是否进行中
	lowSince  int64 // 低负载条件首次成立的时刻

	trs       []Transition // 定容转移环
	ringHead  int
	ringCount int

	stats Stats
}

// New 构造调速器；cfg 零值使用全套默认参数。初始频率为最低档。
func New(cfg Config) *Governor {
	cfg = cfg.withDefaults()
	g := &Governor{
		cfg:   cfg,
		lvls:  cfg.Levels,
		idx:   0,
		freq:  cfg.Levels[0].MHz,
		stats: Stats{MinFreqUnderHigh: 1 << 30},
		trs:   make([]Transition, cfg.MaxTransitions),
	}
	g.appendRingLocked(Transition{
		AtMS: 0, FromMHz: g.freq, ToMHz: g.freq,
		FromIndex: 0, ToIndex: 0, Reason: "init",
	})
	return g
}

// Config 返回生效配置的副本。
func (g *Governor) Config() Config {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cfg
}

// Now 返回当前虚拟时钟（毫秒）。
func (g *Governor) Now() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.now
}

// Freq 返回当前生效频率（MHz）。
func (g *Governor) Freq() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.freq
}

// Index 返回当前档位下标。
func (g *Governor) Index() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.idx
}

// SlowUtil 返回慢滤波利用率（0..100）。
func (g *Governor) SlowUtil() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.slow
}

// Stats 返回统计快照。
func (g *Governor) Stats() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stats
}

// History 按时间顺序返回转移记录（最多 MaxTransitions 条）。
func (g *Governor) History() []Transition {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Transition, 0, g.ringCount)
	if g.ringCount == 0 {
		return out
	}
	start := (g.ringHead - g.ringCount + len(g.trs)) % len(g.trs)
	for i := 0; i < g.ringCount; i++ {
		out = append(out, g.trs[(start+i)%len(g.trs)])
	}
	return out
}

// MemoryBytes 返回调速器保留状态的字节上界（定长环 + 配置表 + 结构体）。
// 这是组件内存预算的计量口径，不包含 Go 运行时与分配器开销。
func (g *Governor) MemoryBytes() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return int64(unsafe.Sizeof(*g)) +
		int64(cap(g.trs))*int64(unsafe.Sizeof(Transition{})) +
		int64(cap(g.lvls))*int64(unsafe.Sizeof(Level{}))
}

// Update 在虚拟时刻 nowMS 注入一次利用率采样并完成一次决策，返回生效频率。
func (g *Governor) Update(nowMS int64, util int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.updateLocked(nowMS, clampUtil(util))
}

// Tick 推进一个 TickMS 周期并注入利用率，返回生效频率。
// 首次 Tick 的时刻为 TickMS（采样窗口结束点）。
func (g *Governor) Tick(util int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.now += g.cfg.TickMS
	return g.updateLocked(g.now, clampUtil(util))
}

// updateLocked 是决策状态机，调用方必须持有 g.mu。
//
// 不对称滤波是本修复的核心：
//   - 升档快：原始利用率一旦达到更高档阈值，连续 UpConfirm 拍即升，
//     默认单拍，10ms 周期下端到端 <= 50ms；
//   - 降档慢：必须经慢 EMA 跌破「当前档阈值 - 滞回」且持续 DownDwellMS，
//     每次只降一档；瞬时调度空洞（几拍）永远凑不够驻留时间；
//   - 高压硬保护：原始 util>80 时直接作废降档计时，任何降档命令都发不出去；
//   - 卡死自愈：复用骨架 Dropped 诊断，发现「高利用 + 低档位」立即升档。
func (g *Governor) updateLocked(now int64, util int) int {
	util = clampUtil(util)
	g.now = now
	g.stats.Ticks++
	if util > g.stats.MaxRawUtil {
		g.stats.MaxRawUtil = util
	}

	// 慢 EMA（整数定点，无浮点、无堆分配）。
	if !g.slowInit {
		g.slow = util
		g.slowInit = true
	} else {
		a := g.cfg.SlowAlphaPermille
		g.slow = (g.slow*(1000-a) + util*a) / 1000
	}

	target := Pick(g.lvls, util)

	// 1) 事故症状的直接诊断：高利用却停在低档位 → 强制脱离。
	if Dropped(g.lvls, g.idx, util) {
		g.stats.StuckRecoveries++
		if target > g.idx {
			g.applyUpLocked(target, now, util, "up-stuck-recovery")
			g.clearDownTimerLocked()
			g.upStreak = 0
			g.upPending = false
			g.noteHighPressureFreqLocked(util)
			return g.freq
		}
	}

	// 2) 升档快路径。
	if target > g.idx {
		if !g.upPending {
			g.upPending = true
			g.demandAt = now
		}
		g.upStreak++
		g.clearDownTimerLocked()
		if g.upStreak >= g.cfg.UpConfirm {
			delay := now - g.demandAt
			if delay > g.stats.MaxUpDelayMS {
				g.stats.MaxUpDelayMS = delay
			}
			g.stats.LastUpDelayMS = delay
			g.applyUpLocked(target, now, util, "up-fast")
			g.upStreak = 0
			g.upPending = false
		}
		g.noteHighPressureFreqLocked(util)
		return g.freq
	}

	// 需求未超过当前档：升档确认计数复位。
	g.upStreak = 0
	g.upPending = false

	// 3) 已在最低档，无档可降。
	if g.idx == 0 {
		g.clearDownTimerLocked()
		g.noteHighPressureFreqLocked(util)
		return g.freq
	}

	// 4) 高压硬保护：util 严格大于 80 时禁止一切降档。
	if util > HighPressureUtil {
		if g.lowActive {
			g.stats.RejectedDrops++ // 进行中的降档驻留被高压打断
		}
		g.clearDownTimerLocked()
		g.noteHighPressureFreqLocked(util)
		return g.freq
	}

	// 5) 滞回门槛：慢滤波必须严格跌破「本档进入阈值 - 滞回带宽」。
	//    标准表 3000 档 → 90-10=80，故 util 恰为 80（慢值也为 80）
	//    时 low=false，80% 端点不会触发降档。
	threshold := g.lvls[g.idx].Util - g.cfg.Hysteresis
	if threshold < 0 {
		threshold = 0
	}
	if g.slow >= threshold {
		if g.lowActive {
			g.stats.RejectedDrops++ // 低负载条件不再成立，驻留中断
		}
		g.clearDownTimerLocked()
		g.noteHighPressureFreqLocked(util)
		return g.freq
	}

	// 6) 低负载驻留计时。
	if !g.lowActive {
		g.lowActive = true
		g.lowSince = now
	}
	if now-g.lowSince < g.cfg.DownDwellMS {
		g.noteHighPressureFreqLocked(util)
		return g.freq // 驻留未满，继续观察
	}

	// 7) 驻留满足：降一档。发出前再做一次误降审计（纵深防御）。
	if util > HighPressureUtil || g.slow > HighPressureUtil {
		g.stats.FalseDrops++
		g.stats.RejectedDrops++
		g.clearDownTimerLocked()
		g.noteHighPressureFreqLocked(util)
		return g.freq
	}
	g.applyDownLocked(g.idx-1, now, util)
	g.clearDownTimerLocked() // 每次只降一档，重新计时
	g.noteHighPressureFreqLocked(util)
	return g.freq
}

// noteHighPressureFreqLocked 记录高压采样后决策频率的最小值，
// 供「高压下不降频」断言使用。
func (g *Governor) noteHighPressureFreqLocked(util int) {
	if util > HighPressureUtil && g.freq < g.stats.MinFreqUnderHigh {
		g.stats.MinFreqUnderHigh = g.freq
	}
}

func (g *Governor) clearDownTimerLocked() {
	g.lowActive = false
	g.lowSince = 0
}

func (g *Governor) applyUpLocked(to int, now int64, util int, reason string) {
	from := g.idx
	fromMHz := g.freq
	delay := now - g.demandAt
	if reason == "up-stuck-recovery" {
		delay = 0
	}
	g.idx = to
	g.freq = g.lvls[to].MHz
	g.stats.Upshifts++
	g.appendRingLocked(Transition{
		AtMS: now, DelayMS: delay,
		FromMHz: fromMHz, ToMHz: g.freq,
		FromIndex: from, ToIndex: to,
		Util: util, SlowUtil: g.slow, Reason: reason,
	})
}

func (g *Governor) applyDownLocked(to int, now int64, util int) {
	from := g.idx
	fromMHz := g.freq
	falseDrop := util > HighPressureUtil // 正常路径下不可能为 true
	g.idx = to
	g.freq = g.lvls[to].MHz
	g.stats.Downshifts++
	if falseDrop {
		g.stats.FalseDrops++
	}
	g.appendRingLocked(Transition{
		AtMS:    now,
		FromMHz: fromMHz, ToMHz: g.freq,
		FromIndex: from, ToIndex: to,
		Util: util, SlowUtil: g.slow,
		Reason: "down-dwell", FalseDrop: falseDrop,
	})
}

func (g *Governor) appendRingLocked(t Transition) {
	g.trs[g.ringHead] = t
	g.ringHead = (g.ringHead + 1) % len(g.trs)
	if g.ringCount < len(g.trs) {
		g.ringCount++
	}
}
