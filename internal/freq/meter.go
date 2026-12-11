package freq

import "sync"

// Meter 是利用率累加器：并发 worker 用 Add 上报一段忙时/总时长（毫秒），
// 调速驱动方用 Take 取走当前窗口利用率并清零。所有方法并发安全。
//
// 它对应真实内核里 cpuutil 的 busy/time 计数器：利用率 = busy / total。
type Meter struct {
	mu    sync.Mutex
	busy  int64
	total int64
}

// Add 累加一次观测。busyMS 会被夹到 [0,totalMS]；非法观测忽略。
func (m *Meter) Add(busyMS, totalMS int64) {
	if m == nil || totalMS <= 0 || busyMS < 0 {
		return
	}
	if busyMS > totalMS {
		busyMS = totalMS
	}
	m.mu.Lock()
	m.busy += busyMS
	m.total += totalMS
	m.mu.Unlock()
}

// Util 返回累计窗口的利用率（四舍五入到百分点），不清零。
func (m *Meter) Util() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.total <= 0 {
		return 0
	}
	return int((m.busy*100 + m.total/2) / m.total)
}

// Take 返回窗口利用率并把计数器清零，用于每个采样周期取数。
func (m *Meter) Take() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	var u int
	if m.total > 0 {
		u = int((m.busy*100 + m.total/2) / m.total)
	}
	m.busy = 0
	m.total = 0
	return u
}

// Reset 清零计数器。
func (m *Meter) Reset() {
	m.mu.Lock()
	m.busy = 0
	m.total = 0
	m.mu.Unlock()
}

// Cluster 是一组每核独立 Governor 的调速域，用来承载「并发负载」端点：
// N 个并发 worker 分布在 Cores 个处理核上，每个核有自己的利用率与档位。
type Cluster struct {
	mu     sync.Mutex
	cores  []*Governor
	meters []*Meter
}

// NewCluster 创建 n 个核；每个核使用同一份 cfg（各自独立状态）。
// n<=0 时按 1 核处理。
func NewCluster(n int, cfg Config) *Cluster {
	if n <= 0 {
		n = 1
	}
	c := &Cluster{cores: make([]*Governor, n), meters: make([]*Meter, n)}
	for i := 0; i < n; i++ {
		c.cores[i] = New(cfg)
		c.meters[i] = &Meter{}
	}
	return c
}

// Cores 返回核数。
func (c *Cluster) Cores() int { return len(c.cores) }

// Meter 返回第 core 个核的利用率计量器（越界返回 nil）。
func (c *Cluster) Meter(core int) *Meter {
	if core < 0 || core >= len(c.meters) {
		return nil
	}
	return c.meters[core]
}

// Governor 返回第 core 个核的调速器（越界返回 nil）。
func (c *Cluster) Governor(core int) *Governor {
	if core < 0 || core >= len(c.cores) {
		return nil
	}
	return c.cores[core]
}

// Feed 在显式时刻把某核的利用率送入其调速器，返回该核生效频率。
func (c *Cluster) Feed(core int, nowMS int64, util int) int {
	g := c.Governor(core)
	if g == nil {
		return 0
	}
	return g.Update(nowMS, util)
}

// TickAll 让所有核各推进一个周期并注入各自利用率，返回各核频率。
func (c *Cluster) TickAll(utils []int) []int {
	c.mu.Lock()
	cores := c.cores
	c.mu.Unlock()
	out := make([]int, len(cores))
	for i, g := range cores {
		u := 0
		if i < len(utils) {
			u = utils[i]
		}
		out[i] = g.Tick(u)
	}
	return out
}

// Freqs 返回当前各核频率快照。
func (c *Cluster) Freqs() []int {
	c.mu.Lock()
	cores := c.cores
	c.mu.Unlock()
	out := make([]int, len(cores))
	for i, g := range cores {
		out[i] = g.Freq()
	}
	return out
}

// StatsAll 返回各核统计快照。
func (c *Cluster) StatsAll() []Stats {
	c.mu.Lock()
	cores := c.cores
	c.mu.Unlock()
	out := make([]Stats, len(cores))
	for i, g := range cores {
		out[i] = g.Stats()
	}
	return out
}

// MemoryBytes 返回整个 Cluster 的组件状态字节上界。
func (c *Cluster) MemoryBytes() int64 {
	c.mu.Lock()
	cores := c.cores
	c.mu.Unlock()
	var total int64
	for _, g := range cores {
		total += g.MemoryBytes()
	}
	// Meter 各含一个 mutex（约 8 字节）+ 两个 int64。
	total += int64(len(c.meters)) * 48
	return total
}

// ConcurrentUtil 把「并发 worker 数 × 每 worker 忙占比」折算到 Cores 个核
// 上的单核利用率（百分点，封顶 100）。它是并发负载端点的确定性模型：
// 8 个满负荷 worker 跑在 8 核上 → 每核 95%；16 worker 跑在 4 核上
// （超额订阅）→ 每核 100%。
func ConcurrentUtil(workers, cores, dutyPercent int) int {
	if cores <= 0 || workers <= 0 {
		return 0
	}
	if dutyPercent < 0 {
		dutyPercent = 0
	}
	if dutyPercent > 100 {
		dutyPercent = 100
	}
	u := dutyPercent * workers / cores
	if u > 100 {
		u = 100
	}
	return u
}
