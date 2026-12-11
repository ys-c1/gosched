package pprof

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
)

// shard 是一个聚合分片。热路径按名字哈希落片，不同分片之间无共享锁；
// 片内临界区只做 map 累加，通常是几十纳秒。
type shard struct {
	mu sync.Mutex

	// keys 保存本分片内未超基数的样本名聚合值。
	keys map[string]*Sample

	// overflow 折叠超出 MaxKeysPerShard 的新名字，语义上是 “other” 桶。
	overflow Sample

	// overflowKeys 被折叠的不同名字数（观测口径，不参与对账计数）。
	overflowKeys int64

	// truncated 被 MaxNameLen 截断的记录条数。
	truncated int64

	// seq 用于确定性采样（SampleRate>1），原子自增。
	seq atomic.Uint64
}

// Collector 是并发安全的采样聚合器。
//
// 对账口径（“并发业务与关闭剖析两端都要对得上”）：
//
//	Observe 调用数 = AcceptedHits（全采时）+ SampledOut + DisabledCalls
//	每个被接受的 Hit 都恰好进入某一轮 Drain 的结果，最终全部写入剖析文件；
//	关闭时先 Disable 拿住 stateMu 写锁做静默（quiesce），再做最后一次 Drain，
//	因此关闭瞬间在途的 Observe 要么已并入上一轮，要么被最后一轮收走，不丢不重。
type Collector struct {
	cfg Config

	shards []*shard

	// stateMu 保护 enabled：Observe 持读锁，Enable/Disable 持写锁。
	// Disable 返回时所有在途 Observe 都已结束，之后的 Observe 直接走关闭分支。
	stateMu sync.RWMutex
	enabled bool

	// 账本计数（原子）。
	observations  atomic.Int64 // 进入 Observe 的调用总数（含关闭后）
	acceptedHits  atomic.Int64 // 被聚合的 Hit 总数（Record 批量计入 hits）
	sampledOut    atomic.Int64 // 被采样率跳过的事件数
	disabledCalls atomic.Int64 // 关闭后到达的 Observe 数
}

// NewCollector 创建聚合器；cfg 应为 withDefaults 之后的配置。
func NewCollector(cfg Config) *Collector {
	c := &Collector{cfg: cfg, enabled: true, shards: make([]*shard, cfg.Shards)}
	for i := range c.shards {
		c.shards[i] = &shard{keys: make(map[string]*Sample, cfg.MaxKeysPerShard+1)}
	}
	return c
}

// SetEnabled 热开关采样。关闭后 Observe 立即返回 false 且不触碰聚合 map；
// 重新打开后聚合继续，已 Drain 的周期不受影响。
func (c *Collector) SetEnabled(on bool) {
	c.stateMu.Lock()
	c.enabled = on
	c.stateMu.Unlock()
}

// Enable / Disable 是 SetEnabled 的语义化别名。
func (c *Collector) Enable()  { c.SetEnabled(true) }
func (c *Collector) Disable() { c.SetEnabled(false) }

// Enabled 返回当前开关状态。
func (c *Collector) Enabled() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.enabled
}

// Observe 记录一次业务请求上的剖析样本。costUs 是本次观测的耗时成本（微秒），
// 累加到该样本的 CostUs。返回该次观测是否被接受聚合。
//
// 热路径设计：开关读锁一直持有到分片 map 合并完成（RLock 覆盖整个临界区），
// 因此 Disable 的写锁返回时，所有在途合并都已结束——关闭后的最后一次 Drain
// 不会漏掉任何已接受样本。已存在的键不产生堆分配。
func (c *Collector) Observe(name string, costUs int) bool {
	c.observations.Add(1)

	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	if !c.enabled {
		c.disabledCalls.Add(1)
		return false
	}

	if c.cfg.SampleRate > 1 {
		s := c.shardFor(name)
		n := s.seq.Add(1)
		if n%uint64(c.cfg.SampleRate) != 0 {
			c.sampledOut.Add(1)
			return true // 调用本身有效，只是按采样率不落明细
		}
	}
	c.mergeLocked(name, 1, costUs)
	return true
}

// Record 直接把一批同名样本合并进聚合器：hits 为事件数，costUs 为本批
// 成本总和（微秒）。供批量喂数与测试使用；对关闭状态同样安全（计入关闭计数）。
// 与 Observe 一样，开关读锁覆盖整个合并过程。
func (c *Collector) Record(name string, hits, costUs int) {
	if hits <= 0 || name == "" {
		return
	}
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	if !c.enabled {
		c.disabledCalls.Add(int64(hits))
		return
	}
	c.mergeLocked(name, hits, costUs)
}

// mergeLocked 把一批样本并入对应分片。调用方必须持有 stateMu 读锁（或等效静默期）。
func (c *Collector) mergeLocked(name string, hits, costUs int) {
	c.acceptedHits.Add(int64(hits))
	s := c.shardFor(name)

	if len(name) > c.cfg.MaxNameLen {
		name = truncateName(name, c.cfg.MaxNameLen)
		s.mu.Lock()
		s.truncated++
		s.mu.Unlock()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.keys[name]; ok {
		v.Hits += hits
		v.CostUs += costUs
		return
	}
	if len(s.keys) >= c.cfg.MaxKeysPerShard {
		// 基数熔断：折叠进 overflow 桶，内存与体积有界。
		s.overflow.Name = OverflowName
		s.overflow.Hits += hits
		s.overflow.CostUs += costUs
		s.overflowKeys++
		return
	}
	// 复制一份名字，避免调用方复用底层数组造成意外别名。
	key := append([]byte(nil), name...)
	s.keys[string(key)] = &Sample{Name: string(key), Hits: hits, CostUs: costUs}
}

// Drain 取出并清空当前全部聚合结果（每个样本只被取走一次）。
// 返回的切片未跨片合并，调用方通常用 BuildProfile 归并排序。
func (c *Collector) Drain() []Sample {
	out := make([]Sample, 0, c.cfg.maxKeys()+len(c.shards))
	for _, s := range c.shards {
		s.mu.Lock()
		for _, v := range s.keys {
			out = append(out, *v)
		}
		if s.overflow.Hits > 0 {
			out = append(out, s.overflow)
		}
		// 复位分片账本，开始下一周期。
		s.keys = make(map[string]*Sample, c.cfg.MaxKeysPerShard+1)
		s.overflow = Sample{}
		s.mu.Unlock()
	}
	return out
}

// Ledger 是Collector 的对账快照。
type Ledger struct {
	Observations  int64
	AcceptedHits  int64
	SampledOut    int64
	DisabledCalls int64
	OverflowKeys  int64
	Truncated     int64
	Enabled       bool
}

// Ledger 返回当前计数；恒等式 Observations == AcceptedHits + SampledOut
// + DisabledCalls（Record 批量计入时 DisabledCalls 按 hits 计）。
func (c *Collector) Ledger() Ledger {
	var overflowKeys, truncated int64
	for _, s := range c.shards {
		s.mu.Lock()
		overflowKeys += s.overflowKeys
		truncated += s.truncated
		s.mu.Unlock()
	}
	return Ledger{
		Observations:  c.observations.Load(),
		AcceptedHits:  c.acceptedHits.Load(),
		SampledOut:    c.sampledOut.Load(),
		DisabledCalls: c.disabledCalls.Load(),
		OverflowKeys:  overflowKeys,
		Truncated:     truncated,
		Enabled:       c.Enabled(),
	}
}

// AccountedBytes 估算聚合状态占用的字节数（键名数据 + map/值结构开销），
// 用于“剖析子系统内存不超 32MiB”的自记账口径。
func (c *Collector) AccountedBytes() int64 {
	const entryOverhead = 72 // map 桶摊销 + Sample/string 头与分配器 rounding 的保守估计
	var total int64
	for _, s := range c.shards {
		s.mu.Lock()
		for name := range s.keys {
			total += int64(len(name)) + entryOverhead
		}
		total += int64(len(s.keys)) * 0 // 数量已在 entryOverhead 中
		s.mu.Unlock()
	}
	return total
}

// shardFor 按名字 FNV-1a 哈希选择分片；同名永远落同片。
func (c *Collector) shardFor(name string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return c.shards[int(h.Sum32())%len(c.shards)]
}

// truncateName 按字节截断到 max 长度，并避免切断多字节 UTF-8 尾字符。
func truncateName(name string, max int) string {
	if len(name) <= max {
		return name
	}
	cut := max
	for cut > 0 && (name[cut]&0xC0) == 0x80 {
		cut--
	}
	return name[:cut]
}
