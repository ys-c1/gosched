package irq

import "sync"

// SeqRange 表示一段连续的全局包序号区间 [Start, Start+Count)。
// 每张网卡批次携带一段连续序号，收包端与软中断消费端靠它对账。
type SeqRange struct {
	Start uint64 `json:"start"`
	Count int    `json:"count"`
	CPU   int    `json:"cpu"`
}

// Ledger 记录序号区间，可被多个 goroutine 并发追加。
type Ledger struct {
	mu     sync.Mutex
	ranges []SeqRange
	count  uint64
	check  uint64 // 序号之和指纹（等差数列求和）
}

// Add 追加一个已处理（或已丢弃）的序号区间。
func (l *Ledger) Add(r SeqRange) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ranges = append(l.ranges, r)
	l.count += uint64(r.Count)
	l.check += uint64(r.Count)*r.Start + uint64(r.Count)*(uint64(r.Count)-1)/2
}

// Count 返回区间覆盖的包总数。
func (l *Ledger) Count() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}

// Ranges 返回区间快照（按追加顺序）。
func (l *Ledger) Ranges() []SeqRange {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]SeqRange, len(l.ranges))
	copy(out, l.ranges)
	return out
}

// VerifyRanges 校验所有区间恰好不重不漏地覆盖 [0, total)。
func VerifyRanges(rs []SeqRange, total uint64) (bool, string) {
	if total == 0 {
		return len(rs) == 0, "空流量"
	}
	sorted := append([]SeqRange(nil), rs...)
	sortRanges(sorted)
	next := uint64(0)
	for _, r := range sorted {
		if r.Count <= 0 {
			return false, "存在空区间"
		}
		end := r.Start + uint64(r.Count)
		if r.Start > next {
			return false, "序号缺口：期望从 " + uitoa(next) + " 开始，实际 " + uitoa(r.Start)
		}
		if r.Start < next {
			return false, "序号重叠：区间 [" + uitoa(r.Start) + "," + uitoa(end) + ") 与已覆盖部分重叠"
		}
		next = end
	}
	if next != total {
		return false, "覆盖到 " + uitoa(next) + "，总量应为 " + uitoa(total)
	}
	return true, "区间恰好覆盖 [0," + uitoa(total) + ")，无重叠无缺口"
}

func sortRanges(rs []SeqRange) {
	for i := 1; i < len(rs); i++ {
		for j := i; j > 0 && rs[j-1].Start > rs[j].Start; j-- {
			rs[j-1], rs[j] = rs[j], rs[j-1]
		}
	}
}

func uitoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// Batch 是一次中断送入软中断队列的收包批次，对应一个 NAPI poll 批次。
type Batch struct {
	ID      int64
	CPU     int
	Start   uint64 // 批次首包的全局序号
	Packets int
	Tick    int
}

// Bytes 返回该批次在接收路径上占用的记账字节数。
func (b *Batch) Bytes(packetBytes int) int64 {
	return int64(b.Packets) * int64(packetBytes)
}

// Config 是收包流水线的参数；零值字段由 Normalize 补成默认值。
type Config struct {
	// CPUs 参与分布的核数。
	CPUs int
	// BatchPackets 每个中断批次的默认包数。
	BatchPackets int
	// PacketBytes 单包记账缓冲字节。
	PacketBytes int
	// RingCount RX 环数量（默认等于 CPUs）。
	RingCount int
	// RingDescs 每条环预留的描述符/缓冲数。
	RingDescs int
	// MaxMemBytes 接收路径内存硬上限；<=0 表示不限制（仅事故复现用）。
	MaxMemBytes int64
	// MaxQueuePackets 每核软中断队列的包数准入帽；<=0 不限制。
	MaxQueuePackets int
	// ServiceBPS 每核软中断每秒钟可处理的批次数；长度不足按默认补齐。
	ServiceBPS []int
}

// Normalize 补默认值并校验/钳制非法参数。
func (c Config) Normalize() Config {
	if c.CPUs <= 0 {
		c.CPUs = DefCPUs
	}
	if c.BatchPackets <= 0 {
		c.BatchPackets = DefBatchPackets
	}
	if c.PacketBytes <= 0 {
		c.PacketBytes = DefPacketBytes
	}
	if c.RingCount <= 0 {
		c.RingCount = c.CPUs
	}
	if c.RingDescs <= 0 {
		c.RingDescs = DefRingDescs
	}
	// MaxMemBytes：0 取默认 16MiB；负数表示不限制（仅事故复现使用）；正数为硬上限。
	if c.MaxMemBytes == 0 {
		c.MaxMemBytes = int64(DefMaxMemMB) << 20
	}
	if c.MaxQueuePackets < 0 {
		c.MaxQueuePackets = 0
	}
	if len(c.ServiceBPS) < c.CPUs {
		fill := make([]int, c.CPUs)
		copy(fill, c.ServiceBPS)
		for i := len(c.ServiceBPS); i < c.CPUs; i++ {
			fill[i] = DefServiceBPS
		}
		c.ServiceBPS = fill
	}
	for i := range c.ServiceBPS {
		if c.ServiceBPS[i] <= 0 {
			c.ServiceBPS[i] = DefServiceBPS
		}
	}
	return c
}

// DefaultConfig 是修复后的验收配置：三核均衡、每核充足软中断能力、
// 16MiB 内存上限与批次整批准入。
func DefaultConfig() Config {
	return Config{
		CPUs:            DefCPUs,
		BatchPackets:    DefBatchPackets,
		PacketBytes:     DefPacketBytes,
		RingCount:       DefCPUs,
		RingDescs:       DefRingDescs,
		MaxMemBytes:     int64(DefMaxMemMB) << 20,
		MaxQueuePackets: 8192,
		ServiceBPS:      []int{DefServiceBPS, DefServiceBPS, DefServiceBPS},
	}
}

// LegacyConfig 复现事故时的错误配置：中断计数向量 [1000,100,100] 由调度层
// 决定；0 号核软中断能力被饿死（344 批/秒），队列在 42000 包附近整批溢出，
// 且没有 16MB 预算约束。
func LegacyConfig() Config {
	c := DefaultConfig()
	c.MaxMemBytes = -1 // 事故路径不设字节上限，便于复现 42000 积压与溢出丢弃
	c.MaxQueuePackets = IncidentBacklog
	c.ServiceBPS = []int{LegacyCPU0ServiceBPS, LegacyOtherServiceBPS, LegacyOtherServiceBPS}
	return c
}

type cpuState struct {
	batches       []*Batch
	head          int
	queuedPackets int
	peakBacklog   int
	irqs          int // 该核收到的中断次数（含被整批丢弃的）

	batchesIn      int64
	packetsIn      int64
	batchesOut     int64
	packetsOut     int64
	batchDrops     int64
	droppedPackets int64

	credit int64 // 服务能力累加器（批），按 1000 拍折算
}

func (c *cpuState) queueLen() int { return len(c.batches) - c.head }

func (c *cpuState) enqueue(b *Batch) {
	c.batches = append(c.batches, b)
}

// popFront 取出队首批次；队列排空时压缩底层数组，避免长运行保留已消费批次。
func (c *cpuState) popFront() *Batch {
	if c.queueLen() == 0 {
		return nil
	}
	b := c.batches[c.head]
	c.head++
	if c.head >= len(c.batches) {
		c.batches = c.batches[:0]
		c.head = 0
	}
	return b
}

// CPUStats 是单个核的流水线计数快照。
type CPUStats struct {
	CPU              int   `json:"cpu"`
	IRQs             int   `json:"irqs"`
	PeakBacklog      int   `json:"peak_backlog_packets"`
	QueuedNow        int   `json:"queued_now_packets"`
	BatchesIn        int64 `json:"batches_in"`
	PacketsIn        int64 `json:"packets_in"`
	BatchesOut       int64 `json:"batches_out"`
	PacketsOut       int64 `json:"packets_out"`
	BatchDrops       int64 `json:"batch_drops"`
	DroppedPackets   int64 `json:"dropped_packets"`
	ProcessedPackets int64 `json:"processed_packets"`
}

// PipelineStats 是整条收包流水线的计数快照。
type PipelineStats struct {
	CPUs             []CPUStats `json:"cpus"`
	TotalIRQs        int        `json:"total_irqs"`
	EmittedPackets   uint64     `json:"emitted_packets"`
	ProcessedPackets uint64     `json:"processed_packets"`
	DroppedPackets   uint64     `json:"dropped_packets"`
	BatchDrops       int64      `json:"batch_drops"`
	PeakBacklog      int        `json:"peak_backlog_packets"`
	MemUsedBytes     int64      `json:"mem_used_bytes"`
	PeakMemBytes     int64      `json:"peak_mem_bytes"`
	RingMemBytes     int64      `json:"ring_mem_bytes"`
	LedgerOK         bool       `json:"ledger_ok"`
	LedgerDetail     string     `json:"ledger_detail"`
}

// Pipeline 模拟“网卡中断 → per-CPU 软中断队列 → NAPI 轮询消费”的收包路径。
// 所有方法并发安全（内部一把互斥锁；仿真规模下临界区极短）。
type Pipeline struct {
	mu  sync.Mutex
	cfg Config

	cpus []*cpuState

	memUsed   int64
	peakMem   int64
	ringMem   int64
	nextBatch int64
	nextSeq   uint64
	emitted   uint64

	processed Ledger
	dropped   Ledger
}

// NewPipeline 按配置构造流水线并预留 RX 环内存。
func NewPipeline(cfg Config) *Pipeline {
	cfg = cfg.Normalize()
	p := &Pipeline{cfg: cfg}
	p.ringMem = int64(cfg.RingCount) * int64(cfg.RingDescs) * int64(cfg.PacketBytes)
	p.memUsed = p.ringMem
	p.peakMem = p.ringMem
	for i := 0; i < cfg.CPUs; i++ {
		p.cpus = append(p.cpus, &cpuState{})
	}
	return p
}

// Config 返回归一化后的配置。
func (p *Pipeline) Config() Config {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cfg
}

// IngestPackets 模拟 CPU cpu 上发生一次网卡中断，其携带的 n 个包组成一个批次
// 进入软中断队列。若队列包数帽或内存上限容不下整个批次，则整批丢弃（原子拒绝）。
// 返回该批次首包的全局序号与是否被整批丢弃。
func (p *Pipeline) IngestPackets(cpu, n, tick int) (start uint64, dropped bool) {
	if n <= 0 {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if cpu < 0 || cpu >= len(p.cpus) {
		cpu = 0
	}
	c := p.cpus[cpu]

	start = p.nextSeq
	p.nextSeq += uint64(n)
	p.emitted += uint64(n)
	p.nextBatch++
	b := &Batch{ID: p.nextBatch, CPU: cpu, Start: start, Packets: n, Tick: tick}

	// 中断计数无论批次是否被丢弃都成立：硬中断确实发生在该核。
	c.irqs++

	batchBytes := b.Bytes(p.cfg.PacketBytes)
	reject := false
	if p.cfg.MaxQueuePackets > 0 && c.queuedPackets+n > p.cfg.MaxQueuePackets {
		reject = true
	}
	if p.cfg.MaxMemBytes > 0 && p.memUsed+batchBytes > p.cfg.MaxMemBytes {
		reject = true
	}
	if reject {
		c.batchDrops++
		c.droppedPackets += int64(n)
		p.dropped.Add(SeqRange{Start: start, Count: n, CPU: cpu})
		return start, true
	}

	c.enqueue(b)
	c.queuedPackets += n
	c.batchesIn++
	c.packetsIn += int64(n)
	p.memUsed += batchBytes
	if c.queuedPackets > c.peakBacklog {
		c.peakBacklog = c.queuedPackets
	}
	if p.memUsed > p.peakMem {
		p.peakMem = p.memUsed
	}
	return start, false
}

// Poll 在 CPU cpu 上执行一次 NAPI 轮询，最多消费 maxBatches 个整批。
// 返回实际消费的批次数。
func (p *Pipeline) Poll(cpu, maxBatches int) int {
	if maxBatches <= 0 {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if cpu < 0 || cpu >= len(p.cpus) {
		return 0
	}
	return p.pollLocked(p.cpus[cpu], maxBatches)
}

// pollLocked 消费至多 maxBatches 个队首批次，调用方持锁。
func (p *Pipeline) pollLocked(c *cpuState, maxBatches int) int {
	done := 0
	for done < maxBatches && c.queueLen() > 0 {
		b := c.popFront()
		if b == nil {
			break
		}
		c.queuedPackets -= b.Packets
		if c.queuedPackets < 0 {
			c.queuedPackets = 0
		}
		p.memUsed -= b.Bytes(p.cfg.PacketBytes)
		if p.memUsed < p.ringMem {
			p.memUsed = p.ringMem
		}
		c.batchesOut++
		c.packetsOut += int64(b.Packets)
		p.processed.Add(SeqRange{Start: b.Start, Count: b.Packets, CPU: b.CPU})
		done++
	}
	return done
}

// Tick 推进一个 1ms 节拍：按每核服务速率发放本轮 poll 预算并消费队列。
func (p *Pipeline) Tick() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for cpu, c := range p.cpus {
		c.credit += int64(p.cfg.ServiceBPS[cpu])
		budget := int(c.credit / 1000)
		c.credit %= 1000
		if budget > 0 {
			p.pollLocked(c, budget)
		}
	}
}

// DrainAll 在窗口结束后把所有核的在队批次全部消费完，用于两端对账。
func (p *Pipeline) DrainAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.cpus {
		for c.queueLen() > 0 {
			p.pollLocked(c, 1<<30)
		}
	}
}

// Stats 导出当前计数与对账结果。
func (p *Pipeline) Stats() PipelineStats {
	p.mu.Lock()
	defer p.mu.Unlock()

	st := PipelineStats{
		TotalIRQs:        0,
		EmittedPackets:   p.emitted,
		ProcessedPackets: p.processed.Count(),
		DroppedPackets:   p.dropped.Count(),
		PeakMemBytes:     p.peakMem,
		MemUsedBytes:     p.memUsed,
		RingMemBytes:     p.ringMem,
	}
	allRanges := make([]SeqRange, 0)
	allRanges = append(allRanges, p.processed.Ranges()...)
	allRanges = append(allRanges, p.dropped.Ranges()...)
	st.LedgerOK, st.LedgerDetail = VerifyRanges(allRanges, p.emitted)

	for cpu, c := range p.cpus {
		st.TotalIRQs += c.irqs
		if c.peakBacklog > st.PeakBacklog {
			st.PeakBacklog = c.peakBacklog
		}
		st.BatchDrops += c.batchDrops
		st.CPUs = append(st.CPUs, CPUStats{
			CPU:              cpu,
			IRQs:             c.irqs,
			PeakBacklog:      c.peakBacklog,
			QueuedNow:        c.queuedPackets,
			BatchesIn:        c.batchesIn,
			PacketsIn:        c.packetsIn,
			BatchesOut:       c.batchesOut,
			PacketsOut:       c.packetsOut,
			BatchDrops:       c.batchDrops,
			DroppedPackets:   c.droppedPackets,
			ProcessedPackets: c.packetsOut,
		})
	}
	return st
}
