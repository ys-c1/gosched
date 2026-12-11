package irq

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// 验收口径常量，数字与题面一一对应。
const (
	// DefCPUs 是事故机器的核数：0/1/2 三核。
	DefCPUs = 3

	// 事故观测：所有网卡中断集中在 0 号核（1000 次/秒），另两核各 100 次/秒。
	IncidentCPU0Hits  = 1000
	IncidentOtherHits = 100
	// IncidentBacklog 是事故时软中断队列积压的包数。
	IncidentBacklog = 42000

	// SpreadLimitPct 是“极差低于一成”的门限：极差/均值 < 10%。
	SpreadLimitPct = 10.0
	// DefMaxBacklog 是验收允许的单核能队列峰值（个包），对齐 net.core.netdev_max_backlog。
	DefMaxBacklog = 1000
	// DefMaxMemMB 是收包路径的内存预算（MiB）。
	DefMaxMemMB = 16

	// DefBatchPackets 是一次中断/NAPI 轮询批次携带的包数。
	DefBatchPackets = 64
	// DefPacketBytes 是单包在接收路径上的记账缓冲（skb 结构加数据）。
	DefPacketBytes = 1024
	// DefRingDescs 是每条 RX 队列环预留的描述符/缓冲数。
	DefRingDescs = 512
	// DefDurationMS 是默认仿真窗口长度（1 秒）。
	DefDurationMS = 1000
	// DefServiceBPS 是每个核软中断每拍可处理的批次数（=128000 包/秒）。
	DefServiceBPS = 2000
	// LegacyCPU0ServiceBPS 是事故时 0 号核被饿死的软中断处理能力（约 22016 包/秒），
	// 入线 1000 批/秒减去服务 344 批/秒，每秒净积压 656 批 = 41984 包，即题面 42000。
	LegacyCPU0ServiceBPS = 344
	// LegacyOtherServiceBPS 是另外两核看似正常的处理能力。
	LegacyOtherServiceBPS = 2000

	// NominalIRQPerSec 是正常流量下网卡中断总量（1000+100+100 的同口径总量）。
	NominalIRQPerSec = IncidentCPU0Hits + 2*IncidentOtherHits // 1200
)

// IncidentLoads 返回题面给出的事故中断计数向量（0 号核过载）。
func IncidentLoads() []Load {
	return []Load{{CPU: 0, Hits: IncidentCPU0Hits}, {CPU: 1, Hits: IncidentOtherHits}, {CPU: 2, Hits: IncidentOtherHits}}
}

// LoadsFromCounts 把每核计数转成 Load 切片。
func LoadsFromCounts(counts []int) []Load {
	out := make([]Load, len(counts))
	for cpu, hits := range counts {
		out[cpu] = Load{CPU: cpu, Hits: hits}
	}
	return out
}

// SpreadRatio 返回中断量极差相对均值的比例 (max-min)/avg；空集或均值为 0 返回 0。
// 这是“极差低于一成”采用的口径：相对平均负载的离散度。
func SpreadRatio(ls []Load) float64 {
	if len(ls) == 0 {
		return 0
	}
	sum := 0
	min, max := ls[0].Hits, ls[0].Hits
	for _, l := range ls {
		sum += l.Hits
		if l.Hits < min {
			min = l.Hits
		}
		if l.Hits > max {
			max = l.Hits
		}
	}
	avg := float64(sum) / float64(len(ls))
	if avg == 0 {
		return 0
	}
	return float64(max-min) / avg
}

// SpreadPct 返回极差占均值的百分比，例如事故向量 [1000,100,100] 为 225%。
func SpreadPct(ls []Load) float64 {
	return SpreadRatio(ls) * 100
}

// SpreadPass 判断分布是否满足“极差低于一成”。
func SpreadPass(ls []Load) bool {
	return SpreadPct(ls) < SpreadLimitPct
}

// RedistributeCounts 把 total 个中断事件均匀分到 cpus 个核，返回每核目标计数。
// 不能整除时余数分给编号靠前的核，因此任意两核计数差不超过 1，
// 对应重绑 smp_affinity / 启用 RPS 后的均衡目标。
func RedistributeCounts(total, cpus int) []int {
	if cpus <= 0 {
		return nil
	}
	out := make([]int, cpus)
	base, rem := total/cpus, total%cpus
	for i := range out {
		out[i] = base
		if i < rem {
			out[i]++ // 余数核多 1 个，极差不超过 1
		}
	}
	return out
}

// IRQSource 是一条中断源（网卡 RX 队列 / MSI-X 向量），Rate 为每秒中断次数。
type IRQSource struct {
	ID   int
	Rate int
}

// AffinityPlan 是中断源到 CPU 的亲和绑定（source ID -> CPU 编号）。
type AffinityPlan map[int]int

// PlanAffinity 用贪心最小负载（LPT 思想）把中断源绑到 cpus 个核：
// 速率高的源先选当前预计中断量最小的核，平手取编号小的核。
// 这正是 irqbalance/多队列网卡 smp_affinity 重绑在模型里的决策过程。
func PlanAffinity(sources []IRQSource, cpus int) AffinityPlan {
	plan := AffinityPlan{}
	if cpus <= 0 {
		return plan
	}
	order := append([]IRQSource(nil), sources...)
	sort.SliceStable(order, func(i, j int) bool {
		if order[i].Rate != order[j].Rate {
			return order[i].Rate > order[j].Rate
		}
		return order[i].ID < order[j].ID
	})
	load := make([]int, cpus)
	for _, s := range order {
		c := 0
		for i := 1; i < cpus; i++ {
			if load[i] < load[c] {
				c = i
			}
		}
		plan[s.ID] = c
		load[c] += s.Rate
	}
	return plan
}

// Loads 汇总亲和计划落地后每核的中断速率。
func (p AffinityPlan) Loads(sources []IRQSource, cpus int) []Load {
	counts := make([]int, cpus)
	for _, s := range sources {
		if c, ok := p[s.ID]; ok && c >= 0 && c < cpus {
			counts[c] += s.Rate
		}
	}
	return LoadsFromCounts(counts)
}

// SteeringCPU 用确定性 FNV 哈希把一个流（或批次）放到 cpus 个核之一，
// 对应单队列网卡上的 RPS 流哈希分发；同一 flow 始终落同一核（RFS  locality 友好）。
func SteeringCPU(flow uint64, cpus int) int {
	if cpus <= 1 {
		return 0
	}
	h := fnv.New64a()
	var buf [8]byte
	for i := 0; i < 8; i++ {
		buf[i] = byte(flow >> (uint(i) * 8))
	}
	_, _ = h.Write(buf[:])
	return int(h.Sum64() % uint64(cpus))
}

// FixAction 是一条“原地热修”动作及其前后口径。
type FixAction struct {
	Knob   string `json:"knob"`
	Before string `json:"before"`
	After  string `json:"after"`
	Reason string `json:"reason"`
}

// RemediationPlan 针对事故向量给出修复动作清单：
// 多队列亲和重绑 + 单队列 RPS + 软中断预算/backlog 调优 + 16MB 内存记账。
func RemediationPlan(incident []Load, cpus int) []FixAction {
	total := 0
	for _, l := range incident {
		total += l.Hits
	}
	target := RedistributeCounts(total, cpus)
	return []FixAction{
		{
			Knob:   "smp_affinity / irqbalance",
			Before: "网卡中断几乎全部落在 0 号核（1000/s），1/2 号核仅 100/s",
			After:  "多队列按负载贪心重绑到 " + formatCounts(target) + "（目标每核 " + strconv.Itoa(total/cpus) + "/s）",
			Reason: "把硬中断量的极差压到均值的 10% 以内，消除单核中断风暴",
		},
		{
			Knob:   "rps_cpus / RFS",
			Before: "单队列/单中断线时软中断也只在亲和核上跑，其余两核空闲",
			After:  "开启 RPS，按流哈希把收包批次分发到全部核的 per-CPU backlog",
			Reason: "单网卡两端（NIC 收包与软中断消费）账目对齐且处理分布均匀",
		},
		{
			Knob:   "net.core.netdev_max_backlog",
			Before: "软中断队列无有效节制，峰值积压 42000 个包",
			After:  "backlog 门限 " + strconv.Itoa(DefMaxBacklog) + "，配合足够的 NAPI 预算每拍排空",
			Reason: "稳态峰值积压不超过 1000，流量翻倍时仍有余量",
		},
		{
			Knob:   "napi weight / netdev_budget",
			Before: "0 号核软中断预算不足、被其他工作饿死，净积压约 42000 包/秒",
			After:  "提高每轮 poll 预算与每拍服务能力（模型 " + strconv.Itoa(DefServiceBPS*DefBatchPackets) + " 包/秒/核）",
			Reason: "入线速率低于服务速率，队列只保留在途的一两批",
		},
		{
			Knob:   "receive-path memory accounting",
			Before: "队列与环缓冲无字节级上限，事故路径占用约 44MB",
			After:  "按包长记账并设 " + strconv.Itoa(DefMaxMemMB) + "MiB 硬上限，批次整批准入",
			Reason: "内存不超 16MB；容量足够时零整批丢弃，异常翻倍也不触顶",
		},
	}
}

func formatCounts(ns []int) string {
	out := ""
	for i, n := range ns {
		if i > 0 {
			out += "/"
		}
		out += strconv.Itoa(n)
	}
	return out
}
