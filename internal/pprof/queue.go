package pprof

import "math"

// DiskQueueModel 用确定性的排队模型复现“大块落盘打满磁盘队列 → 业务 p99 飙升”
// 的事故机制，不依赖本机磁盘快慢，验收可重复。
//
// 模型口径（与事故标定一致）：
//   - 磁盘有效服务带宽 BandwidthBps（顺序写为主的队列排空速率）；
//   - 一次落盘突发共 flushBytes 字节，按 chunkBytes 切成连续作业在 t=0 入队；
//   - 业务 IO 在整个突发窗口 [0, T]（T=flushBytes/B）内均匀到达，FIFO 排队；
//   - 到达时刻 t 的业务请求，其排队等待约为突发剩余服务时间 (T-t)。
//
// 因此业务等待的分布在 [0,T] 上近似均匀，p99 等待 ≈ 0.99*T。
// 事故标定：200MiB 单块突发、B=5GiB/s 时 T≈39.1ms，p99≈38.7ms，
// 与现场观测的“p99 升到 40 毫秒”吻合。
type DiskQueueModel struct {
	BandwidthBps float64
}

// DefaultDiskBandwidth 是事故标定用的模型带宽 5GiB/s。
const DefaultDiskBandwidth = 5.0 * (1 << 30)

// NewDiskQueueModel 使用默认标定带宽。
func NewDiskQueueModel() *DiskQueueModel {
	return &DiskQueueModel{BandwidthBps: DefaultDiskBandwidth}
}

// BurstP99Wait 返回该落盘形态下业务 IO 的 p99 排队等待（秒）。
// flushBytes 为突发总字节；chunkBytes 仅用于描述切分粒度（保留给队列深度口径），
// 不改变 FIFO 总服务时长——真正把 T 压下来的是聚合后的字节量与限速摊薄。
func (m *DiskQueueModel) BurstP99Wait(flushBytes, chunkBytes int64) float64 {
	if m.BandwidthBps <= 0 || flushBytes <= 0 {
		return 0
	}
	total := float64(flushBytes) / m.BandwidthBps
	_ = chunkBytes
	return 0.99 * total
}

// BurstP99WaitLimited 表示落盘被限速到 rateBps 时，突发被摊到
// flushBytes/rateBps 的窗口（rateBps<=0 退化为带宽模型）。
func (m *DiskQueueModel) BurstP99WaitLimited(flushBytes, rateBps int64) float64 {
	if rateBps > 0 {
		return 0.99 * float64(flushBytes) / float64(rateBps)
	}
	return m.BurstP99Wait(flushBytes, 0)
}

// IncidentLegacyBytes 是事故版本单次生成的 200MB 原始剖面。
const IncidentLegacyBytes = int64(200 << 20)

// ModelIncidentP99Ms 复现事故旧形态（200MiB 一个大块）的业务 p99（毫秒）。
func ModelIncidentP99Ms() float64 {
	return NewDiskQueueModel().BurstP99Wait(IncidentLegacyBytes, IncidentLegacyBytes) * 1000
}

// Percentile 对已排序的采样值做最近秩百分位（p 取 0..1）。
func Percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
