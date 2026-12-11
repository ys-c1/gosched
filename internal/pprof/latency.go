package pprof

import (
	"math"
	"sort"
	"time"
)

// 延迟直方图的桶布局（单位纳秒）：
//   - [0, 100µs)   ：100ns 一桶，共 1000 桶（覆盖剖析热路径的亚微秒~微秒级）
//   - [100µs,10ms) ：1µs 一桶，共 9900 桶（覆盖验收的 10ms 红线）
//   - >=10ms       ：overflow 计数，并记录最大值
//
// 这样即使业务压测发到上百万请求，每个 worker 的直方图也只有约 1 万个计数，
// 内存有界；p99 按桶上沿保守估计，用于 “p99 十毫秒内” 的验收。

const (
	histFineMaxNs   = int64(100 * time.Microsecond)
	histFineWidthNs = int64(100)
	histFineBuckets = int(histFineMaxNs / histFineWidthNs) // 1000

	histCoarseStartNs = histFineMaxNs
	histCoarseMaxNs   = int64(10 * time.Millisecond)
	histCoarseWidthNs = int64(time.Microsecond)
	histCoarseBuckets = int((histCoarseMaxNs - histCoarseStartNs) / histCoarseWidthNs) // 9900

	histBuckets = histFineBuckets + histCoarseBuckets // 10900
)

// Histogram 是单 goroutine 使用的延迟直方图；多 worker 各自持有后用 Merge 合并。
type Histogram struct {
	buckets  [histBuckets]int64
	overflow int64
	maxNs    int64
	total    int64
	sumNs    int64
}

// Record 记录一次请求延迟。
func (h *Histogram) Record(d time.Duration) {
	ns := int64(d)
	h.total++
	h.sumNs += ns
	if ns > h.maxNs {
		h.maxNs = ns
	}
	switch {
	case ns < histFineMaxNs:
		idx := int(ns / histFineWidthNs)
		if idx >= histFineBuckets {
			idx = histFineBuckets - 1
		}
		h.buckets[idx]++
	case ns < histCoarseMaxNs:
		idx := histFineBuckets + int((ns-histCoarseStartNs)/histCoarseWidthNs)
		if idx >= histBuckets {
			idx = histBuckets - 1
		}
		h.buckets[idx]++
	default:
		h.overflow++
	}
}

// Total 返回样本数。
func (h *Histogram) Total() int64 { return h.total }

// Max 返回最大延迟。
func (h *Histogram) Max() time.Duration { return time.Duration(h.maxNs) }

// Mean 返回平均延迟。
func (h *Histogram) Mean() time.Duration {
	if h.total == 0 {
		return 0
	}
	return time.Duration(h.sumNs / h.total)
}

// bucketUpperNs 返回第 idx 桶的上沿（保守值）。
func bucketUpperNs(idx int) int64 {
	if idx < histFineBuckets {
		return int64(idx+1) * histFineWidthNs
	}
	c := idx - histFineBuckets
	return histCoarseStartNs + int64(c+1)*histCoarseWidthNs
}

// PercentileUpper 返回 p 分位延迟的保守上界（桶上沿；若分位落入
// >=10ms 的 overflow，则返回观测到的最大值）。
func (h *Histogram) PercentileUpper(p float64) time.Duration {
	if h.total == 0 {
		return 0
	}
	rank := percentileRank(h.total, p)
	var cum int64
	for i := 0; i < histBuckets; i++ {
		cum += h.buckets[i]
		if cum >= rank {
			return time.Duration(bucketUpperNs(i))
		}
	}
	return time.Duration(h.maxNs) // 落在 overflow
}

// Percentile 是更精细的分位估计：返回分位所在桶的下沿附近的线性插值，
// 用于报告；验收判定用 PercentileUpper（保守）。
func (h *Histogram) Percentile(p float64) time.Duration {
	if h.total == 0 {
		return 0
	}
	rank := percentileRank(h.total, p)
	var cum int64
	for i := 0; i < histBuckets; i++ {
		prev := cum
		cum += h.buckets[i]
		if cum >= rank {
			lo := bucketUpperNs(i) - bucketWidth(i)
			w := bucketWidth(i)
			if h.buckets[i] == 0 {
				return time.Duration(bucketUpperNs(i))
			}
			frac := float64(rank-prev) / float64(h.buckets[i])
			return time.Duration(lo + int64(frac*float64(w)))
		}
	}
	return time.Duration(h.maxNs)
}

func bucketWidth(idx int) int64 {
	if idx < histFineBuckets {
		return histFineWidthNs
	}
	return histCoarseWidthNs
}

func percentileRank(total int64, p float64) int64 {
	if p <= 0 {
		return 1
	}
	if p >= 1 {
		return total
	}
	r := int64(math.Ceil(p * float64(total)))
	if r < 1 {
		r = 1
	}
	if r > total {
		r = total
	}
	return r
}

// Merge 把另一个直方图并入（用于汇总多 worker）。
func (h *Histogram) Merge(o *Histogram) {
	for i := range h.buckets {
		h.buckets[i] += o.buckets[i]
	}
	h.overflow += o.overflow
	if o.maxNs > h.maxNs {
		h.maxNs = o.maxNs
	}
	h.total += o.total
	h.sumNs += o.sumNs
}

// LatencySnapshot 是一份便于报告的分位快照。
type LatencySnapshot struct {
	Count int64         `json:"count"`
	P50   time.Duration `json:"p50"`
	P99   time.Duration `json:"p99"`
	P999  time.Duration `json:"p999"`
	Max   time.Duration `json:"max"`
	Over  int64         `json:"over_10ms"`
}

// Snapshot 返回分位快照。
func (h *Histogram) Snapshot() LatencySnapshot {
	return LatencySnapshot{
		Count: h.total,
		P50:   h.Percentile(0.50),
		P99:   h.Percentile(0.99),
		P999:  h.Percentile(0.999),
		Max:   h.Max(),
		Over:  h.overflow,
	}
}

// MergeHistograms 合并多个 worker 直方图。
func MergeHistograms(hs []*Histogram) *Histogram {
	all := &Histogram{}
	for _, h := range hs {
		all.Merge(h)
	}
	return all
}

// SortedDurations 仅供测试/基准使用：把延迟样本排序（调用方自备样本切片）。
func SortedDurations(ns []int64) []int64 {
	out := append([]int64(nil), ns...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
