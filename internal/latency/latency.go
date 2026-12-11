// Package latency 统计调度延迟分位。
package latency

// Percentile 返回 p 分位值，样本为空返回 0。
func Percentile(samples []int, p int) int {
	if len(samples) == 0 {
		return 0
	}
	if p <= 0 {
		return 0
	}
	if p > 100 {
		p = 100
	}
	cp := append([]int(nil), samples...)
	for i := 1; i < len(cp); i++ {
		for j := i; j > 0 && cp[j] < cp[j-1]; j-- {
			cp[j], cp[j-1] = cp[j-1], cp[j]
		}
	}
	idx := (len(cp) - 1) * p / 100
	return cp[idx]
}

// Exceed 返回超过阈值的样本数。
func Exceed(samples []int, limit int) int {
	n := 0
	for _, s := range samples {
		if s > limit {
			n++
		}
	}
	return n
}
