// Package rcu 做宽限期与回调积压估算。
package rcu

// Grace 估算宽限期：最长临界区加调度抖动。
func Grace(criticalMs, jitterMs int) int {
	if criticalMs < 0 || jitterMs < 0 {
		return 0
	}
	return criticalMs + jitterMs
}

// Backlog 判断回调是否积压：待处理数超过阈值且宽限期未推进。
func Backlog(pending, threshold int, progressed bool) bool {
	if threshold <= 0 {
		return false
	}
	return pending > threshold && !progressed
}

// Throughput 返回每秒可回收的回调数。
func Throughput(pending, elapsedMs int) float64 {
	if elapsedMs <= 0 || pending <= 0 {
		return 0
	}
	return float64(pending) / (float64(elapsedMs) / 1000.0)
}
