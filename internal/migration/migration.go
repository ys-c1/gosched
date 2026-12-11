// Package migration 估算迁移代价与缓存冷启动。
package migration

// Cost 返回迁移总代价：上下文切换加缓存重填。
func Cost(switchUs, cacheMB int) int {
	if switchUs < 0 || cacheMB < 0 {
		return 0
	}
	return switchUs + cacheMB*3
}

// Worthwhile 判断迁移收益是否大于代价。
func Worthwhile(queueDiffMs, costUs int) bool {
	if costUs <= 0 {
		return queueDiffMs > 0
	}
	return queueDiffMs*1000 > costUs
}

// Warmup 返回缓存重新装满所需的访问次数估计。
func Warmup(cacheMB int) int {
	if cacheMB <= 0 {
		return 0
	}
	return cacheMB * 64
}
