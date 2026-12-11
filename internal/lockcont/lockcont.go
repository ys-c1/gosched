// Package lockcont 做锁竞争统计与排队估算。
package lockcont

// Wait 是一次等待。
type Wait struct {
	Ms int
}

// P99 返回 99 分位等待时间。
func P99(ws []Wait) int {
	if len(ws) == 0 {
		return 0
	}
	cp := make([]int, len(ws))
	for i, w := range ws {
		cp[i] = w.Ms
	}
	for i := 1; i < len(cp); i++ {
		for j := i; j > 0 && cp[j] < cp[j-1]; j-- {
			cp[j], cp[j-1] = cp[j-1], cp[j]
		}
	}
	idx := (len(cp)*99+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

// Contended 返回等待超过阈值的次数。
func Contended(ws []Wait, limit int) int {
	n := 0
	for _, w := range ws {
		if w.Ms > limit {
			n++
		}
	}
	return n
}
