// Package steal 做虚拟化偷取时间核算。
package steal

// Sample 是一次采样。
type Sample struct {
	TotalMs int
	StealMs int
}

// Ratio 返回偷取占比。
func Ratio(s Sample) float64 {
	if s.TotalMs <= 0 || s.StealMs < 0 {
		return 0
	}
	if s.StealMs > s.TotalMs {
		return 1
	}
	return float64(s.StealMs) / float64(s.TotalMs)
}

// Effective 返回实际可用时间。
func Effective(s Sample) int {
	if s.StealMs >= s.TotalMs {
		return 0
	}
	return s.TotalMs - s.StealMs
}
