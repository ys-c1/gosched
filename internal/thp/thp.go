// Package thp 做大页与内存碎片评估。
package thp

// Stat 是碎片统计。
type Stat struct {
	TotalMB    int
	HugeMB     int
	FragmentMB int
}

// HugeRatio 返回大页占比。
func HugeRatio(s Stat) float64 {
	if s.TotalMB <= 0 {
		return 0
	}
	return float64(s.HugeMB) / float64(s.TotalMB)
}

// WorthMerging 判断碎片是否值得合并：碎片多但大页少。
func WorthMerging(s Stat, minFragMB int) bool {
	if minFragMB <= 0 {
		return false
	}
	return s.FragmentMB >= minFragMB && HugeRatio(s) < 0.2
}
