// Package swap 做交换与回收压力评估。
package swap

// Stat 是内存与交换统计。
type Stat struct {
	FreeMB    int
	SwapInPS  int
	SwapOutPS int
}

// Pressure 判断是否处于回收压力：空闲低且交换活跃。
func Pressure(s Stat, lowMB int) bool {
	if lowMB <= 0 {
		return false
	}
	return s.FreeMB < lowMB && (s.SwapInPS > 0 || s.SwapOutPS > 0)
}

// SwapRatio 返回交换流量占总内存比例。
func SwapRatio(s Stat, totalMB int) float64 {
	if totalMB <= 0 {
		return 0
	}
	return float64(s.SwapInPS+s.SwapOutPS) / float64(totalMB)
}
