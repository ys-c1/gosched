// Package accounting 做运行时间记账与误差评估。
package accounting

// Slice 是一段时间片。
type Slice struct {
	Task int
	Ms   int
}

// Total 返回某任务累计运行时间。
func Total(slices []Slice, task int) int {
	n := 0
	for _, s := range slices {
		if s.Task == task {
			n += s.Ms
		}
	}
	return n
}

// Ratio 返回某任务占比，0 到 1。
func Ratio(slices []Slice, task int) float64 {
	sum := 0
	for _, s := range slices {
		sum += s.Ms
	}
	if sum <= 0 {
		return 0
	}
	return float64(Total(slices, task)) / float64(sum)
}

// Drift 返回两个记账口径的偏差比例。
func Drift(a, b int) float64 {
	if a == 0 {
		return 0
	}
	d := a - b
	if d < 0 {
		d = -d
	}
	return float64(d) / float64(a)
}
