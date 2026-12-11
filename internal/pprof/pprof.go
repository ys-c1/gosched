// Package pprof 做采样剖析与开销评估。
package pprof

// Sample 是一次剖析。
type Sample struct {
	Name    string
	Hits    int
	CostUs  int
}

// Top 返回命中最多的样本名。
func Top(ss []Sample) string {
	best := ""
	max := -1
	for _, s := range ss {
		if s.Hits > max {
			max = s.Hits
			best = s.Name
		}
	}
	return best
}

// Overhead 返回采样开销占请求耗时的比例。
func Overhead(costUs, totalUs int) float64 {
	if totalUs <= 0 || costUs < 0 {
		return 0
	}
	return float64(costUs) / float64(totalUs)
}
