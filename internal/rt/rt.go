// Package rt 做实时任务期限与可行性判定。
package rt

// Task 是实时任务。
type Task struct {
	ExecMs   int
	PeriodMs int
}

// Feasible 用利用率判定单核可调度性：总利用率不超过 1。
func Feasible(ts []Task) bool {
	if len(ts) == 0 {
		return true
	}
	sum := 0.0
	for _, t := range ts {
		if t.PeriodMs <= 0 || t.ExecMs < 0 {
			return false
		}
		sum += float64(t.ExecMs) / float64(t.PeriodMs)
	}
	return sum <= 1.0
}

// Utilization 返回总利用率。
func Utilization(ts []Task) float64 {
	sum := 0.0
	for _, t := range ts {
		if t.PeriodMs > 0 {
			sum += float64(t.ExecMs) / float64(t.PeriodMs)
		}
	}
	return sum
}

// Missed 返回超出期限的任务数。
func Missed(execMs, periodMs int) int {
	if periodMs <= 0 || execMs <= 0 {
		return 0
	}
	if execMs <= periodMs {
		return 0
	}
	return (execMs - 1) / periodMs
}
