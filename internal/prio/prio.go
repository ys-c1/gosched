// Package prio 做优先级与抢占判定。
package prio

// Preempt 判断新任务是否应抢占当前任务，值越小优先级越高。
func Preempt(cur, next int) bool { return next < cur }

// Boost 等待越久优先级越高，返回提升后的值。
func Boost(prio, waitedMs int) int {
	if waitedMs <= 0 {
		return prio
	}
	step := waitedMs / 100
	prio -= step
	if prio < -20 {
		return -20
	}
	return prio
}

// Aging 返回一组任务里是否需要老化。
func Aging(prios []int) bool {
	if len(prios) < 2 {
		return false
	}
	min, max := prios[0], prios[0]
	for _, p := range prios {
		if p < min {
			min = p
		}
		if p > max {
			max = p
		}
	}
	return max-min > 10
}
