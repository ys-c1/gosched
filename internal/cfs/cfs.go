// Package cfs 做虚拟运行时间与权重选择。
package cfs

// Task 是调度实体。
type Task struct {
	ID       int
	Weight   int
	Vruntime int
}

// Weight 按 nice 折算权重，nice 0 为 1024。
func Weight(nice int) int {
	w := 1024
	if nice < 0 {
		nice = 0
	}
	for i := 0; i < nice; i++ {
		w = w * 3 / 4
		if w < 15 {
			return 15
		}
	}
	return w
}

// Advance 返回推进后的虚拟时间：增量乘 1024 除以权重。
func Advance(vruntime, delta, weight int) int {
	if weight <= 0 || delta <= 0 {
		return vruntime
	}
	return vruntime + delta*1024/weight
}

// Pick 返回虚拟时间最小的任务下标，空集合返回 -1。
func Pick(ts []Task) int {
	best := -1
	for i, t := range ts {
		if best < 0 || t.Vruntime < ts[best].Vruntime {
			best = i
		}
	}
	return best
}
