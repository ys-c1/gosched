// Package throttle 做节流周期与补偿。
package throttle

// Window 是一个节流窗口。
type Window struct {
	Period   int
	Quota    int
	Used     int
	Throttled int
}

// Consume 消耗配额，超出返回 false 并记一次节流。
func (w *Window) Consume(n int) bool {
	if w.Period <= 0 || w.Quota <= 0 || n <= 0 {
		w.Throttled++
		return false
	}
	if w.Used+n > w.Quota {
		w.Throttled++
		return false
	}
	w.Used += n
	return true
}

// Reset 进入下个周期。
func (w *Window) Reset() {
	w.Used = 0
}

// Slack 返回本周期剩余配额。
func (w *Window) Slack() int {
	if w.Used >= w.Quota {
		return 0
	}
	return w.Quota - w.Used
}
