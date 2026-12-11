// Package burst 做配额突发与打满判定。
package burst

// Window 是带突发的配额。
type Window struct {
	Quota  int
	Burst  int
	Used   int
}

// Allow 判断能否再消耗。
func (w *Window) Allow(n int) bool {
	if n <= 0 || w.Quota <= 0 {
		return false
	}
	limit := w.Quota
	if w.Burst > 0 {
		limit += w.Burst
	}
	return w.Used+n <= limit
}

// Exhausted 判断突发额度是否被打满。
func (w *Window) Exhausted() bool {
	return w.Used >= w.Quota
}
