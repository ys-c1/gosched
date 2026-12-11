// Package futex 做等待队列与唤醒丢失检测。
package futex

// Waiter 是一个等待者。
type Waiter struct {
	ID       int
	Woken    bool
	Enqueued bool
}

// Lost 返回入队了但从未被唤醒的等待者数。
func Lost(ws []Waiter) int {
	n := 0
	for _, w := range ws {
		if w.Enqueued && !w.Woken {
			n++
		}
	}
	return n
}

// Orphan 判断是否存在入队失败却没报错的等待者。
func Orphan(ws []Waiter) bool {
	for _, w := range ws {
		if !w.Enqueued && !w.Woken {
			return true
		}
	}
	return false
}
