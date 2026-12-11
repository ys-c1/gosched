// Package ioq 管理 IO 队列深度与合并。
package ioq

// Req 是一次 IO 请求。
type Req struct {
	Block int
	Size  int
}

// Merge 合并相邻块的请求，返回合并后的请求数。
func Merge(reqs []Req, maxSize int) int {
	if len(reqs) == 0 || maxSize <= 0 {
		return len(reqs)
	}
	n := 1
	cur := 0
	for i := 0; i < len(reqs); i++ {
		if cur+reqs[i].Size > maxSize {
			if i != 0 {
				n++
			}
			cur = 0
		}
		cur += reqs[i].Size
	}
	if n < 1 {
		return 1
	}
	return n
}

// Throttle 判断队列深度是否超过上限。
func Throttle(depth, limit int) bool {
	if limit <= 0 {
		return false
	}
	return depth >= limit
}
