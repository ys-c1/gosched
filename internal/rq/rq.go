// Package rq 管理每核运行队列与负载均衡。
package rq

import "gosched/internal/model"

// Queue 是每核队列。
type Queue struct {
	n    int
	qs   [][]int
}

// New 建 n 个核的队列。
func New(n int) *Queue {
	if n <= 0 {
		n = 1
	}
	return &Queue{n: n, qs: make([][]int, n)}
}

// Push 把任务放到指定核。
func (q *Queue) Push(cpu, task int) error {
	if cpu < 0 || cpu >= q.n || task < 0 {
		return model.ErrBadOption
	}
	q.qs[cpu] = append(q.qs[cpu], task)
	return nil
}

// Drain 取走该核全部任务。
func (q *Queue) Drain(cpu int) []int {
	if cpu < 0 || cpu >= q.n {
		return nil
	}
	out := q.qs[cpu]
	q.qs[cpu] = nil
	return out
}

// Len 返回总任务数。
func (q *Queue) Len() int {
	n := 0
	for _, s := range q.qs {
		n += len(s)
	}
	return n
}

// Imbalance 返回最长队列与最短队列之差。
func (q *Queue) Imbalance() int {
	min, max := len(q.qs[0]), len(q.qs[0])
	for _, s := range q.qs {
		if len(s) < min {
			min = len(s)
		}
		if len(s) > max {
			max = len(s)
		}
	}
	return max - min
}

// Steal 从最长队列搬一个任务到最短队列，返回是否发生。
func (q *Queue) Steal() bool {
	if q.Imbalance() <= 1 {
		return false
	}
	hi, lo := 0, 0
	for i, s := range q.qs {
		if len(s) > len(q.qs[hi]) {
			hi = i
		}
		if len(s) < len(q.qs[lo]) {
			lo = i
		}
	}
	if len(q.qs[hi]) == 0 {
		return false
	}
	t := q.qs[hi][len(q.qs[hi])-1]
	q.qs[hi] = q.qs[hi][:len(q.qs[hi])-1]
	q.qs[lo] = append(q.qs[lo], t)
	return true
}
