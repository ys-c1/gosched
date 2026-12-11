// Package quota 做组间配额借用与归还。
package quota

import "gosched/internal/model"

// Group 是一个配额组。
type Group struct {
	Name  string
	Limit int
	Used  int
}

// Borrow 从 from 借给 to，返回实际借到的量。
func Borrow(gs map[string]*Group, from, to string, n int) (int, error) {
	f, ok1 := gs[from]
	t, ok2 := gs[to]
	if !ok1 || !ok2 || n <= 0 {
		return 0, model.ErrBadOption
	}
	free := f.Limit - f.Used
	if free < n {
		n = free
	}
	if n <= 0 {
		return 0, nil
	}
	f.Used += n
	t.Limit += n
	return n, nil
}

// Return 归还配额。
func Return(gs map[string]*Group, from, to string, n int) int {
	f, ok1 := gs[from]
	t, ok2 := gs[to]
	if !ok1 || !ok2 || n <= 0 {
		return 0
	}
	if n > f.Used {
		n = f.Used
	}
	f.Used -= n
	t.Limit -= n
	if t.Limit < 0 {
		t.Limit = 0
	}
	return n
}
