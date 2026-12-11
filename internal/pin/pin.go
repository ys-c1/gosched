// Package pin 处理绑核与超线程配对。
package pin

import "gosched/internal/model"

// Bind 把任务绑到指定核，核号非法返回错误。
func Bind(cpu, total int) error {
	if cpu < 0 || cpu >= total {
		return model.ErrBadOption
	}
	return nil
}

// Sibling 返回超线程兄弟核，假设成对出现。
func Sibling(cpu int) int {
	if cpu < 0 {
		return -1
	}
	if cpu%2 == 0 {
		return cpu + 1
	}
	return cpu - 1
}

// Conflicts 返回同时绑定了兄弟核的次数。
func Conflicts(bindings []int) int {
	seen := map[int]bool{}
	n := 0
	for _, c := range bindings {
		s := Sibling(c)
		if seen[s] {
			n++
		}
		seen[c] = true
	}
	return n
}
