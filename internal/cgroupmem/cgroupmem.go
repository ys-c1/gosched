// Package cgroupmem 做内存限额与回收顺序。
package cgroupmem

import "gosched/internal/model"

// Charge 申请内存，超限返回 ErrFull。
func Charge(limit, used, n int) error {
	if limit <= 0 || n <= 0 || used < 0 {
		return model.ErrBadOption
	}
	if used+n > limit {
		return model.ErrFull
	}
	return nil
}

// Victims 返回按使用量从大到小可回收的组下标，直到释放 need。
func Victims(sizes []int, need int) []int {
	idx := make([]int, len(sizes))
	for i := range idx {
		idx[i] = i
	}
	for i := 1; i < len(idx); i++ {
		for j := i; j > 0 && sizes[idx[j]] > sizes[idx[j-1]]; j-- {
			idx[j], idx[j-1] = idx[j-1], idx[j]
		}
	}
	var out []int
	freed := 0
	for _, i := range idx {
		if freed >= need {
			break
		}
		out = append(out, i)
		freed += sizes[i]
	}
	return out
}

// Headroom 返回剩余额度，不会为负。
func Headroom(limit, used int) int {
	if used >= limit {
		return 0
	}
	return limit - used
}
