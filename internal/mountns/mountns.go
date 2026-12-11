// Package mountns 做挂载命名空间与传播检查。
package mountns

import "gosched/internal/model"

// Mount 是一条挂载。
type Mount struct {
	Source   string
	Target   string
	Shared   bool
}

// Check 校验目标重复并返回冲突。
func Check(ms []Mount) error {
	seen := map[string]bool{}
	for _, m := range ms {
		if m.Source == "" || m.Target == "" {
			return model.ErrBadOption
		}
		if seen[m.Target] {
			return model.ErrConflict
		}
		seen[m.Target] = true
	}
	return nil
}

// SharedCount 返回共享挂载数。
func SharedCount(ms []Mount) int {
	n := 0
	for _, m := range ms {
		if m.Shared {
			n++
		}
	}
	return n
}
