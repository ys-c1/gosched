// Package dentry 做目录缓存回收判定。
package dentry

// Entry 是目录缓存项。
type Entry struct {
	Name    string
	Refs    int
	IdleMs  int
}

// Evictable 判断是否可回收：无引用且空闲够久。
func Evictable(e Entry, idleThreshold int) bool {
	if idleThreshold <= 0 {
		return false
	}
	return e.Refs == 0 && e.IdleMs >= idleThreshold
}

// Evict 返回可回收的项名。
func Evict(es []Entry, idleThreshold int) []string {
	var out []string
	for _, e := range es {
		if Evictable(e, idleThreshold) {
			out = append(out, e.Name)
		}
	}
	return out
}
