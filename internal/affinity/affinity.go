// Package affinity 处理 CPU 亲和与选核。
package affinity

// Allowed 判断该核是否在掩码内。
func Allowed(mask []bool, cpu int) bool {
	if cpu < 0 || cpu >= len(mask) {
		return false
	}
	return mask[cpu]
}

// Pick 返回掩码内第一个可用核，无可用返回 -1。
func Pick(mask []bool) int {
	for i, ok := range mask {
		if ok {
			return i
		}
	}
	return -1
}

// Intersect 求两个掩码的交集。
func Intersect(a, b []bool) []bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	out := make([]bool, n)
	for i := 0; i < n; i++ {
		out[i] = a[i] && b[i]
	}
	return out
}

// Migrations 返回两次掩码变化导致的迁移核数。
func Migrations(before, after []bool) int {
	n := 0
	for i := range before {
		if i < len(after) && before[i] != after[i] {
			n++
		}
	}
	return n
}
