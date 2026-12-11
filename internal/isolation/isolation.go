// Package isolation 评估核隔离与噪声。
package isolation

// Load 是一个核的负载。
type Load struct {
	CPU  int
	Util int
}

// Noisy 返回利用率偏离均值超过 delta 的核。
func Noisy(ls []Load, delta int) []int {
	if len(ls) == 0 || delta < 0 {
		return nil
	}
	sum := 0
	for _, l := range ls {
		sum += l.Util
	}
	avg := sum / len(ls)
	var out []int
	for _, l := range ls {
		d := l.Util - avg
		if d < 0 {
			d = -d
		}
		if d > delta {
			out = append(out, l.CPU)
		}
	}
	return out
}

// Reserved 返回被隔离出来的核数。
func Reserved(ls []Load, util int) int {
	n := 0
	for _, l := range ls {
		if l.Util >= util {
			n++
		}
	}
	return n
}
