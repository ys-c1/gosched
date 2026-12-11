// Package irq 做中断亲和与软中断分布。
package irq

// Load 是一次中断计数。
type Load struct {
	CPU  int
	Hits int
}

// Imbalance 返回中断处理极差。
func Imbalance(ls []Load) int {
	if len(ls) == 0 {
		return 0
	}
	min, max := ls[0].Hits, ls[0].Hits
	for _, l := range ls {
		if l.Hits < min {
			min = l.Hits
		}
		if l.Hits > max {
			max = l.Hits
		}
	}
	return max - min
}

// Overloaded 返回处理量超过均值倍数 ratio 的核。
func Overloaded(ls []Load, ratio int) []int {
	if len(ls) == 0 || ratio <= 0 {
		return nil
	}
	sum := 0
	for _, l := range ls {
		sum += l.Hits
	}
	avg := sum / len(ls)
	var out []int
	for _, l := range ls {
		if l.Hits > avg*ratio {
			out = append(out, l.CPU)
		}
	}
	return out
}
