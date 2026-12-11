// Package batch 做批处理吞吐与公平分摊。
package batch

// FairShare 把 total 按权重分配给 n 个任务。
func FairShare(total int, weights []int) ([]int, bool) {
	if total < 0 || len(weights) == 0 {
		return nil, false
	}
	sum := 0
	for _, w := range weights {
		if w < 0 {
			return nil, false
		}
		sum += w
	}
	if sum == 0 {
		return make([]int, len(weights)), true
	}
	out := make([]int, len(weights))
	acc := 0
	for i, w := range weights {
		if i == len(weights)-1 {
			out[i] = total - acc
			break
		}
		part := total * w / sum
		out[i] = part
		acc += part
	}
	return out, true
}

// Skew 返回分摊极差。
func Skew(v []int) int {
	if len(v) == 0 {
		return 0
	}
	min, max := v[0], v[0]
	for _, x := range v {
		if x < min {
			min = x
		}
		if x > max {
			max = x
		}
	}
	return max - min
}
