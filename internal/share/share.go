// Package share 做权重份额与实际占比对比。
package share

// Split 按权重分总量。
func Split(total int, weights []int) ([]int, bool) {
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

// Deviation 返回实际值与期望值的最大相对偏差。
func Deviation(expected, actual []int) float64 {
	if len(expected) == 0 || len(expected) != len(actual) {
		return 0
	}
	worst := 0.0
	for i := range expected {
		if expected[i] == 0 {
			continue
		}
		d := float64(actual[i]-expected[i]) / float64(expected[i])
		if d < 0 {
			d = -d
		}
		if d > worst {
			worst = d
		}
	}
	return worst
}
