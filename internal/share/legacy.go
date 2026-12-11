package share

// RoundRobin 是旧实现的份额模型：按任务加入顺序轮流发分片，完全不看权重。
// 权重 1、2 时它给每个任务各一半，实际份额变成 1:1（相对期望 1:2 偏差 50%）。
type RoundRobin struct {
	ids  []int
	next int
	n    int64
}

// NewRoundRobin 按给定任务顺序建轮转器。
func NewRoundRobin(ids []int) *RoundRobin {
	return &RoundRobin{ids: append([]int(nil), ids...)}
}

// Step 返回下一个拿到分片的任务 ID。
func (r *RoundRobin) Step() (int, bool) {
	if len(r.ids) == 0 {
		return 0, false
	}
	id := r.ids[r.next]
	r.next = (r.next + 1) % len(r.ids)
	r.n++
	return id, true
}

// Run 跑 n 个分片，返回每任务分片数。
func (r *RoundRobin) Run(n int) map[int]int64 {
	out := make(map[int]int64)
	for i := 0; i < n; i++ {
		if id, ok := r.Step(); ok {
			out[id]++
		}
	}
	return out
}
