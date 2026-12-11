// Package numa 处理 NUMA 节点与访问距离。
package numa

// Node 返回核所属节点。
func Node(cpu int, cpusPerNode int) int {
	if cpusPerNode <= 0 || cpu < 0 {
		return 0
	}
	return cpu / cpusPerNode
}

// Distance 返回两个节点的访问距离，同节点为 10。
func Distance(a, b int) int {
	if a == b {
		return 10
	}
	d := a - b
	if d < 0 {
		d = -d
	}
	return 10 + 11*d
}

// LocalTo 返回与给定节点距离最近的核集合。
func LocalTo(node, cpusPerNode, total int) []int {
	if cpusPerNode <= 0 || total <= 0 {
		return nil
	}
	start := node * cpusPerNode
	if start >= total {
		return nil
	}
	end := start + cpusPerNode
	if end > total {
		end = total
	}
	var out []int
	for i := start; i < end; i++ {
		out = append(out, i)
	}
	return out
}
