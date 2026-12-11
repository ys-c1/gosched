// Package cgroupv2 做层级限额继承与有效值计算。
package cgroupv2

// Node 是层级节点。
type Node struct {
	Name   string
	Limit  int
	Used   int
}

// Effective 返回子节点生效限额：取自身与父节点的较小值。
func Effective(parentLimit, selfLimit int) int {
	if parentLimit <= 0 {
		return selfLimit
	}
	if selfLimit <= 0 {
		return parentLimit
	}
	if parentLimit < selfLimit {
		return parentLimit
	}
	return selfLimit
}

// OverLimit 判断是否超出生效限额。
func OverLimit(parentLimit, selfLimit, used int) bool {
	eff := Effective(parentLimit, selfLimit)
	if eff <= 0 {
		return false
	}
	return used > eff
}
