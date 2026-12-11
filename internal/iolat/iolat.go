// Package iolat 做 IO 延迟预算与准入。
package iolat

// Budget 是延迟预算。
type Budget struct {
	MaxMs int
	UsedMs int
}

// Admit 判断新请求能否准入。
func Admit(b Budget, costMs int) bool {
	if b.MaxMs <= 0 || costMs < 0 {
		return false
	}
	return b.UsedMs+costMs <= b.MaxMs
}

// Charge 记录消耗。
func (b *Budget) Charge(costMs int) bool {
	if !Admit(*b, costMs) {
		return false
	}
	b.UsedMs += costMs
	return true
}

// Reset 重置预算。
func (b *Budget) Reset() { b.UsedMs = 0 }
