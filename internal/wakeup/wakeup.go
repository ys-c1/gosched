// Package wakeup 做唤醒延迟分解。
package wakeup

// Sample 是一次唤醒记录。
type Sample struct {
	IRQus    int
	Runqus   int
	Switchus int
}

// Total 返回总唤醒延迟。
func (s Sample) Total() int {
	if s.IRQus < 0 || s.Runqus < 0 || s.Switchus < 0 {
		return 0
	}
	return s.IRQus + s.Runqus + s.Switchus
}

// Dominant 返回占比最大的阶段名。
func Dominant(s Sample) string {
	max := s.IRQus
	name := "irq"
	if s.Runqus > max {
		max = s.Runqus
		name = "runq"
	}
	if s.Switchus > max {
		name = "switch"
	}
	return name
}
