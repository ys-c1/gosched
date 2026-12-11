// Package cstate 做空闲状态与唤醒延迟评估。
package cstate

// State 是空闲档。
type State struct {
	Name        string
	ExitLatency int
}

// Pick 选择满足延迟预算的最深档位。
func Pick(ss []State, budget int) (int, bool) {
	best := -1
	for i, s := range ss {
		if s.ExitLatency <= budget && (best < 0 || s.ExitLatency > ss[best].ExitLatency) {
			best = i
		}
	}
	return best, best >= 0
}

// WakeLatency 返回唤醒总延迟：退出延迟加调度延迟。
func WakeLatency(s State, schedUs int) int {
	if s.ExitLatency < 0 || schedUs < 0 {
		return 0
	}
	return s.ExitLatency + schedUs
}
