// Package freezer 做冻结与信号语义检查。
package freezer

// State 是冻结状态。
type State struct {
	Frozen   bool
	Pending  int
	Signals  int
}

// CanFreeze 判断能否冻结：无待处理任务。
func CanFreeze(s State) bool { return !s.Frozen && s.Pending == 0 }

// Thaw 解冻并返回被丢弃的信号数。
func Thaw(s State) (State, int) {
	out := s
	out.Frozen = false
	sig := out.Signals
	out.Signals = 0
	return out, sig
}

// SignalLost 判断冻结期间信号是否被丢弃。
func SignalLost(s State) bool { return s.Frozen && s.Signals > 0 }
