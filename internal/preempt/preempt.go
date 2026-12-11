// Package preempt 判定临界区与抢占点。
package preempt

// Kind 是任务类型。
type Kind int

const (
	Normal Kind = iota
	Critical
	RealTime
)

// CanPreempt 判断当前上下文能否被抢占。
func CanPreempt(k Kind) bool { return k == Normal }

// NeedResched 判断在退出临界区时是否需要重新调度。
func NeedResched(waiter bool, k Kind) bool { return waiter && k == Normal }

// Latency 估算一次抢占引入的最坏延迟，单位微秒。
func Latency(criticalUs, switchUs int) int {
	if criticalUs < 0 || switchUs < 0 {
		return 0
	}
	return criticalUs + switchUs
}
