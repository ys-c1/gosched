// Package watchdog 检测调度卡死。
package watchdog

// Beat 是一次心跳。
type Beat struct {
	At int
}

// Stuck 判断距上次心跳是否超时。
func Stuck(last Beat, now, ttl int) bool {
	if ttl <= 0 {
		return false
	}
	return now-last.At >= ttl
}

// Gaps 返回心跳间隔中超过 ttl 的次数。
func Gaps(beats []Beat, ttl int) int {
	n := 0
	for i := 1; i < len(beats); i++ {
		if beats[i].At-beats[i-1].At >= ttl {
			n++
		}
	}
	return n
}
