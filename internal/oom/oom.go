// Package oom 做 OOM 选择与评分。
package oom

// Proc 是一个进程。
type Proc struct {
	PID    int
	RSSMB  int
	Score  int
}

// Victim 返回评分最高的进程。
func Victim(ps []Proc) (int, bool) {
	best := -1
	for i, p := range ps {
		if best < 0 || p.Score > ps[best].Score {
			best = i
		}
	}
	return best, best >= 0
}

// Freed 返回释放后剩余内存。
func Freed(total, victimRSS int) int {
	if victimRSS >= total {
		return 0
	}
	return total - victimRSS
}
