// Package freq 做频率调节与降频决策。
package freq

// Level 是频率档位。
type Level struct {
	MHz   int
	Util  int
}

// Pick 依据利用率选档位，返回档位下标。
func Pick(ls []Level, util int) int {
	if len(ls) == 0 {
		return -1
	}
	best := 0
	for i, l := range ls {
		if l.Util <= util {
			best = i
		}
	}
	return best
}

// Dropped 判断是否降频过度：利用率高但档位低。
func Dropped(ls []Level, idx, util int) bool {
	if idx < 0 || idx >= len(ls) {
		return false
	}
	return util > 80 && ls[idx].Util < 50
}
