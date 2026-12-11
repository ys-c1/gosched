// Package cgroupcpu 做 CPU 配额与节流判定。
package cgroupcpu

import "gosched/internal/model"

// Quota 是配额配置，单位毫秒。
type Quota struct {
	Period int
	Quota  int
}

// Throttled 判断本周期内是否已被节流。
func Throttled(q Quota, used int) bool {
	if q.Period <= 0 || q.Quota <= 0 {
		return false
	}
	return used >= q.Quota
}

// Usage 返回使用率，0 到 1 以上表示超额。
func Usage(q Quota, used int) float64 {
	if q.Quota <= 0 {
		return 0
	}
	return float64(used) / float64(q.Quota)
}

// Validate 校验配额配置。
func Validate(q Quota) error {
	if q.Period <= 0 || q.Quota < 0 || q.Quota > q.Period {
		return model.ErrBadOption
	}
	return nil
}
