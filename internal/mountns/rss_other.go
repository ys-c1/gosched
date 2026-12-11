//go:build !linux

package mountns

import "runtime"

// RSSMiB 在非 Linux 平台用运行时堆占用近似常驻内存口径（验收目标环境为 Linux）。
func RSSMiB() (float64, error) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / 1024 / 1024, nil
}

// PeakRSSMiB 在非 Linux 平台无 VmHWM 口径，返回当前堆占用近似值。
func PeakRSSMiB() (float64, error) {
	return RSSMiB()
}
