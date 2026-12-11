//go:build linux

package mountns

import (
	"os"
	"strconv"
	"strings"
)

// RSSMiB 读取当前进程的 VmRSS（常驻内存），单位 MiB，供 16MB 内存门验收。
func RSSMiB() (float64, error) {
	return readStatusMiB("VmRSS:")
}

// PeakRSSMiB 读取当前进程的 VmHWM（峰值常驻内存），单位 MiB。
func PeakRSSMiB() (float64, error) {
	return readStatusMiB("VmHWM:")
}

func readStatusMiB(key string) (float64, error) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, key) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			break
		}
		kb, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			return 0, err
		}
		return kb / 1024, nil
	}
	return 0, os.ErrNotExist
}
