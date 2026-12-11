//go:build !linux

package irq

// RSSMiB 在非 Linux 平台返回 0；验收平台为 Linux/WSL，正常路径使用 rss_linux.go。
func RSSMiB() (float64, error) { return 0, nil }

// PeakRSSMiB 在非 Linux 平台返回 0。
func PeakRSSMiB() (float64, error) { return 0, nil }
