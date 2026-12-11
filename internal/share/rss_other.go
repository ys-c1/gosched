//go:build !linux

package share

import "errors"

// RSSMiB 在非 Linux 平台不可用。
func RSSMiB() (float64, error) { return 0, errors.New("仅支持 Linux") }

// PeakRSSMiB 在非 Linux 平台不可用。
func PeakRSSMiB() (float64, error) { return 0, errors.New("仅支持 Linux") }
