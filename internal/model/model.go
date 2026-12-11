// Package model 放调度共用的类型与错误。
package model

import "errors"

var (
	ErrBadOption = errors.New("参数非法")
	ErrFull      = errors.New("容量不足")
	ErrNotFound  = errors.New("不存在")
	ErrConflict  = errors.New("冲突")
	ErrStuck     = errors.New("疑似卡死")
)
