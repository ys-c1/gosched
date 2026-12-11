// Package hotplug 做 CPU 热插拔迁移检查。
package hotplug

// Plan 返回需迁移的任务数：被下线核上的任务。
type CPU struct {
	ID     int
	Online bool
	Tasks  int
}

// Migrate 返回下线核上的任务总数。
func Migrate(cs []CPU) int {
	n := 0
	for _, c := range cs {
		if !c.Online {
			n += c.Tasks
		}
	}
	return n
}

// Safe 判断是否有在线核能接收迁移。
func Safe(cs []CPU) bool {
	for _, c := range cs {
		if c.Online {
			return true
		}
	}
	return false
}
