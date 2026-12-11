package mountns

// Container 是一个容器的挂载命名空间：持有自己的挂载表。
//
// 一次 Start 对应容器启动时按规格挂载；Restart 对应容器反复重启——
// 先 Reset 清空旧挂载表再用同一规格重新启动。表是 Container 的实例字段，
// 没有任何包级全局挂载状态，因此重启 N 次后表条目数仍恰好等于当前规格，
// 不会随重启次数膨胀。
type Container struct {
	ID    string
	Table *Table
	// Restarts 记录已经发生的重启次数（首次 Start 不计入）。
	Restarts int
}

// NewContainer 创建一个带空挂载表的容器。
func NewContainer(id string) *Container {
	return &Container{ID: id, Table: New()}
}

// Start 执行容器启动挂载：逐条登记规格，重复目标被拒绝并进入 Report。
// 它与直接调用 Table.MountAll 走同一实现，是“并发启动/单条挂载”对账的容器端点。
func (c *Container) Start(spec []Mount) Report {
	return c.Table.MountAll(spec)
}

// StartConcurrent 以并发方式执行容器启动挂载，路由到同一个 Table.Mount 原语。
func (c *Container) StartConcurrent(spec []Mount, workers int) Report {
	return c.Table.MountConcurrent(spec, workers)
}

// Restart 模拟容器重启：丢弃当前挂载表内容并按同一规格重新启动。
// 返回本次启动的登记报告；Restarts 加一。
func (c *Container) Restart(spec []Mount) Report {
	c.Table.Reset()
	c.Restarts++
	return c.Table.MountAll(spec)
}

// RestartFresh 模拟更彻底的重启：用一张全新的挂载表替换旧表（旧表可被 GC），
// 再启动。用于验证“重建表”口径下同样不膨胀。
func (c *Container) RestartFresh(spec []Mount) Report {
	c.Table = New()
	c.Restarts++
	return c.Table.MountAll(spec)
}
