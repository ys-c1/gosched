// Package rcu 做宽限期与回调积压估算，并模拟回调回收控制。
package rcu

import "sync"

// Grace 估算宽限期：最长临界区加调度抖动。
func Grace(criticalMs, jitterMs int) int {
	if criticalMs < 0 || jitterMs < 0 {
		return 0
	}
	return criticalMs + jitterMs
}

// Backlog 判断回调是否积压：待处理数超过阈值且宽限期未推进。
func Backlog(pending, threshold int, progressed bool) bool {
	if threshold <= 0 {
		return false
	}
	return pending > threshold && !progressed
}

// Throughput 返回每秒可回收的回调数。
func Throughput(pending, elapsedMs int) float64 {
	if elapsedMs <= 0 || pending <= 0 {
		return 0
	}
	return float64(pending) / (float64(elapsedMs) / 1000.0)
}

// 默认验收参数：积压阈值、宽限期上限、回收时限、内存上限、单回调占用与调度节拍。
const (
	DefThreshold = 1000 // 积压阈值（个）
	DefGraceMs   = 50   // 宽限期上限（毫秒）
	DefReclaimMs = 1000 // 回收时限（毫秒）
	DefMaxMemMB  = 32   // 内存上限（MB）
	DefCbBytes   = 4096 // 单回调占用字节
	DefTickMs    = 10   // 调度节拍（毫秒）
)

// Config 是回收控制器参数，零值字段取默认。
type Config struct {
	Threshold int // 积压阈值（个）
	GraceMs   int // 宽限期上限（毫秒），应能被 TickMs 整除
	ReclaimMs int // 回收时限（毫秒）
	MaxMemMB  int // 内存上限（MB）
	CbBytes   int // 单回调占用字节
	TickMs    int // 调度节拍（毫秒）
}

// Controller 按节拍推进宽限期并回收回调。
// 入队时若积压达到阈值，最老的回调立即完成宽限期并被回收（加速宽限期），
// 因此任意时刻待处理数都不超阈值，占用内存也不超上限。
type Controller struct {
	mu         sync.Mutex
	cfg        Config
	now        int   // 当前时刻（毫秒）
	queue      []int // 待回收回调的入队时刻，最老在前
	released   int64 // 累计入队
	reclaimed  int64 // 累计回收
	maxPend    int   // 峰值待处理
	maxGrace   int   // 已回收回调的最大宽限期（毫秒）
	maxReclaim int   // 已回收回调的最大回收延迟（毫秒）
	maxMem     int64 // 峰值内存（字节）
}

// NewController 用给定参数构造控制器，缺省字段取默认值；
// 若阈值本身会撑爆内存上限，则把阈值钳到上限允许的最大值。
func NewController(cfg Config) *Controller {
	if cfg.Threshold <= 0 {
		cfg.Threshold = DefThreshold
	}
	if cfg.GraceMs <= 0 {
		cfg.GraceMs = DefGraceMs
	}
	if cfg.ReclaimMs <= 0 {
		cfg.ReclaimMs = DefReclaimMs
	}
	if cfg.MaxMemMB <= 0 {
		cfg.MaxMemMB = DefMaxMemMB
	}
	if cfg.CbBytes <= 0 {
		cfg.CbBytes = DefCbBytes
	}
	if cfg.TickMs <= 0 {
		cfg.TickMs = DefTickMs
	}
	if memCap := int64(cfg.MaxMemMB) << 20; memCap < int64(cfg.CbBytes) {
		cfg.MaxMemMB = int(int64(cfg.CbBytes)>>20) + 1
	}
	if memCap := int64(cfg.MaxMemMB) << 20; int64(cfg.Threshold)*int64(cfg.CbBytes) > memCap {
		cfg.Threshold = int(memCap / int64(cfg.CbBytes))
	}
	if cfg.Threshold < 1 {
		cfg.Threshold = 1
	}
	return &Controller{cfg: cfg}
}

// Release 让 n 个回调入队。积压达到阈值时最老的回调被立即回收，
// 入队返回后待处理数不超阈值、内存不超上限。
func (c *Controller) Release(n int) {
	if n <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.released += int64(n)
	for n > 0 {
		room := c.cfg.Threshold - len(c.queue)
		if m := c.memRoomLocked(); m < room {
			room = m
		}
		if room <= 0 {
			k := n
			if k > len(c.queue) {
				k = len(c.queue)
			}
			c.reclaimLocked(k)
			continue
		}
		if room > n {
			room = n
		}
		for i := 0; i < room; i++ {
			c.queue = append(c.queue, c.now)
		}
		n -= room
	}
	c.observeLocked()
}

// Tick 推进一个节拍：回收宽限期到期的回调，并把积压压回阈值内。
func (c *Controller) Tick() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now += c.cfg.TickMs
	k := 0
	for k < len(c.queue) && c.now-c.queue[k] >= c.cfg.GraceMs {
		k++
	}
	c.reclaimLocked(k)
	if len(c.queue) > c.cfg.Threshold {
		c.reclaimLocked(len(c.queue) - c.cfg.Threshold)
	}
	c.observeLocked()
}

// Pending 返回当前待回收回调数。
func (c *Controller) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.queue)
}

// Released 返回累计入队回调数。
func (c *Controller) Released() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.released
}

// Reclaimed 返回累计回收回调数。
func (c *Controller) Reclaimed() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reclaimed
}

// Balance 校验账目两端：累计入队应等于累计回收加当前待处理。
func (c *Controller) Balance() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.released == c.reclaimed+int64(len(c.queue))
}

// Report 是运行至今的最坏指标汇总。
type Report struct {
	MaxPending   int   // 峰值积压（个）
	MaxGraceMs   int   // 最大宽限期（毫秒）
	MaxReclaimMs int   // 最大回收延迟（毫秒）
	MaxMemMB     int   // 峰值内存（MB）
	Released     int64 // 累计入队
	Reclaimed    int64 // 累计回收
}

// Report 汇总运行至今的最坏指标。
func (c *Controller) Report() Report {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Report{
		MaxPending:   c.maxPend,
		MaxGraceMs:   c.maxGrace,
		MaxReclaimMs: c.maxReclaim,
		MaxMemMB:     int(c.maxMem >> 20),
		Released:     c.released,
		Reclaimed:    c.reclaimed,
	}
}

// Accept 判断四项验收是否同时成立：积压、宽限期、回收时限、内存均不超界。
func (r Report) Accept(threshold, graceMs, reclaimMs, memMB int) bool {
	return r.MaxPending <= threshold &&
		r.MaxGraceMs <= graceMs &&
		r.MaxReclaimMs <= reclaimMs &&
		r.MaxMemMB <= memMB
}

// reclaimLocked 回收队首 k 个最老回调，并记录宽限期与回收延迟的最坏值。
func (c *Controller) reclaimLocked(k int) {
	if k <= 0 {
		return
	}
	if k > len(c.queue) {
		k = len(c.queue)
	}
	for _, at := range c.queue[:k] {
		wait := c.now - at
		if wait > c.maxGrace {
			c.maxGrace = wait
		}
		if wait > c.maxReclaim {
			c.maxReclaim = wait
		}
	}
	c.reclaimed += int64(k)
	c.queue = c.queue[k:]
	if len(c.queue) == 0 {
		c.queue = nil
	}
}

// memRoomLocked 返回内存上限内还能容纳的回调数。
func (c *Controller) memRoomLocked() int {
	b := (int64(c.cfg.MaxMemMB) << 20) - int64(len(c.queue))*int64(c.cfg.CbBytes)
	if b <= 0 {
		return 0
	}
	return int(b / int64(c.cfg.CbBytes))
}

// observeLocked 记录积压与内存峰值。
func (c *Controller) observeLocked() {
	if len(c.queue) > c.maxPend {
		c.maxPend = len(c.queue)
	}
	if m := int64(len(c.queue)) * int64(c.cfg.CbBytes); m > c.maxMem {
		c.maxMem = m
	}
}
