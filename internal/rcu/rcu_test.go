package rcu

import (
	"sync"
	"testing"
	"time"
)

func TestRcu(t *testing.T) {
	if Grace(10, 2) != 12 {
		t.Fatalf("宽限期应为 12：%d", Grace(10, 2))
	}
	if !Backlog(5000, 1000, false) {
		t.Fatal("积压且未推进应判积压")
	}
	if Backlog(500, 1000, false) {
		t.Fatal("未超阈值不应判积压")
	}
	if Throughput(2000, 1000) != 2000 {
		t.Fatalf("吞吐应为 2000：%v", Throughput(2000, 1000))
	}
	if Throughput(0, 100) != 0 || Throughput(10, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}

// 故障基线是积压 5000、宽限期从 10ms 涨到 2s、回收推迟 8s；
// 控制器需在同样的突发与高频释放下让四项验收同时成立。
func TestAcceptance(t *testing.T) {
	c := NewController(Config{})
	c.Release(5000) // 事故同款突发
	for i := 0; i < 100; i++ {
		c.Release(200) // 每拍 200 个的高频释放
		c.Tick()
	}
	for i := 0; i < 10 && c.Pending() > 0; i++ {
		c.Tick()
	}
	r := c.Report()
	if !r.Accept(DefThreshold, DefGraceMs, DefReclaimMs, DefMaxMemMB) {
		t.Fatalf("四项验收应同时成立：%+v", r)
	}
	if !c.Balance() {
		t.Fatal("释放与回收两端应对得上")
	}
	if c.Pending() != 0 {
		t.Fatalf("停止释放后应排空：%d", c.Pending())
	}
	if c.Released() != c.Reclaimed() {
		t.Fatalf("排空后两端应相等：释放 %d 回收 %d", c.Released(), c.Reclaimed())
	}
}

// 积压恰好等于阈值不算积压，两端行为都要对得上。
func TestThresholdBoundary(t *testing.T) {
	c := NewController(Config{})
	c.Release(DefThreshold)
	if c.Pending() != DefThreshold {
		t.Fatalf("等于阈值应全部待处理：%d", c.Pending())
	}
	if c.Reclaimed() != 0 {
		t.Fatal("等于阈值不应触发回收")
	}
	if Backlog(DefThreshold, DefThreshold, false) {
		t.Fatal("等于阈值不应判积压")
	}
	c.Release(1) // 超过阈值 1 个
	if c.Pending() != DefThreshold {
		t.Fatalf("超出后应压回阈值：%d", c.Pending())
	}
	if c.Reclaimed() != 1 {
		t.Fatalf("应回收最老的 1 个：%d", c.Reclaimed())
	}
	if !Backlog(DefThreshold+1, DefThreshold, false) {
		t.Fatal("超过阈值应判积压")
	}
	if !c.Balance() {
		t.Fatal("账目两端应对得上")
	}
}

// 并发释放不丢不重，账目始终对得上。
func TestConcurrentRelease(t *testing.T) {
	c := NewController(Config{})
	stop := make(chan struct{})
	var ticker sync.WaitGroup
	ticker.Add(1)
	go func() {
		defer ticker.Done()
		for {
			select {
			case <-stop:
				return
			default:
				c.Tick()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1250; i++ {
				c.Release(1)
			}
		}()
	}
	wg.Wait()
	close(stop)
	ticker.Wait()
	if !c.Balance() {
		t.Fatalf("并发释放两端应对得上：释放 %d 回收 %d 待处理 %d",
			c.Released(), c.Reclaimed(), c.Pending())
	}
	for c.Pending() > 0 {
		c.Tick()
	}
	if c.Released() != c.Reclaimed() {
		t.Fatalf("排空后两端应相等：释放 %d 回收 %d", c.Released(), c.Reclaimed())
	}
	if r := c.Report(); !r.Accept(DefThreshold, DefGraceMs, DefReclaimMs, DefMaxMemMB) {
		t.Fatalf("并发释放下四项验收应同时成立：%+v", r)
	}
}

// 长时间高频释放下积压不反弹：每一拍都不超阈值。
func TestNoReboundLongRun(t *testing.T) {
	c := NewController(Config{})
	for i := 0; i < 5000; i++ {
		c.Release(200)
		c.Tick()
		if c.Pending() > DefThreshold {
			t.Fatalf("第 %d 拍积压反弹：%d", i, c.Pending())
		}
	}
	for i := 0; i < 10; i++ {
		c.Tick()
	}
	if c.Pending() != 0 {
		t.Fatalf("停止释放后应排空：%d", c.Pending())
	}
	r := c.Report()
	if !r.Accept(DefThreshold, DefGraceMs, DefReclaimMs, DefMaxMemMB) {
		t.Fatalf("长期运行四项验收应同时成立：%+v", r)
	}
	if !c.Balance() {
		t.Fatal("长期运行账目两端应对得上")
	}
}

// 阈值本身会撑爆内存上限时应被钳制，内存永不越界。
func TestMemoryCapClamp(t *testing.T) {
	c := NewController(Config{CbBytes: 64 * 1024}) // 1000 个将占 64MB
	c.Release(5000)
	r := c.Report()
	if r.MaxPending > 512 {
		t.Fatalf("钳制后积压不应超 512：%d", r.MaxPending)
	}
	if r.MaxMemMB > DefMaxMemMB {
		t.Fatalf("内存不应超 32MB：%d", r.MaxMemMB)
	}
	if !c.Balance() {
		t.Fatal("钳制后账目两端应对得上")
	}
}

// 事故基线的指标不应通过验收。
func TestAcceptRejectsIncident(t *testing.T) {
	bad := Report{MaxPending: 5000, MaxGraceMs: 2000, MaxReclaimMs: 8000, MaxMemMB: 80}
	if bad.Accept(DefThreshold, DefGraceMs, DefReclaimMs, DefMaxMemMB) {
		t.Fatal("故障基线不应通过验收")
	}
}
