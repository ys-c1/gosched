package pressure

import "testing"

func badStat(free, in, out int) Stat {
	return Stat{FreeMB: free, SwapInPS: in, SwapOutPS: out}
}

func TestIsPressureBoundary(t *testing.T) {
	c := DefaultConfig()

	// 题面场景：空闲 100MB、换入 200、换出 300，必须判压力。
	if !IsPressure(badStat(100, 200, 300), c) {
		t.Fatal("题面场景应判压力，这正是旧 swap.Pressure 链路的漏报场景")
	}

	// 空闲等于阈值：<= 语义，仍算紧张；但换页不超限时不误报。
	if !IsPressure(badStat(c.LowFreeMB, 0, c.SwapLimitPS+1), c) {
		t.Fatal("空闲等于阈值且换页超限应判压力")
	}
	if IsPressure(badStat(c.LowFreeMB, c.SwapLimitPS, c.SwapLimitPS), c) {
		t.Fatal("换页等于阈值（不超限）不应判压力")
	}
	if IsPressure(badStat(c.LowFreeMB+1, 0, c.SwapLimitPS+1), c) {
		t.Fatal("空闲高于阈值不应判压力")
	}
	// 仅换页活跃但空闲充足：不报。
	if IsPressure(badStat(1000, 500, 500), c) {
		t.Fatal("空闲充足时换页活跃也不应报")
	}
	// 仅空闲低但无换页：不报。
	if IsPressure(badStat(50, 0, 0), c) {
		t.Fatal("无换页活动不应报")
	}
	// 非法配置不产生判定。
	if IsPressure(badStat(0, 999, 999), Config{}) {
		t.Fatal("非法配置应返回 false")
	}
}

func TestDetectWithinFiveSeconds(t *testing.T) {
	m := New(DefaultConfig()) // 1 秒一样本，5 样本确认
	hot := Stat{AtMs: 1000, FreeMB: 100, SwapInPS: 200, SwapOutPS: 300}

	for i := 1; i <= 4; i++ {
		hot.AtMs = int64(i) * 1000
		if m.Observe(hot) {
			t.Fatalf("第 %d 个样本不应提前确认", i)
		}
		if m.Pending() != 0 {
			t.Fatal("未确认前不应产生告警")
		}
	}
	hot.AtMs = 5000
	if !m.Observe(hot) {
		t.Fatal("第 5 秒必须检出压力")
	}
	if e, ok := m.Pop(); !ok || e.FreeMB != 100 || e.SwapOutPS != 300 {
		t.Fatalf("确认即应产出告警：%+v %v", e, ok)
	}
	if !m.Alarmed() {
		t.Fatal("确认后应处于告警态")
	}
}

func TestRecoveryClearsAlarm(t *testing.T) {
	m := New(DefaultConfig())
	hot := badStat(100, 200, 300)
	cool := badStat(500, 0, 0)
	for i := 0; i < 5; i++ {
		m.Observe(hot)
	}
	if !m.Alarmed() {
		t.Fatal("应已告警")
	}
	m.Observe(cool)
	if m.Alarmed() || m.Strike() != 0 {
		t.Fatal("压力样本被打断应解除告警并清零计数")
	}
	// 再次压力需重新攒满确认数，避免抖动立刻复报。
	for i := 0; i < 4; i++ {
		if m.Observe(hot) {
			t.Fatal("解除后不应立刻复报")
		}
	}
	if !m.Observe(hot) {
		t.Fatal("重新连续 5 个压力样本应再次确认")
	}
}

func TestNoEventsLostDuringSwapStorm(t *testing.T) {
	depth := 8
	m := New(Config{
		LowFreeMB:   200,
		SwapLimitPS: 50,
		Window:      5,
		Confirm:     5,
		QueueDepth:  depth,
	})
	hot := badStat(100, 200, 300)

	// 先确认，再持续灌入 50 个高压样本（换页高峰持续 50 秒）。
	const storm = 50
	for i := 0; i < 4; i++ {
		m.Observe(hot)
	}
	for i := 0; i < storm; i++ {
		m.Observe(hot)
	}
	if m.Emitted() != storm {
		t.Fatalf("应产生 %d 条告警，实际 %d", storm, m.Emitted())
	}

	// 队列容量只有 8，但事件不能丢：消费并还原合并计数。
	got := 0
	merged := 0
	for {
		e, ok := m.Pop()
		if !ok {
			break
		}
		got++
		merged += e.Merged
	}
	if got != depth {
		t.Fatalf("队列应保留 %d 条代表事件，实际 %d", depth, got)
	}
	if got+merged != storm {
		t.Fatalf("事件总数对不上：独立 %d + 合并 %d != %d", got, merged, storm)
	}
	if m.Pending() != 0 {
		t.Fatal("消费后队列应为空")
	}
}

func TestWindowOrdering(t *testing.T) {
	m := New(Config{LowFreeMB: 200, SwapLimitPS: 50, Window: 3, Confirm: 3, QueueDepth: 4})
	for i := 1; i <= 5; i++ {
		m.Observe(Stat{AtMs: int64(i * 1000), FreeMB: 500})
	}
	w := m.Window()
	if len(w) != 3 || w[0].AtMs != 3000 || w[2].AtMs != 5000 {
		t.Fatalf("窗口应保留最近 3 个样本且按时间排序：%+v", w)
	}
}

func TestNewFallsBackToDefaults(t *testing.T) {
	m := New(Config{})
	if m.cfg.Window != DefaultWindow || m.cfg.Confirm != DefaultConfirm ||
		m.cfg.QueueDepth != DefaultQueueDepth || m.cfg.LowFreeMB != DefaultLowFreeMB {
		t.Fatalf("非法配置应回退默认值：%+v", m.cfg)
	}
	// Confirm 大于 Window 时收敛到 Window。
	m2 := New(Config{LowFreeMB: 200, SwapLimitPS: 50, Window: 4, Confirm: 9, QueueDepth: 4})
	if m2.cfg.Confirm != 4 {
		t.Fatalf("Confirm 应收敛到 Window：%d", m2.cfg.Confirm)
	}
}
