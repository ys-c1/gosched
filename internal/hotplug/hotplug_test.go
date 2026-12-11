package hotplug

import (
	"sync"
	"testing"

	"gosched/internal/model"
)

// 保留原有简单计数语义。
func TestHotplug(t *testing.T) {
	cs := []CPU{{ID: 0, Online: true, Tasks: 5}, {ID: 1, Tasks: 3}}
	if Migrate(cs) != 3 {
		t.Fatalf("需迁移应为 3：%d", Migrate(cs))
	}
	if !Safe(cs) {
		t.Fatal("有在线核应判安全")
	}
	if Safe([]CPU{{ID: 0, Tasks: 1}}) {
		t.Fatal("全部下线应判不安全")
	}
}

// 题目场景：下线一个核，5 个任务其中 3 个卡 D 态，要求全迁走、零卡死、
// 1 秒内完成、内存不超 16MB。
func TestOfflineDrainsAllTasks(t *testing.T) {
	c := NewCoordinator(4)
	for i := 0; i < 2; i++ {
		if err := c.AddTask(Task{ID: i + 1, CPU: 1, State: StateRunnable}); err != nil {
			t.Fatalf("登记就绪任务失败：%v", err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := c.AddTask(Task{ID: i + 10, CPU: 1, State: StateD}); err != nil {
			t.Fatalf("登记 D 态任务失败：%v", err)
		}
	}

	const waitMs = 200 // 受限等待窗口，落在 1 秒预算内
	res, err := c.Offline(1, waitMs)
	if err != nil {
		t.Fatalf("下线失败：%v", err)
	}

	// 迁移率 100%：5 个全走，无残留。
	if res.Migrated != 5 || res.Pending != 0 {
		t.Fatalf("应迁走 5 个且无残留：%+v", res)
	}
	// 零卡死：3 个 D 态经强制迁移兜底。
	if res.Forced != 3 {
		t.Fatalf("3 个 D 态应被强制迁移：%+v", res)
	}
	for _, tsk := range c.tasks {
		if tsk.CPU == 1 {
			t.Fatalf("任务 %d 仍留在已下线核", tsk.ID)
		}
		if tsk.State == StateD {
			t.Fatalf("任务 %d 仍为 D 态，构成卡死", tsk.ID)
		}
	}
	// 下线 1 秒内。
	if res.ElapsedMs > 1000 {
		t.Fatalf("下线耗时 %dms 超过 1 秒", res.ElapsedMs)
	}
	// 核确实离线。
	if c.OnlineCount() != 3 {
		t.Fatalf("应剩 3 个在线核：%d", c.OnlineCount())
	}
	// 四项验收同时成立。
	if !Accept(res, 1000, 16, c.Stats().PeakFlight) {
		t.Fatalf("四项验收未同时通过：%+v", res)
	}
}

// 没有 D 态任务时，等待窗口仍计入耗时（等待是下线流程的固定阶段）。
func TestOfflineNoStuck(t *testing.T) {
	c := NewCoordinator(2)
	for i := 0; i < 5; i++ {
		_ = c.AddTask(Task{ID: i, CPU: 0, State: StateRunning})
	}
	res, err := c.Offline(0, 200)
	if err != nil {
		t.Fatalf("下线失败：%v", err)
	}
	if res.Migrated != 5 || res.Forced != 0 || res.Pending != 0 {
		t.Fatalf("5 个就绪任务应全部普通迁移：%+v", res)
	}
	if res.ElapsedMs != 200 {
		t.Fatalf("耗时应等于等待窗口 200ms：%d", res.ElapsedMs)
	}
}

// 边界一：只剩单核时拒绝下线。
func TestOfflineLastCPURejected(t *testing.T) {
	c := NewCoordinator(1)
	_ = c.AddTask(Task{ID: 1, CPU: 0})
	if _, err := c.Offline(0, 100); err != model.ErrNotFound {
		t.Fatalf("下线最后一个核应返回 ErrNotFound：%v", err)
	}
	if c.OnlineCount() != 1 {
		t.Fatal("最后一个核必须保持在线")
	}
	if c.TaskCount() != 1 {
		t.Fatal("拒绝下线时任务不得丢失")
	}
}

// 边界二：并发下线必须串行化，无数据竞争、无任务丢失。
func TestConcurrentOfflineSerializes(t *testing.T) {
	c := NewCoordinator(4)
	for i := 0; i < 8; i++ {
		_ = c.AddTask(Task{ID: i, CPU: i % 4, State: StateRunnable})
	}

	// 不同核并发：互斥锁使两次 Offline 严格串行，两次都成功。
	var wg sync.WaitGroup
	results := make([]error, 2)
	for i, cpu := range []int{0, 1} {
		wg.Add(1)
		go func(idx, cpu int) {
			defer wg.Done()
			_, results[idx] = c.Offline(cpu, 50)
		}(i, cpu)
	}
	wg.Wait()
	for i, err := range results {
		if err != nil {
			t.Fatalf("下线核 %d 失败：%v", i, err)
		}
	}
	if c.OnlineCount() != 2 {
		t.Fatalf("应剩 2 个在线核：%d", c.OnlineCount())
	}
	if c.TaskCount() != 8 {
		t.Fatalf("并发下线后任务数应为 8：%d", c.TaskCount())
	}

	// 同一核并发：先到成功，后到拿 ErrConflict。
	var e1, e2 error
	var wg2 sync.WaitGroup
	wg2.Add(2)
	go func() { defer wg2.Done(); _, e1 = c.Offline(2, 10) }()
	go func() { defer wg2.Done(); _, e2 = c.Offline(2, 10) }()
	wg2.Wait()
	if (e1 != nil) == (e2 != nil) {
		t.Fatalf("同核并发应一成一冲突，得到 %v / %v", e1, e2)
	}
	if e1 != model.ErrConflict && e2 != model.ErrConflict {
		t.Fatal("败者应返回 ErrConflict")
	}
	if c.TaskCount() != 8 {
		t.Fatal("冲突失败不得丢失任务")
	}
}

// 反复上下线不丢任务：任务总数恒定，且每次都落在在线核上。
func TestRepeatedHotplugNoTaskLoss(t *testing.T) {
	const ntasks = 10
	c := NewCoordinator(4)
	for i := 0; i < ntasks; i++ {
		_ = c.AddTask(Task{ID: i, CPU: i % 4, State: StateRunnable})
	}

	for round := 0; round < 20; round++ {
		cpu := round % 3 // 核 0..2 反复上下线，核 3 始终在线兜底
		if c.OnlineCount() > 1 {
			res, err := c.Offline(cpu, 10)
			if err != nil {
				t.Fatalf("第 %d 轮下线核 %d 失败：%v", round, cpu, err)
			}
			if res.Pending != 0 {
				t.Fatalf("第 %d 轮有任务残留：%+v", round, res)
			}
		}
		if err := c.Online(cpu); err != nil {
			t.Fatalf("第 %d 轮上线核 %d 失败：%v", round, cpu, err)
		}

		// 每轮核对：任务不丢、全部位于在线核。
		if c.TaskCount() != ntasks {
			t.Fatalf("第 %d 轮后任务数变为 %d", round, c.TaskCount())
		}
		c.mu.Lock()
		for _, tsk := range c.tasks {
			if !c.online[tsk.CPU] {
				t.Fatalf("第 %d 轮任务 %d 落在离线核 %d", round, tsk.ID, tsk.CPU)
			}
		}
		c.mu.Unlock()
	}

	st := c.Stats()
	if st.Offlines != 20 || st.Onlines != 20 {
		t.Fatalf("上下线次数应为各 20：%+v", st)
	}
	if c.TaskCount() != ntasks {
		t.Fatalf("最终任务数应为 %d：%d", ntasks, c.TaskCount())
	}
}

// D 态任务在等待窗口内唤醒时应走普通迁移，不记强制迁移。
func TestDWakeupDuringWindow(t *testing.T) {
	c := NewCoordinator(2)
	_ = c.AddTask(Task{ID: 1, CPU: 0, State: StateD})

	// 模拟任务在等待窗口内被 IO 完成唤醒。
	c.mu.Lock()
	c.tasks[1].State = StateRunnable
	c.mu.Unlock()

	// 用 waitMs=0 复现：唤醒后的任务在第一阶段即被普通迁走，
	// 第三阶段的 stuck 列表为空。
	res, err := c.Offline(0, 0)
	if err != nil {
		t.Fatalf("下线失败：%v", err)
	}
	if res.Forced != 0 || res.Migrated != 1 {
		t.Fatalf("唤醒后应普通迁移、无强制迁移：%+v", res)
	}
}

// 内存预算：批量迁移记账不得超过 16MB（每任务 64KB，上限 256 个）。
func TestMemoryBudget(t *testing.T) {
	// 300 个任务超出 256 个名额，整批拒绝且任务不丢、核保持在线。
	c := NewCoordinator(2)
	for i := 0; i < 300; i++ {
		_ = c.AddTask(Task{ID: i, CPU: 0, State: StateRunnable})
	}
	_, err := c.Offline(0, 0)
	if err != model.ErrFull {
		t.Fatalf("超出 16MB 预算应返回 ErrFull：%v", err)
	}
	if c.TaskCount() != 300 {
		t.Fatalf("预算拒绝不得丢任务：%d", c.TaskCount())
	}
	if c.OnlineCount() != 2 {
		t.Fatal("预算拒绝时核应保持在线")
	}

	// 恰在边界 256 个：预算内，验收通过。
	c2 := NewCoordinator(2)
	for i := 0; i < 256; i++ {
		_ = c2.AddTask(Task{ID: i, CPU: 0, State: StateRunnable})
	}
	res, err := c2.Offline(0, 0)
	if err != nil {
		t.Fatalf("预算内下线应成功：%v", err)
	}
	if !Accept(res, 1000, 16, c2.Stats().PeakFlight) {
		t.Fatalf("256 个在途迁移恰在 16MB 边界内，应验收通过：%+v", res)
	}
	if Accept(res, 1000, 16, 257) {
		t.Fatal("257 个在途迁移超出 16MB，应验收失败")
	}
}

// 重复下线同一核、上线在线核等非法操作返回明确错误。
func TestInvalidTransitions(t *testing.T) {
	c := NewCoordinator(3)
	if _, err := c.Offline(9, 0); err != model.ErrBadOption {
		t.Fatalf("非法核号应返回 ErrBadOption：%v", err)
	}
	if _, err := c.Offline(0, 0); err != nil {
		t.Fatalf("首次下线失败：%v", err)
	}
	if _, err := c.Offline(0, 0); err != model.ErrConflict {
		t.Fatalf("重复下线应返回 ErrConflict：%v", err)
	}
	if err := c.Online(1); err != model.ErrConflict {
		t.Fatalf("上线在线核应返回 ErrConflict：%v", err)
	}
	if err := c.Online(9); err != model.ErrBadOption {
		t.Fatalf("非法核号上线应返回 ErrBadOption：%v", err)
	}
}
