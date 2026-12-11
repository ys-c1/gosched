package futex

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// stuckTimeout 是「零卡死」的看门狗：任何等待者超过该时间未收到
// 唤醒即判失败。原故障中等待者卡死 90 秒才被外部超时强杀，这里
// 用远小于它的阈值把卡死在测试内暴露出来。
const stuckTimeout = 5 * time.Second

// wakeBudget 是「唤醒 100 微秒内」的验收阈值。
const wakeBudget = 100 * time.Microsecond

// reg 记录一个已登记等待者的两个唤醒通道。
type reg struct {
	single    <-chan struct{}
	broadcast <-chan struct{}
}

// 并发等待端：1200 个等待者全部入队后一次广播，必须零丢失、零卡死。
func TestQueueConcurrentNoLostWakeup(t *testing.T) {
	const n = 1200
	q := NewQueue()
	ws := make([]Waiter, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		single, broadcast, _ := q.Wait() // 先登记再睡眠：登记返回后唤醒必达
		ws[i] = Waiter{ID: i, Enqueued: true}
		go func() {
			defer wg.Done()
			select {
			case <-single:
				ws[i].Woken = true
			case <-broadcast:
				ws[i].Woken = true
			case <-time.After(stuckTimeout):
				t.Errorf("等待者 %d 卡死，%v 未收到唤醒", i, stuckTimeout)
			}
		}()
	}
	if got := q.Len(); got != n {
		t.Fatalf("入队后等待者数应为 %d：%d", n, got)
	}
	if woke := q.WakeAll(); woke != n {
		t.Fatalf("WakeAll 应唤醒 %d 个：%d", n, woke)
	}
	wg.Wait()
	if lost := Lost(ws); lost != 0 {
		t.Fatalf("丢失唤醒 %d 个", lost)
	}
	if Orphan(ws) {
		t.Fatal("不应出现入队失败未唤醒的孤儿")
	}
	if got := q.Len(); got != 0 {
		t.Fatalf("广播后队列应排空，剩余 %d", got)
	}
}

// 单等待者端：登记、唤醒、取消、空队列的边界行为。
func TestQueueSingleWaiter(t *testing.T) {
	q := NewQueue()
	if q.Wake() {
		t.Fatal("空队列 Wake 应返回 false")
	}
	if n := q.WakeAll(); n != 0 {
		t.Fatalf("空队列 WakeAll 应返回 0：%d", n)
	}

	single, _, cancel := q.Wait()
	if q.Len() != 1 {
		t.Fatalf("登记后队列长度应为 1：%d", q.Len())
	}
	if !q.Wake() {
		t.Fatal("有等待者时 Wake 应返回 true")
	}
	select {
	case <-single:
	case <-time.After(stuckTimeout):
		t.Fatal("单等待者卡死，未收到唤醒")
	}
	cancel() // 唤醒后再取消必须是安全的无操作
	cancel() // 取消幂等
	if q.Len() != 0 {
		t.Fatalf("唤醒后队列应为空：%d", q.Len())
	}

	// 取消路径：登记后取消的等待者不得再收到信号，也不得卡住唤醒方。
	single2, _, cancel2 := q.Wait()
	cancel2()
	if q.Len() != 0 {
		t.Fatalf("取消后队列应为空：%d", q.Len())
	}
	if q.Wake() {
		t.Fatal("等待者已取消，Wake 应返回 false")
	}
	select {
	case <-single2:
		t.Fatal("已取消的等待者不应收到信号")
	default:
	}
}

// 唤醒延迟：单等待者端到端（Wake 调用到等待者观察到信号）100µs 内；
// 1200 个等待者的广播投递本身 100µs 内。
func TestQueueWakeLatency(t *testing.T) {
	t.Run("单等待者端到端", func(t *testing.T) {
		q := NewQueue()
		single, broadcast, _ := q.Wait()
		done := make(chan time.Duration, 1)
		var start time.Time
		go func() {
			select {
			case <-single:
			case <-broadcast:
			}
			done <- time.Since(start) // start 的写入先于 Wake 中的通道投递，happens-before 成立
		}()
		time.Sleep(10 * time.Millisecond) // 确保等待者已阻塞在通道上
		start = time.Now()
		if !q.Wake() {
			t.Fatal("应唤醒等待者")
		}
		select {
		case d := <-done:
			if d > wakeBudget {
				t.Fatalf("端到端唤醒延迟 %v 超过 %v", d, wakeBudget)
			}
			t.Logf("单等待者端到端唤醒延迟 %v", d)
		case <-time.After(stuckTimeout):
			t.Fatal("单等待者卡死")
		}
	})

	t.Run("并发广播投递", func(t *testing.T) {
		const n = 1200
		var worst time.Duration
		for round := 0; round < 5; round++ {
			q := NewQueue()
			regs := make([]reg, n)
			for i := range regs {
				regs[i].single, regs[i].broadcast, _ = q.Wait()
			}
			runtime.GC()
			start := time.Now()
			if got := q.WakeAll(); got != n {
				t.Fatalf("第 %d 轮：应唤醒 %d，实际 %d", round, n, got)
			}
			d := time.Since(start)
			if d > worst {
				worst = d
			}
			if d > wakeBudget {
				t.Fatalf("第 %d 轮：%d 个等待者投递耗时 %v 超过 %v", round, n, d, wakeBudget)
			}
			for i, r := range regs {
				select {
				case <-r.broadcast:
				default:
					t.Fatalf("第 %d 轮：等待者 %d 未收到广播", round, i)
				}
			}
		}
		t.Logf("1200 等待者广播投递最差耗时 %v", worst)
	})
}

// 内存上限：1200 个等待者在队时堆增长不超过 8MB，唤醒后不滞留。
func TestQueueMemoryBound(t *testing.T) {
	const n = 1200
	q := NewQueue()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	cancels := make([]func(), 0, n)
	for i := 0; i < n; i++ {
		_, _, cancel := q.Wait()
		cancels = append(cancels, cancel)
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var growth uint64
	if after.HeapAlloc > before.HeapAlloc {
		growth = after.HeapAlloc - before.HeapAlloc
	}
	const limit = 8 << 20
	if growth > limit {
		t.Fatalf("%d 个等待者堆增长 %d 字节，超过 8MB 上限", n, growth)
	}
	t.Logf("%d 个等待者在队堆增长 %d 字节（上限 %d）", n, growth, limit)

	if woke := q.WakeAll(); woke != n {
		t.Fatalf("应唤醒 %d：%d", n, woke)
	}
	for _, cancel := range cancels {
		cancel()
	}
	runtime.KeepAlive(cancels)
	if q.Len() != 0 {
		t.Fatalf("唤醒并取消后队列应排空：%d", q.Len())
	}
}

// 等待者数量轮番涨落时不复发：不同规模的入队→广播循环，
// 每轮都必须零丢失、零卡死、队列排空。
func TestQueueFluctuatingWaiterCounts(t *testing.T) {
	counts := []int{1, 7, 64, 300, 1200, 3, 800, 1200, 17, 1}
	q := NewQueue()
	for round, n := range counts {
		ws := make([]Waiter, n)
		var wg sync.WaitGroup
		wg.Add(n)
		for i := 0; i < n; i++ {
			i := i
			single, broadcast, _ := q.Wait()
			ws[i] = Waiter{ID: i, Enqueued: true}
			go func() {
				defer wg.Done()
				select {
				case <-single:
					ws[i].Woken = true
				case <-broadcast:
					ws[i].Woken = true
				case <-time.After(stuckTimeout):
					t.Errorf("第 %d 轮：等待者 %d 卡死", round, i)
				}
			}()
		}
		if got := q.WakeAll(); got != n {
			t.Fatalf("第 %d 轮（%d 等待者）：WakeAll 实际唤醒 %d", round, n, got)
		}
		wg.Wait()
		if lost := Lost(ws); lost != 0 {
			t.Fatalf("第 %d 轮（%d 等待者）：丢失唤醒 %d 个", round, n, lost)
		}
		if got := q.Len(); got != 0 {
			t.Fatalf("第 %d 轮（%d 等待者）：队列未排空，剩余 %d", round, n, got)
		}
	}
}

// 入队与部分唤醒交错：单唤醒按先进先出，剩余等待者由后续广播兜底，
// 全程零丢失且每个等待者至多收到一次单唤醒信号。
func TestQueueInterleavedEnqueueWake(t *testing.T) {
	q := NewQueue()
	batches := []int{300, 150, 600, 75, 75} // 合计 1200
	singles := []int{100, 200, 50, 25, 0}
	var all []reg
	signaled := 0
	verified := 0
	for i, b := range batches {
		for j := 0; j < b; j++ {
			single, broadcast, _ := q.Wait()
			all = append(all, reg{single: single, broadcast: broadcast})
		}
		for j := 0; j < singles[i]; j++ {
			if !q.Wake() {
				t.Fatalf("第 %d 批：应有等待者可单唤醒", i)
			}
			signaled++
		}
		// 先进先出：本轮新单唤醒的等待者必须按登记顺序收到信号
		//（此前轮次已验证过的信号已被取走，不重复检查）。
		for k := verified; k < signaled; k++ {
			select {
			case <-all[k].single:
			default:
				t.Fatalf("第 %d 批后：第 %d 个等待者应按 FIFO 收到单唤醒", i, k)
			}
		}
		verified = signaled
		if signaled < len(all) {
			select {
			case <-all[signaled].single:
				t.Fatalf("第 %d 批后：第 %d 个等待者不应提前收到单唤醒", i, signaled)
			default:
			}
		}
	}
	if rest := q.WakeAll(); rest != len(all)-signaled {
		t.Fatalf("兜底广播应唤醒 %d，实际 %d", len(all)-signaled, rest)
	}
	for i, r := range all {
		select {
		case <-r.broadcast:
		default:
			t.Fatalf("等待者 %d 丢失广播", i)
		}
		select {
		case <-r.single:
			t.Fatalf("等待者 %d 收到重复单唤醒信号", i)
		default:
		}
	}
	if q.Len() != 0 {
		t.Fatalf("队列应排空：%d", q.Len())
	}
}

// 等待者未取走信号时唤醒方不得被卡住：信号落在缓冲通道与代通道里，
// 唤醒方投递即返回，等待者随时可取。
func TestQueueWakerNeverBlocks(t *testing.T) {
	q := NewQueue()
	const n = 1200
	for i := 0; i < n; i++ {
		q.Wait()
	}
	done := make(chan int, 1)
	go func() { done <- q.WakeAll() }()
	select {
	case got := <-done:
		if got != n {
			t.Fatalf("应唤醒 %d：%d", n, got)
		}
	case <-time.After(stuckTimeout):
		t.Fatal("等待者未取信号时唤醒方被卡住")
	}
}
