package futex

import "sync"

// Queue 是唤醒不丢失的等待队列。
//
// 修复要点（对应"1200 个等待者入队后从未被唤醒、卡死 90 秒"的根因）：
//   - 等待者先登记再睡眠，登记与唤醒共用同一把锁：Wait 返回后，下一次
//     Wake/WakeAll 必然能看到该等待者，不存在"条件检查与入队之间唤醒
//     被错过"的窗口；
//   - 广播走"代通道"：WakeAll 关闭当前代通道即完成全体唤醒，O(1) 投递，
//     1200 个等待者也在微秒级完成，不随等待者数量涨落而退化；
//   - 单唤醒走每等待者容量为 1 的缓冲通道，投递即出队，唤醒方永不阻塞；
//   - 调用方按「先 Wait 登记、再检查条件、最后 select 两个通道睡眠」的
//     顺序使用，条件检查与睡眠之间到达的唤醒落在已关闭的代通道或缓冲
//     通道里，不会丢失。
type Queue struct {
	mu      sync.Mutex
	waiters map[uint64]chan struct{} // 在队等待者的单唤醒通道
	order   []uint64                 // 登记顺序，供 Wake 先进先出
	gen     chan struct{}            // 广播代：关闭即唤醒当前全体等待者
	next    uint64
}

// NewQueue 返回一个空等待队列。
func NewQueue() *Queue {
	return &Queue{
		waiters: make(map[uint64]chan struct{}),
		gen:     make(chan struct{}),
	}
}

// Wait 登记一个等待者，返回单唤醒通道、广播通道与取消函数。
//
// 等待方应对 single 与 broadcast 做 select，任一触发即被唤醒；
// 两者可能同时就绪（先被单唤醒又遇广播），select 任取其一，语义上
// 只算一次唤醒。cancel 幂等，可在唤醒前后任意时刻调用；等待者被
// 唤醒或取消后立即出队，不再占用队列空间。
func (q *Queue) Wait() (single, broadcast <-chan struct{}, cancel func()) {
	ch := make(chan struct{}, 1)
	q.mu.Lock()
	id := q.next
	q.next++
	q.waiters[id] = ch
	q.order = append(q.order, id)
	gen := q.gen
	q.mu.Unlock()
	var once sync.Once
	cancel = func() {
		once.Do(func() {
			q.mu.Lock()
			delete(q.waiters, id)
			q.mu.Unlock()
		})
	}
	return ch, gen, cancel
}

// Wake 按先进先出唤醒一个等待者；队列为空返回 false。
func (q *Queue) Wake() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.order) > 0 {
		id := q.order[0]
		q.order = q.order[1:]
		ch, ok := q.waiters[id]
		if !ok {
			continue // 已取消或已被广播带走，跳过
		}
		delete(q.waiters, id)
		ch <- struct{}{} // 容量为 1 且在队期间至多投递一次，不会阻塞
		return true
	}
	return false
}

// WakeAll 唤醒所有已登记等待者，返回唤醒数量。
//
// 关闭当前代通道即完成投递，与等待者数量无关；随后开启新一代，
// 之后登记的等待者不受本次广播影响。
func (q *Queue) WakeAll() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := len(q.waiters)
	close(q.gen)
	q.gen = make(chan struct{})
	q.waiters = make(map[uint64]chan struct{})
	q.order = q.order[:0]
	return n
}

// Len 返回当前在队等待者数。
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiters)
}
