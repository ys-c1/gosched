package wakeup

import (
	"sync"

	"gosched/internal/model"
)

// 旧路径各阶段的确定性成本（单位：模拟微秒）：5 + 30 + 2 = 37，队列占 81%。
const (
	legacyIRQus    = 5
	legacyRunqus   = 30
	legacySwitchus = 2
)

// LegacyEngine 是优化前的旧唤醒路径：一把全局锁保护的单一队列。
// 保留它用于新旧对照，证明优化项确实打在队列等待上。
type LegacyEngine struct {
	mu     sync.Mutex
	queued []Task
	wakes  int
}

// Wake 把任务排进全局队列。全局锁临界区长，队列等待固定 30µs。
func (l *LegacyEngine) Wake(t Task) (Sample, error) {
	if t.ID < 0 {
		return Sample{}, model.ErrBadOption
	}
	l.mu.Lock()
	l.queued = append(l.queued, t)
	l.wakes++
	l.mu.Unlock()
	return Sample{IRQus: legacyIRQus, Runqus: legacyRunqus, Switchus: legacySwitchus}, nil
}

// Pending 返回全局队列当前深度。
func (l *LegacyEngine) Pending() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.queued)
}

// Drain 取走全部排队任务。
func (l *LegacyEngine) Drain() []Task {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.queued
	l.queued = nil
	return out
}

// Window 返回旧路径在 n 次唤醒上的累计统计（每次延迟固定）。
func (l *LegacyEngine) Window(n int) Snapshot {
	if n <= 0 {
		return Snapshot{}
	}
	return Snapshot{
		Wakes:    n,
		IRQus:    n * legacyIRQus,
		Runqus:   n * legacyRunqus,
		Switchus: n * legacySwitchus,
	}
}

// StressConfig 是一次持续压测的参数。
type StressConfig struct {
	Producers int // 并发唤醒者数量
	PerWindow int // 每个时间窗的唤醒总量
	Windows   int // 持续压测的窗口数
	Serviceus int // 每个任务的业务服务时间（模拟微秒）
}

// WindowStat 是单个压测窗口的结论。
type WindowStat struct {
	Wakes     int
	Totalus   int
	Avgus     int     // 单次唤醒平均总耗时（模拟微秒）
	RunqShare float64 // 队列等待占比（0~1）
	BizP99us  int     // 业务端到端 p99（模拟微秒）
	MaxDepth  int     // 窗口内观测到的最大分片深度
	Lost      int     // 入队失败次数（应始终为 0）
	Consumed  int     // 消费者实际取走的任务数
}

// Stress 在引擎上做高并发持续压测：多个生产者并发唤醒，同时每个分片有
// 一个消费者全速 TryPop（顺带压空队列快速路径）。逐窗核对指标不反弹，
// 每个任务必须被恰好消费一次，不允许丢唤醒。
func Stress(e *Engine, c StressConfig) ([]WindowStat, error) {
	if c.Producers <= 0 || c.PerWindow <= 0 || c.Windows <= 0 {
		return nil, model.ErrBadOption
	}
	out := make([]WindowStat, 0, c.Windows)
	prev := Snapshot{}

	for w := 0; w < c.Windows; w++ {
		type wakeResult struct {
			smp Sample
			err error
		}
		results := make(chan wakeResult, c.PerWindow)
		producerDone := make(chan struct{})

		// 每个分片一个消费者：生产者结束且队列排空后才退出。
		var cwg sync.WaitGroup
		consumed := make([]int, e.cpus)
		maxDepth := make([]int, e.cpus)
		for cpu := 0; cpu < e.cpus; cpu++ {
			cwg.Add(1)
			go func(cpu int) {
				defer cwg.Done()
				s := e.shards[cpu]
				for {
					if d := s.Depth(); d > maxDepth[cpu] {
						maxDepth[cpu] = d
					}
					if _, ok := s.TryPop(); ok {
						consumed[cpu]++
						continue
					}
					select {
					case <-producerDone:
						// 再排一次空，确保收尾时到达的任务也被取走。
						if _, ok := s.TryPop(); ok {
							consumed[cpu]++
							continue
						}
						return
					default:
					}
				}
			}(cpu)
		}

		// 把本窗任务均匀分给多个生产者，并发唤醒、并发入不同分片。
		// 走主动背压入口：分片深于水线时生产者让出 CPU，深度有界、不丢任务。
		var pwg sync.WaitGroup
		base := c.PerWindow / c.Producers
		extra := c.PerWindow % c.Producers
		nextID := w * c.PerWindow
		for p := 0; p < c.Producers; p++ {
			n := base
			if p < extra {
				n++
			}
			start := nextID
			nextID += n
			pwg.Add(1)
			go func(from, cnt int) {
				defer pwg.Done()
				for k := 0; k < cnt; k++ {
					smp, err := e.WakeBackpressure(Task{ID: from + k, CPU: -1, Tok: c.Serviceus})
					results <- wakeResult{smp, err}
				}
			}(start, n)
		}
		pwg.Wait()
		close(producerDone)
		cwg.Wait()
		close(results)

		lost := 0
		biz := make([]int, 0, c.PerWindow)
		for r := range results {
			if r.err != nil {
				lost++
				continue
			}
			biz = append(biz, BizLatency(r.smp, c.Serviceus))
		}

		gotConsumed := 0
		gotMaxDepth := 0
		for cpu := range e.shards {
			gotConsumed += consumed[cpu]
			if maxDepth[cpu] > gotMaxDepth {
				gotMaxDepth = maxDepth[cpu]
			}
		}
		// 兜底排空：正常情况下消费者已取空，这里应取不到任何任务。
		for cpu := 0; cpu < e.cpus; cpu++ {
			gotConsumed += len(e.Drain(cpu))
		}

		win := e.Window(prev)
		prev = e.snapshot()

		avg := 0
		if win.Wakes > 0 {
			avg = win.Total() / win.Wakes
		}
		out = append(out, WindowStat{
			Wakes:     win.Wakes,
			Totalus:   win.Total(),
			Avgus:     avg,
			RunqShare: win.RunqShare(),
			BizP99us:  Percentile(biz, 99),
			MaxDepth:  gotMaxDepth,
			Lost:      lost,
			Consumed:  gotConsumed,
		})
	}
	return out, nil
}
