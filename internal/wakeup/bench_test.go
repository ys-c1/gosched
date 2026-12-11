package wakeup

import "testing"

// 注意：本包用确定性成本模型（模拟微秒）验收，墙上时间不是口径。
// 这两个基准只证明两件事：优化路径唤醒零分配（环形预分配），
// 以及在真实 Go 运行时里并发唤醒不 panic、不死锁。

// BenchmarkLegacyWake 旧路径：全局单锁队列，所有唤醒争同一把锁。
func BenchmarkLegacyWake(b *testing.B) {
	l := &LegacyEngine{}
	b.RunParallel(func(pb *testing.PB) {
		id := 0
		for pb.Next() {
			if _, err := l.Wake(Task{ID: id}); err != nil {
				b.Fatal(err)
			}
			id++
		}
	})
}

// BenchmarkOptimizedWake 优化路径：每 CPU 分片环形 + 短临界区 + 背压。
func BenchmarkOptimizedWake(b *testing.B) {
	e := NewEngine(8, 4096)
	done := make(chan struct{})
	// 每个分片一个消费者，保证压测期间环形不被打满、背压不触发。
	for cpu := 0; cpu < e.cpus; cpu++ {
		go func(cpu int) {
			s := e.shards[cpu]
			for {
				if _, ok := s.TryPop(); ok {
					continue
				}
				select {
				case <-done:
					return
				default:
				}
			}
		}(cpu)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := 0
		for pb.Next() {
			if _, err := e.Wake(Task{ID: id, CPU: -1}); err != nil {
				b.Fatal(err)
			}
			id++
		}
	})
	b.StopTimer()
	close(done)
}
