package pprof

import (
	"math/rand"
	"sync"
	"time"
)

// DefaultBusinessNames 是模拟业务请求的路由名集合。
var DefaultBusinessNames = []string{
	"api.gateway", "auth.token", "user.profile", "order.create",
	"inventory.query", "payment.charge", "cache.get", "db.query",
	"mq.publish", "search.index", "cart.update", "rating.submit",
}

// LoadConfig 描述一轮并发业务负载。
//
// 两种模式二选一：
//   - Duration>0：各 worker 跑到截止时间（用于覆盖多个落盘周期的窗口）；
//   - 否则每 worker 跑 RequestsPerWorker 次（用于确定性对账）。
type LoadConfig struct {
	Workers           int
	Duration          time.Duration
	RequestsPerWorker int
	Names             []string
	CostUs            int // 每次 Observe 携带的成本（微秒）
	WorkIterations    int // 每次请求模拟的业务计算量
	Seed              int64
}

// LoadResult 是负载结果：合并直方图与总请求数。
type LoadResult struct {
	Hist      *Histogram
	Requests  int64
	PerWorker []*Histogram
}

// RunBusinessLoad 启动 Workers 个 goroutine 发压，每个请求的计时区间包含
// 模拟业务处理与 Collector.Observe 剖析钩子，结束后汇总延迟直方图。
// 该函数不触碰落盘；落盘由 Manager 的周期循环或 FlushNow 并发驱动。
func RunBusinessLoad(cfg LoadConfig, col *Collector) *LoadResult {
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Names == nil {
		cfg.Names = DefaultBusinessNames
	}
	if cfg.WorkIterations < 0 {
		cfg.WorkIterations = 0
	}
	hists := make([]*Histogram, cfg.Workers)
	var wg sync.WaitGroup
	deadline := time.Now().Add(cfg.Duration)

	for w := 0; w < cfg.Workers; w++ {
		h := &Histogram{}
		hists[w] = h
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(w)*7919 + 17))
			names := cfg.Names
			i := 0
			for {
				if cfg.Duration > 0 {
					if !time.Now().Before(deadline) {
						break
					}
				} else if i >= cfg.RequestsPerWorker {
					break
				}
				start := time.Now()
				mix := simulateBusiness(rng, cfg.WorkIterations)
				col.Observe(names[i%len(names)], cfg.CostUs+int(mix%3))
				h.Record(time.Since(start))
				i++
			}
		}(w)
	}
	wg.Wait()
	return &LoadResult{Hist: MergeHistograms(hists), Requests: MergeHistogramsCount(hists), PerWorker: hists}
}

// MergeHistogramsCount 汇总各 worker 样本数。
func MergeHistogramsCount(hs []*Histogram) int64 {
	var n int64
	for _, h := range hs {
		n += h.Total()
	}
	return n
}

// simulateBusiness 做一小段确定性的请求处理计算（路由哈希/混合运算），
// 让计时区间反映真实业务工作量，而不是空转。返回混合值供调用方使用。
func simulateBusiness(rng *rand.Rand, iterations int) uint64 {
	x := rng.Uint64()
	for i := 0; i < iterations; i++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		x += uint64(i)
	}
	return x
}
