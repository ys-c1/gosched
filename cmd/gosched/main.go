package main

import (
	"fmt"
	"os"
	"sync"

	"gosched/internal/cfs"
	"gosched/internal/rq"
	"gosched/internal/steal"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gosched demo|steal")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "steal":
		demoSteal()
		return
	case "demo":
	default:
		fmt.Fprintln(os.Stderr, "usage: gosched demo|steal")
		os.Exit(2)
	}
	q := rq.New(4)
	_ = q.Push(0, 1)
	_ = q.Push(1, 2)
	fmt.Println("queued", q.Len(), "imbalance", q.Imbalance())

	t := []cfs.Task{{ID: 1, Weight: 1024, Vruntime: 10}, {ID: 2, Weight: 2048, Vruntime: 5}}
	fmt.Println("pick", cfs.Pick(t))
}

// demoSteal 模拟 8 核、偷取 25% 的并发采样，并打印面板折算结果。
func demoSteal() {
	const nominalCPUs = 8
	s := steal.NewSampler(steal.DefaultWindow)

	// 8 个采集协程各采 1000 次，模拟并发读计数器的场景。
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				s.Record(steal.Sample{TotalMs: 20, StealMs: 5})
			}
		}()
	}
	wg.Wait()

	snap := s.Snapshot()
	r := steal.NewReport(nominalCPUs, 0.95, snap)
	fmt.Printf("samples=%d steal=%.4f effective=%.4f window=%.4f jitter=%.4f\n",
		snap.Samples, r.StealRatio, r.EffectiveRatio, snap.WindowRatio(), snap.Jitter())
	fmt.Printf("cpus=%.0f effective_cpus=%.2f util_on_effective=%.4f nominal_util=%.4f memory_bytes=%d\n",
		r.CPUs, r.EffectiveCPUs, r.UtilOnEffective, r.NominalUtil, s.MemoryBytes())
}
