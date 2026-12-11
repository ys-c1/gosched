package main

import (
	"fmt"
	"os"

	"gosched/internal/cfs"
	"gosched/internal/rq"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gosched demo")
		os.Exit(2)
	}
	q := rq.New(4)
	_ = q.Push(0, 1)
	_ = q.Push(1, 2)
	fmt.Println("queued", q.Len(), "imbalance", q.Imbalance())

	t := []cfs.Task{{ID: 1, Weight: 1024, Vruntime: 10}, {ID: 2, Weight: 2048, Vruntime: 5}}
	fmt.Println("pick", cfs.Pick(t))
}
