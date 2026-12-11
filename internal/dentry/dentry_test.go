package dentry

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestDentry(t *testing.T) {
	es := []Entry{{Name: "a", IdleMs: 1000}, {Name: "b", Refs: 1, IdleMs: 1000}, {Name: "c", IdleMs: 10}}
	got := Evict(es, 100)
	if len(got) != 1 || got[0] != "a" {
		t.Fatalf("可回收项不对：%v", got)
	}
	if Evictable(es[1], 100) {
		t.Fatal("有引用不应回收")
	}
	if len(Evict(es, 0)) != 0 {
		t.Fatal("阈值非法应返回空")
	}
}

// 验收一：空闲项全部回收，一项不留。
func TestShrinkReclaimsAllIdle(t *testing.T) {
	c := NewCache(0)
	const n = 10000
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("f%d", i)
		c.Create(name)
		c.Release(name)
	}
	if c.Idle() != n {
		t.Fatalf("应有 %d 个空闲项，实际 %d", n, c.Idle())
	}
	freed, bytes := c.Shrink()
	if freed != n {
		t.Fatalf("应回收 %d 项，实际 %d", n, freed)
	}
	if c.Idle() != 0 || c.Count() != 0 {
		t.Fatalf("回收后应无残留：idle=%d count=%d", c.Idle(), c.Count())
	}
	if want := int64(n) * EntrySize; bytes != want {
		t.Fatalf("释放字节数不对：got %d want %d", bytes, want)
	}
}

// 验收二+三：120 万项堆积（约 3GB）回收后内存降到 500MB 内，且 2 秒内完成。
func TestShrinkMillionUnderTwoSeconds(t *testing.T) {
	c := NewCache(0)
	const total = 1_200_000
	const keep = 1000 // 仍有引用的项
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("f%d", i)
		c.Create(name)
		if i >= keep {
			c.Release(name)
		}
	}
	if got := c.Bytes(); got != int64(total)*EntrySize {
		t.Fatalf("堆积占用不对：%d", got)
	}
	start := time.Now()
	freed, _ := c.Shrink()
	elapsed := time.Since(start)
	if freed != total-keep {
		t.Fatalf("应回收 %d 项，实际 %d", total-keep, freed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("回收耗时 %v 超过 2 秒", elapsed)
	}
	const limit = 500 << 20 // 500MB
	if c.Bytes() > limit {
		t.Fatalf("回收后占用 %d 超过 500MB", c.Bytes())
	}
	if c.Bytes() != int64(keep)*EntrySize {
		t.Fatalf("只剩有引用项，占用应为 %d，实际 %d", int64(keep)*EntrySize, c.Bytes())
	}
	t.Logf("回收 %d 项耗时 %v，剩余占用 %d 字节", freed, elapsed, c.Bytes())
}

// 验收四：设 32MB 上限后，占用永不越线；有引用的项不可被驱逐。
func TestMemoryCap32MB(t *testing.T) {
	const cap32 = 32 << 20
	c := NewCache(cap32)
	// 空闲项无限堆积，占用必须被压在上限内。
	for i := 0; i < 100000; i++ {
		name := fmt.Sprintf("f%d", i)
		c.Create(name)
		c.Release(name)
		if c.Bytes() > cap32 {
			t.Fatalf("第 %d 项后占用 %d 超过 32MB", i, c.Bytes())
		}
	}
	// 有引用的项即使超限也不可驱逐。
	pinned := 0
	for i := 0; c.Bytes() < cap32*2; i++ {
		c.Create(fmt.Sprintf("p%d", i))
		pinned++
	}
	if c.Count() != pinned {
		t.Fatalf("有引用的项被驱逐：%d/%d", c.Count(), pinned)
	}
}

// 验收五之并发创建：多 goroutine 并发建项，最终计数与引用数必须对得上。
func TestConcurrentCreate(t *testing.T) {
	c := NewCache(0)
	const workers = 8
	const per = 5000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				name := fmt.Sprintf("w%d-f%d", w, i)
				c.Create(name)
				c.Create(name) // 同一项加两次引用
				c.Release(name)
			}
		}(w)
	}
	wg.Wait()
	if c.Count() != workers*per {
		t.Fatalf("应有 %d 项，实际 %d", workers*per, c.Count())
	}
	if c.Idle() != 0 {
		t.Fatalf("每项都还剩 1 个引用，不应有空闲项，实际 %d", c.Idle())
	}
	if c.Bytes() != int64(workers*per)*EntrySize {
		t.Fatalf("占用对不上：%d", c.Bytes())
	}
}

// 验收五之零空闲端：全部有引用时回收必须一无所获。
func TestShrinkWithZeroIdle(t *testing.T) {
	c := NewCache(0)
	for i := 0; i < 1000; i++ {
		c.Create(fmt.Sprintf("f%d", i))
	}
	freed, bytes := c.Shrink()
	if freed != 0 || bytes != 0 {
		t.Fatalf("零空闲时不应回收到任何东西：freed=%d bytes=%d", freed, bytes)
	}
	if c.Count() != 1000 {
		t.Fatalf("有引用的项被动了：%d", c.Count())
	}
}

// 验收六：反复增删后占用回到基线，不回升。
func TestChurnDoesNotRegrow(t *testing.T) {
	c := NewCache(0)
	base := c.Bytes()
	for round := 0; round < 200; round++ {
		for i := 0; i < 1000; i++ {
			name := fmt.Sprintf("r%d-f%d", round, i)
			c.Create(name)
			c.Release(name)
		}
		c.Shrink()
	}
	if c.Bytes() != base || c.Count() != 0 || c.Idle() != 0 {
		t.Fatalf("增删循环后占用回升：bytes=%d count=%d idle=%d", c.Bytes(), c.Count(), c.Idle())
	}
}
