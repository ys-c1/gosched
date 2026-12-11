package reclaim

import (
	"errors"
	"sync"
	"testing"

	"gosched/internal/model"
)

func TestClassifyBoundaries(t *testing.T) {
	// total=100, high=80, low=40, min=10；边界一律 <= 落入更低档。
	cases := []struct {
		free int
		want State
	}{
		{81, OK},
		{80, Background}, // 等于 high
		{41, Background},
		{40, Direct}, // 等于 low
		{11, Direct},
		{10, Emergency}, // 等于 min
		{0, Emergency},
	}
	for _, c := range cases {
		if got := Classify(c.free, 80, 40, 10); got != c.want {
			t.Fatalf("free=%d 应判 %s，实际 %s", c.free, c.want, got)
		}
	}
}

func TestNewPoolRejectsBadWatermarks(t *testing.T) {
	bad := [][4]int{
		{100, 100, 40, 10}, // high == total
		{100, 40, 80, 10},  // low > high
		{100, 80, 10, 10},  // min == low
		{100, 80, 40, 0},   // min 非正
	}
	for _, w := range bad {
		if _, err := NewPool(w[0], w[1], w[2], w[3]); !errors.Is(err, model.ErrBadOption) {
			t.Fatalf("水位 %v 应被拒绝：%v", w, err)
		}
	}
}

func TestVictimsOrder(t *testing.T) {
	pages := []Page{
		{ID: 1, Kind: Anon, Dirty: true, LastUse: 1},  // 换出，代价 2
		{ID: 2, Kind: File, Dirty: false, LastUse: 9}, // 丢弃，代价 0，较热
		{ID: 3, Kind: File, Dirty: false, LastUse: 2}, // 丢弃，代价 0，最冷
		{ID: 4, Kind: File, Dirty: true, LastUse: 3},  // 回写，代价 1
		{ID: 5, Kind: Anon, Dirty: false, LastUse: 1}, // 代价 1
	}
	got := Victims(pages, 3)
	want := []int{3, 2, 5} // 干净文件页先（冷在前），同档内干净匿名页 5 比脏文件页 4 冷
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("回收顺序应为 %v，实际 %v", want, got)
		}
	}
	if len(Victims(nil, 0)) != 0 {
		t.Fatal("空页集应返回空")
	}
}

func newTestPool(t *testing.T) *Pool {
	t.Helper()
	// 100 页池：high=80 low=40 min=10。
	p, err := NewPool(100, 80, 40, 10)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTryAllocBoundaryAndReclaim(t *testing.T) {
	p := newTestPool(t)

	// 先占用到 free=41，下一笔分配若使 free<=low(40) 必须先回收。
	if err := p.TryAlloc(100 - 41); err != nil {
		t.Fatal(err)
	}
	// 放 40 个干净文件页作为零换页回收源（补回 high 需要 39 页，留 1 页余量）。
	for id := 1; id <= 40; id++ {
		p.AddPage(Page{ID: id, Kind: File, Dirty: false, LastUse: id})
	}
	if p.State() != Background {
		t.Fatalf("free=41 应处于 Background，实际 %s", p.State())
	}

	// 分配 1 页：free 将为 40 == low，触发直接回收补到 high(80)。
	if err := p.TryAlloc(1); err != nil {
		t.Fatal(err)
	}
	st := p.Stats()
	if st.DirectReclaims != 1 {
		t.Fatalf("应触发 1 次直接回收，实际 %d", st.DirectReclaims)
	}
	if p.Free() != 79 {
		t.Fatalf("回收补到 80 后再扣 1，free 应为 79，实际 %d", p.Free())
	}
	if st.SwapOut != 0 {
		t.Fatalf("干净文件页应零换页，实际换出 %d", st.SwapOut)
	}
	if st.Reclaimed != 39 {
		t.Fatalf("应回收 39 页补到 high，实际 %d", st.Reclaimed)
	}
}

func TestReclaimBestEffortWhenShort(t *testing.T) {
	p := newTestPool(t)
	p.TryAlloc(100 - 41) // free=41
	for id := 1; id <= 10; id++ {
		p.AddPage(Page{ID: id, Kind: File, Dirty: false, LastUse: id})
	}
	// 回收源不足时尽力而为：10 页全收，不报错，剩余缺口由水位状态体现。
	n := p.Reclaim(80)
	if n != 10 || p.Free() != 51 {
		t.Fatalf("应尽力回收 10 页至 free=51，实际 n=%d free=%d", n, p.Free())
	}
}

func TestTryAllocFullAndBadN(t *testing.T) {
	p := newTestPool(t)
	if err := p.TryAlloc(100); err != nil {
		t.Fatal("恰好占满应成功")
	}
	if err := p.TryAlloc(1); !errors.Is(err, model.ErrFull) {
		t.Fatalf("容量不足应返回 ErrFull：%v", err)
	}
	if err := p.TryAlloc(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("非法申请量应返回 ErrBadOption：%v", err)
	}
}

func TestBackgroundReclaimAvoidsSwap(t *testing.T) {
	p := newTestPool(t)
	p.TryAlloc(100 - 50) // free=50，处于 Background
	// 30 干净文件页 + 5 脏匿名页：应只丢文件页，换出为 0。
	for id := 1; id <= 30; id++ {
		p.AddPage(Page{ID: id, Kind: File, Dirty: false, LastUse: id})
	}
	for id := 100; id < 105; id++ {
		p.AddPage(Page{ID: id, Kind: Anon, Dirty: true, LastUse: id})
	}
	n := p.Background()
	if n != 30 {
		t.Fatalf("应回收 30 页补回 high(80)，实际 %d", n)
	}
	if p.Free() != 80 {
		t.Fatalf("free 应回到 80，实际 %d", p.Free())
	}
	if p.SwapOut() != 0 {
		t.Fatalf("有足够干净页时不应换出，实际 %d", p.SwapOut())
	}
	if p.Background() != 0 {
		t.Fatal("已在 high 之上不应重复回收")
	}
}

func TestAnonOnlyForcesSwap(t *testing.T) {
	p := newTestPool(t)
	p.TryAlloc(100 - 45) // free=45，Background
	for id := 1; id <= 40; id++ {
		p.AddPage(Page{ID: id, Kind: Anon, Dirty: true, LastUse: id})
	}
	p.Background()
	if p.SwapOut() != 35 {
		t.Fatalf("全匿名脏页时补到 high 需换出 35 页，实际 %d", p.SwapOut())
	}
}

func TestConcurrentAlloc(t *testing.T) {
	p, err := NewPool(1000, 800, 400, 100)
	if err != nil {
		t.Fatal(err)
	}
	const workers, per = 8, 100
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				_ = p.TryAlloc(1)
			}
		}()
	}
	wg.Wait()

	// 800 次单页申请全部落在容量内；无驻留页可回收时低位申请会被拒绝，
	// 但已分配页数 + 空闲必须恒等于总量，且空闲不为负。
	st := p.Stats()
	allocated := 1000 - p.Free()
	if allocated+st.Rejected != workers*per {
		t.Fatalf("申请去向对不上：分配 %d + 拒绝 %d != %d", allocated, st.Rejected, workers*per)
	}
	if p.Free() < 0 {
		t.Fatal("空闲不能为负")
	}
}
