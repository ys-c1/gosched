package mountns

import (
	"os"
	"sort"

	"gosched/internal/model"
)

// ReadSourceFiles 枚举真实源目录下的普通文件名（不含子目录），按名字排序返回。
// 验收用它在临时目录里造出 300 个真实文件，把“300 个文件”落到真实目录读取，
// 而不是只对 map 操作计时。
func ReadSourceFiles(source string) ([]string, error) {
	entries, err := os.ReadDir(source)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

// DuplicateNames 返回 names 中出现超过一次的文件名（字典序）。
// 事故复现里 300 个源文件各被拼接两次，这里应得到 300 个重复名。
func DuplicateNames(names []string) []string {
	count := make(map[string]int, len(names))
	for _, n := range names {
		count[n]++
	}
	dups := make([]string, 0)
	for n, c := range count {
		if c > 1 {
			dups = append(dups, n)
		}
	}
	sort.Strings(dups)
	return dups
}

// ExtraCopies 返回重复造成的多余条目数：len(names) - 不同文件名数。
// 300 个名字各出现两次时为 300；修复后为 0。
func ExtraCopies(names []string) int {
	seen := make(map[string]struct{}, len(names))
	unique := 0
	for _, n := range names {
		if _, ok := seen[n]; ok {
			continue
		}
		seen[n] = struct{}{}
		unique++
	}
	return len(names) - unique
}

// LegacyMergedView 复现事故中的朴素视图：
// 不做路径归一化、不判重，凡是 Target 字符串与 target 原样相等的挂载，
// 都把其文件清单拼进同一视图。同一目标挂两次（/data 与 /data）时，
// 两个各含 300 个同名文件的源被叠加，容器内看到 600 个条目、300 个重复文件。
//
// 该函数只用于事故基线对照，生产路径请使用 View。
func LegacyMergedView(ms []Mount, target string) []string {
	var out []string
	for _, m := range ms {
		if m.Target != target {
			continue
		}
		out = append(out, m.Files...)
	}
	return out
}

// View 是挂载表之上的“容器内文件视图”。
// 因为 Table 的每个归一化目标至多有一条挂载，View.List 对同一目标只会
// 读到唯一源的文件清单，从结构上保证零重复文件。
type View struct {
	t *Table
}

// NewView 在给定挂载表上构造文件视图。
func NewView(t *Table) *View { return &View{t: t} }

// List 返回目标当前可见的文件名（已排序的副本）：
//   - 挂载声明带 Files 清单时返回该清单；
//   - 否则把 Source 当作真实目录枚举（ReadSourceFiles）。
//
// 目标未挂载返回 model.ErrNotFound。
func (v *View) List(target string) ([]string, error) {
	m, ok := v.t.Get(target)
	if !ok {
		return nil, model.ErrNotFound
	}
	if m.Files != nil {
		return append([]string(nil), m.Files...), nil
	}
	return ReadSourceFiles(m.Source)
}

// Duplicates 返回目标视图中的重复文件名。修复后的正确挂载应恒为空。
func (v *View) Duplicates(target string) ([]string, error) {
	names, err := v.List(target)
	if err != nil {
		return nil, err
	}
	return DuplicateNames(names), nil
}

// Count 返回目标视图的可见条目数与重复多余条目数。
func (v *View) Count(target string) (visible, extra int, err error) {
	names, err := v.List(target)
	if err != nil {
		return 0, 0, err
	}
	return len(names), ExtraCopies(names), nil
}
