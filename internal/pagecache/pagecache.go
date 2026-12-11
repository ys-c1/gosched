// Package pagecache 做页缓存回收优先级。
package pagecache

// Page 是一个缓存页。
type Page struct {
	ID     int
	Dirty  bool
	Accessed bool
}

// Victims 返回可优先回收的页：干净且近期未访问。
func Victims(ps []Page) []int {
	var out []int
	for _, p := range ps {
		if !p.Dirty && !p.Accessed {
			out = append(out, p.ID)
		}
	}
	return out
}

// Reclaimable 返回可回收页数占比。
func Reclaimable(ps []Page) float64 {
	if len(ps) == 0 {
		return 0
	}
	return float64(len(Victims(ps))) / float64(len(ps))
}
