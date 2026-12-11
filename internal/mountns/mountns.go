// Package mountns 做挂载命名空间与传播检查。
//
// 事故模型：容器启动时同一目标路径被登记两次（写法还可能不同，如 /data 与 /data/），
// 朴素实现按原始字符串判重、且把两个源的文件清单拼进同一视图，于是容器内每个文件
// 出现两份（300 个源文件 => 300 个重复文件），启动还要反复全量扫描，耗时 8 秒。
//
// 本包给出四层保证：
//   - NormalizeTarget：所有目标写法归一到同一键，判重/登记/查询/卸载走同一口径；
//   - Check：启动前的整批静态校验，归一化后重复即 model.ErrConflict；
//   - Table：并发安全的挂载表，单条 Mount 与批量 MountAll/MountConcurrent 共用同一
//     登记原语，同一归一化目标恰好一个挂载成功；
//   - View：挂载表之上的文件视图，重复目标在登记处即被拒绝，可见文件零重复。
//
// 所有挂载表状态都是实例级的：容器重启通过 Reset/重建 Table 清空，不存在跨重启的
// 包级全局表，反复重启挂载表不膨胀。
package mountns

import (
	"path"

	"gosched/internal/model"
)

// 错误哨兵直接复用 internal/model 的统一定义；这里再暴露包级别名，
// 方便只依赖 mountns 包的验收脚本按 mountns.ErrConflict 等口径断言。
var (
	ErrBadOption = model.ErrBadOption
	ErrConflict  = model.ErrConflict
	ErrNotFound  = model.ErrNotFound
)

// Mount 是一条挂载声明。
type Mount struct {
	Source string
	Target string
	Shared bool
	// Files 是 Source 提供的逻辑文件清单（仿真/验收口径，元素为文件名）。
	// 留空时，View.List 会把 Source 当作真实目录用 os.ReadDir 枚举。
	Files []string
}

// NormalizeTarget 把挂载点的不同写法归一为同一个键：
// 折叠重复分隔符、解析 "." 与 ".."、去掉末尾 "/"（根路径 "/" 保留）。
// 始终按 POSIX 路径段处理（使用 path 而非 filepath），与容器内挂载点语义一致，
// 也保证在非 Linux 宿主上跑测试时口径不变。
//
//	/data        -> /data
//	/data/       -> /data
//	//data//     -> /data
//	/data/./     -> /data
//	/mnt/../data -> /data
//	/            -> /
func NormalizeTarget(target string) string {
	if target == "" {
		return ""
	}
	return path.Clean(target)
}

// sameOrUnder 按路径段判定 child 是否等于 parent 或位于 parent 子树内。
// 例如 /a 与 /a/b 同树，但 /a 与 /ab 是互不相关的兄弟路径。
func sameOrUnder(parent, child string) bool {
	parent = NormalizeTarget(parent)
	child = NormalizeTarget(child)
	if parent == "/" || parent == child {
		return true
	}
	return len(child) > len(parent) && child[:len(parent)] == parent && child[len(parent)] == '/'
}

// WithinBoundary 报告 child 是否落在 root 挂载子树内（含 root 本身）。
// 供路径边界验收使用：前缀相同但路径段不同（/a 与 /ab）不算同一挂载域。
func WithinBoundary(root, child string) bool {
	return sameOrUnder(root, child)
}

// Check 校验整批挂载声明：源与目标不能为空，目标按归一化路径判重。
//
// 这是容器启动前的严格预检：只要存在两个归一化后相同的目标，就返回
// model.ErrConflict（重复目标被拒）；字段非法返回 model.ErrBadOption。
// 校验不修改入参。运行期逐条登记的语义见 Table.Mount。
func Check(ms []Mount) error {
	seen := make(map[string]struct{}, len(ms))
	for _, m := range ms {
		if m.Source == "" || m.Target == "" {
			return model.ErrBadOption
		}
		key := NormalizeTarget(m.Target)
		if _, ok := seen[key]; ok {
			return model.ErrConflict
		}
		seen[key] = struct{}{}
	}
	return nil
}

// SharedCount 返回共享挂载数。
func SharedCount(ms []Mount) int {
	n := 0
	for _, m := range ms {
		if m.Shared {
			n++
		}
	}
	return n
}
