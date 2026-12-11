// Package freq 做频率调节与降频决策。
//
// 事故背景：业务满负载跑 10 分钟，利用率 95%，处理核仍停在最低档
// 800MHz，频率就是不升；同一业务换到健康机器能跑到 3000MHz。
//
// 本包在骨架的无状态原语 Pick/Dropped 之上，补一个可验证的 cpufreq
// 调速器模型 Governor，把题面验收逐条落成可执行断言：
//
//   - 高压下不降频：升档走快路径，降档走「慢滤波 + 滞回 + 驻留」，
//     另有 util>80 的高压硬保护，高压段频率曲线只上不下；
//   - 误降频为零：任何实际降档都要通过驻留与误降审计，统计与独立
//     曲线审计的 FalseDrops 恒为 0；
//   - 50ms 内完成：采样周期 10ms、升档默认单拍确认，端到端升频时延
//     由验收引擎按曲线时间戳实测并断言 <= LatencyBudgetMS；
//   - 内存不超 8MB：全部状态定长/有界（标量滤波 + 定容转移环），
//     MemoryBytes 给出组件占用上界并断言 < MemoryBudgetBytes；
//   - 两个端点：并发负载（多核 Cluster）与利用率恰为 80% 的边界；
//   - 10 小时满载：360 万拍虚拟时钟浸泡，曲线不回落、计数不漂移。
package freq

// Level 是频率档位。Util 是该档的「进入阈值」（百分比 0..100）：
// 当利用率达到 Util 时，策略允许选择该档。档位应按 Util（通常同时按
// MHz）升序排列；Pick 对未排序表也保持骨架原有行为。
type Level struct {
	MHz  int
	Util int
}

// 题面验收常量。
const (
	// HighPressureUtil 是高压判定线：利用率严格大于 80% 才算高压。
	// 与 Dropped 的边界一致——恰为 80 不算高压，80% 端点因此不会被误判。
	HighPressureUtil = 80

	// LatencyBudgetMS 是「调频在 50 毫秒内完成」的硬预算。
	LatencyBudgetMS int64 = 50

	// MemoryBudgetBytes 是调速器组件的内存上限：8 MiB。
	MemoryBudgetBytes int64 = 8 << 20
)

// DefaultLevels 是事故机器同款三档 DVFS 表：800 / 2000 / 3000 MHz，
// 进入阈值 10% / 60% / 90%。利用率 95% 应直达 3000MHz；恰为 80%
// 落在 2000MHz 档（60 <= 80 < 90）。
var DefaultLevels = []Level{
	{MHz: 800, Util: 10},
	{MHz: 2000, Util: 60},
	{MHz: 3000, Util: 90},
}

// Pick 依据利用率选档位，返回档位下标。
//
// 保留骨架语义：在所有满足 l.Util <= util 的档位中，返回切片里最后一个
// （best 被最后一个合格项覆盖）。对按阈值升序排列的档位表，这正是
// 「满足当前需求的最高档」。空集合返回 -1。
func Pick(ls []Level, util int) int {
	if len(ls) == 0 {
		return -1
	}
	best := 0
	for i, l := range ls {
		if l.Util <= util {
			best = i
		}
	}
	return best
}

// Dropped 判断是否降频过度：利用率高但当前档位的进入阈值很低。
//
// 边界刻意用 util > 80 而非 >= 80：利用率恰为 80% 是题面要求对齐的
// 端点，此时不应被判为「高利用低档」。
func Dropped(ls []Level, idx, util int) bool {
	if idx < 0 || idx >= len(ls) {
		return false
	}
	return util > HighPressureUtil && ls[idx].Util < 50
}

// clampUtil 把利用率归一到 [0,100]。
func clampUtil(u int) int {
	if u < 0 {
		return 0
	}
	if u > 100 {
		return 100
	}
	return u
}
