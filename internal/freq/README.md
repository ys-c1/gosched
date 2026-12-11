# internal/freq — cpufreq 调速器（高压不降频 / 零误降 / 50ms / 8MB）

本题模块。场景：业务满载 10 分钟、利用率 95%，处理核仍钉在 **800MHz**
不升频；同一业务在健康机器可到 **3000MHz**。验收要求四项同时成立，
外加并发负载与 80% 利用率两个端点、10 小时满载曲线不回落。

本包在骨架的无状态原语 `Level / Pick / Dropped`（语义与原测试完全保留）
之上，实现了一个时钟可注入、状态有界、并发安全的调速器模型，并用确定性
轨迹把全部验收条款变成 `go test` 断言与可复现命令。

## 运行验收

```bash
make test                       # 全仓库单测（含本包 11 个测试）
go test ./internal/freq -v      # 逐项验收断言
go test -race ./internal/freq   # 并发安全
go run ./cmd/freqverify         # 跑四项闸门 + 两端点 + 10h 浸泡 + 真实墙钟探针
# 证据产物：artifacts/freq/acceptance.json、curve_10h.csv、wall_probe.json
make accept                     # 等价于 go run ./cmd/freqverify
```

最近一次标准运行（本机 i7-13620H / WSL2）：四项闸门全 PASS——
10 分钟轨迹降档 0、10 小时 3,600,000 拍降档 0/误降 0、虚拟时钟保守
升频时延 10ms（预算 50ms）、8 核集群组件状态 707 KiB（预算 8 MiB）；
真实 16 worker + `/proc/stat` 墙钟探针多次实测到顶时延区间 11–42ms，
均 ≤ 50ms（单次值以 `artifacts/freq/wall_probe.json` 为准）。

## 档位表与边界语义

```go
var DefaultLevels = []Level{
    {MHz: 800,  Util: 10},   // 最低档（地板）
    {MHz: 2000, Util: 60},    // util >= 60 可进入
    {MHz: 3000, Util: 90},    // util >= 90 可进入
}
```

`Level.Util` 是该档的**进入阈值**。因此：

- util=95（并发满载端点）→ 直达 3000MHz；
- util=80（边界端点）→ `Pick` 选第 2 档 **2000MHz**（60 ≤ 80 < 90）；
- 高压线是严格的 `util > 80`（与骨架 `Dropped` 一致）：恰为 80 不算高压，
  80% 端点不会触发任何降频保护或误判。

## 调速状态机（Governor）

不对称滤波是修复「95% 却钉在 800」的关键：

| 路径 | 机制 | 目的 |
|---|---|---|
| 升档（快） | 原始利用率达更高档阈值，默认 **1 拍确认**（10ms 周期），直达目标档 | 端到端 ≤ 10ms 观测等待 + 确认时延，远小于 50ms |
| 卡死自愈 | 复用骨架 `Dropped`：`util>80` 且当前档阈值 `<50`（停在 800 档）→ 当拍强制升档 | 直接消灭「高利用低档位」事故态 |
| 降档（慢） | 慢 EMA（α=0.12 定点）严格跌破 `当前档阈值 - 滞回 10`（3000 档降档线=80），且连续驻留 **200ms**；每次只降一档 | 几拍的调度空洞/抖动永远凑不够驻留 |
| 高压硬保护 | 任一拍原始 `util>80` 即作废降档计时，降档命令发不出去 | 结构性保证「高压下不降频」 |
| 降前审计 | 真正发降档前再查一次高压，命中则计 `FalseDrops` 并拦截 | 双保险；所有验收轨迹该计数恒 0 |

真空闲时降档路径是真实工作的（测试 `TestGenuineIdleDownshiftsOrderlyAndRecover`）：
util=5 持续约 0.23s 降 3000→2000，再 0.2s 降 2000→800；重新满载 1 拍回 3000。
即策略是「高压绝不降、真空闲有序降」，不是无脑锁高频。

## 有界内存与 10 小时稳定性

- 全部热状态是标量（当前档/频率/EMA/计数器/计时点），无每采样切片；
- 转移历史是定容环 `[]Transition`（默认 1024 条，环形覆盖），容量不随
  运行时长增长；
- `Governor.MemoryBytes()` 用 `unsafe.Sizeof` 给出组件状态字节上界：
  单 Governor ≈ 88 KiB，8 核 `Cluster` ≈ 707 KiB，远低于 8 MiB；
- 基准 `BenchmarkGovernorTick`：**13.3 ns/拍，0 alloc/op**；
  10h 的 360 万拍纯决策量约 48ms，浸泡后终态 3000、零降档、曲线不回落。

## 并发模型

- `Meter`：互斥保护的 busy/total 累加器，`Add/Take/Util` 并发安全，
  对应内核 cpuutil 计数器；`TestConcurrentMeterUnderRace` 以 32 goroutine
  并发喂入并在 `-race` 下通过。
- `Cluster`：每核一个独立 `Governor`（各自时钟与状态），`TickAll` 注入
  每核利用率；`ConcurrentUtil(workers, cores, duty)` 把并发 worker 数折算
  到核利用率（8 worker/8 核@95%→95；16 worker/4 核→100 封顶）。

## 独立审计

`AuditCurve(points, levels)` 只看曲线、不依赖 Governor 内部计数：
回落点（含相邻采样）util>80 判 `high-pressure` 误降；回落后 100ms 内
又回到原高档且期间仍有高压采样判 `contradicted` 抖动误降；其余为正常降档。
验收报告里 Governor 计数与曲线审计两个口径的误降数必须同时为 0。

## 主要 API

```go
g := freq.New(freq.Config{})            // 零值=全套默认；Config 可调周期/确认/驻留/滞回/环容
g.Update(nowMS, util) int               // 显式虚拟时钟注入采样，返回生效 MHz
g.Tick(util) int                        // 按 TickMS 自走时钟
g.Freq() / g.Index() / g.SlowUtil() / g.Stats() / g.History() / g.MemoryBytes()
freq.RunAcceptance(freq.AcceptanceConfig{}) *freq.Report  // 四闸门+两端点+10min+对抗+10h
freq.AuditCurve(curve, freq.DefaultLevels) freq.Audit
cl := freq.NewCluster(8, freq.Config{}) // 多核并发端点
```

## 测试与验收条款对照

| 题面条款 | 断言位置 |
|---|---|
| 95% 钉 800 的事故被修复、50ms 内到 3000 | `TestIncidentRampFrom800To3000`、`TestAcceptanceAllFourGates` |
| 高压下不降频 | `TestHighPressureWithDipsNoDrop`、闸门 `high-pressure-no-drop` |
| 误降频为零（双口径） | `TestAdversarialZeroFalseDrops`、`TestAuditCurveFalseDropDetection`、闸门 `zero-false-drops` |
| 50ms 预算与确认拍数关系 | `TestLatencyBudgetConfirmationBoundary`、闸门 `switch-within-50ms` |
| 内存 ≤ 8MB | `TestConcurrentClusterEndpoint`、闸门 `memory-under-8mb` |
| 并发负载端点 | `TestConcurrentClusterEndpoint`、`Concurrent` 端点报告 |
| 80% 利用率端点 | `TestBoundary80Endpoint`、`Boundary80` 端点报告 |
| 10 小时曲线不回落 | `TestAcceptanceAllFourGates`（3,600,000 拍 + 曲线断言） |
| 并发安全 | `TestConcurrentMeterUnderRace` + `go test -race ./internal/freq` |
| 骨架旧 API 不回归 | 原 `freq_test.go::TestPick` 原样保留并通过 |
