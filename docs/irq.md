# irq：网卡中断亲和均衡与软中断分布热修

> 对应题面（UID 81956，模块 `internal/irq`）：
> 所有网卡中断集中在 0 号核（1000 次/秒），另外两核各 100 次/秒；
> 软中断队列积压 42000 个，收包偶尔整批丢弃。
> 验收四项同时成立：**中断量极差低于一成、积压不超 1000、零整批丢弃、内存不超 16MB**；
> **并发收包与单网卡两端都要对得上**；**流量翻倍时分布仍均匀**。

## 1. 事故复现（同一套仿真，旧配置）

`RunIncidentBaseline()` 用题面同口径参数驱动 1 秒确定性仿真（1ms 节拍）：

| 指标 | 题面观测 | 模型复现 |
|---|---|---|
| 每核中断 `[CPU0,CPU1,CPU2]` | `[1000,100,100]` /s | `[1000,100,100]` |
| 中断极差（max−min） | 900 | **900**（极差/均值 = 225%，远超 10%） |
| 软中断队列峰值积压 | 42000 | **41984 包**（656 批 × 64，42000 量级） |
| 整批丢弃 | 偶尔 | **1 个整批 / 64 包**（队列到 42000 帽后批次原子拒绝） |
| 收包路径峰值内存 | — | 42.50 MiB（环 + 41984×1KiB 缓冲，突破 16MB 预算） |

机理参数是刻意对齐的：CPU0 入线 1000 批/s × 64 包 = 64000 包/s，
而该核软中断被其他工作饿死，服务能力仅 344 批/s（≈22016 包/s），
每秒净积压 656 批 = 41984 包，与题面 42000 一致；队列触顶后按**整批原子**拒绝，
表现为“偶尔整批丢弃”。

## 2. 根因（对应真实 Linux 收包路径）

1. **中断亲和失衡**：网卡队列/MSI-X 向量的 `smp_affinity` 全指向 CPU0
   （或没有运行 `irqbalance`），硬中断量 `[1000,100,100]`，0 号核成为中断风暴点；
   骨架里的 `Imbalance=900`、`Overloaded(ls,2)=[0]` 正是这一判定。
2. **软中断单核瓶颈**：硬中断所在核上的 `NET_RX_SOFTIRQ`/NAPI poll 预算
   （`netdev_budget`、`napi_weight`）不足且被调度延迟饿死，入线大于服务，
   per-CPU backlog（`net.core.netdev_max_backlog`）无有效节制，积压涨到 42000。
3. **整批丢弃**：backlog/环容量到顶后，驱动/协议栈按批次（NAPI 批次或描述符批）
   整批丢弃，而不是均匀丢单个包——这正是验收要清零的故障单元。
4. **单队列网卡的固有限制**：只有一条中断线时，硬中断在硬件上只能亲和到一个核，
   仅重绑 `smp_affinity` 无法把硬中断摊到三核；必须用 **RPS**（Receive Packet
   Steering，`rps_cpus`）在软中断层按流哈希把包分发到各核 backlog，必要时配 RFS。
5. **内存无预算**：队列与 RX 环缓冲没有字节级记账与上限，事故路径占用约 44MB。

## 3. 原地热修（模块内实现）

在保留骨架 API（`Load`/`Imbalance`/`Overloaded` 与原 `TestIrq` 原样通过）的前提下，
新增四个文件，把“诊断 → 热修策略 → 流水线仿真 → 验收门”闭环在一个零外部依赖的
Go 包里：

- `affinity.go`
  - 门限常量与题面数字一一对应：`SpreadLimitPct=10`、`DefMaxBacklog=1000`、
    `DefMaxMemMB=16`、`IncidentBacklog=42000`。
  - `RedistributeCounts(total, cpus)`：把中断总量均分到核（余数靠前，极差 ≤1），
    正常 1200 → `[400,400,400]`，翻倍 2400 → `[800,800,800]`。
  - `PlanAffinity`：多队列网卡的 LPT 贪心亲和规划（高负载队列先选最闲核，
    等价于 irqbalance/`smp_affinity` 重绑决策）；6 条异构队列
    `[300,300,200,200,100,100]` 绑定后恰好 `[400,400,400]`。
  - `SteeringCPU`：FNV 流哈希，单队列网卡的 RPS 分发（同流同核）。
  - `RemediationPlan`：输出 5 条热修动作（亲和重绑、RPS/RFS、backlog=1000、
    NAPI 预算、16MiB 字节记账）及前后口径。
- `pipeline.go`：`Pipeline` 模拟“网卡中断 → per-CPU 软中断队列 → NAPI 轮询消费”。
  - 每批次携带全局连续 `SeqRange`；`Ledger` 用区间合并校验
    `[0,total)` 不重不漏（收包端与消费端对账）。
  - 服务能力按批/秒的累加器折算到 1ms 节拍（`Tick`），与事件调度同拍。
  - 准入为**整批原子**：每核包数帽与 16MiB 字节硬上限任一不容纳即整批拒绝并计数；
    内存按包长 + RX 环预留字节记账，峰值可查。
  - 互斥锁保护，可被真实 goroutine 并发调用，`go test -race` 干净。
- `accept.go`：场景与门。
  - `RunIncidentBaseline` / `RunRemediated(1|2)` / `RunLongRun`（10 个秒窗口）。
  - `ConcurrentReceiveCheck`：8 生产者 × 250 批 × 32 包 + 3 消费者真实并发，
    核对 64000/64000、零丢弃、序号区间完整、分布 <10%。
  - `SingleNICCheck`：单中断线硬中断 `[1200,0,0]` 全在 CPU0，RPS 轮询后
    软中断 `[400,400,400]`、76800/76800 对齐、处理分布极差 0。
  - `RunAcceptance`/`BuildGates`：14 条门，`cmd/irqverify` 与测试共用同一逻辑。
- `rss_linux.go`：读 `/proc/self/status` 的 VmRSS，给验收进程自身加 16MiB 门。
- `accept_test.go`：12 个测试，覆盖四门、翻倍、事故复现、10s 不漂移、
  并发对账（含 `-race` 与有界配置限速并发）、单网卡、规划器、原子准入、
  区间校验、整报告全门通过与基准。
- `cmd/irqverify/main.go`：端到端验收程序（文本表 / `-json`，全过退出 0）。
- `Makefile`：新增 `make verify-irq`、`make verify-irq-json`、`make test-irq`、`make race`。

## 4. 验收证据（本机 go1.26.8，WSL2 Ubuntu，16 核）

命令与结果：

```bash
make verify-irq            # 等价 go run ./cmd/irqverify；退出码 0
go run ./cmd/irqverify -json > artifacts/irq-report.json
go test -count=1 -v ./internal/irq/   # 12/12 PASS
go test -race -count=2 ./internal/irq/ # 无数据竞争
go test -count=30 ./internal/irq/      # 重复 30 轮无抖动
make test                  # 全仓库 ./... 通过
```

修复后关键数字（`cmd/irqverify` 实际输出，14/14 门 PASS，退出码 0）：

| 门 | 实测 | 要求 |
|---|---|---|
| `incident_baseline_reproduced` | `[1000,100,100]`，极差 900/225%，积压 41984，丢弃 1 批，内存 42.5MiB | 复现题面全部症状 |
| 中断分布 1x | `[400,400,400]`，极差 **0.00%** | < 10% |
| 积压 1x | 峰值 **64** 包（在途一批） | ≤ 1000 |
| 整批丢弃 1x | **0** 批 / 0 包 | 0 |
| 内存 1x | 峰值 **1.69 MiB**（RX 环预留 1.50） | ≤ 16 MiB |
| 中断分布 2x | `[800,800,800]`，极差 **0.00%** | 异常下仍 < 10% |
| 积压/丢弃/内存 2x | 64 / 0 / 1.69 MiB | 同四门 |
| 10s 长跑 | 10 个秒窗口均 `[400,400,400]`，最差窗 0%，四门持续成立 | 不漂移 |
| 并发收包对账 | 64000/64000 包，0 丢弃，区间无重漏，分布 0.15% | 两端对得上 |
| 单网卡对账 | 硬中断 `[1200,0,0]`→RPS 软中断 `[400,400,400]`，76800/76800，极差 0 | 两端对得上 |
| 亲和规划器 | LPT 绑定后 `[400,400,400]`；全钉 CPU0 为 300% 反例 | < 10% 且无 2 倍过载 |
| 验收进程 RSS | **7.58–8.23 MiB**（VmRSS） | ≤ 16 MiB |

翻倍场景整轮仿真基准约 0.28 ms/op（`BenchmarkRunRemediated`），
全部验收测试耗时约 0.05 s，`irqverify` 无外部服务、无端口、无常驻进程。

## 5. 口径说明

- “极差低于一成”采用 `(max−min)/均值 < 10%`（即 `SpreadPct`）；修复后为 0，
  对 `(max−min)/max` 等其他分母同样成立。
- “积压”指 per-CPU 软中断队列中待处理包数的**全程峰值**；修复后队列每拍排空，
  峰值仅为一个在途批次（64 包），远低于 1000 门限。
- “内存不超 16MB”在模型中是收包路径（RX 环描述符缓冲 + 队列中 skb 记账）的
  字节级峰值约束，由 `Pipeline` 准入硬上限保证；另以 `/proc/self/status` VmRSS
  核对验收进程自身常驻（实测 < 9 MiB）。
- 仿真是确定性离散事件模型（1ms 节拍、整数累加器），不依赖真实网卡；
  真实机器上的对应落地动作即 `smp_affinity`/`irqbalance`、RPS/RFS、
  `netdev_max_backlog`、NAPI budget/weight 与环/缓冲容量调优（见报告“热修动作”）。
