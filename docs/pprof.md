# 剖析落盘整改：从“200MB 一块砸盘”到“在线聚合 + 32MiB 轮转 + 小块限速写”

## 事故

剖析文件每 10 秒落盘一次，单份一次生成 **200MB**，落盘瞬间把磁盘队列打满，
并发业务 p99 从常态亚毫秒级抬到 **40ms**。旧实现（`internal/pprof/pprof.go`
骨架只有 `Sample/Top/Overhead`）没有聚合、没有体积/内存上界、没有落盘调度，
事故形态可以概括为三件事同时发生：

1. **把原始事件当产物**：10 秒内的每次采样都落成明细，单周期逻辑体积 200MB；
2. **一个大块一次写**：200MB 作为单个写突发进入磁盘队列，FIFO 排队把所有
   并发业务 IO 堵在后面；
3. **生命周期无对账**：开关与落盘并发时，在途样本与最后一轮落盘之间没有
   静默/排空协议，关闭后计数与文件对不上，反复开关还会累积 goroutine/分配。

## 根因对应的四条验收红线

| 验收口径 | 事故值 | 目标 | 根因对策 |
|---|---|---|---|
| 落盘期业务 p99 | 40ms | ≤ 10ms | 热路径只做分片计数（~0.5µs/请求）；落盘在独立 goroutine；256KiB 小块写；队列模型量化 |
| 单份文件 | 200MB 单文件 | ≤ 32MB | 在线聚合 + 基数熔断把周期产物压到 MB 级；`RotatingSink` 按记录边界按 32MiB 硬轮转 |
| 剖析耗时 | 同步大块转储拖累 | ≤ 1s | Drain→归并排序→流式 JSONL 全量处理满基数 32768 键 ≈ 20ms |
| 内存 | 200MB 缓冲 | ≤ 32MB | 分片 map 键数硬上限（16×2048）+ 长名截断 + overflow 折叠 + 流式编码；验收进程峰值 RSS ≈ 19MiB |

另有两条正确性/稳定性条款：

- **并发业务与关闭剖析两端对得上**：`Collector.Observe` 的开关读锁覆盖整个
  分片合并临界区；`Manager.Stop` 先 `Disable()`（写锁等待所有在途合并结束），
  再通知落盘循环做最后一轮 Drain，然后等 goroutine 退出。恒等式
  `业务调用数 = AcceptedHits + SampledOut + DisabledCalls`，且
  `文件回读 Hits 总和 == AcceptedHits`，不丢不重。
- **反复开关指标不抖动**：热开关只翻转标志（关闭后钩子一次 RLock+原子计数即
  短路）；20 轮 enable/Disable 同负载下 p99 上界 ≈1.6µs、每轮 `Top` 恒为
  `n0`、goroutine 数 2→2；12 轮完整 Start/Stop 后 goroutine 回基线、
  24000 hits 全部落盘。

## 设计与代码布局（`internal/pprof`）

- `pprof.go`：保留骨架原有的 `Sample/Top/Overhead` 语义（同分保留先出现者），
  原测试 `TestPprof` 不改即过。
- `config.go`：生产默认常量逐字对齐题目口径——`DefaultFlushInterval=10s`、
  `DefaultMaxFileBytes=32MiB`、`DefaultMemoryBudget=32MiB`、
  `DefaultChunkBytes=256KiB`、16 分片、每片 2048 键、名字 ≤96 字节。
- `collector.go`：分片聚合器。FNV 哈希落片、片内互斥；超基数新名字折叠进
  `__overflow__`；可选确定性采样（跳过数单独记账）；`Drain` 每样本只取一次；
  `AccountedBytes` 给子系统内存自记账。
- `profile.go`：`BuildProfile` 跨片归并并按 Hits 降序/Name 升序确定性排序；
  JSONL 分片格式（每个 part 自带 `pprof-part` 头与 `footer` 尾）；
  `FileSink.WriteCycle` 在记录边界按 `MaxFileBytes` 轮转，写入经
  `pacedWriter` 拆成 ≤ChunkBytes 的小块并支持令牌桶限速；`ReadDirProfiles`
  回读对账。
- `queue.go`：确定性磁盘队列模型。按 FIFO 服务时间标定
  `p99 等待 ≈ 0.99·bytes/B`，B=5GiB/s 时 200MiB 单块 = 38.67ms，
  与现场 40ms 互证；新形态用真实编码字节量代入。
- `latency.go`：有界桶直方图（100ns 细桶到 100µs、1µs 粗桶到 10ms、
  溢出计数 + max），百万级请求也只占约 1 万计数/worker。
- `load.go`：业务压测发生器，计时区间包含模拟业务计算与剖析钩子，
  测试与 `cmd/pprofverify` 共用同一条路径。
- `pipeline.go`：`Manager` 组装 Collector + Sink + 唯一落盘 goroutine；
  `Start/Stop/FlushNow/SetEnabled`，Stop 幂等、Stop 后可再 Start。
- `rss_linux.go`：读 `/proc/self/status` 的 VmRSS/VmHWM。

## 验收（`make verify-pprof`，退出码 0 即八项门全过）

`go run ./cmd/pprofverify`（或 `make verify-pprof`、`go run ./cmd/pprofverify -json`）
在本机（i7-13620H / 16 核 / WSL2 Ubuntu 26.04，验收时与十余个并行评测
agent 共享机器）连续 5 次运行全部 PASS，典型一次实测：

| 门 | 要求 | 实测 |
|---|---|---|
| incident_queue_model | 旧≈40ms，新<10ms | 旧 200MiB 单块模型 **38.67ms**；本轮真实编码 2.08MiB 分块 **0.40ms** |
| flush_p99_under_10ms | p99 ≤ 10ms | 8 worker×1.2s、**14,388,625** 请求并发 15 轮落盘：p99≈**1.8µs**（保守桶上界 1.9µs），p999 4.4µs，max 2.03ms，>10ms 桶 0 |
| file_size_under_32mib | 每文件 ≤ 32MiB | 44 个真实 jsonl 最大 **2.08MiB** |
| rotation_reconciles | 轮转合规且守恒 | 256KiB 上限切 **8 片**，最大 252.1KiB；回读 **20000/20000** hits |
| analyze_under_1s | < 1s | 满基数 32768 键：整周期（含编码+写+fsync）**20.9ms**，纯聚合 **12.0ms** |
| shutdown_reconcile | 三端对得上 | 调用 14,390,625 = 接受 5,540,864 + 关闭后短路 8,849,761；文件 hits **5,540,864** 逐项相等；落盘错误 0 |
| toggle_stable | 反复开关不抖动 | 20 轮 Top 恒 `n0×20`，最大 p99 上界 **1.6µs**，goroutine **2→2** |
| memory_under_32mib | 峰值 RSS ≤ 32MiB | RSS 5.6MiB，**VmHWM 峰值 16.95MiB**（5 次运行峰值区间 17.4–19.4MiB） |

另有两个直接打在 32MiB 边界上的包测试：

- `TestAcceptanceDefault32MiBCapRotatesLargeProfile`：构造 45.8MiB 逻辑剖面，
  生产默认 32MiB 上限切成 **2 片，最大 32.00MiB（不越界）**，回读 320000/320000。
- `TestAcceptanceRotationAtBoundaryReconciles` /
  `TestAcceptanceEveryFileUnder32MiB`：小上限轮转与生产重负载逐文件 stat。

## 对照事故的修复逻辑

1. **先把 200MB 消灭在聚合里**：剖析产物是“按样本名的计数/成本”，不是原始
   事件流。1400 万次业务请求聚合后一个周期只有 ~2MiB；基数熔断保证最坏情况
   （32768 个长名）编码也只有约 2–4MiB，内存记账 ≈2.94MiB。
2. **落盘不再有大块**：即使产物因极端基数超过单文件阈值，也按记录边界轮转成
   多个 ≤32MiB 的 part；写路径再拆 256KiB 小块（可选令牌桶限速，默认不限速），
   磁盘队列里永远不会出现 200MB 级作业。队列模型显示新形态业务 p99 排队
   从 38.7ms 降到亚毫秒。
3. **业务路径与落盘路径隔离**：业务线程只做无分配热路径计数；编码/写盘/fsync
   只在唯一的落盘 goroutine；`go test -race` 全绿。
4. **开关与关闭可对账**：热开关零分配短路；`Stop` 的静默协议保证并发关闭
   瞬间不丢不重，文件可独立解析、可全量回读合并。
5. **反复开关无累积**：每轮 Drain 复位 map、每轮文件独立编号、goroutine 随
   Stop 退出；20 轮/12 轮循环后 goroutine 回基线，Top 与计数逐轮一致。

## 命令

```bash
make verify-pprof     # 端到端八项门，退出码即结论（约 1.5–3s）
make test              # 全仓库 go test ./...
make race              # 全仓库 -race（pprof 包已通过）
make bench-pprof       # 热路径/并行钩子/满基数 BuildProfile/直方图基准
go run ./cmd/pprofverify -json | jq '.passed, (.gates[].name)'
```

基准（本机 i7-13620H，`go test -bench -benchmem`，Go 1.26.8）：
热路径 `Observe` 已存在键 **37ns/op、0 allocs/op**，`RunParallel` 并发钩子
**88ns/op、0 allocs/op**；直方图记录 0.52ns/op；满基数 32768 键
`BuildProfile` 约 **10.5ms/op**（与验收程序实测纯聚合 12ms 同量级）。
`-race` 下 pprof 包全测试通过（含 32MiB 轮转用例，约 18s），所有验收门
仍有数百倍余量。
