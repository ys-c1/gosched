# mountns：重复挂载目标拒绝与容器启动文件视图

## 事故

容器启动时同一目标路径被挂载两次（两条声明的 `Target` 都是 `/data`，
写法还可能是 `/data/`、`//data/./`、`/mnt/../data`）。朴素实现按原始
字符串判重、不做路径归一，并且把两个源的文件清单拼接进同一视图：

- 两个源各有 **300 个同名文件**，叠加后容器内看到 **600 个条目、300 个重复文件**；
- 启动路径里反复全量扫描/叠加，耗时 **8 秒**；
- 容器反复重启时使用包级全局挂载表或只增不删的登记结构，**挂载表随重启次数膨胀**。

## 验收口径（四项硬门同时成立）

| 门 | 要求 | 实测（本机 `go run ./cmd/mountnsverify`） |
|---|---|---|
| 重复目标被拒 | 预检与登记两端都拒绝；归一化等价写法同样判重；先到挂载原样保留 | `Check` 返回 `ErrConflict`；第二次及 `/data/./` 等写法均 `ErrConflict`；表内恒为 1 条 |
| 零重复文件 | 修复后视图恰为 300 个文件、重复名 0、多余副本 0 | 事故基线复现：600 条目 / 300 重复名 / 300 多余副本；修复后 300 / 0；真实 `os.ReadDir` 目录同口径 |
| 启动 1 秒内 | 事故规模完整启动（预检+登记+300 文件视图+重复统计）≤ 1s | 单次及 500 轮重启单轮最大值 ≈ 0.4–0.6 ms（门限的数千分之一） |
| 内存不超 16MB | 验收进程常驻 VmRSS ≤ 16 MiB | 全部并发/重启/churn 负载后 RSS ≈ 8.4 MiB、VmHWM ≈ 8.9 MiB、HeapAlloc ≈ 0.6 MiB |

另外两条约束：

- **并发启动与单条挂载两端对得上**：顺序 `MountAll`、逐条 `Mount`、
  16 路并发 `MountConcurrent`、归一化写法并发四条路径的 `Snapshot()`
  用 `reflect.DeepEqual` 核对完全一致；同一目标 200 路并发恰好 1 成功 / 199 冲突；
  32 个容器并发启动事故规格，每个容器都是 1 条生效挂载、300 文件零重复。
- **反复重启挂载表不膨胀**：同一容器 500 轮 `Restart`，每轮表 `Len()==1`；
  另做 10 万次挂载/卸载 churn（键空间 64），表条目峰值不超过键空间；
  `RestartFresh`（换新表）50 轮同样恒为 1。

## 设计

- `mountns.go`：保留骨架的 `Mount{Source,Target,Shared}` 与 `Check`、`SharedCount`
  签名（`Mount` 新增可选 `Files []string` 清单字段，旧字面量与既有测试不受影响）；
  `NormalizeTarget` 用 `path.Clean` 统一 POSIX 挂载点写法；`Check` 改为按归一化键判重。
- `table.go`：并发安全挂载表 `Table`（`sync.RWMutex` + `map[规范化目标]Mount`），
  O(1) `Mount/Unmount/Get/Len/Snapshot/Reset`。`Mount` 是唯一登记原语，
  `MountAll`（顺序）与 `MountConcurrent`（带 worker 信号量的并发）都调用它，
  因此两条端点的归一化、互斥、冲突语义天然一致。冲突在写锁内、写入前判定，
  后到挂载不会覆盖先到条目；`Files` 入表/出表均做防御性拷贝。
- `container.go`：`Container` 持有实例级 `Table`；`Start/StartConcurrent`
  对应容器启动，`Restart`（清空同表）/`RestartFresh`（换新表）对应反复重启。
  **没有任何包级全局挂载表**，重启后条目数严格等于当前规格。
- `view.go`：`View.List` 对每个归一化目标只读取唯一挂载源的清单或真实目录；
  `DuplicateNames/ExtraCopies` 量化重复；`LegacyMergedView` 保留事故基线，
  用于在测试与验收命令里复现“600 条目 / 300 重复”。
- `rss_linux.go` / `rss_other.go`：读取 `/proc/self/status` 的 VmRSS/VmHWM，
  供 16MB 内存门实测。

## 命令

```bash
make test                 # 全仓库 go test ./...
make race                 # mountns 包 -race 全量测试
make verify-mountns       # 端到端验收，退出码 0 即六组门全过
make verify-mountns-json  # 机器可读 JSON 报告
make bench-mountns        # 基准（含事故启动、并发登记）
```

测试文件：`acceptance_test.go`（题面逐条验收 + 事故复现 + 并发对账 + 重启浸泡）、
`memory_test.go`（16MiB 活堆预算）、`bench_test.go`（基准）。
