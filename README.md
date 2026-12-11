# gosched

调度与资源限额骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |

## mountns 重复挂载目标整改（internal/mountns + cmd/mountnsverify）

事故：容器启动时同一目标路径被挂载两次，两个源各 300 个同名文件被叠加成
300 个重复文件，启动耗时 8 秒；反复重启后挂载表膨胀。改为“归一化判重 +
并发安全挂载表 + 唯一源文件视图 + 实例级表随重启清空”，四项硬门同时成立，
详见 [docs/mountns.md](docs/mountns.md)。

```bash
make verify-mountns   # 端到端验收，退出码即结论
make test
make race             # mountns 包 -race
```

| 口径 | 实测 |
|---|---|
| 重复目标被拒 | 预检/单条/归一化写法全部 `ErrConflict`，先到挂载保留，表恒 1 条 |
| 零重复文件 | 事故基线 600 条目/300 重复名；修复后 300 文件/0 重复（真实目录同口径） |
| 启动 1 秒内 | 事故规模 + 500 轮重启单轮最大 ≈ 0.4–0.6ms |
| 内存 ≤16MB | 验收进程 RSS ≈ 8.4MiB（峰值 ≈ 8.9MiB） |
| 并发启动 vs 单条挂载 | 四条路径快照 `DeepEqual` 一致；同目标 200 并发恰 1 胜 199 拒 |
| 反复重启不膨胀 | 500 轮重启表恒 1 条；10 万次 churn 条目不超过 64 键空间 |
