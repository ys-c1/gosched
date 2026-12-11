# gosched

调度与资源限额骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |

## 剖析落盘整改（internal/pprof + cmd/pprofverify）

事故：剖析文件每 10 秒落盘一次，单份 200MB，落盘瞬间磁盘队列打满，业务 p99 升到 40ms。
改为“在线分片聚合 + 基数熔断 + 32MiB 记录边界轮转 + 256KiB 小块异步写 + 关闭静默排空”，
详见 [docs/pprof.md](docs/pprof.md)。

```bash
make verify-pprof   # 端到端八项门，退出码即结论
make test
make race
make bench-pprof
```

| 口径 | 要求 | 实测（本机 i7-13620H/16 核，与并行任务共享） |
|---|---|---|
| 落盘期业务 p99 | ≤ 10ms | 1439 万请求并发 15 轮落盘：p99 ≈ 1.8µs（保守上界 1.9µs），>10ms 桶 0 |
| 单份文件 | ≤ 32MB | 重负载真实文件最大 2.08MiB；32MiB 边界强制轮转 45.8MiB→2 片均不越界 |
| 剖析耗时 | < 1s | 满基数 32768 键整周期（聚合+编码+落盘）≈ 21ms，纯聚合 ≈ 12ms |
| 内存 | ≤ 32MB | 验收进程 VmHWM 峰值 ≈ 17–19MiB；子系统记账 ≈ 2.94MiB |
| 并发业务 × 关闭剖析 | 三端对得上 | 调用账=接受账+关闭短路账；文件回读 hits 与接受账逐项相等 |
| 反复开关 | 指标不抖动 | 20 轮 Top 恒 `n0`、最大 p99 ≈ 1.6µs、goroutine 2→2；12 轮 Start/Stop 无泄漏 |
| 事故模型复现 | 旧形态 ≈40ms | 200MiB 单块@5GiB/s 队列模型 p99=38.67ms；新形态 0.40ms |

