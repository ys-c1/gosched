# gosched

调度与资源限额骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |

## OOM 选择整改（internal/oom + cmd/oomverify）

事故：内存耗尽时按评分选中了 100MB 的小进程，杀完仍缺 900MB，又连杀两个。
改为“按缺口一次杀够、零误杀、结果稳定”，详见 [docs/oom.md](docs/oom.md)。

```bash
make verify-oom   # 端到端验收，退出码即结论
make test
make race
```

| 口径 | 实测 |
|---|---|
| 按评分命中 | 600/600，0 偏差 |
| 零误杀 | 0 次（不可行不杀） |
| 恢复 1 秒内 | ≈0.3ms |
| 内存 ≤16MB | ≈3.9MiB |
| 并发分配/可用为零 | 恰好填满、满账后全失败 |
| 反复触底稳定 | 50 轮一致 |
