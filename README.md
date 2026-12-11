# gosched

调度与资源限额骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |

## 第二批模块与验收入口

第二批新增频率/空闲/中断/RCU/锁/内存回收/命名空间/热插拔/剖析等 20 个模块，
每个模块保留骨架测试并可独立 `go test ./internal/<mod>/`。

其中 `internal/irq`（网卡中断亲和与软中断分布）针对“中断集中在 0 号核、
软中断积压 42000、整批丢弃”的题面，提供确定性事故复现、亲和/RPS 热修仿真与
14 条验收门（四项验收 × 正常/翻倍流量 + 10s 不漂移 + 并发/单网卡两端对账）：

```bash
make verify-irq          # 文本验收报告，14/14 PASS 时退出码 0
make verify-irq-json     # 同一份报告的 JSON
go test -count=1 -v ./internal/irq/
go test -race -count=1 ./internal/irq/
```

诊断与证据见 [docs/irq.md](docs/irq.md)。
