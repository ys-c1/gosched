# gosched

调度与资源限额骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting、wakeup |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |

## wakeup 唤醒路径优化

旧路径把所有被唤醒任务排进一把全局锁保护的单一队列：单次唤醒 37µs，其中
队列等待 30µs（81%）。优化路径（`internal/wakeup`）：

- 每 CPU 一个分片环形队列，唤醒只锁目标分片，临界区缩成一次环形写入；
- 空队列走 `TryPop` 快速路径，忙分片可向空闲分片 `Steal`，打满先 spill 再背压；
- 主动背压（`WakeBackpressure`）把分片深度压在水线以内，持续压测占比不反弹。

验收口径（确定性成本模型，模拟微秒；见 `engine_test.go`）：单次唤醒 ≤10µs、
队列占比 <30%、业务 p99 ≤10ms、常驻内存 ≤8MB；并发唤醒零丢失、空队列安全，
5 个高并发窗口（32 生产者 × 2 万唤醒）指标不反弹。
