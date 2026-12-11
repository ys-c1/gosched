# gosched

调度与资源限额实验骨架，每个模块可独立承载一道题。

## 模块一览

| 组 | 模块 |
|---|---|
| 调度核心 | rq、cfs、prio、affinity、preempt、latency、watchdog、accounting |
| 资源限额 | cgroupcpu、cgroupmem、throttle、quota、iolat |
| 拓扑与隔离 | numa、isolation、pin、migration |
| 负载形态 | batch、ioq、rt |
| 频率与电源 | freq、cstate、burst |
| 中断与 RCU | irq、rcu |
| 同步与锁 | futex、lockcont、share |
| 内存回收 | swap、oom、thp、**pagecache** |
| 容器与命名空间 | cgroupv2、mountns、freezer |
| 其他 | steal、wakeup、hotplug、pprof、dentry |

## pagecache：双列 LRU 页缓存回收

`internal/pagecache` 模拟 Linux 页缓存的回收优先级，解决「回收时脏页热页一起丢」
导致的命中率腰斩与磁盘读放大。

回收规则（`pagecache.go`）：

1. **只回收干净冷页**——脏页一律跳过，必须经 `Flush` 回写后才可回收；全脏装满时
   补页返回 `model.ErrFull`，而不是丢脏页，常驻内存永不超 `MaxPages × PageSize`。
2. **双列 LRU**——命中页提升进 active 列；active 超目标比例后冷端降级到 inactive；
   回收只扫 inactive 尾部，热页天然受保护。
3. **新页第二次机会**——新插入页带 `fresh` 标记，首次被回收扫到只摘标记不驱逐
   （对应内核 referenced-bit 机制），冷启动边界上命中率不骤降。
4. **并发安全**——所有路径在同一把 `RWMutex` 下，主动回收与补页被动回收共用
   唯一驱逐点 `evictLocked`，口径一致。

验收对应（`pagecache_test.go`，`go test -race ./internal/pagecache/`）：

| 验收项 | 测试 | 实测 |
|---|---|---|
| 只回收干净冷页 | `TestReclaimOnlyCleanCold` / `TestAllDirtyNoEviction` | 脏页零驱逐，回写后才可回收 |
| 命中率 ≥ 0.85 | `TestHitRateAndReadAmplification`（5 个随机种子） | 0.874–0.882 |
| 回收 1 秒内 | `TestReclaimWithinOneSecond` + `BenchmarkReclaim64MiB` | 64MiB 整列回收毫秒级 |
| 内存 ≤ 64MB | 各测试的 `MemoryBytes`/`Resident` 断言 | 永不超上限 |
| 冷启动不骤降 | `TestColdStartNoCliff` | 立即回收后重读命中率 1.0 |
| 并发读写 | `TestConcurrent`（8 goroutine × 2000 次混合操作） | `-race` 干净 |
| 全脏页极端 | `TestAllDirtyNoEviction` | 回收 0 页、写入报 `ErrFull`、内存不超限 |

同测试内置朴素 FIFO 对照器（不看冷热直接淘汰）：相同 Zipf 偏斜负载下命中率仅
0.67 左右、磁盘读放大约 2.6 倍，量化了题目描述的错误回收的代价。
