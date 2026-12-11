#!/usr/bin/env bash
# burst（容器组配额 100 + 突发 20）验收闸门。
#
# 题目四项硬门槛 + 两个对账端点，逐条对应到仓库里的可执行测试：
#
#   门槛 1 不超配额加突发（Used <= 120）
#       TestChargeHardCapSequential / TestBurstBoundaryCountAccurate /
#       TestIncidentReplay1200OverIssuancesAccounted /
#       TestConcurrentContainersReconcile /
#       TestConcurrentMixedChunkLedgerConservation /
#       TestConcurrentBoundarySingleRemainingSlot
#   门槛 2 零超发、笔笔记账（1200 次超发全拒且入账，守恒闭合）
#       TestIncidentReplay1200OverIssuancesAccounted /
#       TestConcurrentMixedChunkLedgerConservation /
#       TestStatsSnapshotConsistent
#   门槛 3 判定 10 微秒内
#       TestDecisionLatencyWithin10Microseconds（批计时硬门 + 逐笔分布）
#       BenchmarkCharge / BenchmarkChargeParallel（ns/op 佐证）
#   门槛 4 内存不超 8MB
#       TestMemoryFootprintUnder8MB（2 万个组窗口存活堆增量）
#   端点 A 并发容器对账
#       TestConcurrentContainersReconcile（64 容器 ×1000，分账和==组台账==120）
#   端点 B 额度用尽边界计数仍准
#       TestBurstBoundaryCountAccurate / TestConcurrentBoundarySingleRemainingSlot
#   缺陷机制对照
#       TestBeforeAfterSplitDecisionContrast（旧 split 协议受控交错越顶 240）
#
# 用法：bash scripts/verify_burst.sh
set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v go >/dev/null 2>&1; then
  export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go/bin"
fi
GO="${GO:-go}"
LOGDIR="artifacts/verify-logs"
mkdir -p "$LOGDIR"

echo "== [1/8] gofmt 检查（internal/burst 与 cmd/burstverify） =="
unformatted="$(gofmt -l internal/burst cmd/burstverify)"
if [ -n "${unformatted}" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "${unformatted}"
  exit 1
fi
echo "gofmt clean"

echo "== [2/8] go vet ./... =="
"${GO}" vet ./... 2>&1 | tee "$LOGDIR/vet.log"

echo "== [3/8] go build ./... =="
"${GO}" build ./... 2>&1 | tee "$LOGDIR/build.log"
echo "build ok"

echo "== [4/8] burst 验收测试（-v，逐条口径与实测报告） =="
"${GO}" test -count=1 -v ./internal/burst/ 2>&1 | tee "$LOGDIR/burst-test.log"

echo "== [5/8] 全仓测试 go test ./... =="
"${GO}" test -count=1 ./... 2>&1 | tee "$LOGDIR/all-test.log"

echo "== [6/8] 并发/边界/守恒/延迟/内存 竞态压测（-race -count=3 全包） =="
"${GO}" test -race -count=3 ./internal/burst/ 2>&1 | tee "$LOGDIR/burst-race.log"

echo "== [7/8] 判定热路径基准（ns/op 与分配） =="
"${GO}" test -run '^$' -bench 'Benchmark' -benchmem -count=1 ./internal/burst/ 2>&1 | tee "$LOGDIR/burst-bench.log"

echo "== [8/8] 事故场景端到端验收程序（四项门槛+两端点+对照，退出码即结论） =="
"${GO}" run ./cmd/burstverify 2>&1 | tee "$LOGDIR/burst-incident.log"

echo
echo "ALL BURST GATES PASSED"
echo "证据日志：$LOGDIR/"
