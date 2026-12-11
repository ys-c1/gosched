.PHONY: test vet race build verify-pprof bench-pprof

test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race -count=1 ./...

build:
	go build ./...

# 端到端验收：退出码 0 即八项门全部通过（四项硬指标 + 对账 + 开关稳定）。
verify-pprof:
	go run ./cmd/pprofverify

bench-pprof:
	go test ./internal/pprof/ -run='^$$' -bench=. -benchmem
