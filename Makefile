test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race -count=1 ./...

verify-oom:
	go run ./cmd/oomverify

bench-oom:
	go test ./internal/oom/ -run='^$$' -bench=. -benchmem
