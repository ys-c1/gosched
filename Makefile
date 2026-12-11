test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race -count=1 ./...

verify-share:
	go run ./cmd/shareverify

bench-share:
	go test ./internal/share/ -run='^$$' -bench=. -benchmem
