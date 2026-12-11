test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race -count=1 ./internal/mountns/...

verify-mountns:
	go run ./cmd/mountnsverify

verify-mountns-json:
	go run ./cmd/mountnsverify -json

bench-mountns:
	go test ./internal/mountns/ -run='^$$' -bench=. -benchmem
