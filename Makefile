test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race -count=1 ./...

test-irq:
	go test -count=1 -v ./internal/irq/

verify-irq:
	go run ./cmd/irqverify

verify-irq-json:
	go run ./cmd/irqverify -json
