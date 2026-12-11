test:
	go test ./...

vet:
	go vet ./...

verify-burst:
	bash scripts/verify_burst.sh

.PHONY: test vet verify-burst
