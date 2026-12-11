test:
	go test ./...

vet:
	go vet ./...

accept:
	go run ./cmd/freqverify

race-freq:
	go test -race ./internal/freq
