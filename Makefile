build:
	CGO_ENABLED=0 go build -o bin/sqlite-server ./cmd/sqlite-server

test:
	go test ./...

lint:
	go vet -unsafeptr=false ./...

.PHONY: build test lint
