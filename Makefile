build:
	CGO_ENABLED=0 go build -o bin/sqlite-server ./cmd/sqlite-server

test:
	go test ./...

lint:
	go vet -unsafeptr=false ./...

e2e:
	E2E_NODE=1 go test -tags e2e ./test/e2e/ -v -count=1

.PHONY: build test lint e2e
