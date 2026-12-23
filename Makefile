HOST_PLATFORM := $(shell go env GOOS)_$(shell go env GOARCH)

build:
	CGO_ENABLED=0 go build -o bin/sqlite-server ./cmd/sqlite-server
	@for f in lib/$(HOST_PLATFORM)/libsqlite_server_sqlite3.* lib/$(HOST_PLATFORM)/libturso_sqlite3.*; do \
		[ -f "$$f" ] && cp "$$f" bin/; \
	done; true

engine:
	./scripts/build-engine.sh

test: engine
	go test ./...

lint:
	go vet -unsafeptr=false ./...

e2e: engine
	E2E_NODE=1 go test -tags e2e ./test/e2e/ -v -count=1

release:
	./scripts/release.sh

smoke:
	./deploy/linux/smoke.sh

.PHONY: build engine test lint e2e release smoke
