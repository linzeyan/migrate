# migrate — versioned SQL migrations: Go library and CLI.
#
#   make setup    install tools and the git hooks
#   make test     run all tests against SQLite and throwaway database containers
#   make check    everything CI gates on; run before push or tag

SHELL     := /bin/bash
OUT       := build
VERSION   ?=
RUN       := mise exec --
PLATFORMS := darwin/arm64 darwin/amd64 linux/amd64 linux/arm64 windows/amd64 windows/arm64

.DEFAULT_GOAL := help
.PHONY: help setup build test lint fmt check clean release

help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

setup: ## Install tools and the git hooks
	mise install
	go mod download
	git config core.hooksPath .githooks

build: ## Build the CLI into build/migrate
	go build -o $(OUT)/migrate ./cmd/migrate

test: ## All tests; needs docker for the server databases
	scripts/with-dbs.sh go test -count=1 -timeout 45m ./...

# The last line lets .githooks/pre-push skip a tree that already passed.
lint: ## Format and lint checks (run here and in pre-push, not in CI)
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }
	go vet ./...
	$(RUN) golangci-lint run ./...
	@git diff --quiet HEAD 2>/dev/null && git rev-parse 'HEAD^{tree}' >"$$(git rev-parse --git-path lint-ok)" || true

fmt: ## Format in place
	gofmt -w .

check: lint test ## Everything CI gates on

clean: ## Remove build output
	rm -rf $(OUT)

release: check ## Cross-compile release binaries into build/dist; needs VERSION=x.y.z
	@test -n "$(VERSION)" || { echo "VERSION is required: make release VERSION=x.y.z" >&2; exit 2; }
	@rm -rf $(OUT)/dist && mkdir -p $(OUT)/dist
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; ext=; [ $$os = windows ] && ext=.exe; \
		echo "build $$os/$$arch"; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch go build -trimpath \
			-ldflags "-s -w -X github.com/linzeyan/migrate/cli.Version=v$(VERSION)" \
			-o $(OUT)/dist/migrate-$(VERSION)-$$os-$$arch$$ext ./cmd/migrate || exit 1; \
	done
