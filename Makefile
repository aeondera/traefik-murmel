# Two Go modules: the plugin in the repository root, the server in server/.
# `make check` is what has to pass before a change is done; see AGENTS.md.

YAEGI_V0 := v0.16.3

.DEFAULT_GOAL := help
.PHONY: help fmt lint test yaegi check e2e image hooks

help: ## List the targets
	@awk -F':.*## ' '/^[a-z0-9-]+:.*## / {printf "  %-8s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt: ## Format both modules
	golangci-lint fmt ./...
	cd server && golangci-lint fmt ./...

lint: ## Check formatting and lint both modules and the scripts (needs golangci-lint v2, shellcheck)
	shellcheck -x scripts/*.sh .githooks/pre-commit
	golangci-lint fmt --diff ./...
	golangci-lint run ./...
	cd server && golangci-lint fmt --diff ./...
	cd server && golangci-lint run ./...

test: ## Unit tests of both modules, with the race detector
	go test -race -count=1 ./...
	cd server && go test -race -count=1 ./...

yaegi: ## Plugin tests interpreted (Yaegi v0) and the smoke test (Yaegi v2)
	go run github.com/traefik/yaegi/cmd/yaegi@$(YAEGI_V0) test -v .
	scripts/yaegi-smoke.sh

check: lint test yaegi ## Everything except the end-to-end test

e2e: ## End-to-end test in a real Traefik (needs a Docker daemon)
	scripts/e2e.sh

image: ## Build the server image
	docker build -t traefik-murmel server

hooks: ## Run `make lint` before every commit in this clone
	git config core.hooksPath .githooks
