GO ?= go
COVER_MIN ?= 95
MODULES := . examples/announce consul k8s
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test cover programs check vuln integration integration-consul

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		$(GO) test -race -shuffle=on -count=1 -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" > "$$tmp/report" && \
		awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)

programs: ## Run the standalone example programs
	cd examples/announce && $(GO) run .

check: fmt-check tidy vet fix cover programs ## Run the repository checks

integration: integration-consul ## Run the registry integration suite in Docker

integration-consul: ## Start Consul and exercise registration and blocking discovery
	@set -eu; id=$$(docker run -d --rm -p 127.0.0.1::8500 hashicorp/consul:1.21.5@sha256:6126c30072690cb3173a450ff5bde120c3a01e11c9dccab83b1b2314d4c828bd agent -dev -client=0.0.0.0); \
	trap 'docker rm -f "$$id" >/dev/null 2>&1 || true' EXIT; \
	addr=http://$$(docker port "$$id" 8500/tcp); \
	for n in $$(seq 1 60); do curl -fsS "$$addr/v1/status/leader" >/dev/null 2>&1 && break; sleep 1; done; \
	cd consul && CONSUL_ADDR="$$addr" $(GO) test -race -count=1 -tags=integration -run '^TestRegistrationLifecycle$$' ./...
