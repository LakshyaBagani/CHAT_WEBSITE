# make help shows all targets.
SHELL := bash
.DEFAULT_GOAL := help

# Each service adds its containers with one file in deploy/services/.
COMPOSE_FILES := deploy/compose.yaml $(sort $(wildcard deploy/services/*.yaml))
COMPOSE := docker compose --project-directory deploy --env-file deploy/.env $(addprefix -f ,$(COMPOSE_FILES))
MODULES = $$(go list -m -f '{{.Dir}}')
WAIT := deploy/scripts/wait-healthy.sh

.PHONY: help
help: ## Show this list
	@awk -F ':.*## ' '/^[a-z-]+:.*## / { printf "%-18s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

##
.PHONY: tools proto proto-check keys dev-secrets
tools: ## Install protoc and its Go plugins into bin/
	@deploy/scripts/install-tools.sh

proto: tools ## Generate Go code from the .proto files
	@deploy/scripts/generate-proto.sh

proto-check: ## Fail if the generated code is not up to date
	@before=$$(find proto -name '*.pb.go' | LC_ALL=C sort | xargs shasum); \
	$(MAKE) --no-print-directory proto; \
	after=$$(find proto -name '*.pb.go' | LC_ALL=C sort | xargs shasum); \
	diff <(echo "$$before") <(echo "$$after") || { echo "The generated code was old. Commit the new files." >&2; exit 1; }

keys: ## Make the key for signing login tokens, if there is none
	@deploy/scripts/generate-keys.sh

dev-secrets: ## Fill deploy/.env with random secrets, if they are missing
	@deploy/scripts/dev-secrets.sh

##
.PHONY: up down reset ps logs obs-up obs-down
up: dev-secrets keys bridge ## Build and start everything, and wait until it is healthy
	$(COMPOSE) up --detach --build
	@$(WAIT)

down: dev-secrets ## Stop everything; the data stays
	$(COMPOSE) --profile observability down

reset: dev-secrets ## Stop everything and DELETE all local data
	$(COMPOSE) --profile observability down --volumes

ps: dev-secrets ## Show the containers
	$(COMPOSE) --profile observability ps --all

logs: dev-secrets ## Follow the logs; one service: make logs s=chat
	$(COMPOSE) --profile observability logs --follow --tail 100 $(s)

OBSERVABILITY := otel-collector prometheus loki tempo grafana

obs-up: dev-secrets ## Start Grafana (localhost:13000), Prometheus, Loki and Tempo
	$(COMPOSE) --profile observability up --detach --no-deps $(OBSERVABILITY)
	@$(WAIT)

obs-down: dev-secrets ## Stop them; their data stays
	$(COMPOSE) --profile observability rm --stop --force $(OBSERVABILITY)

##
.PHONY: bridge bookkeeper-image
bridge: ## Build the way to BookKeeper, a Java program
	@mvn --quiet --batch-mode --file services/chat/bridge/pom.xml package

bookkeeper-image: bridge ## Build the image that the integration tests need
	@docker build --quiet --tag chatapp/bookkeeper --file deploy/image/bookkeeper.Dockerfile .

##
.PHONY: fmt lint test test-integration verify-bkonly e2e e2e-chaos load tidy
fmt: ## Format the Go code
	@gofmt -w $(MODULES) deploy/image

lint: ## Check format, go vet and go.mod files
	@bad=$$(gofmt -l $(MODULES) deploy/image); \
	if [ -n "$$bad" ]; then echo "Not formatted (make fmt):"; echo "$$bad"; exit 1; fi
	@for dir in $(MODULES); do \
	  echo "lint $${dir#$(CURDIR)/}"; \
	  (cd "$$dir" && go vet ./... && go vet -tags integration,e2e ./... && go vet -tags chaos ./... && go vet -tags verify ./... && GOWORK=off go mod tidy -diff) || exit 1; \
	done

test: ## Run the unit tests with the race detector
	@for dir in $(MODULES); do (cd "$$dir" && go test -race ./...) || exit 1; done

test-integration: bookkeeper-image ## Run all tests, also those that start containers
	@for dir in $(MODULES); do (cd "$$dir" && go test -race -tags integration -timeout 60m ./...) || exit 1; done

verify-bkonly: ## Prove that everything is built and runs without Cassandra
	@scripts/verify-bkonly.sh

e2e: ## Test everything together; needs make up
	@cd test/e2e && go test -race -tags e2e -count=1 -parallel 32 -timeout 5m .

# The tests put the containers back themselves. The rest is for a test program
# that was killed.
e2e-chaos: ## The same while containers are killed, stopped and paused
	@(cd test/e2e && go test -race -tags chaos -count=1 -timeout 20m -v .); code=$$?; \
	docker ps --quiet --filter label=com.docker.compose.project=chatapp --filter status=paused | xargs docker unpause; \
	$(WAIT) 60 || { $(COMPOSE) up --detach --no-recreate && $(WAIT); }; \
	exit $$code

load: ## Play 2 users against it for 5 minutes; more: make load p="small -break"
	@test/load/local.sh $(or $(p),pair)

tidy: ## Tidy the go.mod files
	@for dir in $(MODULES); do (cd "$$dir" && GOWORK=off go mod tidy) || exit 1; done
