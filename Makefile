BINARY := mineraft
BIN_DIR := bin

.DEFAULT_GOAL := help
.PHONY: help build run proto lint fmt test


help: ## show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "%-10s %s\n", $$1, $$2}'

build: ## build BINARY
	go build -o $(BIN_DIR)/$(BINARY) ./cmd/mineraft

run: ## run server
	go run ./cmd/mineraft

proto: ## run protobuf gen
	buf generate

lint: ## golangci-lint
	golangci-lint run ./...

test: ## run tests
	go test -race ./...
