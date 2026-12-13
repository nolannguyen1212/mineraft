BINARY := mineraft
BIN_DIR := bin

.DEFAULT_GOAL := help
.PHONY: help build run cluster ui proto lint fmt test


help: ## show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "%-10s %s\n", $$1, $$2}'

build: ## build BINARY
	go build -o $(BIN_DIR)/$(BINARY) ./cmd/mineraft

run: ## run server
	go run ./cmd/mineraft

cluster: ## start a cluster of three nodes in docker, without the web page
	docker compose --profile headless up --build cluster

ui: ## start a cluster of three nodes and the web page on 127.0.0.1:8090
	docker compose up --build ui

proto: ## run protobuf gen
	buf generate

lint: ## golangci-lint
	golangci-lint run ./...

test: ## run tests
	go test -race ./...
