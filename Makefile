.PHONY: help install build run test test-coverage bench lint vet format security check \
	postman-run docker-build docker-up docker-down docker-logs docker-restart clean

BASE_URL := http://localhost:8080

APP_NAME := library-api
BINARY   := $(APP_NAME)
GO       := go
LDFLAGS  := -w -s
COMPOSE  := docker compose

BLUE  := \033[0;34m
GREEN := \033[0;32m
YELLOW := \033[0;33m
NC    := \033[0m

## help: Display this help message
help:
	@echo "$(BLUE)Library Management Backend - Makefile Commands$(NC)"
	@echo ""
	@grep -E '^## ' Makefile | sed 's/## /  /' | column -t -s ':'

## install: Download and verify Go module dependencies
install:
	$(GO) mod download
	$(GO) mod verify

## build: Build the api binary
build:
	@echo "$(GREEN)Building $(APP_NAME)...$(NC)"
	$(GO) build -ldflags="$(LDFLAGS)" -o $(BINARY) ./cmd/api

## run: Build and run the server
run: build
	./$(BINARY)

## test: Run all tests with race detection + coverage
test:
	@echo "$(GREEN)Running tests...$(NC)"
	$(GO) test -v -race -coverprofile=coverage.txt -covermode=atomic ./...

## test-coverage: Run tests and generate an HTML coverage report
test-coverage: test
	$(GO) tool cover -html=coverage.txt -o coverage.html
	@echo "$(GREEN)Coverage report: coverage.html$(NC)"

## bench: Run benchmarks
bench:
	$(GO) test -bench=. -benchmem ./...

## lint: Run golangci-lint
lint:
	golangci-lint run --timeout=5m ./...

## vet: Run go vet
vet:
	$(GO) vet ./...

## format: Format Go code
format:
	$(GO) fmt ./...
	gofmt -s -w .

## security: Run gosec static security analysis
security:
	@if command -v gosec > /dev/null; then \
		gosec ./...; \
	else \
		echo "$(YELLOW)gosec not installed: go install github.com/securego/gosec/v2/cmd/gosec@latest$(NC)"; \
	fi

## check: vet + lint + test + security — full pre-commit gate
check: vet lint test security
	@echo "$(GREEN)All checks passed!$(NC)"

## postman-run: Run the Postman collection against BASE_URL (default http://localhost:8080)
postman-run:
	@echo "$(GREEN)Running Postman collection against $(BASE_URL)...$(NC)"
	newman run postman/Library-Management-Backend.postman_collection.json -e postman/Library-Management-Backend.postman_environment.json --env-var "baseUrl=$(BASE_URL)"

## docker-build: Build the Docker image
docker-build:
	$(COMPOSE) build

## docker-up: Start the service with Docker Compose
docker-up:
	$(COMPOSE) up -d
	@echo "$(GREEN)API:    http://localhost:8080$(NC)"
	@echo "$(GREEN)Health: http://localhost:8080/health$(NC)"

## docker-down: Stop the service (add ARGS=-v to also wipe the data volume)
docker-down:
	$(COMPOSE) down $(ARGS)

## docker-logs: Tail logs
docker-logs:
	$(COMPOSE) logs -f

## docker-restart: Restart the service
docker-restart: docker-down docker-up

## clean: Clean build artifacts
clean:
	rm -f $(BINARY) library.db library.db-*
	rm -f coverage.txt coverage.html
	$(GO) clean

.DEFAULT_GOAL := help
