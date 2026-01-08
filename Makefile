.PHONY: build test bench clean docker docker-up docker-down run

# Build variables
BINARY_NAME=kvstore
BUILD_DIR=./build
MAIN_PATH=./cmd/kvstore

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOCLEAN=$(GOCMD) clean
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod

# Build the binary
build:
	@echo "Building..."
	@mkdir -p $(BUILD_DIR)
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PATH)

# Build for Linux (for Docker)
build-linux:
	@echo "Building for Linux..."
	@mkdir -p $(BUILD_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME)-linux $(MAIN_PATH)

# Run tests
test:
	@echo "Running tests..."
	$(GOTEST) -v ./...

# Run tests with coverage
test-coverage:
	@echo "Running tests with coverage..."
	$(GOTEST) -v -coverprofile=coverage.out ./...
	$(GOCMD) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

# Run benchmarks
bench:
	@echo "Running benchmarks..."
	$(GOTEST) -bench=. -benchmem ./...

# Clean build artifacts
clean:
	@echo "Cleaning..."
	$(GOCLEAN)
	rm -rf $(BUILD_DIR)
	rm -f coverage.out coverage.html

# Download dependencies
deps:
	@echo "Downloading dependencies..."
	$(GOMOD) download
	$(GOMOD) tidy

# Build Docker image
docker:
	@echo "Building Docker image..."
	docker build -t kvstore:latest .

# Start Docker cluster
docker-up:
	@echo "Starting cluster..."
	docker-compose up -d
	@echo "Cluster started. Nodes available at:"
	@echo "  Node 1: http://localhost:8081"
	@echo "  Node 2: http://localhost:8082"
	@echo "  Node 3: http://localhost:8083"

# Stop Docker cluster
docker-down:
	@echo "Stopping cluster..."
	docker-compose down

# View Docker logs
docker-logs:
	docker-compose logs -f

# Run single node locally
run:
	@echo "Starting single node..."
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PATH)
	$(BUILD_DIR)/$(BINARY_NAME) --node-id=single --http=:8080 --data=/tmp/kvstore/node-single

# Run 3-node cluster locally
# Gossip port = Bind port + 1000 (e.g., bind=7001 -> gossip=8001)
run-cluster:
	@echo "Starting local cluster..."
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PATH)
	@rm -rf /tmp/kvstore/node-1 /tmp/kvstore/node-2 /tmp/kvstore/node-3
	@mkdir -p /tmp/kvstore/node-1 /tmp/kvstore/node-2 /tmp/kvstore/node-3
	@echo "Starting node-1 (seed node)..."
	$(BUILD_DIR)/$(BINARY_NAME) --node-id=node-1 --http=:8081 --bind=:7001 --data=/tmp/kvstore/node-1 &
	@sleep 3
	@echo "Starting node-2..."
	$(BUILD_DIR)/$(BINARY_NAME) --node-id=node-2 --http=:8082 --bind=:7002 --data=/tmp/kvstore/node-2 --seeds=127.0.0.1:8001 &
	@sleep 3
	@echo "Starting node-3..."
	$(BUILD_DIR)/$(BINARY_NAME) --node-id=node-3 --http=:8083 --bind=:7003 --data=/tmp/kvstore/node-3 --seeds=127.0.0.1:8001 &
	@sleep 3
	@echo ""
	@echo "Cluster started! Test with:"
	@echo "  curl -X PUT http://localhost:8081/kv/hello -d 'world'"
	@echo "  curl http://localhost:8082/kv/hello"
	@echo "  curl http://localhost:8081/cluster/members"
	@echo ""
	@echo "Stop with: make stop-cluster"

# Stop local cluster
stop-cluster:
	@echo "Stopping cluster..."
	@pkill -f 'kvstore --node-id' 2>/dev/null || true
	@echo "Cluster stopped"

# Test API
test-api:
	@echo "Testing API..."
	@echo "PUT test:"
	curl -X PUT http://localhost:8080/kv/test-key -d "test-value" && echo
	@echo "GET test:"
	curl http://localhost:8080/kv/test-key && echo
	@echo "DELETE test:"
	curl -X DELETE http://localhost:8080/kv/test-key && echo
	@echo "Health:"
	curl http://localhost:8080/health && echo
	@echo "Stats:"
	curl http://localhost:8080/stats && echo

# Load test
load-test:
	@echo "Running load test..."
	@for i in $$(seq 1 1000); do \
		curl -s -X PUT http://localhost:8080/kv/key-$$i -d "value-$$i" > /dev/null; \
	done
	@echo "Wrote 1000 keys"
	@echo "Stats:"
	@curl -s http://localhost:8080/stats | jq .

# Format code
fmt:
	@echo "Formatting code..."
	$(GOCMD) fmt ./...

# Lint code
lint:
	@echo "Linting code..."
	@if command -v golangci-lint &> /dev/null; then \
		golangci-lint run; \
	else \
		echo "golangci-lint not installed"; \
	fi

# Help
help:
	@echo "Available targets:"
	@echo "  build         - Build the binary"
	@echo "  build-linux   - Build for Linux"
	@echo "  test          - Run tests"
	@echo "  test-coverage - Run tests with coverage"
	@echo "  bench         - Run benchmarks"
	@echo "  clean         - Clean build artifacts"
	@echo "  deps          - Download dependencies"
	@echo "  docker        - Build Docker image"
	@echo "  docker-up     - Start Docker cluster"
	@echo "  docker-down   - Stop Docker cluster"
	@echo "  docker-logs   - View Docker logs"
	@echo "  run           - Run single node locally"
	@echo "  run-cluster   - Run 3-node cluster locally"
	@echo "  stop-cluster  - Stop local cluster"
	@echo "  test-api      - Test API endpoints"
	@echo "  load-test     - Run simple load test"
	@echo "  fmt           - Format code"
	@echo "  lint          - Lint code"
