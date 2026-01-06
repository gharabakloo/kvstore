# Distributed Key-Value Store

A production-ready distributed key-value store inspired by Amazon Dynamo and Apache Cassandra, built in Go. Designed for high availability, fault tolerance, and horizontal scalability.

[![Go Version](https://img.shields.io/badge/Go-1.25+-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Features

### Core Capabilities
- **LSM-Tree Storage Engine** - Write-optimized storage with Memtable, SSTables, and Write-Ahead Log (WAL)
- **Consistent Hashing** - Automatic data partitioning with virtual nodes for balanced distribution
- **Tunable Consistency** - Configurable quorum-based replication (N/R/W parameters)
- **High Availability** - Handles node failures gracefully with multiple consistency levels
- **Read Repair** - Automatic detection and repair of stale replicas during reads
- **Hinted Handoff** - Ensures writes succeed even when replicas are temporarily down
- **Anti-Entropy** - Merkle tree-based background synchronization for data consistency
- **Conflict Resolution** - Vector clocks for detecting and resolving concurrent updates

### Reliability
- **Gossip Protocol** - SWIM-based membership and failure detection
- **Circuit Breakers** - Protection against cascading failures
- **Connection Pooling** - Efficient resource management for inter-node communication
- **Bloom Filters** - Reduced disk I/O for read operations
- **Background Compaction** - Automatic SSTable merging and tombstone cleanup

### Operational
- **RESTful HTTP API** - Simple JSON-based interface for all operations
- **Multiple Configuration Profiles** - Pre-tuned settings for different use cases
- **Prometheus Metrics** - Built-in monitoring and observability
- **TLS Support** - Encrypted communication between nodes and clients
- **Authentication & Authorization** - JWT, API keys, and RBAC support

## Quick Start

### Prerequisites
- Go 1.25 or later
- Make (optional, for convenience commands)

### Installation

```bash
# Clone the repository
git clone https://github.com/gharabakloo/kvstore.git
cd kvstore

# Build the binary
make build

# Or build manually
go build -o build/kvstore ./cmd/server
```

### Running a Single Node

```bash
# Start a single node with default settings
./build/kvstore

# Or using make
make run
```

The server will start on `http://localhost:8080` by default.

### Running a Cluster

```bash
# Terminal 1 - Start first node (seed)
./build/kvstore --node-id=node1 --bind=127.0.0.1:7001 --http=127.0.0.1:8081 --data=/tmp/kvstore/node1

# Terminal 2 - Start second node
./build/kvstore --node-id=node2 --bind=127.0.0.1:7002 --http=127.0.0.1:8082 --data=/tmp/kvstore/node2 --seeds=127.0.0.1:7001

# Terminal 3 - Start third node
./build/kvstore --node-id=node3 --bind=127.0.0.1:7003 --http=127.0.0.1:8083 --data=/tmp/kvstore/node3 --seeds=127.0.0.1:7001

# Or use the convenience command
make run-cluster
```

### Using Docker

```bash
# Build the Docker image
make docker

# Start a 3-node cluster
make docker-up

# View logs
make docker-logs

# Stop the cluster
make docker-down
```

## Usage

### Basic Operations

```bash
# PUT - Write a key-value pair
curl -X PUT http://localhost:8080/keys/mykey \
  -H "Content-Type: application/json" \
  -d '{"value": "hello world"}'

# GET - Read a value
curl http://localhost:8080/keys/mykey

# DELETE - Remove a key
curl -X DELETE http://localhost:8080/keys/mykey

# LIST - List all keys (with pagination)
curl "http://localhost:8080/keys?limit=100&offset=0"
```

### Advanced Operations

```bash
# GET with consistency level
curl "http://localhost:8080/keys/mykey?consistency=quorum"

# Batch operations
curl -X POST http://localhost:8080/batch \
  -H "Content-Type: application/json" \
  -d '{
    "operations": [
      {"type": "put", "key": "key1", "value": "value1"},
      {"type": "put", "key": "key2", "value": "value2"},
      {"type": "delete", "key": "key3"}
    ]
  }'

# Cluster status
curl http://localhost:8080/admin/cluster/status

# Node health
curl http://localhost:8080/health

# Metrics (Prometheus format)
curl http://localhost:8080/metrics
```

## Configuration

### Configuration Profiles

The system includes pre-configured profiles for common use cases:

| Profile | N | R | W | Use Case |
|---------|---|---|---|----------|
| `balanced` (default) | 3 | 2 | 2 | General purpose, good balance of consistency and availability |
| `high-throughput` | 3 | 1 | 1 | Maximum write performance, eventual consistency |
| `strong-consistency` | 3 | 3 | 1 | Strong read consistency, tolerates R-1 failures |
| `high-availability` | 5 | 2 | 2 | Tolerates more node failures |

```bash
# Use a specific profile
./build/kvstore --profile=high-throughput
```

### Command-Line Flags

```bash
./build/kvstore \
  --node-id=node1              # Unique node identifier
  --bind=0.0.0.0:7000          # Cluster communication address
  --http=0.0.0.0:8080          # HTTP API address
  --data=/var/lib/kvstore      # Data directory
  --seeds=node2:7000,node3:7000 # Seed nodes for cluster joining
  --profile=balanced           # Configuration profile
  --env=local                  # Environment: local, dev, stage, production
  --log-level=INFO             # Log level: DEBUG, INFO, WARN, ERROR, FATAL, OFF
  --log-file=/var/log/kv.log   # Log file path (enables file logging)
  --tls                        # Enable TLS
  --tls-cert=cert.pem         # TLS certificate
  --tls-key=key.pem           # TLS private key
  --auth                       # Enable authentication
  --admin-user=admin          # Admin username
  --admin-pass=secret         # Admin password
```

### Configuration File

```yaml
# config.yaml
node:
  id: node1
  bind_address: 0.0.0.0:7000
  http_address: 0.0.0.0:8080
  data_dir: /var/lib/kvstore

cluster:
  seeds:
    - node2:7000
    - node3:7000

replication:
  factor: 3
  read_quorum: 2
  write_quorum: 2

storage:
  memtable_size: 64MB
  wal_sync_mode: periodic
  compaction_interval: 1h

security:
  tls_enabled: true
  tls_cert: /path/to/cert.pem
  tls_key: /path/to/key.pem
  auth_enabled: true

logging:
  level: INFO                  # DEBUG, INFO, WARN, ERROR, FATAL, OFF
  output: stdout               # stdout, stderr, file, both
  file_path: /var/log/kvstore.log
  format: text                 # text or json
  max_file_size_mb: 100
  max_backups: 5
  include_caller: false
```

```bash
./build/kvstore --config=config.yaml
```

### Logging

The system uses structured logging with configurable levels:

| Level | Description |
|-------|-------------|
| `DEBUG` | Verbose operational details (RPC calls, sync operations, connection pooling) |
| `INFO` | Normal operations (startup, shutdown, backup/restore, node discovery) |
| `WARN` | Recoverable issues (timeouts, failed RPCs, authentication failures, rate limiting) |
| `ERROR` | Error conditions (rebuild failures, persist errors, critical event drops) |
| `FATAL` | Unrecoverable errors (causes shutdown) |

**Environment Presets:**
- `local`/`dev`: DEBUG level, text format to stdout
- `stage`: INFO level, JSON format
- `production`: WARN level, JSON format to file with rotation

```bash
# Run with debug logging
./build/kvstore --log-level=DEBUG

# Production logging to file
./build/kvstore --env=production --log-file=/var/log/kvstore.log
```

## Architecture

### System Overview

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │ HTTP
       ▼
┌─────────────────────────────────────────┐
│          HTTP API Layer                  │
└──────┬──────────────────────────────────┘
       │
       ▼
┌─────────────────────────────────────────┐
│      Replication Coordinator             │
│  (Quorum, Vector Clocks, Read Repair)   │
└──────┬──────────────────────────────────┘
       │
       ├────────────┬─────────────┬────────────┐
       ▼            ▼             ▼            ▼
   ┌────────┐  ┌────────┐    ┌────────┐  ┌────────┐
   │ Node 1 │  │ Node 2 │    │ Node 3 │  │ Node N │
   └───┬────┘  └───┬────┘    └───┬────┘  └───┬────┘
       │           │             │           │
       │       Gossip Protocol (Membership)  │
       │◄──────────┼─────────────┼──────────►│
       │           │             │           │
   ┌───▼────┐  ┌───▼────┐    ┌───▼────┐  ┌───▼────┐
   │Storage │  │Storage │    │Storage │  │Storage │
   │ Engine │  │ Engine │    │ Engine │  │ Engine │
   │(LSM)   │  │(LSM)   │    │(LSM)   │  │(LSM)   │
   └────────┘  └────────┘    └────────┘  └────────┘
```

### Write Path

1. Client sends write request to any node
2. Coordinator uses consistent hashing to determine N replicas
3. Write sent to W replicas in parallel
4. Each replica: WAL → Memtable → (async) SSTable flush
5. If replica unavailable: Hinted handoff stores hint
6. Return success when W nodes acknowledge

### Read Path

1. Client sends read request to any node
2. Coordinator reads from R replicas in parallel
3. Vector clocks used to resolve conflicts
4. Latest version returned to client
5. Background read repair updates stale replicas

### Data Structure

```
Storage Engine (LSM-Tree):
  ┌─────────────┐
  │  Memtable   │ (In-memory, sorted)
  └──────┬──────┘
         │ Flush (when full)
         ▼
  ┌─────────────┐
  │ Immutable   │
  │ Memtable    │
  └──────┬──────┘
         │ Write to disk
         ▼
  ┌─────────────┐
  │  SSTable 1  │───┐
  ├─────────────┤   │
  │  SSTable 2  │   ├─ Compaction
  ├─────────────┤   │  (Background)
  │  SSTable N  │───┘
  └─────────────┘
         │
         ▼
  ┌─────────────┐
  │ Compacted   │
  │  SSTable    │
  └─────────────┘
```

## Technical Documentation

Detailed documentation on the distributed systems techniques and algorithms used in this project:

### Storage Engine

| Document | Description |
|----------|-------------|
| [LSM-Tree Storage](docs/lsm-tree-storage.md) | Log-Structured Merge-Tree architecture: Memtable, WAL, SSTables, and read/write paths |
| [Compaction Strategies](docs/compaction-strategies.md) | Four compaction strategies: Leveled, Size-Tiered, Universal, and FIFO |
| [Bloom Filters](docs/bloom-filters.md) | Probabilistic data structure for reducing disk reads |
| [Skip List](docs/skip-list.md) | In-memory sorted data structure for the Memtable |
| [Prefix Compression](docs/prefix-compression.md) | Key compression technique in SSTable data blocks |

### Distributed Systems

| Document | Description |
|----------|-------------|
| [Consistent Hashing](docs/consistent-hashing.md) | Hash ring with virtual nodes for data partitioning |
| [Quorum Replication](docs/quorum-replication.md) | N/R/W quorum model, vector clocks, and read repair |
| [Gossip Protocol](docs/gossip-protocol.md) | SWIM-based protocol for membership and failure detection |
| [Merkle Trees](docs/merkle-trees.md) | Hash trees for anti-entropy synchronization |
| [Hinted Handoff](docs/hinted-handoff.md) | Temporary failure handling for write availability |

### Resilience & Performance

| Document | Description |
|----------|-------------|
| [Circuit Breaker](docs/circuit-breaker.md) | Pattern for preventing cascading failures |
| [Connection Pooling](docs/connection-pooling.md) | TCP connection reuse for efficient RPC |
| [Rate Limiting](docs/rate-limiting.md) | Token bucket algorithm for controlling operation rates |

## Development

### Running Tests

```bash
# Run all tests
make test

# Run tests with coverage
make test-coverage

# Run tests for specific package
go test -v ./pkg/storage

# Run specific test
go test -run TestStorageEngine ./pkg/storage

# Run benchmarks
make bench
```

### Code Quality

```bash
# Format code
make fmt

# Run linter
make lint

# Clean build artifacts
make clean
```

### Project Structure

```
kvstore/
├── cmd/
│   └── server/           # Main server entry point
├── config/               # Configuration profiles and management
├── pkg/
│   ├── antientropy/      # Merkle tree-based replica synchronization
│   ├── api/              # HTTP API handlers and middleware
│   ├── backup/           # Backup and restore functionality
│   ├── circuitbreaker/   # Circuit breaker pattern for fault tolerance
│   ├── client/           # Go client library for the KV store
│   ├── cluster/          # Cluster node coordination and RPC
│   ├── connpool/         # TCP connection pooling
│   ├── consistenthash/   # Consistent hashing ring with virtual nodes
│   ├── gossip/           # SWIM-based membership and failure detection
│   ├── hintedhandoff/    # Temporary storage for unavailable replicas
│   ├── integration/      # Integration test utilities
│   ├── log/              # Structured logging with levels
│   ├── metrics/          # Prometheus metrics collection
│   ├── ratelimit/        # Rate limiting for API and internal ops
│   ├── replication/      # Quorum-based replication coordinator
│   ├── security/         # TLS, authentication, and RBAC
│   └── storage/          # LSM-tree storage engine (memtable, SSTable, WAL)
└── build/                # Build output directory
```

## Performance

### Benchmarks

Typical performance on commodity hardware (4 cores, 16GB RAM, SSD):

- **Write throughput**: ~50,000 writes/sec (W=1), ~20,000 writes/sec (W=2)
- **Read throughput**: ~100,000 reads/sec (R=1), ~60,000 reads/sec (R=2)
- **Latency (p99)**:
  - Writes: <5ms (W=2)
  - Reads: <3ms (R=2)

### Tuning Tips

1. **High Write Throughput**: Use `high-throughput` profile or W=1
2. **Strong Consistency**: Set R+W > N (e.g., R=2, W=2, N=3)
3. **Low Latency**: Reduce replication factor, use SSD storage
4. **Large Dataset**: Increase memtable size, adjust compaction intervals

## Monitoring

### Prometheus Metrics

The `/metrics` endpoint exposes:

- `kvstore_requests_total{method, status}` - Request counters
- `kvstore_request_duration_seconds{method}` - Request latency histogram
- `kvstore_storage_keys` - Number of keys stored
- `kvstore_storage_bytes` - Total storage size
- `kvstore_compaction_duration_seconds` - Compaction time
- `kvstore_gossip_members` - Active cluster members
- `kvstore_replication_lag_seconds` - Replication lag

### Health Checks

```bash
# Basic health check
curl http://localhost:8080/health

# Detailed cluster status
curl http://localhost:8080/admin/cluster/status
```

## Security

### TLS Configuration

```bash
# Generate self-signed certificates (development only)
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -days 365 -nodes

# Start with TLS
./build/kvstore --tls --tls-cert=cert.pem --tls-key=key.pem
```

### Authentication

```bash
# Start with authentication enabled
./build/kvstore --auth --admin-user=admin --admin-pass=secretpassword

# Get access token
TOKEN=$(curl -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"secretpassword"}' | jq -r .token)

# Use token in requests
curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/keys/mykey
```

## Troubleshooting

### Common Issues

**Problem**: Node fails to join cluster
```bash
# Check seed nodes are reachable
ping <seed-node>

# Verify firewall allows traffic on cluster port
telnet <seed-node> 7000

# Enable debug logging to see detailed connection info
./build/kvstore --log-level=DEBUG

# Check logs for connection errors
tail -f /var/log/kvstore.log
```

**Problem**: High read latency
```bash
# Check compaction status
curl http://localhost:8080/metrics | grep compaction

# Verify read quorum setting
curl http://localhost:8080/admin/config

# Consider lowering R value for faster reads
```

**Problem**: Data inconsistency
```bash
# Trigger manual anti-entropy repair
curl -X POST http://localhost:8080/admin/repair

# Check vector clock conflicts
curl http://localhost:8080/keys/conflicting-key?show_siblings=true
```

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

### Guidelines

- Follow Go best practices and the existing code style
- Add tests for new features
- Update documentation as needed
- Ensure all tests pass: `make test`
- Run linter: `make lint`

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

Inspired by:
- [Amazon Dynamo](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) - Highly available key-value store
- [Apache Cassandra](https://cassandra.apache.org/) - Distributed NoSQL database
- [Riak](https://riak.com/) - Distributed database

Built with:
- Go 1.25+ - Performance and concurrency
- LSM-tree architecture - Write-optimized storage
- Consistent hashing - Data partitioning
- Vector clocks - Conflict detection

## Contact

For questions, issues, or discussions:
- Open an issue on GitHub

---

**Note**: This is a learning/reference implementation. For production use, consider proven solutions like Cassandra, Riak, or ScyllaDB.
