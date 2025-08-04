# Redis Clone

A Redis-compatible server implementation written in Go, supporting core Redis features including replication, transactions, blocking operations, and persistence.

## Features

### Core Data Types
- **Strings**: GET, SET, INCR with expiration support
- **Lists**: RPUSH, LPUSH, LPOP, LRANGE, LLEN, BLPOP
- **Streams**: XADD, XRANGE, XREAD with blocking support

### Advanced Features
- **Replication**: Master-slave replication with PSYNC
- **Transactions**: MULTI, EXEC, DISCARD
- **Blocking Operations**: BLPOP, XREAD with timeout support
- **Persistence**: RDB file loading and parsing
- **Admin Commands**: INFO, CONFIG, KEYS, TYPE, WAIT

### Protocol Support
- Full RESP (Redis Serialization Protocol) compatibility
- Command pipelining
- Binary-safe operations

## Quick Start

### Installation

```bash
# Clone the repository
git clone <repository-url>
cd redis-clone

# Install dependencies
make install

# Build the project
make build
```

### Running the Server

```bash
# Run with default settings (port 6379)
make run

# Run on custom port
make run-port PORT=8080

# Run as replica
make run-replica PORT=6380 MASTER_HOST=localhost MASTER_PORT=6379
```

### Manual Command Line Options

```bash
# Run server
./bin/redis-clone

# Custom port
./bin/redis-clone --port 8080

# Run as replica
./bin/redis-clone --port 6380 --replicaof localhost 6379

# Custom RDB configuration
./bin/redis-clone --dir /path/to/data --dbfilename custom.rdb
```

## Architecture

### Project Structure

```
redis-clone/
├── cmd/server/           # Application entry point
├── internal/
│   ├── config/          # Configuration management
│   ├── server/          # Server and client handling
│   ├── storage/         # Data storage and persistence
│   ├── commands/        # Command implementations
│   ├── replication/     # Master-slave replication
│   ├── protocol/        # RESP protocol handling
│   └── blocking/        # Blocking operations management
└── pkg/utils/           # Shared utilities
```

### Key Components

- **Server**: Handles incoming connections and manages client sessions
- **Command Handler**: Processes Redis commands and coordinates responses
- **Storage**: In-memory data storage with support for different data types
- **Replication**: Implements Redis replication protocol for master-slave setup
- **Protocol**: RESP protocol parser and formatter
- **Blocking Manager**: Handles blocking operations like BLPOP and XREAD

## Usage Examples

### Basic Operations

```bash
# Connect with redis-cli
redis-cli -p 6379

# String operations
SET key1 value1
GET key1
SET key2 value2 PX 5000  # Expires in 5 seconds
INCR counter

# List operations
RPUSH mylist item1 item2 item3
LRANGE mylist 0 -1
LPOP mylist
BLPOP mylist 5  # Block for 5 seconds

# Stream operations
XADD mystream * field1 value1 field2 value2
XRANGE mystream - +
XREAD STREAMS mystream 0-0

# Transactions
MULTI
SET key1 value1
SET key2 value2
EXEC
```

### Replication Setup

```bash
# Terminal 1 - Start master
make run

# Terminal 2 - Start replica
make run-replica PORT=6380 MASTER_HOST=localhost MASTER_PORT=6379

# Commands on master will be replicated to slave
# Test with: redis-cli -p 6379 SET test_key test_value
# Verify on replica: redis-cli -p 6380 GET test_key
```

## Development

### Development Mode

```bash
# Run with auto-reload (requires air)
make dev

# Or install air first
go install github.com/cosmtrek/air@latest
make dev
```

### Testing

```bash
# Run all tests
make test

# Run tests with coverage
make test-coverage

# Run benchmarks
make benchmark
```

### Code Quality

```bash
# Format code
make fmt

# Lint code (requires golangci-lint)
make lint

# Vet code
make vet

# Security check (requires gosec)
make security
```

### Docker Support

```bash
# Build Docker image
make docker-build

# Run in Docker
make docker-run
```

## Configuration

### Command Line Options

- `--port`: Server port (default: 6379)
- `--replicaof`: Configure as replica with master address (format: "host port")
- `--dir`: Directory for RDB files (default: /tmp/redis-data)
- `--dbfilename`: RDB filename (default: dump.rdb)

### Environment Variables

You can also configure the server using environment variables:

```bash
export REDIS_PORT=6379
export REDIS_DIR=/data
export REDIS_DBFILENAME=redis.rdb
```

## Performance

### Benchmarking

Use redis-benchmark to test performance:

```bash
# Basic benchmark
redis-benchmark -p 6379 -n 100000 -c 50

# Test specific operations
redis-benchmark -p 6379 -t set,get -n 100000 -q
```

### Memory Usage

The server uses in-memory storage with efficient data structures:
- Strings: Hash map with expiration tracking
- Lists: Slice-based implementation
- Streams: Append-only log structure

## Monitoring

### Info Command

```bash
redis-cli INFO replication
```

Returns information about:
- Server role (master/slave)
- Replication ID and offset
- Connected replicas

### Health Checks

```bash
# Basic connectivity
redis-cli PING

# Check specific key
redis-cli GET health_check_key

# Monitor commands
redis-cli --latency-history -p 6379
```

## Limitations

This is a Redis clone implementation with the following limitations:

- Limited data types (no sets, sorted sets, hashes)
- No clustering support
- No Lua scripting
- No pub/sub functionality
- Simplified persistence (RDB loading only)
- Basic authentication support


### Code Style

- Follow Go best practices
- Use `go fmt` for formatting
- Add comments for exported functions
- Write unit tests for new features

## License

This project is licensed under the MIT License - see the LICENSE file for details.

## Acknowledgments

- Inspired by the original Redis implementation
- Built for educational purposes to understand Redis internals
- Thanks to the Go community for excellent libraries and tools