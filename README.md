# 🧪 PgCat Custom: Enhanced Mirroring with Persistence

> **⚠️ Experimental Repository**: This is an independent experimental fork of PgCat focused on advanced mirroring capabilities with persistent storage. This repository is not affiliated with the original [postgresml/pgcat](https://github.com/postgresml/pgcat) project and is intended for research and development purposes.

## 📚 Table of Contents

- [About This Fork](#about-this-fork)
- [Features Overview](#features-overview)
  - [Experimental Features](#experimental-features)
  - [Core PgCat Features (Inherited)](#core-pgcat-features-inherited)
- [Quick Start Guide](#quick-start-guide)
  - [Build and Installation](#build-and-installation)
  - [Configuration Setup](#configuration-setup)
  - [Running PgCat](#running-pgcat)
- [Mirroring Comparison](#mirroring-comparison)
  - [Standard vs Enhanced Mirroring](#standard-vs-enhanced-mirroring)
  - [Mirror Connection Architecture](#mirror-connection-architecture)
  - [Data Loss Prevention Analysis](#data-loss-prevention-analysis)
- [Configuration Guide](#configuration-guide)
  - [Enhanced Mirroring Configuration](#enhanced-mirroring-configuration)
  - [Control Parameters](#control-parameters)
- [Frequently Asked Questions (FAQ)](#frequently-asked-questions-faq)
- [Current Limitations](#current-limitations)
- [Documentation & References](#documentation--references)
- [Contributing](#contributing)
- [License & Acknowledgments](#license--acknowledgments)

---

## About This Fork

This repository extends the original PgCat PostgreSQL pooler with **enhanced mirroring and persistence features**. The primary focus is on developing and testing advanced traffic mirroring capabilities that can:

- **Capture and persist** database traffic for later analysis
- **Replay traffic** against mirror databases with configurable speed
- **Store mirroring data** using RocksDB for durability
- **Handle high-throughput** mirroring scenarios

---

## Features Overview

### Experimental Features

| **Feature** | **Status** | **Description** |
|-------------|------------|-----------------|
| **Enhanced Mirroring with Persistence** | **🔬 Experimental** | Advanced mirroring system with RocksDB-backed persistence for traffic capture and replay |
| **Traffic Capture & Replay** | **🔬 Experimental** | Capture database traffic and replay it against mirror databases at configurable speeds |
| **Persistent Storage Integration** | **🔬 Experimental** | RocksDB integration for storing captured traffic and metadata |
| **High-Performance Mirroring** | **🔬 Experimental** | Optimized for high-throughput scenarios with batch processing |

### Core PgCat Features (Inherited)

All stable features from the original PgCat are maintained:

| **Feature** | **Status** | **Comments** |
|-------------|------------|--------------|
| Transaction pooling | **Stable** | Identical to PgBouncer with notable improvements for handling bad clients and abandoned transactions. |
| Session pooling | **Stable** | Identical to PgBouncer. |
| Multi-threaded runtime | **Stable** | Using Tokio asynchronous runtime, the pooler takes advantage of multicore machines. |
| Load balancing of read queries | **Stable** | Queries are automatically load balanced between replicas and the primary. |
| Failover | **Stable** | Queries are automatically rerouted around broken replicas, validated by regular health checks. |
| Admin database statistics | **Stable** | Pooler statistics and administration via the `pgbouncer` and `pgcat` databases. |
| Prometheus statistics | **Stable** | Statistics are reported via a HTTP endpoint for Prometheus. |
| SSL/TLS | **Stable** | Clients can connect to the pooler using TLS. Pooler can connect to Postgres servers using TLS. |
| Client/Server authentication | **Stable** | Clients can connect using MD5 authentication, supported by `libpq` and all Postgres client drivers. PgCat can connect to Postgres using MD5 and SCRAM-SHA-256. |
| Live configuration reloading | **Stable** | Identical to PgBouncer; all settings can be reloaded dynamically (except `host` and `port`). |
| Auth passthrough | **Stable** | MD5 password authentication can be configured to use an `auth_query` so no cleartext passwords are needed in the config file.|
| Basic Mirroring | **Stable** | Standard mirroring functionality from original PgCat |
| Sharding | **Experimental** | Extended SQL syntax, comments parsing, and automatic sharding |

---

## Quick Start Guide

### Build and Installation

#### Prerequisites
- **Rust** (latest stable version)
- **PostgreSQL** development libraries
- **Git**

#### Build from Source

```bash
# Clone the repository
git clone https://github.com/fmb0racle/pgcat-custom.git
cd pgcat-custom

# Build the release version (recommended for performance)
cargo build --release

# The binary will be available at: ./target/release/pgcat
```

#### Installation Options

**Option 1: Direct Binary Usage**
```bash
# Run directly from build directory
./target/release/pgcat /path/to/your/pgcat.toml
```

**Option 2: System Installation**
```bash
# Copy binary to system path
sudo cp target/release/pgcat /usr/local/bin/

# Create configuration directory
sudo mkdir -p /etc/pgcat

# Copy your configuration file
sudo cp your-config.toml /etc/pgcat/pgcat.toml

# Run from anywhere
pgcat /etc/pgcat/pgcat.toml
```

**Option 3: Docker Build**
```bash
# Build Docker image
docker build -t pgcat-custom .

# Run with Docker
docker run -p 6432:6432 -v /path/to/config:/etc/pgcat pgcat-custom
```

### Configuration Setup

#### Step 1: Copy the Sample File
```bash
# Copy the sample configuration
cp pgcat.enhanced-mirror.sample.toml pgcat.toml
```

#### Step 2: Configure Your Databases
Edit `pgcat.toml` and replace placeholder values:

```toml
[pools.database.users.0]
username = "your_actual_username"        # Replace: CHANGE_ME_USERNAME
password = "your_actual_password"        # Replace: CHANGE_ME_DB_PASSWORD

[pools.database.shards.0]
servers = [["your-primary-db.amazonaws.com", 5432, "primary"]]  # Replace: primary_db_endpoint
mirrors = [["your-mirror-db.amazonaws.com", 5432, 0]]           # Replace: mirror_db_endpoint
database = "production_db"                                      # Replace: database_name
```

#### Step 3: Configure Enhanced Mirroring (Optional)
```toml
[enhanced_mirroring]
enabled = true                                    # Enable enhanced mirroring
mirror_host = "your-mirror-db.amazonaws.com"     # Replace: mirror_db_endpoint
mirror_port = 5432
mirror_database = "mirror_production_db"         # Replace: database_name
mirror_user = "mirror_user"                      # Replace: CHANGE_ME_MIRROR_USER
mirror_password = "mirror_password"              # Replace: CHANGE_ME_MIRROR_PASSWORD
storage_path = "/var/lib/pgcat/rocksdb"          # Ensure this directory exists and is writable
```

#### Step 4: Create Required Directories

> **⚠️ IMPORTANT**: The RocksDB persistence feature is currently **DISABLED** in the source code. While you can configure the directories and settings, the persistent storage functionality is not active in this experimental version.

```bash
# Create storage directory for RocksDB (for future use when feature is enabled)
sudo mkdir -p /var/lib/pgcat/rocksdb
sudo chown $USER:$USER /var/lib/pgcat/rocksdb

# Or use a local directory for testing
mkdir -p ./rocksdb_data
# Then update storage_path in config to: "./rocksdb_data"
```

### Running PgCat

```bash
# Start with info logging
RUST_LOG=info ./target/release/pgcat pgcat.toml

# Or with debug logging for troubleshooting
RUST_LOG=debug ./target/release/pgcat pgcat.toml
```

---

## Mirroring Comparison

### Standard vs Enhanced Mirroring

#### Functional Differences

| **Capability** | **Standard Mirroring** | **Enhanced Mirroring** |
|----------------|----------------------|----------------------|
| **Real-time Mirroring** | ✅ Immediate forwarding | ✅ Immediate forwarding |
| **Traffic Persistence** | ❌ Memory only | ✅ RocksDB storage |
| **Traffic Replay** | ❌ Not supported | ✅ Configurable speed replay |
| **Historical Analysis** | ❌ No history | ✅ Query pattern analysis |
| **Batch Processing** | ❌ Individual queries | ✅ Configurable batching |
| **TLS Encryption** | ✅ Full support | ❌ **No TLS support** |
| **Connection Pool Type** | ✅ ServerPool (with TLS) | ❌ bb8-postgres (NoTls hardcoded) |
| **Performance Impact** | 🟢 Minimal | 🟡 Higher (due to persistence) |
| **Configuration Complexity** | 🟢 Simple | 🟡 More complex |
| **Production Readiness** | ✅ Stable | ❌ Experimental |
| **Resource Usage** | 🟢 Low memory/CPU | 🟡 Higher disk/memory usage |

#### Use Cases

**Standard Mirroring:**
- Production traffic testing on staging databases
- Real-time data replication for read replicas
- Live performance comparison between database versions

**Enhanced Mirroring:**
- **Database Migration Testing**: Capture production traffic, replay against new database
- **Performance Benchmarking**: Replay traffic at different speeds to test limits
- **Query Analysis**: Analyze query patterns and performance over time
- **Capacity Planning**: Understand traffic patterns for scaling decisions

### Mirror Connection Architecture

#### Connection Pool Design Differences

PgCat implements different pooling strategies for primary and mirror connections:

**Primary Connection Pooling:**
- ✅ **Shared Pool**: All clients share a single connection pool
- ✅ **Efficient Resource Usage**: Maximum pool size (e.g., 300) shared across all clients
- ✅ **Optimal Performance**: Connection reuse and efficient resource management

**Mirror Connection Pooling:**
- ❌ **Individual Pools**: Each primary connection creates its own mirror pool
- ❌ **Resource Multiplication**: No sharing between primary connections
- ❌ **Potential Bottleneck**: Can create excessive connections to mirror database

#### Architecture Comparison

**Primary Connection Architecture (Efficient):**
```
Client 1  ──┐
Client 2  ──┼──► Shared Primary Pool (300) ──► Primary Database
Client 3  ──┘
```

**Standard Mirror Architecture (Per-Connection Pools):**
```
Primary Conn 1 ──► Mirror Pool 1 (1 conn) ──┐
Primary Conn 2 ──► Mirror Pool 2 (1 conn) ──┼──► Mirror Database  
Primary Conn 3 ──► Mirror Pool 3 (1 conn) ──┘
```

**Enhanced Mirror Architecture (Higher Resource Usage):**
```
Primary Conn 1 ──► Enhanced Pool 1 (worker_count) ──┐
Primary Conn 2 ──► Enhanced Pool 2 (worker_count) ──┼──► Mirror Database
Primary Conn 3 ──► Enhanced Pool 3 (worker_count) ──┘
```

#### Resource Usage Analysis

| Scenario | Primary Connections | Standard Mirror Connections | Enhanced Mirror Connections |
|----------|-------------------|---------------------------|----------------------------|
| **10 active clients** | 10 (from shared pool of 300) | 10 × 1 = **10** | 10 × worker_count = **10+** |
| **50 active clients** | 50 (from shared pool of 300) | 50 × 1 = **50** | 50 × worker_count = **50+** |
| **100 active clients** | 100 (from shared pool of 300) | 100 × 1 = **100** | 100 × worker_count = **100+** |

### Data Loss Prevention Analysis

**Goal: Ensure all primary traffic replicates to mirror database without data loss**

Based on source code analysis, here's what each approach provides:

#### Data Loss Characteristics Comparison

| **Aspect** | **Standard Mirroring** | **Enhanced Mirroring** |
|------------|----------------------|----------------------|
| **Buffer Size** | 10 messages per connection | 150,000 messages per worker |
| **Buffer Capacity** | Very small | 15,000× larger than standard |
| **Send Behavior** | `try_send()` - drops when full | `try_send()` - drops when full |
| **Data Loss Risk** | ⚠️ **HIGH** - Frequent drops | 🟡 **LOWER** - Rare drops |
| **Error Handling** | Basic warning logs | Detailed error tracking |
| **Retry Mechanism** | ❌ None | ❌ None |

#### Traffic Load Impact Analysis

| **Traffic Level** | **Standard Mirroring** | **Enhanced Mirroring** |
|-------------------|----------------------|----------------------|
| **Low Traffic** | ✅ Works reliably, no data loss | ✅ Works reliably, no data loss |
| **Medium Traffic** | ⚠️ Occasional message drops during spikes | ✅ Handles spikes without drops |
| **High Traffic** | ❌ Frequent message drops, significant data loss | 🟡 Rare drops only during extreme spikes |
| **Burst Traffic** | ❌ Immediate buffer overflow | 🟡 Large buffer absorbs bursts |

#### Real-World Performance Impact

**Standard Mirroring Limitations:**
```
High Traffic Scenario:
Primary sends 1000 msg/sec ──► Buffer (10) ──► Mirror DB
                                   ↓
                              Buffer Full!
                              990 messages DROPPED
```

**Enhanced Mirroring Advantages:**
```
High Traffic Scenario:
Primary sends 1000 msg/sec ──► Buffer (150,000) ──► Mirror DB
                                      ↓
                                 All messages queued
                                 Multiple workers process
```

---

## Configuration Guide

### Enhanced Mirroring Configuration

#### Complete Configuration Example:

```toml
[enhanced_mirroring]
enabled = true                    # Master switch for enhanced mirroring
worker_count = 4                  # Number of worker threads
capture_enabled = true            # Enable traffic capture
replay_enabled = true             # Enable traffic replay
storage_path = "/var/lib/pgcat/rocksdb"
mirror_host = "mirror-db.example.com"
mirror_port = 5432
mirror_database = "mirror_db"
mirror_user = "mirror_user"
mirror_password = "secure_password"
replay_speed_multiplier = 1.0     # 1.0 = real-time, 2.0 = 2x speed, 0.5 = half speed
max_concurrent_replays = 100

# Performance optimization settings
batch_size = 1000
batch_timeout_ms = 100
background_flush_interval_ms = 5000
retention_hours = 168             # 7 days
max_disk_size_mb = 10240         # 10GB
```

### Control Parameters

#### Main Control Switch
```toml
[enhanced_mirroring]
enabled = true    # Set to false to disable all enhanced mirroring features
```

#### Feature-Specific Controls
```toml
[enhanced_mirroring]
# Traffic capture control
capture_enabled = true     # Enable/disable traffic capture to RocksDB
replay_enabled = true      # Enable/disable traffic replay to mirror

# Performance controls
worker_count = 4           # Number of mirroring worker threads
max_concurrent_replays = 100   # Maximum concurrent replay operations

# Storage controls
retention_hours = 168      # How long to keep captured data (7 days)
max_disk_size_mb = 10240   # Maximum disk usage for RocksDB (10GB)

# Batch processing controls
batch_size = 1000          # Number of operations per batch
batch_timeout_ms = 100     # Maximum time to wait for batch completion
background_flush_interval_ms = 5000  # Background flush interval
```

---

## Frequently Asked Questions (FAQ)

### 1. Can standard mirroring ensure no data loss?

❌ **NO** - Standard mirroring **WILL lose data** during traffic spikes
- Buffer size of only 10 messages is insufficient for production traffic
- No retry mechanism when messages are dropped

### 2. Does worker_count improve throughput?

✅ **YES** - Larger buffers and parallel processing improve throughput
✅ **YES** - More database connections can handle higher load
❌ **BUT** - Workers process duplicate traffic (not load balanced)
❌ **BUT** - Uses much more database connections

### 3. Which mirroring approach should I choose for zero data loss?

**Enhanced Mirroring is Better** (despite being experimental)
- 15,000× larger message buffer
- Much lower chance of message drops
- Better handling of traffic spikes

**But Consider the Trade-offs:**
- ❌ No TLS support (security risk)
- ❌ Experimental status (stability risk)  
- ❌ Higher resource usage
- ❌ RocksDB persistence currently disabled

### 4. What are alternative solutions for guaranteed data replication?

**Alternative Solutions:**
- **Increase standard mirroring buffer** (requires code modification)
- **Use database-level replication** (PostgreSQL streaming replication)
- **Implement application-level retry logic**

### 5. Can you change standard mirroring connection count?

❌ **NO** - You cannot change standard mirroring connection count:
- The connection count is **hardcoded to 1** in the source code
- There is **no configuration option** to change it
- It's designed to be simple and lightweight

**Source Code Evidence:**
```rust
// In mirrors.rs - HARDCODED to 1 connection
Pool::builder()
    .max_size(1)  // ← Cannot be changed
```

### 6. What is worker_count and is it a new feature?

**worker_count is a NEW feature** added only in enhanced mirroring:

**Standard Mirroring (Original PgCat):**
- ✅ **Fixed Design**: Always uses exactly 1 connection per mirror pool
- ✅ **Hardcoded**: Cannot be changed - it's built into the source code
- ✅ **Simple**: Each primary connection gets 1 mirror connection

**Enhanced Mirroring (New Experimental Feature):**
- 🔬 **Configurable**: You can set `worker_count = 1, 2, 4, 8, etc.`
- 🔬 **Multiple Workers**: Each mirror pool can have multiple worker threads
- 🔬 **Higher Throughput**: Designed for high-performance scenarios

---

## Current Limitations

### 🚧 RocksDB Feature Status & Limitations

| **Aspect** | **Current Status** | **Reason** |
|------------|-------------------|------------|
| **Code Implementation** | 🔴 **DISABLED** | Feature code exists but is commented out/disabled |
| **Configuration Support** | 🟡 **PARTIAL** | Config parsing works, but functionality is inactive |
| **Testing Status** | 🔴 **INCOMPLETE** | Insufficient testing for production reliability |
| **Performance Impact** | ❓ **UNKNOWN** | Not fully benchmarked under high load |
| **Memory Management** | 🔴 **UNOPTIMIZED** | Potential memory leaks not fully addressed |
| **Error Handling** | 🔴 **INCOMPLETE** | RocksDB error scenarios not fully handled |
| **Data Corruption Risk** | ⚠️ **POSSIBLE** | No comprehensive data integrity checks |
| **Recovery Mechanisms** | 🔴 **MISSING** | No automatic recovery from RocksDB failures |
| **Production Deployment** | ❌ **NOT RECOMMENDED** | Requires extensive testing and validation |

### Why RocksDB is Currently Disabled:

1. **🔬 Experimental Nature**: The persistence layer needs more development and testing
2. **⚡ Performance Concerns**: Potential impact on high-throughput scenarios not fully evaluated
3. **🛡️ Stability Issues**: Risk of data corruption or system instability under load
4. **🔧 Integration Incomplete**: Not all edge cases and error conditions are handled
5. **📊 Insufficient Benchmarking**: Performance characteristics not fully understood
6. **🚨 Production Risk**: Could cause service disruption if enabled prematurely

### Future Development Roadmap:

- **Phase 1**: Complete RocksDB integration testing
- **Phase 2**: Performance optimization and benchmarking  
- **Phase 3**: Comprehensive error handling and recovery
- **Phase 4**: Production-ready release with full persistence support

### Production Recommendation

**For zero data loss requirement:**
- **Don't rely on either PgCat mirroring approach** for critical data
- **Use PostgreSQL native replication** (streaming replication, logical replication)
- **Use PgCat mirroring only for testing/analysis purposes**

Both PgCat mirroring approaches are designed for **best-effort traffic duplication**, not **guaranteed data replication**.

---

## Documentation & References

- **Configuration Guide**: See `CONFIG.md` for basic PgCat configuration
- **Enhanced Mirroring**: See `pgcat.enhanced-mirror.sample.toml` for advanced mirroring setup
- **Original PgCat Documentation**: [https://github.com/postgresml/pgcat/blob/main/README.md](https://github.com/postgresml/pgcat/blob/main/README.md)
- **Original Configuration Guide**: [https://github.com/postgresml/pgcat/blob/main/CONFIG.md](https://github.com/postgresml/pgcat/blob/main/CONFIG.md)

---

## Contributing

This is an experimental fork focused on specific mirroring enhancements. Contributions related to enhanced mirroring and persistence features are welcome.

### Development Focus Areas:
- RocksDB integration improvements
- Traffic capture optimization
- Replay mechanism enhancements
- Performance tuning for high-throughput scenarios
- Configuration management improvements

---

## License & Acknowledgments

This fork maintains the same MIT license as the original PgCat project.

### Acknowledgments

This work is based on the excellent [PgCat](https://github.com/postgresml/pgcat) project by PostgresML. All core functionality and stability comes from their outstanding work.

**Original Repository**: [https://github.com/postgresml/pgcat](https://github.com/postgresml/pgcat)

---

**⚠️ Remember**: This is experimental software. Always test thoroughly in non-production environments and never commit real credentials to version control.
