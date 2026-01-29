# Hermes

**Fast, reliable Postgres CDC with immediate WAL acknowledgment.**

## Table of Contents

- [Why Hermes?](#why-hermes)
- [Architecture Overview](#architecture-overview)
- [Core Components](#core-components)
- [Configuration](#configuration)
- [Data Flow](#data-flow)
- [Crate Dependencies](#crate-dependencies)
- [API](#api-optional-http-interface)
- [Metrics](#metrics)
- [Web UI](#web-ui-react)
- [Directory Structure](#directory-structure)
- [Build & Run](#build--run)
- [Quick Start](#quick-start)
- [Event Payload Format](#event-payload-format)
- [Error Handling](#error-handling)
- [Troubleshooting](#troubleshooting)
- [Production Deployment](#production-deployment)
- [Replay & Recovery](#replay--recovery)
- [Security](#security)
- [Performance Tuning](#performance-tuning)
- [Comparison](#comparison-hermes-vs-sequin-vs-debezium)
- [Implementation Timeline](#implementation-timeline)
- [Future Enhancements](#future-enhancements)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│   ██╗  ██╗███████╗██████╗ ███╗   ███╗███████╗███████╗                       │
│   ██║  ██║██╔════╝██╔══██╗████╗ ████║██╔════╝██╔════╝                       │
│   ███████║█████╗  ██████╔╝██╔████╔██║█████╗  ███████╗                       │
│   ██╔══██║██╔══╝  ██╔══██╗██║╚██╔╝██║██╔══╝  ╚════██║                       │
│   ██║  ██║███████╗██║  ██║██║ ╚═╝ ██║███████╗███████║                       │
│   ╚═╝  ╚═╝╚══════╝╚═╝  ╚═╝╚═╝     ╚═╝╚══════╝╚══════╝                       │
│                                                                              │
│   Messenger of the gods. Delivers your database changes.                    │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

## Why Hermes?

| Problem with Existing CDC (e.g., Sequin) | Hermes' Solution |
|------------------------------------------|-------------------|
| ACK to Postgres after sink delivery OR 2 min flush | ACK after local write (~1ms) |
| Events buffered in memory first, then flushed to internal Postgres | Durable SQLite buffer from the start |
| Slow sink + <2 min = WAL grows | Sink speed doesn't affect WAL |
| Replication slot goes inactive during traffic spikes | Slot always advancing |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                                                                                 │
│                              POSTGRES                                           │
│  ┌───────────────────────────────────────────────────────────────────────────┐ │
│  │                                                                           │ │
│  │   Tables ───▶ WAL ───▶ Replication Slot ───▶ pgoutput binary stream      │ │
│  │                              │                                            │ │
│  └──────────────────────────────┼────────────────────────────────────────────┘ │
│                                 │                                               │
└─────────────────────────────────┼───────────────────────────────────────────────┘
                                  │
                                  │ Streaming replication protocol
                                  │
┌─────────────────────────────────▼───────────────────────────────────────────────┐
│                                                                                 │
│                              HERMES                                             │
│                                                                                 │
│  ┌───────────────────────────────────────────────────────────────────────────┐ │
│  │                         WAL CONSUMER                                      │ │
│  │                         (pgwire-replication)                              │ │
│  │                                                                           │ │
│  │   • Connects to replication slot                                         │ │
│  │   • Parses pgoutput binary (Insert, Update, Delete, Begin, Commit)       │ │
│  │   • Tracks LSN                                                           │ │
│  │                                                                           │ │
│  └─────────────────────────────────┬─────────────────────────────────────────┘ │
│                                    │                                            │
│                                    ▼                                            │
│  ┌───────────────────────────────────────────────────────────────────────────┐ │
│  │                         DURABLE BUFFER                                    │ │
│  │                         (SQLite + WAL mode)                               │ │
│  │                                                                           │ │
│  │   ┌─────────────────────────────────────────────────────────────────┐    │ │
│  │   │  hermes.db                                                       │    │ │
│  │   │                                                                  │    │ │
│  │   │  events                                                          │    │ │
│  │   │  ├── id            INTEGER PRIMARY KEY                          │    │ │
│  │   │  ├── lsn           BIGINT NOT NULL                              │    │ │
│  │   │  ├── table_schema  TEXT NOT NULL                                │    │ │
│  │   │  ├── table_name    TEXT NOT NULL                                │    │ │
│  │   │  ├── operation     TEXT NOT NULL (insert/update/delete)         │    │ │
│  │   │  ├── group_id      TEXT NOT NULL (schema.table.pk for ordering) │    │ │
│  │   │  ├── payload       BLOB NOT NULL                                │    │ │
│  │   │  └── created_at    INTEGER NOT NULL (unix timestamp)            │    │ │
│  │   │                                                                  │    │ │
│  │   │  sink_cursors                                                    │    │ │
│  │   │  ├── sink_id       TEXT NOT NULL                                │    │ │
│  │   │  ├── last_event_id BIGINT NOT NULL                              │    │ │
│  │   │  └── updated_at    INTEGER NOT NULL                             │    │ │
│  │   │                                                                  │    │ │
│  │   │  schema_cache                                                    │    │ │
│  │   │  ├── table_oid     BIGINT PRIMARY KEY                           │    │ │
│  │   │  ├── schema_name   TEXT NOT NULL                                │    │ │
│  │   │  ├── table_name    TEXT NOT NULL                                │    │ │
│  │   │  └── columns       BLOB NOT NULL (serialized column info)       │    │ │
│  │   │                                                                  │    │ │
│  │   └─────────────────────────────────────────────────────────────────┘    │ │
│  │                                                                           │ │
│  │   Write: ~1ms (batched fsync)                                            │ │
│  │   ─────────────────────────────                                          │ │
│  │   ▲                                                                       │ │
│  │   │                                                                       │ │
│  │   └── ACK to Postgres IMMEDIATELY after SQLite write                     │ │
│  │                                                                           │ │
│  └─────────────────────────────────┬─────────────────────────────────────────┘ │
│                                    │                                            │
│                                    │ Async, independent readers                 │
│                                    │                                            │
│  ┌─────────────────────────────────▼─────────────────────────────────────────┐ │
│  │                         SINK MANAGER                                      │ │
│  │                                                                           │ │
│  │   Spawns and manages sink workers based on config                        │ │
│  │   Each sink has independent cursor and retry state                       │ │
│  │                                                                           │ │
│  │   ┌─────────────┐   ┌─────────────┐   ┌─────────────┐                   │ │
│  │   │  Sink: redis │   │ Sink: http  │   │ Sink: kafka │                   │ │
│  │   │  Workers: 1  │   │ Workers: 4  │   │ Workers: 2  │                   │ │
│  │   │  Cursor: 150 │   │ Cursor: 142 │   │ Cursor: 150 │                   │ │
│  │   └──────┬──────┘   └──────┬──────┘   └──────┬──────┘                   │ │
│  │          │                 │                 │                           │ │
│  └──────────┼─────────────────┼─────────────────┼───────────────────────────┘ │
│             │                 │                 │                              │
└─────────────┼─────────────────┼─────────────────┼──────────────────────────────┘
              │                 │                 │
              ▼                 ▼                 ▼
        ┌──────────┐      ┌──────────┐      ┌──────────┐
        │  Redis   │      │   HTTP   │      │  Kafka   │
        │ Streams  │      │ Endpoint │      │  Topic   │
        └──────────┘      └──────────┘      └──────────┘
```

---

## Core Components

### 1. WAL Consumer

```
┌─────────────────────────────────────────────────────────────────┐
│                         WAL CONSUMER                            │
│                                                                 │
│  Crate: pgwire-replication                                      │
│  https://github.com/vnvo/pgwire-replication                     │
│                                                                 │
│  Why this crate:                                                │
│  ├── Purpose-built for CDC (extracted from Deltaforge)          │
│  ├── Handles pgoutput binary parsing                            │
│  ├── Tokio-native, async                                        │
│  ├── TLS support (rustls)                                       │
│  └── No libpq dependency                                        │
│                                                                 │
│  Responsibilities:                                              │
│  ├── Connect to Postgres replication slot                       │
│  ├── Receive decoded messages:                                  │
│  │   ├── Begin (transaction start, xid)                         │
│  │   ├── Relation (table schema, cached)                        │
│  │   ├── Insert (new row)                                       │
│  │   ├── Update (old + new row)                                 │
│  │   ├── Delete (old row)                                       │
│  │   ├── Commit (transaction end, lsn)                          │
│  │   └── Origin, Type, Truncate (handled but rare)              │
│  ├── Batch events by transaction                                │
│  ├── Write batch to SQLite                                      │
│  └── Send LSN ack to Postgres                                   │
│                                                                 │
│  Key property: ACK happens AFTER durable write, BEFORE sink     │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

#### WAL Consumer Code Example

```rust
// core/src/wal/consumer.rs
use pgwire_replication::{ReplicationClient, ReplicationConfig, LogicalMessage};

pub async fn start_replication(
    config: &Config,
    buffer: Arc,
) -> Result {
    let replication_config = ReplicationConfig::new()
        .host(&config.postgres.host)
        .port(config.postgres.port)
        .database(&config.postgres.database)
        .user(&config.postgres.user)
        .password(&config.postgres.password)
        .slot_name(&config.postgres.slot_name)
        .publication(&config.postgres.publication);

    let mut client = ReplicationClient::connect(replication_config).await?;

    // Start from last known LSN (persisted in SQLite)
    let start_lsn = buffer.get_last_lsn().await?;
    client.start_replication(start_lsn).await?;

    let mut transaction_batch = Vec::new();
    let mut current_xid: Option = None;

    while let Some(message) = client.next_message().await? {
        match message {
            LogicalMessage::Begin { xid, .. } => {
                current_xid = Some(xid);
                transaction_batch.clear();
            }

            LogicalMessage::Insert { relation_id, new_tuple, .. } => {
                let event = Event::from_insert(relation_id, new_tuple, &client.relations);
                transaction_batch.push(event);
            }

            LogicalMessage::Update { relation_id, old_tuple, new_tuple, .. } => {
                let event = Event::from_update(relation_id, old_tuple, new_tuple, &client.relations);
                transaction_batch.push(event);
            }

            LogicalMessage::Delete { relation_id, old_tuple, .. } => {
                let event = Event::from_delete(relation_id, old_tuple, &client.relations);
                transaction_batch.push(event);
            }

            LogicalMessage::Commit { commit_lsn, .. } => {
                // Write batch to SQLite (durable)
                buffer.write_batch(&transaction_batch, commit_lsn).await?;

                // ACK to Postgres IMMEDIATELY after SQLite write
                // This is the key difference from Sequin!
                client.ack(commit_lsn).await?;

                current_xid = None;
            }

            LogicalMessage::Relation { id, schema, name, columns, .. } => {
                // Cached automatically by pgwire-replication
            }

            _ => {} // Origin, Type, Truncate - handle if needed
        }
    }

    Ok(())
}
```

### 2. Durable Buffer (SQLite)

```
┌─────────────────────────────────────────────────────────────────┐
│                       DURABLE BUFFER                            │
│                                                                 │
│  Crate: rusqlite                                                │
│                                                                 │
│  Configuration:                                                 │
│  ├── PRAGMA journal_mode = WAL                                  │
│  ├── PRAGMA synchronous = NORMAL                                │
│  ├── PRAGMA wal_autocheckpoint = 1000                          │
│  ├── PRAGMA cache_size = -64000 (64MB cache)                   │
│  └── PRAGMA busy_timeout = 5000                                │
│                                                                 │
│  Write path (single writer):                                    │
│  ├── Receive transaction batch from WAL consumer                │
│  ├── BEGIN TRANSACTION                                          │
│  ├── INSERT INTO events (...) VALUES (...), (...), ...         │
│  ├── COMMIT                                                     │
│  └── Return success → WAL consumer ACKs to Postgres            │
│                                                                 │
│  Read path (multiple readers):                                  │
│  ├── Each sink reads with own cursor                            │
│  ├── SELECT * FROM events WHERE id > ? LIMIT ?                  │
│  └── Concurrent reads via WAL mode                             │
│                                                                 │
│  Cleanup (periodic):                                            │
│  ├── Find min cursor across all sinks                           │
│  ├── DELETE FROM events WHERE id < min_cursor                   │
│  └── VACUUM if needed                                          │
│                                                                 │
│  Performance:                                                   │
│  ├── Write: 50,000+ events/sec (batched)                       │
│  ├── Read: unlimited concurrent readers                         │
│  └── Single file, zero dependencies                            │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### 3. Sink Manager

```
┌─────────────────────────────────────────────────────────────────┐
│                       SINK MANAGER                              │
│                                                                 │
│  Responsibilities:                                              │
│  ├── Load sink configs from file or API                         │
│  ├── Spawn sink workers (tokio tasks)                           │
│  ├── Monitor sink health                                        │
│  ├── Handle sink CRUD (add/remove/update at runtime)            │
│  └── Coordinate graceful shutdown                               │
│                                                                 │
│  Sink types supported:                                          │
│  ├── Redis Streams (XADD)                                       │
│  ├── HTTP/Webhook (POST with retry)                             │
│  ├── Kafka (via rdkafka)                                        │
│  ├── SQS (via aws-sdk)                                          │
│  ├── NATS (via async-nats)                                      │
│  └── Custom (trait-based)                                       │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### 4. Sink Worker

```
┌─────────────────────────────────────────────────────────────────┐
│                       SINK WORKER                               │
│                                                                 │
│  One worker per sink (can be parallelized by partition)         │
│                                                                 │
│  Loop:                                                          │
│  ├── 1. Read batch from SQLite (WHERE id > cursor LIMIT 100)    │
│  ├── 2. Transform events to sink format                         │
│  ├── 3. Deliver to sink (with retry + backoff)                  │
│  ├── 4. Update cursor in SQLite                                 │
│  └── 5. Repeat                                                  │
│                                                                 │
│  Retry policy:                                                  │
│  ├── Exponential backoff: 100ms, 200ms, 400ms, ... 30s max     │
│  ├── Max retries: configurable (default 10)                     │
│  └── Dead letter: log failed events after max retries           │
│                                                                 │
│  Ordering:                                                      │
│  ├── Events ordered by id (insertion order = WAL order)         │
│  ├── Same group_id always processed sequentially                │
│  └── Different group_ids can be parallelized                    │
│                                                                 │
│  Backpressure:                                                  │
│  ├── If sink is slow, worker just falls behind                  │
│  ├── SQLite buffers events                                      │
│  └── Does NOT affect WAL consumer or Postgres                   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Configuration

### hermes.toml

```toml
[postgres]
host = "localhost"
port = 5432
database = "myapp"
user = "hermes"
password = "${POSTGRES_PASSWORD}"
slot_name = "hermes_slot"
publication = "hermes_pub"

[buffer]
path = "/var/lib/hermes/hermes.db"
max_size_gb = 10
cleanup_interval_secs = 60

[tables]
# Explicit list (recommended)
include = [
  "public.users",
  "public.orders",
  "public.payments",
]
# Or capture all
# include = ["public.*"]

[[sinks]]
id = "redis-main"
type = "redis_stream"
enabled = true

[sinks.redis]
url = "redis://localhost:6379"
stream_key = "cdc:events"
max_len = 100000  # MAXLEN for stream trimming

[[sinks]]
id = "webhook-analytics"
type = "http"
enabled = true

[sinks.http]
url = "https://analytics.example.com/events"
method = "POST"
headers = { "Authorization" = "Bearer ${ANALYTICS_TOKEN}" }
timeout_ms = 5000
batch_size = 100
batch_timeout_ms = 1000

[[sinks]]
id = "kafka-audit"
type = "kafka"
enabled = false  # Disabled for now

[sinks.kafka]
brokers = ["localhost:9092"]
topic = "cdc.events"
```

---

## Data Flow

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                                                                                 │
│  1. CHANGE IN POSTGRES                                                          │
│     INSERT INTO users (id, name) VALUES (1, 'Jerry');                           │
│                                                                                 │
│                                    │                                            │
│                                    ▼                                            │
│                                                                                 │
│  2. WAL CONSUMER RECEIVES                                                       │
│     Binary: Begin(xid=100) → Relation(users) → Insert(1, 'Jerry') → Commit     │
│     Parsed: Event { table: "users", op: "insert", data: {...}, lsn: 12345 }    │
│                                                                                 │
│                                    │                                            │
│                                    ▼                                            │
│                                                                                 │
│  3. WRITE TO SQLITE (batched, ~1ms)                                            │
│     INSERT INTO events (lsn, table_name, operation, group_id, payload)          │
│     VALUES (12345, 'users', 'insert', 'public.users.1', <blob>);               │
│                                                                                 │
│                                    │                                            │
│                                    ▼                                            │
│                                                                                 │
│  4. ACK TO POSTGRES (immediate)                                                │
│     StandbyStatusUpdate { write_lsn: 12345, flush_lsn: 12345, ... }            │
│     ✓ WAL can be recycled                                                      │
│     ✓ Replication slot advances                                                │
│                                                                                 │
│                                    │                                            │
│                                    ▼                                            │
│                                                                                 │
│  5. SINK WORKERS READ (async, independent)                                     │
│     Redis sink: reads event, XADD to stream, updates cursor                    │
│     HTTP sink: reads event, POST to webhook, updates cursor                    │
│     Each at their own pace, no blocking                                        │
│                                                                                 │
│                                    │                                            │
│                                    ▼                                            │
│                                                                                 │
│  6. CLEANUP (periodic)                                                          │
│     min_cursor = MIN(cursor) across all sinks                                  │
│     DELETE FROM events WHERE id < min_cursor                                   │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## Crate Dependencies

```toml
[dependencies]
# Async runtime
tokio = { version = "1", features = ["full"] }

# Postgres replication (pgoutput parsing + connection handling)
pgwire-replication = "0.1"  # https://github.com/vnvo/pgwire-replication

# SQLite
rusqlite = { version = "0.31", features = ["bundled", "backup"] }

# Sinks
reqwest = { version = "0.12", features = ["json"] }
redis = { version = "0.25", features = ["tokio-comp", "streams"] }
rdkafka = { version = "0.36", features = ["tokio"] }
aws-sdk-sqs = "1"
async-nats = "0.35"

# Serialization
serde = { version = "1", features = ["derive"] }
serde_json = "1"
bincode = "1"  # For efficient event serialization

# Config
toml = "0.8"
config = "0.14"

# Utils
tracing = "0.1"
tracing-subscriber = "0.3"
thiserror = "1"
anyhow = "1"
chrono = { version = "0.4", features = ["serde"] }
uuid = { version = "1", features = ["v4", "serde"] }

# Web UI embedding
rust-embed = "8"
mime_guess = "2"
```

### Frontend Dependencies (dashboard/package.json)

```json
{
  "name": "hermes-ui",
  "private": true,
  "type": "module",
  "scripts": {
    "dev": "vite",
    "build": "tsc && vite build",
    "preview": "vite preview"
  },
  "dependencies": {
    "react": "^18.2.0",
    "react-dom": "^18.2.0",
    "react-router-dom": "^6.20.0",
    "@tanstack/react-query": "^5.8.0",
    "recharts": "^2.10.0",
    "lucide-react": "^0.294.0",
    "clsx": "^2.0.0",
    "date-fns": "^2.30.0"
  },
  "devDependencies": {
    "@types/react": "^18.2.0",
    "@types/react-dom": "^18.2.0",
    "@vitejs/plugin-react": "^4.2.0",
    "autoprefixer": "^10.4.16",
    "postcss": "^8.4.31",
    "tailwindcss": "^3.3.5",
    "typescript": "^5.3.0",
    "vite": "^5.0.0"
  }
}
```

---

## API (Metrics Only)

```
┌─────────────────────────────────────────────────────────────────┐
│                       HTTP API (metrics)                        │
│                         (axum)                                  │
│                                                                 │
│  GET  /health                    Health check (K8s probes)     │
│  GET  /metrics                   Prometheus metrics            │
│                                                                 │
│  That's it. Config via hermes.toml. Monitoring via Prometheus. │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Metrics

```
┌─────────────────────────────────────────────────────────────────┐
│                       PROMETHEUS METRICS                        │
│                                                                 │
│  # WAL consumer                                                 │
│  hermes_wal_events_received_total                              │
│  hermes_wal_transactions_total                                 │
│  hermes_wal_lag_bytes                                          │
│  hermes_wal_last_lsn                                           │
│                                                                 │
│  # Buffer                                                       │
│  hermes_buffer_events_total                                    │
│  hermes_buffer_size_bytes                                      │
│  hermes_buffer_write_duration_seconds                          │
│                                                                 │
│  # Sinks                                                        │
│  hermes_sink_cursor{sink="redis-main"}                         │
│  hermes_sink_lag_events{sink="redis-main"}                     │
│  hermes_sink_deliveries_total{sink="redis-main",status="ok"}   │
│  hermes_sink_deliveries_total{sink="redis-main",status="error"}│
│  hermes_sink_delivery_duration_seconds{sink="redis-main"}      │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Web UI (React)

```
┌─────────────────────────────────────────────────────────────────┐
│                    METRICS DASHBOARD                            │
│                      (React + Vite)                             │
│                                                                 │
│  Purpose: Visualize Prometheus metrics                          │
│  Data source: /metrics endpoint (scraped or fetched directly)  │
│                                                                 │
│  Tech Stack:                                                    │
│  ├── React 18                                                   │
│  ├── TypeScript                                                 │
│  ├── Vite (build tool)                                          │
│  ├── Tailwind CSS (styling)                                     │
│  └── Recharts (graphs)                                          │
│                                                                 │
│  Served by:                                                     │
│  ├── Development: Vite dev server (port 5173)                   │
│  └── Production: Embedded in Hermes binary (rust-embed)         │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Dashboard View

```
┌─────────────────────────────────────────────────────────────────┐
│                    HERMES DASHBOARD                             │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │  WAL Lag     │  │  Events/sec  │  │  Buffer Size │          │
│  │  ████░░ 2.1MB│  │  ▲ 1,234     │  │  45,231      │          │
│  │  ✓ Healthy   │  │  ↑ 12%       │  │  events      │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
│                                                                 │
│  ┌────────────────────────────────────────────────────────────┐│
│  │  Throughput (last hour)                               ▼    ││
│  │  1.5k ┤                      ╭───╮                          ││
│  │  1.0k ┤    ╭────╮     ╭─────╯   ╰───╮                      ││
│  │  0.5k ┤───╯    ╰─────╯              ╰────                  ││
│  │     0 ┼────────────────────────────────────────            ││
│  │       10:00    10:15    10:30    10:45    11:00            ││
│  └────────────────────────────────────────────────────────────┘│
│                                                                 │
│  SINKS                                                         │
│  ┌────────────────────────────────────────────────────────────┐│
│  │  ● redis-main      ✓ Healthy    Lag: 12 events    ⚡ 523/s ││
│  │  ● webhook-analytics  ⚠ Behind  Lag: 1,203 events ⚡ 89/s  ││
│  │  ○ kafka-audit     ◼ Disabled                              ││
│  └────────────────────────────────────────────────────────────┘│
│                                                                 │
│  Read-only. Config changes require editing hermes.toml         │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Metrics Parsing

```typescript
// dashboard/src/lib/metrics.ts (fetches from core's /metrics endpoint)

// Parse Prometheus text format from /metrics endpoint
export function parsePrometheusMetrics(text: string): Record {
  const metrics: Record = {};
  for (const line of text.split('\n')) {
    if (line.startsWith('#') || !line.trim()) continue;
    const match = line.match(/^([a-z_]+)(\{.*\})?\s+(\d+\.?\d*)/);
    if (match) {
      const [, name, labels, value] = match;
      const key = labels ? `${name}${labels}` : name;
      metrics[key] = parseFloat(value);
    }
  }
  return metrics;
}

// Fetch and parse metrics
export async function fetchMetrics(): Promise<Record> {
  const res = await fetch('/metrics');
  const text = await res.text();
  return parsePrometheusMetrics(text);
}
```

### Embedding in Rust Binary

```rust
// core/src/api/static_files.rs
use rust_embed::RustEmbed;
use axum::{response::Html, routing::get, Router};

#[derive(RustEmbed)]
#[folder = "../dashboard/dist"]
struct Assets;

pub fn static_routes() -> Router {
    Router::new()
        .route("/", get(index_html))
        .route("/*file", get(static_handler))
}

async fn index_html() -> Html {
    let content = Assets::get("index.html").unwrap();
    Html(String::from_utf8(content.data.to_vec()).unwrap())
}

async fn static_handler(path: Path) -> impl IntoResponse {
    // Serve static files from embedded assets
}
```

---

## Directory Structure

```
hermes/
├── README.md
├── hermes.toml.example
│
├── core/                          # Rust backend
│   ├── Cargo.toml
│   ├── Cargo.lock
│   │
│   ├── src/
│   │   ├── main.rs                # Entry point, CLI
│   │   ├── lib.rs                 # Library root
│   │   │
│   │   ├── config/
│   │   │   ├── mod.rs
│   │   │   └── settings.rs        # Config parsing
│   │   │
│   │   ├── wal/
│   │   │   ├── mod.rs
│   │   │   ├── consumer.rs        # Replication via pgwire-replication
│   │   │   └── types.rs           # Event types (pgoutput parsing handled by crate)
│   │   │
│   │   ├── buffer/
│   │   │   ├── mod.rs
│   │   │   ├── sqlite.rs          # SQLite operations
│   │   │   ├── writer.rs          # Write path
│   │   │   ├── reader.rs          # Read path
│   │   │   └── cleaner.rs         # Cleanup task
│   │   │
│   │   ├── sinks/
│   │   │   ├── mod.rs
│   │   │   ├── manager.rs         # Sink lifecycle
│   │   │   ├── worker.rs          # Base worker logic
│   │   │   ├── redis.rs           # Redis Streams sink
│   │   │   ├── http.rs            # HTTP/Webhook sink
│   │   │   ├── kafka.rs           # Kafka sink
│   │   │   └── sqs.rs             # SQS sink
│   │   │
│   │   ├── api/
│   │   │   ├── mod.rs
│   │   │   ├── routes.rs          # HTTP routes
│   │   │   ├── handlers.rs        # Request handlers
│   │   │   └── static_files.rs    # Embedded web UI serving
│   │   │
│   │   └── metrics/
│   │       ├── mod.rs
│   │       └── prometheus.rs      # Metrics export
│   │
│   └── tests/
│       ├── integration/
│       │   ├── wal_consumer_test.rs
│       │   ├── buffer_test.rs
│       │   └── sink_test.rs
│       └── e2e/
│           └── full_pipeline_test.rs
│
├── dashboard/                     # React metrics UI
│   ├── package.json
│   ├── vite.config.ts
│   ├── tsconfig.json
│   ├── tailwind.config.js
│   ├── index.html
│   │
│   ├── src/
│   │   ├── main.tsx               # Entry point
│   │   ├── App.tsx                # Root component
│   │   ├── index.css              # Global styles
│   │   │
│   │   ├── lib/
│   │   │   ├── metrics.ts         # Prometheus parser
│   │   │   └── types.ts           # TypeScript types
│   │   │
│   │   ├── components/
│   │   │   ├── Layout.tsx         # App shell
│   │   │   ├── StatCard.tsx       # Metric display card
│   │   │   ├── ThroughputChart.tsx
│   │   │   ├── LagChart.tsx       # Sink lag over time
│   │   │   ├── SinkCard.tsx       # Sink status card
│   │   │   └── ErrorBoundary.tsx
│   │   │
│   │   ├── pages/
│   │   │   └── Dashboard.tsx      # Main view (/)
│   │   │
│   │   └── hooks/
│   │       └── useMetrics.ts      # Fetch /metrics
│   │
│   └── dist/                      # Built assets (embedded in binary)
│
└── docker/
    ├── Dockerfile
    └── docker-compose.yml         # For local dev
```

---

## Build & Run

### Development

```bash
# Terminal 1: Run backend
cd core
cargo run -- --config ../hermes.toml

# Terminal 2: Run frontend dev server
cd dashboard
npm install
npm run dev
# → http://localhost:5173 (proxies API to backend)
```

### Production Build

```bash
# 1. Build frontend (outputs to dashboard/dist)
cd dashboard
npm install
npm run build

# 2. Build backend (embeds dashboard/dist into binary)
cd ../core
cargo build --release

# 3. Run (serves UI at http://localhost:8080)
./target/release/hermes --config ../hermes.toml
```

### Environment Variables

```bash
# Required
POSTGRES_PASSWORD=secret

# Optional
HERMES_LOG=debug              # Log level
HERMES_API_PORT=8080          # API/UI port (default: 8080)
HERMES_METRICS_PORT=9090      # Prometheus port (default: 9090)
```

### Docker

```bash
# Build image (includes frontend)
docker build -t hermes:latest .

# Run
docker run -v $(pwd)/hermes.toml:/etc/hermes/hermes.toml \
           -v hermes-data:/var/lib/hermes \
           -p 8080:8080 \
           -p 9090:9090 \
           hermes:latest
```

### Dockerfile

```dockerfile
# Stage 1: Build frontend
FROM node:20-alpine AS frontend
WORKDIR /app/dashboard
COPY dashboard/package*.json ./
RUN npm ci
COPY dashboard/ ./
RUN npm run build

# Stage 2: Build backend
FROM rust:1.75-alpine AS backend
RUN apk add --no-cache musl-dev
WORKDIR /app/core
COPY core/Cargo.toml core/Cargo.lock ./
COPY core/src/ ./src/
COPY --from=frontend /app/dashboard/dist ../dashboard/dist
RUN cargo build --release

# Stage 3: Runtime
FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=backend /app/core/target/release/hermes /usr/local/bin/
ENTRYPOINT ["hermes"]
CMD ["--config", "/etc/hermes/hermes.toml"]
```

---

## Why Sequin Fails Under Load (Code Analysis)

Based on examination of the [Sequin source code](https://github.com/sequinstream/sequin):

```
┌─────────────────────────────────────────────────────────────────┐
│                    SEQUIN'S ARCHITECTURE                        │
│                                                                 │
│  1. WAL events arrive via replication                           │
│                     ↓                                           │
│  2. SlotMessageStore (in-memory ETS buffer)                     │
│     - Events stored in memory first                             │
│     - Fast, but not durable                                     │
│                     ↓                                           │
│  3. Sink delivery attempted                                     │
│     - If successful → event removed → slot can advance          │
│     - If sink slow → event stays in memory                      │
│                     ↓                                           │
│  4. Flush timer (every 15 seconds)                              │
│     - Checks for events older than 2 MINUTES                    │
│     - Flushes old events to Sequin's internal Postgres          │
│     - Only then can slot advance for those events               │
│                                                                 │
│  THE PROBLEM:                                                   │
│  During that 2-minute window, if sink can't keep up:            │
│  - Events accumulate in memory                                  │
│  - Slot cannot advance (waiting for delivery or flush)          │
│  - WAL grows on source Postgres                                 │
│  - At high traffic: WAL can grow faster than flush rate         │
│  - Result: Slot invalidation, data loss                         │
│                                                                 │
│  Source: lib/sequin/runtime/slot_message_store.ex               │
│  - Line 100: message_age_before_flush_ms: 2 minutes             │
│  - Line 99: flush_interval: 15 seconds                          │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**Hermes' approach:** ACK to Postgres immediately after SQLite write (~1ms), not after sink delivery or a 2-minute flush. The sink can be infinitely slow without affecting the replication slot.

---

## Comparison: Hermes vs Sequin vs Debezium

| Aspect | Hermes | Sequin | Debezium |
|--------|--------|--------|----------|
| Language | Rust | Elixir | Java |
| WAL ACK timing | After SQLite (~1ms) | After sink delivery OR 2 min flush | After Kafka |
| Initial buffer | SQLite (durable) | In-memory ETS | Kafka |
| Secondary storage | N/A | Internal Postgres (after 2 min) | N/A |
| Dependencies | Single binary | Postgres (internal) | Kafka + Zookeeper |
| Memory usage | Low (~50MB) | Medium (in-memory buffer) | High (~1GB+) |
| Sink failure impact | None (SQLite buffers) | WAL grows for up to 2 min | None (Kafka buffers) |
| Operational complexity | Low | Low | High |

---

## Implementation Timeline

| Week | Milestone |
|------|-----------|
| 1 | WAL consumer + pgoutput parsing |
| 2 | SQLite buffer (write + read) |
| 3 | Redis Streams sink + basic worker |
| 4 | HTTP sink + retry logic |
| 5 | Config, CLI, metrics |
| 6 | Testing + hardening |
| 7 | Web UI: Dashboard + sink management |
| 8 | Web UI: Event explorer + polish |

---

## Quick Start

### 1. Set up PostgreSQL

```sql
-- Create a dedicated user for Hermes
CREATE USER hermes WITH REPLICATION PASSWORD 'your_secure_password';

-- Grant necessary permissions
GRANT CONNECT ON DATABASE myapp TO hermes;
GRANT USAGE ON SCHEMA public TO hermes;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO hermes;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO hermes;

-- Create the publication (choose tables explicitly)
CREATE PUBLICATION hermes_pub FOR TABLE
    public.users,
    public.orders,
    public.payments;

-- Or capture all tables (use with caution)
-- CREATE PUBLICATION hermes_pub FOR ALL TABLES;

-- Create the replication slot
SELECT pg_create_logical_replication_slot('hermes_slot', 'pgoutput');

-- Verify setup
SELECT * FROM pg_replication_slots WHERE slot_name = 'hermes_slot';
SELECT * FROM pg_publication_tables WHERE pubname = 'hermes_pub';
```

### 2. Configure postgresql.conf

```ini
# Required for logical replication
wal_level = logical
max_replication_slots = 4       # At least 1 for Hermes
max_wal_senders = 4             # At least 1 for Hermes

# Recommended: prevent WAL from growing too large if Hermes is down
max_slot_wal_keep_size = 10GB   # PostgreSQL 13+
```

### 3. Configure pg_hba.conf

```
# Allow replication connections from Hermes
host    replication     hermes    10.0.0.0/8      scram-sha-256
host    myapp           hermes    10.0.0.0/8      scram-sha-256
```

### 4. Create hermes.toml

```toml
[postgres]
host = "db.example.com"
port = 5432
database = "myapp"
user = "hermes"
password = "${POSTGRES_PASSWORD}"
slot_name = "hermes_slot"
publication = "hermes_pub"

[buffer]
path = "/var/lib/hermes/hermes.db"

[[sinks]]
id = "redis-main"
type = "redis_stream"

[sinks.redis]
url = "redis://localhost:6379"
stream_key = "cdc:events"
```

### 5. Run Hermes

```bash
export POSTGRES_PASSWORD=your_secure_password
./hermes --config hermes.toml
```

---

## Event Payload Format

Events stored in SQLite and delivered to sinks follow this JSON structure:

```json
{
  "id": 12345,
  "lsn": "0/15D8A40",
  "timestamp": "2025-01-29T10:30:45.123456Z",
  "transaction_id": 54321,
  "schema": "public",
  "table": "users",
  "operation": "insert",
  "primary_key": {"id": 1},
  "data": {
    "id": 1,
    "name": "Jerry",
    "email": "jerry@example.com",
    "created_at": "2025-01-29T10:30:45Z"
  },
  "old_data": null
}
```

### Operation Types

| Operation | `data` | `old_data` | Notes |
|-----------|--------|------------|-------|
| `insert` | New row | null | |
| `update` | New row | Old row* | *Only if REPLICA IDENTITY FULL |
| `delete` | null | Old row | Requires REPLICA IDENTITY |

### Setting REPLICA IDENTITY

```sql
-- Default: only primary key in old_data
ALTER TABLE users REPLICA IDENTITY DEFAULT;

-- Full: all columns in old_data (recommended for audit trails)
ALTER TABLE users REPLICA IDENTITY FULL;

-- Using an index
ALTER TABLE users REPLICA IDENTITY USING INDEX users_email_key;
```

---

## Error Handling

### WAL Consumer Errors

```
┌─────────────────────────────────────────────────────────────────┐
│                       ERROR HANDLING                            │
│                                                                 │
│  Connection Lost to Postgres                                    │
│  ├── Automatic reconnect with exponential backoff               │
│  ├── 1s, 2s, 4s, 8s, ... up to 60s max                         │
│  ├── SQLite buffer holds events during reconnect                │
│  └── No data loss (LSN tracking ensures resume point)           │
│                                                                 │
│  Replication Slot Dropped                                       │
│  ├── FATAL: Cannot recover automatically                        │
│  ├── Alert fired via metrics                                    │
│  └── Requires manual intervention + possible backfill           │
│                                                                 │
│  Invalid LSN / Protocol Error                                   │
│  ├── Log error with full context                                │
│  ├── Skip malformed message (rare)                              │
│  └── Continue processing                                        │
│                                                                 │
│  SQLite Write Failure                                           │
│  ├── Do NOT ack to Postgres                                     │
│  ├── Retry write with backoff                                   │
│  ├── If disk full: pause, alert, wait for space                │
│  └── Never lose events                                          │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Sink Errors

```
┌─────────────────────────────────────────────────────────────────┐
│                       SINK ERROR HANDLING                       │
│                                                                 │
│  Delivery Failure (timeout, 5xx, network error)                 │
│  ├── Retry with exponential backoff                             │
│  ├── 100ms → 200ms → 400ms → ... → 30s max                     │
│  ├── Max retries: 10 (configurable)                             │
│  └── Cursor NOT advanced until success                          │
│                                                                 │
│  Permanent Failure (4xx, validation error)                      │
│  ├── Log to dead letter table                                   │
│  ├── Advance cursor (skip event)                                │
│  └── Alert via metrics                                          │
│                                                                 │
│  Sink Unavailable (Redis down, Kafka unreachable)               │
│  ├── Continue retrying indefinitely                             │
│  ├── Events buffer in SQLite                                    │
│  ├── Other sinks unaffected                                     │
│  └── Alert: hermes_sink_lag_events increases                    │
│                                                                 │
│  Key principle: Sink failures NEVER affect Postgres             │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Troubleshooting

### Replication Slot Growing

```bash
# Check slot status
SELECT slot_name,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag,
       active
FROM pg_replication_slots
WHERE slot_name = 'hermes_slot';
```

**If lag is growing while Hermes is running:**
- Hermes is writing to SQLite successfully but still growing? → This shouldn't happen
- Check `hermes_wal_last_lsn` metric vs Postgres current LSN
- Check logs for SQLite write errors

**If Hermes is not running:**
- Slot will accumulate WAL until `max_slot_wal_keep_size` is reached
- Then slot becomes invalidated (data loss!)
- Always monitor `pg_replication_slots` for inactive slots

### Sink Falling Behind

```sql
-- Check sink lag in Hermes
SELECT sink_id,
       (SELECT MAX(id) FROM events) - last_event_id as lag_events
FROM sink_cursors;
```

**Common causes:**
- Sink destination is slow (scale it up)
- Network issues (check connectivity)
- Sink rate limiting (increase batch size, add delay)

**Resolution:**
- Temporarily disable other sinks to let one catch up
- Increase sink worker batch size
- Add more sink workers (for partitioned sinks)

### SQLite Database Growing

```bash
# Check buffer size
ls -lh /var/lib/hermes/hermes.db*
sqlite3 /var/lib/hermes/hermes.db "SELECT COUNT(*) FROM events"
```

**Causes:**
- One or more sinks very far behind
- Cleanup not running (check logs)

**Resolution:**
- Fix lagging sinks
- Manual cleanup: `DELETE FROM events WHERE id < (SELECT MIN(last_event_id) FROM sink_cursors)`
- Run `VACUUM` to reclaim space

### Connection Errors

```
Error: connection refused
```
- Check Postgres is running
- Check network connectivity
- Verify pg_hba.conf allows replication from Hermes IP

```
Error: replication slot does not exist
```
- Slot was dropped or never created
- Recreate: `SELECT pg_create_logical_replication_slot('hermes_slot', 'pgoutput');`
- May need backfill if data was lost

```
Error: publication does not exist
```
- Create publication: `CREATE PUBLICATION hermes_pub FOR TABLE ...;`
- Verify table names match exactly (case-sensitive)

---

## Production Deployment

### Recommended Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    PRODUCTION DEPLOYMENT                        │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                    Load Balancer                         │   │
│  │                    (for API only)                        │   │
│  └────────────────────────┬────────────────────────────────┘   │
│                           │                                     │
│           ┌───────────────┼───────────────┐                     │
│           │               │               │                     │
│           ▼               ▼               ▼                     │
│      ┌─────────┐    ┌─────────┐    ┌─────────┐                 │
│      │ Hermes  │    │ Hermes  │    │ Hermes  │                 │
│      │ (API)   │    │ (API)   │    │ (API)   │                 │
│      │ Standby │    │ Standby │    │ Active  │ ◄── Only one    │
│      └─────────┘    └─────────┘    └────┬────┘     processes   │
│                                         │          WAL          │
│                                         │                       │
│  ┌──────────────────────────────────────┼──────────────────────┐│
│  │              Shared Storage                                 ││
│  │              (NFS, EBS, etc.)                               ││
│  │                                                              ││
│  │   /var/lib/hermes/                                          ││
│  │   ├── hermes.db          ◄── SQLite buffer                  ││
│  │   ├── hermes.db-wal      ◄── WAL for concurrent reads       ││
│  │   └── hermes.lock        ◄── Leader election lock           ││
│  │                                                              ││
│  └──────────────────────────────────────────────────────────────┘│
│                                                                   │
└───────────────────────────────────────────────────────────────────┘
```

### Leader Election

```rust
// Uses SQLite advisory lock for leader election
// Only leader runs WAL consumer + sink workers
// Standbys serve API (read-only) and wait to take over

fn acquire_leader_lock(db: &Connection) -> bool {
    // Try to acquire exclusive lock on lock file
    // If acquired: become leader
    // If not: stay standby, retry periodically
}
```

### Health Checks

```bash
# Liveness: process is running
GET /health/live
→ 200 OK

# Readiness: connected to Postgres and SQLite
GET /health/ready
→ 200 OK if all connections healthy
→ 503 Service Unavailable if degraded

# Leader status
GET /health/leader
→ 200 { "is_leader": true, "since": "2025-01-29T10:00:00Z" }
```

### Resource Requirements

| Component | CPU | Memory | Disk |
|-----------|-----|--------|------|
| Hermes (light load) | 0.5 cores | 100MB | 1GB |
| Hermes (medium load) | 1 core | 256MB | 10GB |
| Hermes (heavy load) | 2 cores | 512MB | 50GB+ |

**Disk sizing formula:**
```
buffer_size = events_per_second × avg_event_size × max_sink_lag_seconds
```

Example: 1000 events/s × 1KB × 3600s (1hr lag) = 3.6GB

### Monitoring Alerts

```yaml
# Prometheus alerting rules
groups:
  - name: hermes
    rules:
      # WAL lag too high
      - alert: HermesWalLagHigh
        expr: hermes_wal_lag_bytes > 100000000  # 100MB
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Hermes WAL lag is high"

      # Sink falling behind
      - alert: HermesSinkLagHigh
        expr: hermes_sink_lag_events > 10000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Sink {{ $labels.sink }} is falling behind"

      # Buffer growing too large
      - alert: HermesBufferLarge
        expr: hermes_buffer_size_bytes > 5000000000  # 5GB
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Hermes buffer is getting large"

      # Not leader (should have one)
      - alert: HermesNoLeader
        expr: sum(hermes_is_leader) == 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "No Hermes leader elected"
```

---

## Replay & Recovery

### Replay Events to a Sink

```bash
# Via API: reset cursor to replay last 1000 events
curl -X PUT http://localhost:8080/sinks/redis-main/cursor \
  -H "Content-Type: application/json" \
  -d '{"event_id": 12345}'

# Via API: replay from beginning of buffer
curl -X PUT http://localhost:8080/sinks/redis-main/cursor \
  -H "Content-Type: application/json" \
  -d '{"event_id": 0}'
```

### Disaster Recovery

```
┌─────────────────────────────────────────────────────────────────┐
│                    DISASTER RECOVERY                            │
│                                                                 │
│  Scenario: Hermes was down, replication slot invalidated        │
│                                                                 │
│  1. Check if slot still exists:                                 │
│     SELECT * FROM pg_replication_slots;                         │
│                                                                 │
│  2. If slot gone or invalid:                                    │
│     - Create new slot                                           │
│     - Events during downtime are LOST from CDC                  │
│     - Need to backfill from source tables                       │
│                                                                 │
│  3. Backfill strategy:                                          │
│     a. Query source tables for recent changes                   │
│        (requires updated_at column)                             │
│     b. Generate synthetic events                                │
│     c. Insert into sinks manually                               │
│     d. Resume normal CDC                                        │
│                                                                 │
│  Prevention:                                                    │
│  - Monitor slot lag aggressively                                │
│  - Set max_slot_wal_keep_size appropriately                    │
│  - Run multiple Hermes instances for HA                         │
│  - Back up SQLite buffer periodically                           │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### Backfill Script Example

```sql
-- Generate backfill events for users modified in last 24h
-- (Requires application to maintain updated_at)

SELECT json_build_object(
    'operation', 'backfill',
    'schema', 'public',
    'table', 'users',
    'data', row_to_json(u.*)
)
FROM users u
WHERE u.updated_at > NOW() - INTERVAL '24 hours';
```

---

## Security

### Credentials Management

```toml
# Option 1: Environment variables
password = "${POSTGRES_PASSWORD}"

# Option 2: File reference
password_file = "/run/secrets/postgres_password"

# Option 3: AWS Secrets Manager (planned)
# password_secret = "arn:aws:secretsmanager:..."
```

### Network Security

- Run Hermes in same VPC as Postgres
- Use SSL for Postgres connection: `sslmode = require`
- Use TLS for sink connections
- API should be behind authentication (API key, mTLS)

### Principle of Least Privilege

```sql
-- Hermes user only needs:
GRANT CONNECT ON DATABASE myapp TO hermes;
GRANT USAGE ON SCHEMA public TO hermes;
GRANT SELECT ON TABLE users, orders, payments TO hermes;

-- Does NOT need:
-- INSERT, UPDATE, DELETE
-- CREATE, ALTER, DROP
-- SUPERUSER
```

---

## Performance Tuning

### High Throughput

```toml
[buffer]
# Larger batch sizes for fewer transactions
batch_size = 1000
batch_timeout_ms = 100

[postgres]
# Increase standby message interval
standby_message_interval_secs = 5
```

### Low Latency

```toml
[buffer]
# Smaller batches, more frequent flushes
batch_size = 10
batch_timeout_ms = 10

[postgres]
# More frequent LSN updates
standby_message_interval_secs = 1
```

### SQLite Tuning

```sql
-- For write-heavy workloads
PRAGMA synchronous = NORMAL;      -- vs FULL (faster, slightly less safe)
PRAGMA wal_autocheckpoint = 10000; -- Checkpoint every 10k pages

-- For read-heavy workloads
PRAGMA cache_size = -128000;      -- 128MB page cache
PRAGMA mmap_size = 1073741824;    -- 1GB memory-mapped I/O
```

---

## Future Enhancements

- [ ] Partitioned workers (parallel delivery per sink)
- [ ] Transforms (filter, map events)
- [ ] Schema registry integration
- [ ] Backfill support (initial snapshot)
- [ ] Multi-node replication (raft-based)
- [x] Web UI for monitoring (React dashboard — in architecture)
- [ ] AWS Secrets Manager integration
- [ ] Dead letter queue sink
- [ ] Event deduplication
- [ ] WebSocket support for real-time dashboard updates
- [ ] Dark mode for UI
