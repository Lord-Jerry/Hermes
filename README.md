# Hermes

> ⚠️ **Early Development** — This project is being actively built. Not ready for production use yet.

**Postgres CDC that won't wake you up at 3am.**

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
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Why I'm Building This

I manage infrastructure and backend at [Chatarmin](https://chatarmin.com), a customer experience platform. Our entire architecture depends on reliable change data capture from Postgres — it powers real-time updates, sync, and event-driven workflows across the platform.

We were using Sequin. It worked... until it didn't.

![Sequin alerts](./assets/sequin-alerts.png)

**January 26th, 2026** — replication slot invalidated. 3am alert. Customers impacted.

**January 27th, 2026** — it happened again. Two nights in a row.

**January 28th, 2026** — it happened again.

**January 29th, 2026** — it happened again. four nights in a row.

The pattern was always the same: peak traffic hits, or some heavy background cron runs during low peak hours, Sequin can't deliver to the sink fast enough, WAL grows, Postgres invalidates the slot. Data lost. Customers affected. Me scrambling to recover at 3am.

And the Sequin team? Gone. Project sold or abandoned. No one to call for help.

When you're responsible for keeping a platform running — and you're getting woken up multiple nights in a row by the same preventable issue — you either find a solution or build one yourself.

So I'm building Hermes.

---

## The Core Problem with Existing CDC Tools

Most CDC tools follow this pattern:

```
Postgres WAL → CDC Tool → Sink → ACK back to Postgres
                              ↑
                        This is slow
```

If your sink is slow (webhook endpoint, overloaded queue, network blip), the ACK is delayed. WAL accumulates. Eventually, Postgres invalidates your replication slot and you lose data.

**Hermes fixes this:**

```
Postgres WAL → Hermes → SQLite (durable) → ACK to Postgres (~1ms)
                              ↓
                    Sinks read async (at their own pace)
```

The WAL acknowledgment happens immediately after writing to a local SQLite buffer — not after sink delivery. Your sinks can be slow, down, or overwhelmed. Postgres doesn't care. The replication slot keeps advancing.

---

## How It Works

| Step | What Happens | Latency |
|------|--------------|---------|
| 1 | Change occurs in Postgres | - |
| 2 | Hermes receives via replication slot | ~10ms |
| 3 | Write to SQLite buffer | ~1ms |
| 4 | **ACK to Postgres** | immediate |
| 5 | Sink workers deliver to Redis/HTTP/Kafka | async |

**Key insight:** Steps 4 and 5 are decoupled. Sink failures don't affect Postgres.

---

## Quick Start (Planned)

> 📋 This is the intended usage once Hermes is built.

### 1. Set up Postgres

```sql
-- Create replication user
CREATE USER hermes WITH REPLICATION PASSWORD 'secret';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO hermes;

-- Create publication and slot
CREATE PUBLICATION hermes_pub FOR TABLE users, orders, payments;
SELECT pg_create_logical_replication_slot('hermes_slot', 'pgoutput');
```

### 2. Configure Hermes

```toml
# hermes.toml
[postgres]
host = "localhost"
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

### 3. Run

```bash
./hermes --config hermes.toml
```

That's it. No Kafka. No Zookeeper. No cluster to manage.

---

## Planned Features

- **Immediate WAL acknowledgment** — Sink speed won't affect Postgres
- **Durable local buffer** — SQLite with WAL mode, survives restarts
- **Multiple sinks** — Redis Streams, HTTP webhooks, Kafka, SQS
- **Independent sink cursors** — Each sink reads at its own pace
- **Single binary** — No external dependencies except Postgres
- **Low resource usage** — ~100MB memory, single core

---

## Comparison

| | Hermes | Sequin | Debezium |
|---|--------|--------|----------|
| WAL ACK timing | After SQLite (~1ms) | After sink (~seconds) | After Kafka |
| Sink failure impact | None | WAL grows | None (Kafka buffers) |
| Dependencies | None | Postgres | Kafka + Zookeeper |
| Memory | ~100MB | ~256MB | ~1GB+ |
| Complexity | Low | Low | High |

---

## Who This Is For (Eventually)

**Good fit:**
- You need reliable CDC without managing Kafka
- Your sinks are sometimes slow or unreliable
- You've been burned by replication slot invalidation
- You want a simple, single-binary solution

**Probably not:**
- You already have Kafka and want to use Debezium
- You need multi-region replication (use Kafka)
- You process >100k events/second (consider Kafka)

---

## Architecture

See [ARCHITECTURE.md](./ARCHITECTURE.md) for the full technical deep-dive including:
- Component diagrams
- Data flow
- Error handling
- Production deployment
- Performance tuning

---

## Status

🚧 **Early Development — Not Ready for Use**

This project exists because I need it. I'm building it in public, but it's nowhere near done.

**What exists today:** Documentation and architecture planning.

**What doesn't exist yet:** Working code.

### Roadmap

- [ ] WAL consumer + pgoutput parsing
- [ ] SQLite buffer (write + read)
- [ ] Redis Streams sink
- [ ] HTTP sink
- [ ] Config + CLI
- [ ] Metrics + monitoring
- [ ] Testing + hardening
- [ ] First production deploy (at Chatarmin)

I'll update this as progress is made. If you're interested in following along or contributing, star the repo.

---

## Contributing

This started as a solution to my own pain. If you've felt the same pain, I'd love to hear from you.

**Right now:** The best way to contribute is to share your CDC horror stories, feature requests, or architecture feedback. Open an issue.

**Later:** Once there's working code, PRs will be welcome for bug fixes, new sinks, and documentation.

---

## License

MIT

---

## The Name

Hermes — messenger of the gods in Greek mythology. Fast, reliable, never loses a message.
