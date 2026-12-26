<p align="center">
  <h1 align="center">Flo</h1>
  <p align="center">The Universal Distributed Runtime</p>
  <p align="center">
    <a href="https://github.com/floruntime/flo/actions"><img alt="CI" src="https://github.com/floruntime/flo/actions/workflows/release.yml/badge.svg"></a>
    <a href="https://github.com/floruntime/flo/releases"><img alt="Release" src="https://img.shields.io/github/v/release/floruntime/flo?include_prereleases"></a>
    <a href="https://github.com/floruntime/flo/blob/dev/LICENSE"><img alt="License" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
    <a href="https://ziglang.org"><img alt="Built with Zig" src="https://img.shields.io/badge/built%20with-Zig-F7A41D.svg"></a>
  </p>
</p>

---

Flo is a distributed runtime that unifies **streams**, **key-value storage**, **queues**, **durable actions**, and **workflow orchestration** in a single binary. Instead of stitching together separate systems for each concern, Flo provides all five as primitives over one kind of log — with a single connection, consistent durability, and zero integration overhead.

```
┌─────────────────────────────────────────────────────────────┐
│             Layer 3: Orchestration                          │
│   Workflows · Plans · Signals · Schedules                   │
├─────────────────────────────────────────────────────────────┤
│             Layer 2: Durable Execution + Processing         │
│   Actions · Workers · Stream Processing                     │
├─────────────────────────────────────────────────────────────┤
│             Layer 1: Core Primitives                        │
│   Streams · KV · Queues · Time-Series                       │
├─────────────────────────────────────────────────────────────┤
│             Layer 0: Unified Append Log, ordered by Raft    │
│   The log IS the database                                   │
└─────────────────────────────────────────────────────────────┘
```

## Why Flo?

Modern backends tend to accumulate a separate system for every concern — an event log here, a cache there, a job queue, a workflow engine. Each one brings its own connection pool, failure mode, and consistency model. Developers end up spending as much time wiring infrastructure together as building the actual product.

Flo takes a different approach. All five primitives are stored the same way: in a log ordered by Raft, one for each shard. Streams expose the log directly. KV and Queues are deterministic state machines that consume it. Because everything on a shard goes through the same log, there's no second system to keep in step, and one fewer thing to operate.

## Features

- **Streams** — Partitioned, append-only logs with retention by age or count, and consumer groups with at-least-once delivery
- **Key-Value** — Versioned storage with compare-and-swap (CAS), TTL, blocking gets, and prefix scans
- **Queues** — Priority queues with competing consumers, leases and dead letters; delivery is at-least-once: a message comes back unless it is completed within its lease. A dequeue with `ack` is at-most-once: a client that disconnects before reading the message loses it
- **Time-Series** — Points with tags and fields, windowed aggregates, InfluxDB line protocol through the CLI, and the FloQL query language
- **Actions** — Your code run by your workers, with the run kept in Flo's log: leases, retries up to a limit, and a status and result to read back
- **Stream Processing** — Continuous YAML pipelines (filter, map, keyed aggregates, KV enrichment) over streams and time-series — no separate cluster needed. Aggregates are kept in memory and start over after a restart
- **Workflows** — Multi-step orchestration with YAML definitions, signals, cron and interval schedules, circuit breakers, and routing to the healthiest executor first
- **Thread-per-Core** — Each core runs its own shard, with its own io_uring/kqueue loop; shards pass messages instead of sharing state. No garbage collector
- **One Log** — Writes apply in log order: recent entries are read from memory, older ones from disk. When a write is on disk depends on `durability`: with `sync`, before it is acknowledged; with `async_flush`, the default, about a second after, so a crash can lose that second
- **Built-in Dashboard** — Web UI for streams, keys, queues, workflows, and the node's health

Flo v0.2 is for one node. Clustering (replication, leader election, failover) is in development: a cluster runs a single shard today, and isn't ready for production.

## Quick Start

### Install

```bash
# One-line install (macOS / Linux)
curl -fsSL https://raw.githubusercontent.com/floruntime/flo/dev/scripts/install.sh | sh
```

Or download a tarball for your platform from
[Releases](https://github.com/floruntime/flo/releases); each has a `.sha256` beside it.

The macOS binaries need macOS 15 or later; the Linux binaries need Linux 6.0 or
newer (older kernels start, with a warning). The release binaries need an x86-64-v2
CPU (any x86-64 since about 2009) or ARMv8 with the CRC extension.

### Start the Server

```bash
flo server start
```

Flo starts on port `9000` (client API) and `9001` (metrics), for this host only.
Clients need a key: the first start leaves the first admin's in `admin.key` in
the data directory. Log the CLI in with it, then delete the file:

```bash
flo auth login --key-file ~/.flo/data/admin.key
rm ~/.flo/data/admin.key
```

`flo auth` makes a key for each program, for the namespaces it needs. Programs
take theirs from `FLO_API_KEY`.

For development, `flo server start --dev` asks for no key and runs the web
dashboard on port `9002`, on this host only. The dashboard has no login yet, so
it runs only there.

### Docker

```bash
export FLO_ADMIN_KEY=$(docker run --rm ghcr.io/floruntime/flo:latest auth key generate)
docker run --security-opt seccomp=unconfined \
  -e FLO_ADMIN_KEY -e FLO_PLAINTEXT_CLIENTS=trusted-network \
  -p 127.0.0.1:9000:9000 -p 127.0.0.1:9001:9001 ghcr.io/floruntime/flo:latest
```

Flo uses io_uring, which Docker's default seccomp profile blocks;
`seccomp=unconfined` turns that filter off for this container.

`FLO_PLAINTEXT_CLIENTS=trusted-network` says that only trusted hosts can reach
these ports: here, this host and its containers. Without it the container stops
and says so. To serve other hosts on purpose, publish on a private address that
only trusted hosts can reach (`-p 10.0.1.5:9000:9000`); a bare `-p 9000:9000`
opens every address of the host, often past its firewall.

`FLO_ADMIN_KEY` is the first admin's key. Clients send it, or one made with
`flo auth`, as `FLO_API_KEY`.

Or with Docker Compose:

```yaml
services:
  flo:
    image: ghcr.io/floruntime/flo:latest
    environment:
      FLO_ADMIN_KEY: ${FLO_ADMIN_KEY:?}        # the first admin's key
      FLO_PLAINTEXT_CLIENTS: trusted-network   # only trusted hosts reach the ports
    security_opt:
      - seccomp=unconfined   # Docker's default profile blocks io_uring
    ports:
      - "127.0.0.1:9000:9000"
      - "127.0.0.1:9001:9001"
    volumes:
      - flo-data:/data/flo
    restart: unless-stopped

volumes:
  flo-data:
```

```bash
docker compose up -d
```

> **Note:** The image's `ENTRYPOINT` is a small shim that fixes ownership on a
> freshly-mounted `/data/flo` (root-owned by default on new ext4/xfs volumes),
> then drops to uid 1000 via `su-exec`. Don't override it from your orchestrator
> — use `command:` / `CMD` for arguments, not `entrypoint:`. Overriding it
> bypasses the chown and either traps you on `error.AccessDenied` or leaves flo
> running as root.

### Try It Out (CLI)

With a server in Docker, give the CLI its key first:
`export FLO_API_KEY=$FLO_ADMIN_KEY`.

```bash
# Key-Value
flo kv set user:alice '{"name": "Alice", "role": "admin"}'
flo kv get user:alice

# Streams
flo stream append events '{"type": "signup", "user": "alice"}'
flo stream read events --limit 10

# Queues
flo queue enqueue jobs '{"task": "send-welcome-email", "to": "alice"}'
flo queue dequeue jobs

# Time-Series
flo ts write cpu --tags host=web-01 --value 82.5
flo ts floql 'cpu{host=web-01}[1h] | window(5m) | avg()'
```

## Architecture

Flo is built on a **log-native, shard-per-core** architecture. Every CPU core runs an independent shard with its own event loop, memory, and partitions; shards pass messages rather than share state.

```
┌───────────────────────────────────────────────────────────────┐
│                           NODE                                │
│                                                               │
│  Acceptor Thread     TCP accept → peek → route → hand-off     │
│                                                               │
│  Shard 0 Thread      Reactor → Dispatcher → Partitions        │
│  Shard 1 Thread      Reactor → Dispatcher → Partitions        │
│  Shard N Thread      Reactor → Dispatcher → Partitions        │
│                                                               │
│  Dashboard Thread    HTTP REST API → Inbox queries            │
│  Metrics Thread      Prometheus /metrics → per-shard agg      │
└───────────────────────────────────────────────────────────────┘
```

### Write Path

```
Client → Acceptor → Shard (correct one) → Dispatcher
  → Handler parses proto.Request
  → Raft propose (if write)
  → Raft commit → UAL append
  → Applied to stored state (KV, queues, streams, time-series, ...)
  → Response to client
```

### Read Path

```
Client → Shard → Dispatcher → Handler
  → Read the shard's state directly (reads don't go through the log)
  → If cross-shard: request on the owner's inbox → answer on the asker's reply ring
  → Response to client
```

### Key Components

| Component | Role |
|-----------|------|
| **Acceptor** | Dedicated thread. Accepts TCP, peeks first request, routes it by its key's `{tag}` → shard, hands off fd via pipe |
| **Reactor** | Single unified event loop per shard (kqueue/io_uring). Handles all I/O, timers, and inbox draining |
| **Dispatcher** | Table-driven opcode→handler routing (~300 lines). Handlers self-register |
| **Router** | Hash-based routing: `hash(key) → partition → shard` |
| **Mailbox** | Per shard: an inbox for other shards' requests, a reply ring for answers to its own, and wake flags; MPSC rings of 32-byte envelopes |
| **UAL** | Unified Append Log — hot ring buffer in memory + disk segments. The Raft log IS the UAL |
| **Stored state** | What the log's entries add up to: keys, queues, streams, series, runs. Kept in memory and rebuilt at start: from the log, or with `snapshots = "on"` from a snapshot and the log after it |

### Storage: "Log is Data"

All writes go through the **Unified Append Log (UAL)**. The Raft consensus log and the storage log are the same thing — no separate WAL.

| Tier | Medium | Latency | Purpose |
|------|--------|---------|---------|
| Hot | RAM ring buffer | ~µs | Recent entries, active reads |
| Warm | Local disk segments | ~ms | Older entries |

## SDK Examples

### TypeScript / JavaScript

```bash
npm install @floruntime/node
```

```typescript
import { FloClient } from '@floruntime/node';

const client = new FloClient('localhost:9000');
await client.connect();

// Key-Value
await client.kv.set('user:alice', Buffer.from('{"role": "admin"}'));
const result = await client.kv.get('user:alice');

// Streams
await client.stream.append('events', Buffer.from('{"type": "signup"}'));
const records = await client.stream.read('events', { maxRecords: 10 });

// Queues
await client.queue.push('jobs', Buffer.from('send-welcome-email'));
const msg = await client.queue.pop('jobs');

await client.close();
```

### Python

```bash
pip install flo-python
```

```python
import asyncio
from flo import FloClient

async def main():
    client = FloClient("localhost:9000")
    await client.connect()

    # Key-Value
    await client.kv.set("user:alice", b'{"role": "admin"}')
    result = await client.kv.get("user:alice")

    # Streams
    await client.stream.append("events", b'{"type": "signup"}')
    records = await client.stream.read("events", max_records=10)

    # Queues
    await client.queue.push("jobs", b"send-welcome-email")
    msg = await client.queue.pop("jobs")

    await client.close()

asyncio.run(main())
```

### Go

```bash
go get github.com/floruntime/flo-go
```

```go
package main

import (
    "context"
    "fmt"
    flo "github.com/floruntime/flo-go"
)

func main() {
    client, _ := flo.NewClient("localhost:9000")
    defer client.Close()
    ctx := context.Background()

    // Key-Value
    client.KV.Set(ctx, "user:alice", []byte(`{"role": "admin"}`), nil)
    result, _ := client.KV.Get(ctx, "user:alice", nil)
    fmt.Println(string(result.Value))

    // Streams
    client.Stream.Append(ctx, "events", []byte(`{"type": "signup"}`), nil)
    records, _ := client.Stream.Read(ctx, "events", nil)

    // Queues
    client.Queue.Push(ctx, "jobs", []byte("send-welcome-email"), nil)
    msg, _ := client.Queue.Pop(ctx, "jobs", nil)
}
```

## Actions & Workers

Actions provide durable execution of external business logic. Register a handler, and Flo manages dispatch, retries, and timeouts.

```typescript
import { FloClient } from '@floruntime/node';

const client = new FloClient('localhost:9000');
await client.connect();

const worker = client.newWorker({ concurrency: 5 });

worker.registerAction('send-email', async (task) => {
  const { to, subject, body } = task.input;
  await sendEmail(to, subject, body);
  return { status: 'sent', timestamp: Date.now() };
});

await worker.start();
```

Invoke actions from anywhere:

```bash
flo action invoke send-email '{"to": "alice@example.com", "subject": "Welcome!"}'
flo action status <run-id>
```

## Stream Processing

Flo includes a built-in stream processing engine for continuous pipelines over streams and time-series. A job is a YAML definition — sources, a chain of operators, sinks — and runs inside the node that owns its source; the source cursor is persisted, so a restarted job resumes where it stopped. Aggregates aren't: their totals start over.

```yaml
kind: Processing
name: high-spenders

sources:
  - name: transactions
    stream:
      name: payment-events

operators:
  - type: keyby
    name: by-user
    key_expression: "$.user_id"
  - type: aggregate              # running total per user
    name: spend
    function: sum
    field: "$.amount"
  - type: filter
    name: over-limit
    condition: "json:$.value>10000"

sinks:
  - name: alerts
    stream:
      name: high-spend-alerts
```

```bash
flo processing submit high-spenders.yaml   # prints the job id
flo processing list
flo processing status <job-id>
flo processing stop <job-id>
```

Operators: `filter`, `map`, `flatmap`, `keyby`, `aggregate` (running, or per `window: count`), `kv_lookup`, `classify`, `passthrough`.

## Workflows

Workflows orchestrate multi-step business processes using YAML definitions. They compose Actions with built-in resilience: circuit breakers, health-weighted routing, retries, and signals.

```yaml
kind: Workflow
name: process-order
version: "1.0.0"

plans:
  payment:
    selection: health-weighted
    executors:
      - name: stripe
        run: "@actions/charge-stripe"
        breaker: { failure_threshold: 5, cooldown_ms: 60000 }
      - name: braintree
        run: "@actions/charge-braintree"

start:
  run: "@actions/validate-order"
  transitions:
    success: charge
    failure: flo.Failed

steps:
  charge:
    run: "@plan/payment"
    transitions:
      success: ship
      exhausted: manual_review

  ship:
    run: "@actions/create-shipment"
    transitions:
      success: flo.Completed

  manual_review:
    wait_for_signal:
      type: manager_approval
      timeout_ms: 86400000
    transitions:
      success: charge
      timeout: flo.Failed
```

```bash
flo workflow create --file order-workflow.yaml
flo workflow start process-order '{"order_id": "ORD-123", "amount": 99.99}'
flo workflow signal <run-id> manager_approval '{"decision": "approved"}'
flo workflow status <run-id>
```

## Configuration

Flo is configured via `flo.toml`:

```toml
[server]
port = 9000
bind = "127.0.0.1"    # this host only. Any other address also needs the next line
# plaintext_clients = "trusted-network"   # says only trusted hosts reach this node
data_dir = "/data/flo"
shards = 0            # 0 = auto-detect CPU count

[storage]
durability = "async_flush"
hot_buffer_capacity = 67108864

[logging]
level = "info"        # debug, info, warn, error

[metrics]
enabled = true
```

Nothing is encrypted: whoever is on the way to the client port can read what is
sent, clients' keys included. So the client port and metrics listen beyond this
host only with `plaintext_clients = "trusted-network"`. Set it only on a network
where you trust every host.

A cluster doesn't ask clients for a key yet; one that is sent still has to be
good. A member starts only when you say you know, with
`client_keys = "not-checked"` under `[cluster]` or
`FLO_CLUSTER_CLIENT_KEYS=not-checked`: whoever reaches its client port can read
and change every namespace.

The server takes its settings from `flo.toml` and its flags. A few can come
from the environment instead, such as `FLO_CLUSTER_SECRET`, the cluster's shared
secret, and `FLO_PLAINTEXT_CLIENTS`, the same as `plaintext_clients`. The CLI
reads `FLO_ENDPOINT`, `FLO_PORT` and `FLO_NAMESPACE` when `--endpoint`,
`--port` or `--namespace` isn't given.

## Module Structure

```
src/
├── protocol/                       # Wire protocol
├── node/                           # Shards, event loop, routing between shards, dashboard server
├── contract/                       # How an entry changes stored state: the store, its views, and the state machines' shared rules
├── storage/                        # The log: ring buffer in memory, segments on disk
├── raft/                           # Log order, elections, replication
├── kv/ stream/ queue/ ts/          # The core primitives
├── actions/ workflow/ processing/  # Actions, workflows, stream processing
├── projection/                     # Stream and time-series reads
├── vopr/                           # Simulation testing
├── cli/                            # CLI client
├── config/                         # Configuration (flo.toml)
└── metrics/                        # Prometheus metrics

web/                                # React dashboard
tests/                              # E2E and integration tests
bench/                              # Benchmarks
```

## Building from Source

Requires [Zig 0.17.x](https://ziglang.org/download/); `build.zig` refuses any other version.

```bash
git clone https://github.com/floruntime/flo.git
cd flo

# Build
zig build                              # Debug build
zig build -Drelease                    # Release build (ReleaseSafe)

# Run
./zig-out/bin/flo server start

# Test
zig build test-unit --summary all          # Unit tests
zig build test-integration --summary all   # Integration tests
zig build test-e2e --summary all           # E2E acceptance tests
zig build test --summary all               # Everything (minutes; loads the machine)

# Only tests whose name contains a substring; repeat to run several.
# A filter that matches no test in the step fails it; `|` is refused.
zig build test-e2e -Dtest-filter=kv -Dtest-filter=queue

# Benchmarks
zig build bench                        # Build benchmarks (ReleaseSafe)
./zig-out/bin/bench-ual                # UAL throughput
./zig-out/bin/bench-kv                 # KV projection ops/sec
./zig-out/bin/bench-inbox              # Inbox MPSC throughput
```

## SDKs

| Language | Package | Status |
|---|---|---|
| **TypeScript/JS** | [`@floruntime/node`](https://github.com/floruntime/flo-js) / [`@floruntime/web`](https://github.com/floruntime/flo-js) | ✅ Stable |
| **Python** | [`flo-python`](https://github.com/floruntime/flo-python) | ✅ Stable |
| **Go** | [`flo-go`](https://github.com/floruntime/flo-go) | ✅ Stable |
| **Zig** | [`flo-zig`](https://github.com/floruntime/flo-zig) | 🚧 In Progress |

## Documentation

- [Architecture Overview](docs/architecture/OVERVIEW.md) — Shard-per-core design, data flow, storage model
- [Storage](docs/architecture/STORAGE.md) — The log, the state built from it, and crash safety

## Project Status

Flo is in **active development**. The core runtime has been rewritten from the ground up with a shard-per-core architecture.

| Component | Status |
|---|---|
| Shard-per-core runtime (Acceptor, Reactor, Dispatcher) | ✅ Complete |
| Unified Append Log (UAL) | ✅ Complete |
| State rebuilt from the log (KV, queues, streams, time-series) | ✅ Complete |
| Streams (append, read, consumer groups) | ✅ Complete |
| Key-Value (get, set, delete, scan, CAS, blocking get) | ✅ Complete |
| Queues (push, pop, ack, dead-letter) | ✅ Complete |
| Time-Series (write, query, FloQL) | ✅ Complete |
| Actions (register, invoke, workers) | ✅ Complete |
| Workflows (YAML, signals, schedules) | ✅ Complete |
| Stream Processing (operators, keyed and count-window aggregates) | ✅ Complete |
| Web Dashboard | ✅ Complete |
| Clustering (replication, election, failover) | 🚧 In development, one shard |

## Contributing

Contributions are welcome! Please see the [architecture docs](docs/architecture/) to understand the codebase structure before diving in.

```bash
# Run tests (unit; `zig build test` runs the whole suite and takes minutes)
zig build test-unit --summary all

# Run benchmarks
zig build bench && ./zig-out/bin/bench-ual

# Format code
zig fmt src/
```

## License

Apache-2.0 — see [LICENSE](./LICENSE).
