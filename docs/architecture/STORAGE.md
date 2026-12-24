# Storage Internals

> How Flo stores data, and why it works the way it does.

This document is a companion to the [Architecture Overview](OVERVIEW.md). Where that document covers the full system — Acceptor, Shards, Dispatcher, clustering — this one zooms in on the storage layer: the Unified Append Log, projection engines, and snapshots.

If you're trying to understand why a KV put eventually lands on disk, or how a queue's leases survive a crash, this is the right document.

---

## Table of Contents

- [Philosophy: The Log Is the Database](#philosophy-the-log-is-the-database)
- [Unified Append Log (UAL)](#unified-append-log-ual)
  - [Entry Format](#entry-format)
  - [Two-Tier Storage](#two-tier-storage)
  - [Segment Format](#segment-format)
- [Projections](#projections)
  - [KV Projection](#kv-projection)
  - [Queues](#queues)
  - [Stream Projection](#stream-projection)
  - [Time-Series Projection](#time-series-projection)
  - [Projection Router](#projection-router)
- [Snapshots](#snapshots)
  - [The Problem with RAM-Only State](#the-problem-with-ram-only-state)
  - [Snapshot Format](#snapshot-format)
  - [Lifecycle](#lifecycle)
  - [Crash Safety](#crash-safety)
- [Recovery](#recovery)
- [Directory Layout](#directory-layout)
- [What's Not Here Yet](#whats-not-here-yet)

---

## Philosophy: The Log Is the Database

Most databases maintain two copies of every write: a write-ahead log (WAL) for durability and a primary data structure (B-tree, LSM tree, heap file) for queries. The WAL exists solely so that the database can recover the primary structure after a crash. Once the primary structure is flushed to disk, the WAL entries are discarded.

Flo doesn't do this. The log *is* the primary data structure.

The Unified Append Log captures every mutation — KV puts, queue enqueues, stream appends, time-series writes — as a sequenced, typed entry. The Raft consensus log and the storage log are the same thing. There is no separate WAL.

Everything else — KV's and queues' families, the time-series columnar buffers — is a **projection**: a derived view rebuilt deterministically from the log. If you deleted every projection and replayed the log from the beginning, you'd get back to exactly the same state. The projections exist for performance (you don't want to scan the entire log to answer a KV get), but they are not the source of truth.

This has a few consequences that might feel strange at first:

1. **Stream data has no projection at all.** Stream reads go directly to the UAL. The log entries *are* the stream records — there's nothing to project.

2. **Snapshots don't capture the log.** They capture projection state. On recovery, you load the snapshot (to skip replaying ancient history) and then replay recent log entries to bring projections up to date.

---

## Unified Append Log (UAL)

The UAL is a sequence of entries, each identified by a monotonically increasing 64-bit index. In a running system the Raft leader assigns indices; in a single-node setup, the partition just increments.

### Entry Format

Every UAL entry has a 40-byte header followed by a variable-length payload:

```
┌──────────┬──────────┬───────┬───────────┬────────────┬─────────────┬───────┐
│ CRC32C   │ entry_   │ flags │ raft_term │ raft_index │ timestamp   │ pay-  │
│ (4B)     │ type(2B) │ (2B)  │ (8B)      │ (8B)       │ _ns (8B)    │ load  │
└──────────┴──────────┴───────┴───────────┴────────────┴─────────────┴───────┘
```

The `entry_type` field tells you what kind of mutation this is: `kv_put`, `queue_enqueue`, `stream_append`, `ts_write`, `raft_noop`, and so on — around 30 types total, with room for more. The CRC covers the header and payload together.

Payload layout varies by entry type. KV, action and queue entries are declared as schemas in the entry table (`protocol/kv_entries.zig`, `action_entries.zig`, `queue_entries.zig`): a put carries the namespace-qualified key, the value and an optional TTL in milliseconds from the entry's stamp; a transaction's batch carries its ops as a list. Other families use a `CommandPayload` with key length, value length, namespace hash, and then the key and value bytes inline. The projections know how to parse their own payloads.

### Two-Tier Storage

Entries live in one of two places, depending on age:

**Hot tier** — an mmap'd ring buffer in RAM. This is where writes land. The ring has a fixed capacity (default 64 MB) and evicts the oldest entries when full. Recent reads — the common case — hit this tier. The ring buffer is the fastest path: O(1) by index, no syscalls, no copies.

**Warm tier** — sealed disk segments (`.flseg` files). When entries age out of the hot ring, they've typically already been flushed to a segment file. These are memory-mapped for read access. The warm tier is bounded by local disk space and a configurable segment count.

The warm tier also maintains an in-process `warm_store` hash map: when the hot ring evicts an entry, a copy of its payload is kept in the warm store so reads don't have to go to disk immediately. The warm store is bounded (default 32 MB) and evicts lowest-index entries first when over budget.

### Segment Format

Each sealed segment is a `.flseg` file with this layout:

```
[SegmentHeader]
  magic:       "FLOSEG\0\0"
  version:     u16
  segment_id:  u64
  first_index: u64
  last_index:  u64
  entry_count: u32
  data_size:   u64

[Entry 0]
[Entry 1]
...
[Entry N]

[SparseIndex]
  (sampled every ~256 entries: index → file offset)

[SegmentFooter]
  index_offset: u64
  index_count:  u32
  crc32c:       u32
```

The sparse index lets you binary-search into the segment by UAL index without scanning every entry. The CRC in the footer covers the entire segment — header, entries, and index — so corruption is detected on read.

---

## Projections

A projection is the state a shard builds from its committed UAL entries. Most of it now lives in the shard's contract store: each primitive's machine owns its entry types and applies each entry through a `View`, which stages the entry's writes and makes them state only when the entry applies, so a refused entry changes nothing. A few entry types are still applied by the handler that owns them.

Every committed entry passes through the **Projection Router** first. It tracks an `applied_index` for idempotency, so an entry the shard has already applied is not applied again, which matters when a restart replays entries applied before the crash.

### KV Projection

The KV projection maintains a hash table mapping keys to values, plus MVCC version tracking and TTL expiry management.

When a `kv_put` entry is applied, the projection decodes it whole to get the key, value and optional TTL, and computes the expiry from the entry's stamp. It upserts into the hash table and pushes the previous value onto a version chain (bounded ring buffer, default 8 versions per key). If the entry includes a TTL, the key is registered in the TTL tracker for future expiry.

A `kv_delete` entry removes the key from the hash table and records a tombstone version.

KV reads are O(1) hash table lookups. No Raft round-trip needed. Historical version lookups walk the version chain. Prefix scans aren't supported by the hash table (a B-tree index is planned for a future phase).

Serialization for snapshots writes every key-value pair, including metadata (LSN, expiry, version chains), into a flat byte buffer with length-prefixed fields. Deserialization rebuilds the hash table from that buffer.

### Queues

Queues are a contract state machine (`queue/machine.zig`) on the delivery model actions use (`contract/delivery.zig`), not a projection. Every change is a log entry applied through a `View`, so every replica, a restarted node and a new leader hold the same messages, leases and dead letters.

- **`queue.meta`** — one record per queue, keyed by namespace id and name hash: its name, next seq and counts.
- **`queue.msg`** — each message, keyed by namespace id, name hash and seq: its payload, priority, status (ready, leased, dead), deliveries, failures and its latest delivery's holder, token and lease.
- **`queue.ready`** — each ready message, keyed (priority, due time, seq) under its queue, so the next message is the first key.
- **`queue.deadline`** — each lease's expiry, earliest first, which the leader's expire duty reads.
- **`queue.dead`** — each dead message, oldest first; past 10,000 in a queue, the oldest goes.

`queue_enqueue` adds a message, ready once its delay passes. `queue_deliver` leases a queue's first due ready messages to a consumer under a token, the (term, index) of that entry. `queue_settle` (complete) removes messages; `queue_release` (fail) readies them again or dead-letters them; `queue_extend` moves a lease out; `queue_expire`, proposed by the leader's duty, ends leases past their deadline. A report naming any other delivery's token applies nothing. A message failed or expired 5 times is dead.

A ready message costs its payload plus about 300 bytes: its record, its ready key and their store records.

### Stream Projection

Streams are the odd one out: there is no stream projection in the traditional sense.

Stream records are UAL entries with `entry_type = stream_append`. Reading a stream is just reading a range of UAL entries and filtering by type. The UAL's index *is* the stream offset. Zero copy, no derived state, no overhead.

Consumer group offsets and metadata are stored as KV entries (keys prefixed with `cg:`), so the KV projection handles that state.

The stream "projection" object exists in code, but it's mostly a bookkeeping wrapper — tracking high water marks and consumer group cursors. It doesn't maintain a separate copy of the data.

Serialization captures the high water mark and consumer group state. That's it — there's no message data to snapshot because the messages are the UAL entries themselves.

### Time Series

Time series are contract state, like KV: the time-series machine (`src/ts/machine.zig`) applies each write, delete and retention entry to two families of the shard's store.

- **`ts.series`** — one record per series (namespace, measurement, field, tag hash): its tags, its point count, and its oldest and newest times.
- **`ts.point`** — one record per point, keyed by its series, its time and its position (the log index of the entry it came from, then its place in that entry), so a series' points sort by time.

A read merges the matching series' points in time order. Because the points are family state, a snapshot carries every one, and every replica holds the same points.

### Projection Router

When a Partition calls `router.apply(entry)`, the router:

1. Skips an entry at or below `applied_index` (the idempotent replay guard).
2. Notes a `raft_snapshot` entry, which installs a snapshot. Every other entry type is applied by its contract machine or its owning handler, not by the router.
3. Advances `applied_index` and the latest stamp applied.

The router holds no state of its own beyond those two marks.

---

## Snapshots

State lives in RAM, and a restart rebuilds it by replaying the log. A snapshot is a shard's state written to disk at one index of its log, so that a restart loads it and replays only what came after.

```toml
[storage]
snapshots = "off"
```

| Value | Writes snapshots | Starts from one |
|---|---|---|
| `off` (the default) | no | no |
| `write` | yes | no: a restart replays the whole log |
| `on` | yes | yes: the newest one that can be used |

Only a node that runs alone takes `write` or `on`.

### On disk

A snapshot is a directory in the shard's own, `snapshots/<index>/`, holding numbered pieces and a `root`. The root names every piece with its length and checksum, and the log entry the snapshot was taken at. It is written last, once the pieces and the log through that entry are on disk: a directory without a root is one a crash cut short, and is never used. The shard keeps the two newest.

The log is kept in full. Snapshots make a restart shorter; they don't free the log's disk space.

### Starting from one

The shard takes the newest snapshot whose root, log entry and pieces all check out. One that doesn't is passed over for the one before it, and with none left the whole log is replayed. `/status` says which, under `snapshots.start`, with the reason for each one passed over.

Two things are not passed over:

- **A snapshot the log disagrees with.** One past the log's end, or taken of another entry than the log now holds, says the log lost writes it had. The shard goes offline rather than start without them. A snapshot past the end is looked for whatever `snapshots` is set to; another entry is seen only by a start with `on`, and only down to the first snapshot it can use. `flo server salvage` renames such a snapshot out of the way, and never deletes it. A salvage that undoes a repair, or may, does so to every snapshot of the shard, since one may hold the repair's effect. It may where a segment is missing or won't read, or a snapshot past the log's end says its tail is gone. On shard 0, which holds the keys and grants, any salvage that drops entries, or finds them gone, can bring access back: a key revoked, a principal disabled, or a grant withdrawn or lowered in those entries works again from the moment the shard starts. Salvage says so and names what it can read. Look at `flo auth list` before clients can reach the node, and take them away again. Do it before making a key or principal: a new one may get the id of one that was dropped.
- **A file that isn't the node's own.** A link, another owner, or a file other users can open stops a node that writes snapshots from starting. With `off` it is a warning, and `/status` says `"snapshots": {"unread": true}`. Every start looks at `snapshots/`, each snapshot's directory and its `root` file; only one with `on` reads a root or opens a piece, so only it finds a piece that isn't the node's own.

The sealed segments at or below the snapshot aren't checked at such a start: damage there is found when something reads it. The segment still being written to always is.

The data directory's permissions are what protect a snapshot. Its checksums find corruption; they are no proof against someone who can write to the directory.

### A shard that runs out of memory

An entry this node has no memory to apply takes its shard offline on a single node. The log is whole: a restart with more memory applies the entry and loses nothing. The shard's `apply.marker` keeps which entry it was, so the server's log, the answer clients get and `flo server salvage` all say what helps. A cut before the entry is suggested only when the run that wrote it stopped there: then it never applied, and no write after it was acknowledged. An entry met in the log at a start may have applied before. Once the shard is past the entry the record is cleared. A start that can't open, read or clear `apply.marker` is refused and the server's log names the error: a record left behind could later suggest cutting writes that were acknowledged.

### Crash Safety

| What happens | What you lose | Why it's OK |
|---|---|---|
| Crash during UAL append | The uncommitted entry | It wasn't acknowledged to the client |
| Crash during snapshot write | The in-progress snapshot | Previous snapshot is still valid |
| Power loss under `async_flush` | Up to about a second of acknowledged entries | Segments flush once a second; use `sync` durability where that isn't acceptable |

---

## Recovery

When a node restarts, each partition recovers in this order:

```
1. Open the log
   ├─ Finish a cut a crash interrupted, and drop a torn tail
   └─ List the segments

2. Load a snapshot (snapshots = "on")
   └─ The newest that checks out, if there is one

3. Replay the log after it, or all of it
   └─ Same apply code as normal operation

4. Ready for traffic
```

Step 3 applies entries as the normal write path does: the projections don't know or care whether they're processing a live entry or a replayed one.

With no snapshot to start from, recovery replays the whole log. Slow, but correct.

---

## Directory Layout

```
{data_dir}/
├── flo.lock                    # Held while a server uses the directory
├── SYSTEM                      # Shard and partition counts, checked at every boot
├── 00000/                      # One directory per shard
│   ├── HARDSTATE               # Raft term and vote
│   ├── segs/
│   │   └── 0000000001.flseg    # Sealed log segments, named by first index
│   └── snapshots/
│       └── {index}/            # One snapshot: its pieces, and a root naming them
└── 00001/
```

Each shard's files are its own: no two shards write the same file.

---

## What's Not Here Yet

This document describes what's implemented. A few things from the design are planned but not yet built:

- **B-tree disk spillover for KV** — currently the KV hash table is RAM-only. For datasets that exceed memory, a B-tree index with on-disk pages is planned.
- **Queue message disk spillover** — same idea. For now, queue metadata lives entirely in memory.
- **Snapshots without a pause** — a shard holds writes while it copies its state for a snapshot, for up to 2.5 seconds.
- **Incremental snapshots** — instead of serializing all projection state every time, only serialize what changed since the last snapshot. Planned for when full snapshots become a bottleneck.
- **entry_type_bitmap in segment sparse index** — allows O(1) filtering of segments that don't contain the entry type you're looking for (e.g., skip segments with no `stream_append` entries during a stream read).
- **TS block compaction** — merging small `.floc` files into larger ones, and downsampling older data.

These are tracked in the migration plan (Phases 3–5) and will be added as the rewrite progresses.
