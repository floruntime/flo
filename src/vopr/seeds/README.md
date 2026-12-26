# Regression seeds

Each file is a `Scenario` as written by `writeJson`, replayable exactly with
`vopr --scenario-in=<file>`. Every seed here passes today, and reaches a bug
whose fix landed: undo the fix and the seed fails. CI runs them all
(`scripts/vopr-seeds.sh`) and expects them green; one failing is a regression. Known-failing scenarios live
in `../pins/`.

Each seed was recorded by undoing its fix locally, swarming until a seed
failed, and checking the same seed passes with the fix in. The row names the
bug, not the seed.

**A seed, or a pin, holds only on the random stream it was recorded on.** Every
message a node sends draws from that stream, so any change to what Raft sends,
or when, moves every scenario. A change like that re-checks each seed with its
fix undone (and each pin as still failing), and re-records any that no longer
reach their bug.

| Seed | Fails when | What it guards |
|---|---|---|
| `eviction-wedge.json` (small ring) | the Raft log has no catch-up source below its ring | A follower whose gap fell below the leader's ring: `getRange` returned 0 and the leader sent it empty appends forever. Fixed by letting the log read below the ring from the durable log (the sim disk here). Undone, every append answer prompts another empty append, and the messages never stop until the run's budget ends: `message_storm`. |
| `stale-suffix-commit.json` | a follower caps `commit_index` at its own `lastIndex()` instead of the last entry the RPC verified | A heartbeat committed a deposed leader's stale suffix. Undone: `state_machine_safety`. |
| `stale-ack-chains.json` (`--byzantine` seed 67) | a leader frees a peer for its next batch on any ack, not only the one for its latest batch | Each late or duplicated ack started another stream of batches to the peer, and the streams never merged while it lagged; duplicated messages grew them without end. Undone: `message_storm`. |
| `stale-member-wedge.json` (seed 19), `stale-member-wedge-small-ring.json` (small-ring seed 4), `stale-member-wedge-membership.json` (`--membership` seed 10) | a member takes no committed config on another member's word (#278) | A member that missed the config admitting the current leader dropped that leader's frames as a stranger's and never caught up; where its vote was needed, no leader was elected. Undone (asks still sent, answers dropped), each ends in convergence failure. |
| `truncate-evict-hang.json` (small ring) | `truncateAfter` leaves the ring's write cursor where it was | Stale headers stayed in the byte stream `evictOldest` walks; it unmapped live entries and `append`'s evict loop could never make room. Undone, eviction's assertion fails in `append`. |
| `paused-apply-erasure.json` (`--catching-up` seed 32, `request_percent` 60) | the checker times a canonical entry from when its first replica applied it, not from when that replica learned it committed | A node paused applying learned an entry committed, a crash came, then the node applied it. A crash after the learning could have erased the entry, but timing from the late apply made the legal rewrite that followed fail `state_machine_safety`. Undone, it fails there. |
| `async-boot-applies-erased.json` (`--catching-up` seed 36), `async-boot-applies-erased-123.json` (`--catching-up` seed 208, `request_percent` 60) | an async-flush boot applies what its segments were sealed under | The group lost committed history in a crash and a leader rewrote the range; a node whose own durable copy survived applied the erased version at boot, before any leader spoke, and its applied state contradicted the group's for good. Fixed by an async boot that applies only what a leader commits (its configs still commit through the watermark). Undone, each fails `state_machine_safety`. |
| `halt-removed-member.json` (`--halts` seed 125) | the harness's repair waits on every core node, members or not | A node the group removed is never told and never reaches the halt, so the skip was never proposed and the run couldn't converge. |
| `snapshot-before-durable.json` (`--groups=4 --snapshots`), `snapshot-drops-family.json`, `snapshot-stamp-unrestored.json`, `snapshot-tail-repeats-one.json`, `snapshot-tail-skips-one.json` (`--snapshots`) | a snapshot is on disk before the log is durable through it; it leaves out a family; the boot from it forgets the last applied stamp; the replay after it starts an entry early, or an entry late | A restart from a snapshot and the rest of the log must come to what replaying the whole log does. Undone: the boot refuses the snapshot, loads other state, or forgets the stamp (`snapshot_state`); applies an entry twice (`stamp_order`); or finds a hole (a panic). |

`undos.tsv` names each seed's undo, a plant in `src/plant.zig`, and what it fails with, and the
script passes `--max-delivered` so a run going round fails `message_storm`.
`scripts/vopr-seed-undos.sh check` builds the VOPR once and runs each seed with its undo
(`--plant`), checking it still fails that way, and
`record` finds a new seed for one that stopped.

The same cases also live on as unit tests in `src/raft/log.zig`,
`src/raft/node.zig` and `src/storage/ual/ual.zig`.

The pins #278 had while it was open weren't moved here: the fix's own
messages shift the simulator's random stream, and on the new stream those
seeds no longer reach the bug even with the fix undone. A seed guards a fix
only if it fails without it on the stream the fix runs on, so the seeds above
were recorded that way.
