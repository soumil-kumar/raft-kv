# Design

## One ordered path to disk

`raft.Raft` has one protocol mutex. Disk writes and network RPCs run outside
that mutex. Every durable change
(term and vote, log entries, compaction) is appended to one queue in the order it
happened in memory. `walLoop` drains the queue and combines consecutive saves
into a frame with one fsync. A compaction splits the batch. Anyone who needs
durability waits for a sequence number.

This gives three things:

- **Group commit for free.** While one fsync runs, everything else queues up and
  shares the next.
- **Crash consistency.** Disk state is always a prefix of the in-memory history.
  Appends, truncations and compactions cannot interleave wrongly.
- **Durability barriers.** Votes and successful append replies wait for the
  corresponding queue position. The leader's own match index is its durable index.

Entries are sent to followers while the leader's own fsync is in flight (thesis
§10.2.1). This is safe because the leader counts itself only once durable.
In a three-voter cluster both followers can form a durable majority while
the leader is still syncing. If one follower is down, the remaining two
disks must both finish before a write can be acknowledged.

Each process holds an OS lock on `<data-dir>/.lock` from storage open through
close, including WAL rotation. Windows uses an exclusive file handle and
supported Unix systems use nonblocking `flock`. Other platforms fail to open
storage. The file persists after exit, but the lock does not. Use local storage
and a dedicated directory for each node.

A follower can acknowledge entry *e* after having moved to a newer term while
waiting for the fsync. That is still safe: *e* was in its log before it voted in the
newer term, so the election restriction took *e* into account.

## One path to the state machine

After startup, `applyLoop` is the only goroutine that calls `Apply` and `Restore`. A received
snapshot is handed to it rather than applied concurrently, so a snapshot can never
overwrite newer commands or the reverse.

## WAL format

`len | crc(len) | crc(payload) | payload`, one frame per batch of saves.
Recovery truncates an incomplete tail, a zero-filled tail, or the final frame
with an invalid payload checksum. A corrupt length header or an earlier bad
checksum stops recovery, because dropping the suffix could lose committed data.
An entry at an existing index replaces it and truncates the rest,
so there is no separate truncate record to get wrong.

The two cases that cannot be told apart are a torn last frame and bit rot in a last
frame that had been synced. Both are treated as torn.

Compaction writes a full new generation to a temporary file, fsyncs it, renames it,
and fsyncs the directory. (Windows has no directory fsync; NTFS journals renames.)

A failed fsync stops the node. Retrying is not safe, because the kernel may already
have dropped the dirty pages.

## Heartbeats are separate from replication

Each peer has two goroutines and two connections. `AppendEntries` waits for the
follower's disk. Same-term heartbeats can proceed independently of that fsync
and of bulk snapshot traffic. A new term must be persisted. A heartbeat
carries `min(commitIndex, matchIndex)`, so
the follower can commit without a log check.

## Reads

ReadIndex (thesis §6.4): wait until an entry of the current term has committed, note
the commit index, get a majority to acknowledge an RPC sent **after** that, wait
until that index is applied, read. Concurrent reads share heartbeat rounds. Followers
ask the leader for the index and then serve the read themselves.

Prefix scans use the same read barrier as point lookups. The map and a sorted
index of key references share one lock. A scan binary-searches the index for
the first possible match and stops at the limit or the end of the prefix.
The index uses blocks of up to 256 keys so most changes shift only a single
block. Splits and merges also move block references. Only successful creates
and deletes update the index. Snapshot restore rebuilds it before swapping
in the new map. The disk format is unchanged.

Lease-based reads would save the round trip but depend on bounded clock drift.

## Elections

Pre-vote keeps a partitioned node from inflating its term. Nodes that hear from a
leader ignore vote requests (leader stickiness), which also stops removed members
from causing elections. Check-quorum makes a leader that has lost its majority step
down, so clients get an answer instead of a hang.

## Membership

Single-server changes: a configuration takes effect when appended, rolls back if
truncated, and only one may be uncommitted at a time. The leader must first have
committed an entry of its own term, which closes the known hole in the algorithm as
first published. New nodes join as learners. Promotion requires a successful
heartbeat probe and a durable match through both the leader's current-term
no-op and the latest configuration, with at most 256 entries of lag. The
leader rechecks the peer and progress after the probe. A subsequent failure
can still interrupt the change. Storage retains the bootstrap configuration
across restarts.

## Client semantics

A proposal has three outcomes: committed, definitely not executed, or unknown. The
API keeps these apart. Retries carry a client ID and sequence number. The state
machine stores each client's last sequence number **and result**, replicated and
included in snapshots, so a retry gets the original answer. A lower number gets an
error. The client must finish one write before starting the next and must never
reuse a sequence number for a different operation. Sessions are evicted in
least-recently-applied order, which is the same on every replica. The guarantee
ends at eviction. Requests without session headers bypass deduplication.

## Snapshots

Taken when at least `--snapshot-threshold` entries **and** as many bytes as the last
snapshot have accumulated, to limit write amplification. The apply goroutine
captures the map and sessions without holding the Raft mutex. Applies pause
during the copy while RPCs can still run. Encoding and writing happen in the
background. A newer received snapshot supersedes an older capture in progress.
Entries behind the snapshot stay in memory, so a slightly slow follower
does not trigger a full transfer.

## Not done

- Pipelined AppendEntries: one batch is in flight per follower.
- Streaming or incremental snapshots.
- Sharding, TLS, authentication.
