# Testing

```bash
go test -count=1 ./...                         # all packages, including real processes
go test -race -count=1 . ./raft ./store ./httpd ./cmd/raft-bench  # needs cgo
E2E_SECONDS=120 E2E_RACE=1 go test ./e2e -run Linearizability -v -count=1
go test ./raft -run xxx -fuzz FuzzReadFrame -fuzztime 1m
RAFT_TEST_LOG=1 go test ./raft -run TestName -v   # show node logs
go test ./store -run '^$' -bench 'Benchmark(ScanSmallLimit|KeyChurn)' -benchmem
```

Use the Go tests for this version. Scripts from the original JSON-based store
use obsolete flags and storage assumptions.

`TestChaos` and `TestLinearizability` print a seed with `-v` or on failure.
Pass it back to replay the random input streams. Keep the same test name,
subtest, duration and race settings. For example, in Bash run
`RAFT_TEST_SEED=42 go test ./raft -run '^TestChaos$/^3_nodes$/^0$' -count=1 -v`.
In PowerShell use `$env:RAFT_TEST_SEED = '42'` before the test, then
`Remove-Item Env:RAFT_TEST_SEED` to restore random selection.
Fault choices use a separate stream from RPC loss, delay and client operations.
Election times, scheduling and the number of completed operations can still vary.

## Layers

1. **Storage** (`raft/storage_test.go`): the WAL is cut at every byte of its last
   frame and every byte of its acknowledged part is flipped in turn. Tests also
   exercise compaction crash windows and exclusive directory ownership.
2. **Protocol rules** (`raft/protocol_test.go`): one node, RPCs sent by hand. Covers
   the consistency check, Figure 8, vote durability, learners, configuration rollback
   and heartbeat processing while snapshot capture is paused.
3. **Clusters** (`raft/raft_test.go`): in-process nodes on a simulated network with
   partitions, loss, delay, frozen nodes, stalled disks and crashes that lose a random
   part of the unsynced WAL. Two invariants are checked on every event: at most one
   leader per term, and all nodes apply the same entry at each index.
   `raft/membership_test.go` checks promotion during partitions and disk stalls,
   including rollback of an uncommitted change after failover.
4. **HTTP** (`httpd/service_test.go`): real sockets, forwarding, strict request
   parsing, conditional writes, retries and ordered scans.
5. **End to end** (`e2e/`): real processes, `kill -9`, `SIGTERM` handover (Unix), proxies
   that cut or stall traffic, and a second process trying to open the same data.

## Linearizability

`e2e/linearizability_test.go` runs 8 clients doing get, put, delete and
compare-and-set against random nodes while processes are killed (singly or all at
once), cut off and stalled. Porcupine checks the recorded history against a
per-key model. Clients retry with the same sequence number. The checker can
detect duplicate execution when it changes the observable history. Final reads
on every node constrain the outcomes of writes still unresolved when the run ends.
Each pass is evidence for one history under the tested failures.

## Historical experiments

An earlier 120 s run reported 49,517 operations, 137 faults and no race or
linearizability violations. An earlier mutation exercise reported that six
of 25 changes initially went undetected, then all 25 were detected after
adding tests. The repository does not include the original output or
mutation patches. For current evidence, keep the verbose test output with
the revision, seed, duration, platform and race settings.

## Bugs found in the first version

An earlier version passed all 32 of its scripted tests, none of which wrote more than
about 20 keys or restarted a node after a conflict. Fault injection found these:

| Bug | Effect | Regression test |
|---|---|---|
| Candidates sent the in-memory log length as `LastLogIndex` | No leader could be elected after the first snapshot | `TestFailoverAfterSnapshot` |
| The same value was one too high before any snapshot | Acknowledged writes lost, 5 of 5 trials | `TestStaleNodeCannotEraseCommittedWrite` |
| First snapshot chunk advanced the commit index | Followers kept 501 of 2,500 keys | `TestInstallMultiChunkSnapshot` |
| Truncation replay off by one | Replicas diverged after a restart | `TestOverwrittenEntryStaysGoneAfterRestart` |
| No WAL checksums or tail repair | Writes after a torn record lost | `TestStorageTornTailAtEveryOffset` |
| ReadIndex required followers to match the newest entry | 16 of 18 reads failed under load | `TestReadsSucceedUnderWriteLoad` |
| ReadIndex waited for every peer | 1 s reads with one hung follower | `TestFrozenFollowerDoesNotSlowReads` |
| Snapshot and log writer both persisted entries | Duplicate WAL entries | `TestSnapshotUnderLoadThenRestart` |
| Leader counted itself before its fsync | Commit without a durable majority | `TestLeaderDoesNotCommitBeforeItsOwnFsync` |
| Stale sequence numbers reported success | Writes silently dropped | `TestStaleSequenceIsReported` |
| A vote was forgotten within its term | Two votes in one term | `TestVoteIsKeptWithinATerm` |
