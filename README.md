# raft-kv

A replicated, linearizable key-value store in Go, built on a Raft implementation
written from scratch. The server uses only the standard library; the one
dependency, [Porcupine](https://github.com/anishathalye/porcupine), is used by
tests to check linearizability.

## What it does

- **Raft**: pre-vote, leader election, log replication with fast conflict
  backtracking, check-quorum, leadership transfer, chunked snapshot transfer,
  and single-server membership changes with non-voting learners.
- **Durability** through a checksummed write-ahead log with group commit.
  A successful write requires fsync on a majority of voters. The leader counts
  its own copy only after its fsync completes.
- **Linearizable reads on every node** via ReadIndex without appending a log
  entry for each read. `?stale=true` opts out.
- **Retry deduplication** for retained client sessions, and compare-and-set.
- **Any node takes any request**; writes are forwarded to the leader.
- `/status`, `/metrics` (Prometheus), `/healthz`, `/readyz`, graceful shutdown.

[docs/DESIGN.md](docs/DESIGN.md) explains the decisions and their limits;
[docs/TESTING.md](docs/TESTING.md) explains how correctness is checked.

## Quick start

```bash
go build -o raft-kv.exe .        # drop .exe outside Windows
```

Run each of these in its own terminal:

```bash
./raft-kv.exe --node-id=n1 --http-addr=127.0.0.1:8001 --raft-addr=127.0.0.1:9001 --peers=n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003 --peer-http=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003
./raft-kv.exe --node-id=n2 --http-addr=127.0.0.1:8002 --raft-addr=127.0.0.1:9002 --peers=n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003 --peer-http=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003
./raft-kv.exe --node-id=n3 --http-addr=127.0.0.1:8003 --raft-addr=127.0.0.1:9003 --peers=n1=127.0.0.1:9001,n2=127.0.0.1:9002,n3=127.0.0.1:9003 --peer-http=n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003
```

```bash
curl -X PUT 127.0.0.1:8002/store/name -d '{"value": "raft"}'
curl 127.0.0.1:8003/store/name
curl -X DELETE 127.0.0.1:8001/store/name
curl 127.0.0.1:8001/status
```

Kill the leader (`"is_leader":true` in `/status`) and repeat: the other two carry on.

With Docker: `cd docker && docker compose up -d --build --wait`. The API is on
ports 8001 to 8003 and each node's data is in its own volume.

Give each node a separate local `--data-dir` (default `data/<node-id>`).
The server locks the directory for its lifetime. The OS releases the lock
even after a crash. Leave the `.lock` file in place.

## API

| Request | Meaning |
|---|---|
| `GET /store/{key}` | Linearizable read; `?stale=true` reads local state |
| `PUT /store/{key}` `{"value":"..."}` | Write; `?if_version=N` makes it conditional (0 = must not exist) |
| `DELETE /store/{key}` | Delete; also takes `if_version` |
| `GET /store?prefix=&limit=` | First matching keys in order, limit 1–1000 (default 100) |
| `GET /cluster/members` | Membership |
| `POST /cluster/members` `{"id","raft_addr","http_addr"}` | Add a learner (start it with `--join`) |
| `POST /cluster/members/{id}/promote` | Make a caught-up learner a voter |
| `DELETE /cluster/members/{id}` | Remove a member |
| `POST /cluster/transfer?target=` | Hand over leadership |

For deduplicated PUT and DELETE requests, send both `X-Client-Id` and a positive
`X-Sequence-Num` from the first attempt. Use one outstanding write per client,
increase the number for each new write, and retry the identical request with the
same pair. The store retains the latest result for each of the 100,000 most
recently active clients. Once evicted, an old retry can execute again.

For key writes, **503** means this attempt was rejected before submission.
**504 `unknown_outcome`** or a lost response means the write may have taken
effect. Retry using the same pair as above. **412** indicates a version mismatch
and **409** a stale sequence number. Membership changes do not use these
headers. Check cluster state after an ambiguous administrative response.

## Running the benchmark

With the three nodes above running, first write to the key space, then read
from it. Each worker waits for its previous request to finish.

```bash
nodes=http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003
go run ./cmd/raft-bench -urls "$nodes" -leader -c 100 -keys 1000 -size 100 -json
go run ./cmd/raft-bench -urls "$nodes" -reads 1 -c 100 -keys 1000 -json
go run ./cmd/raft-bench -fsync .
```

Throughput and latency use HTTP 200 responses only. Read misses (404) and
errors are reported separately. Check `misses` before interpreting read results.
The random write workload does not guarantee that every key was populated.

## Historical performance

These earlier measurements predate separate miss reporting. The original raw
outputs were not retained in the repository. Read rates include any 404s, so
the fraction of successful lookups in those runs is unknown.

Measured with `cmd/raft-bench` on one laptop (Ryzen 7 4800H, NVMe, Windows 11).
All three nodes **and** the load generator share that machine and disk, so these
are comparisons, not capacity figures. 100-byte values, 4–5 s rounds; the range is
over rounds. No request failed.

| Workload | Workers | Requests/s | p50 ms | p99 ms |
|---|---|---|---|---|
| Write to leader | 1 | 131–165 | 5.9–6.0 | 11–38 |
| Write to leader | 10 | 451–916 | 9.6–12 | 26–64 |
| Write to leader | 50 | 2,900–3,353 | 11–12 | 43–79 |
| Write to leader | 100 | 5,151–6,915 | 11–13 | 45–47 |
| Write to leader | 200 | 10,568–13,783 | 12–13 | 44–66 |
| Linearizable read, any node | 100 | 31,876–38,211 | 2.3–2.7 | 7.9–9.9 |
| Stale read, any node | 100 | 59,413 | 1.2 | 7.9 |

- The same disk does about **400 sequential write+fsync per second**. Group commit
  is what lifts 200 workers to more than 25 times that.
- One worker is slower than the raw disk because an acknowledgement needs fsyncs on
  two nodes, which here contend for one drive.
- Writing 1.08 million distinct keys, throughput per 15 s round stayed between
  5,300 and 10,700/s (the first round was the slowest).
- Failover, from `kill -9` of the leader to the first successful write on a
  survivor: **0.79–1.28 s** over 15 trials (election timeout 500–1000 ms).

The same benchmark in Docker (Linux 5.15 under WSL2, same laptop, each node and the
load generator in its own container). This disk does about 245 sequential
write+fsync per second. No request failed.

| Workload | Workers | Requests/s | p50 ms | p99 ms |
|---|---|---|---|---|
| Write to leader | 1 | 107–122 | 8.1–8.5 | 11–40 |
| Write to leader | 10 | 504–611 | 17–19 | 22–43 |
| Write to leader | 50 | 2,027–2,566 | 19–24 | 29–38 |
| Write to leader | 100 | 3,337–3,828 | 24–29 | 46–91 |
| Write to leader | 200 | 3,077–6,349 | 28–50 | 80–416 |
| Linearizable read, any node | 100 | 22,963–25,263 | 3.3–3.5 | 13–16 |

In Docker, clients of a surviving node saw writes stop for 0.17–0.33 s when the leader
got `SIGTERM` (it hands over first) and 1.6–1.7 s when it got `SIGKILL`. The latter is
longer than on one host because a dead container's address does not refuse
connections, so a forwarded write waits for the 1 s dial timeout.

## Limits

- No TLS or authentication: run it on a trusted network.
- All data must fit in memory, and a snapshot is built and sent from memory.
- An in-memory ordered key index lets scans seek to the requested prefix.
  It takes extra memory and adds work when keys are created or deleted.
- A node that loses its disk must **not** restart under its old ID, because it has
  forgotten its votes. Remove it and join a new one.
- One Raft group: no sharding, and no transactions beyond single-key compare-and-set.
- Deduplication remembers the 100,000 most recently active clients.

## License

MIT
