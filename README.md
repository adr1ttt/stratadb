# StrataDB

A replicated key-value database written from scratch in C++20: an LSM-tree storage engine at the
bottom, Raft across three nodes on top, and a dashboard where you can kill a node and watch the
others carry on.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/dashboard-dark.png">
  <img alt="Dashboard: three nodes, their storage levels, throughput, latency and replication lag" src="docs/images/dashboard-light.png">
</picture>

- **Storage engine.** Write-ahead log with group commit, skip-list memtable, Bloom filters, block
  cache, leveled compaction, snapshots.
- **Replication.** Raft with pre-vote, log compaction and snapshots. Reads are linearizable, and
  retried writes are applied once.
- **Tested by breaking it.** Simulated power cuts, simulated networks, and real processes killed
  while a checker looks for impossible results.
- **No runtime dependencies.** The HTTP server, JSON parser and checksums are in the repository too.

## Try it

```sh
docker compose up --build
```

Open <http://localhost:8090>. Put a key, kill the leader, and get the key back. A workload writes in
the background and reads its own writes back, so a lost write would show up on the page.

The same cluster from the command line:

```sh
docker compose exec stratadb strata put city Oslo
docker compose exec stratadb strata get city
docker compose exec stratadb strata cas city Oslo Bergen
docker compose exec stratadb strata status
```

Ctrl+C stops it. The data stays in a volume until `docker compose down -v`. If port 8090 is taken, set
`STRATA_PORT` to another one before starting.

## Results

Measured on a cloud VM with 4 vCPUs (Xeon, 2.1 GHz) and 15 GB of memory. Raw benchmark
output is in [`bench/results`](bench/results).

### Correctness

| Check | Amount | Violations |
|---|---|---|
| Power cuts on the storage engine | 30,000, with 4.2 million acknowledged writes | 0 lost |
| Simulated Raft clusters with crashes and network faults | 40,000 | 0 |
| Operations on a real cluster during 101 kills, 36 partitions and 11 full outages | 1.4 million | 0 |

[docs/testing.md](docs/testing.md) explains what each check would catch, and which bugs it did catch.

### Cluster

Three nodes on that one machine. A write counts when two of three nodes have synced it to disk.

| Operation | Clients | Operations/s | p50 | p99 |
|---|--:|--:|--:|--:|
| Write | 1 | 1,978 | 0.44 ms | 1.54 ms |
| Write | 16 | 13,666 | 1.03 ms | 3.30 ms |
| Write | 64 | 28,370 | 1.92 ms | 10.55 ms |
| Linearizable read | 1 | 5,087 | 0.19 ms | 0.30 ms |
| Linearizable read | 16 | 45,772 | 0.34 ms | 0.64 ms |
| Linearizable read | 64 | 74,553 | 0.82 ms | 1.72 ms |

After the leader is killed, writes resume in 0.52 s (median of 20 kills, worst 0.97 s). Loopback
networking hides the round trips a real network would add.

### Storage engine next to RocksDB

5 million entries with 16-byte keys and 100-byte values, median of three rounds. RocksDB 11.14.0 is
built from source with optimisations and gets the same memtable, cache, block, filter and level
sizes, the same number of background threads, and no compression.

| Workload | StrataDB ops/s | RocksDB ops/s |
|---|--:|--:|
| Sequential insert | 1,098,000 | 585,000 |
| Random insert | 409,000 | 282,000 |
| Random overwrite | 398,000 | 319,000 |
| Random read, 1 thread | 178,000 | 169,000 |
| Random read, 4 threads | 572,000 | 551,000 |
| Read of missing keys | 1,541,000 | 850,000 |
| Seek and read 100 entries | 25,800 | 14,700 |
| Random read during writes, 3 threads | 328,000 | 295,000 |
| Durable insert, 1 thread | 11,500 | 9,600 |
| Durable insert, 16 threads | 36,900 | 33,800 |
| Bytes written to tables per byte inserted (lower is better) | 3.01 | 2.53 |

Read this with care. RocksDB does far more on every call (column families, merge operators,
transactions, statistics, many compaction styles), and code that does less is faster on a small
test. The data also fits in memory, so this measures CPU work more than disk layout, and RocksDB
still writes less during compaction. The useful conclusion is that the engine has no large
inefficiency, not that it could replace RocksDB.

## Build

Linux, a C++20 compiler, CMake and GoogleTest. On Ubuntu 24.04, also under WSL 2:

```sh
sudo apt install g++ cmake ninja-build libgtest-dev
cmake -S . -B build -G Ninja && ninja -C build
ctest --test-dir build --output-on-failure

build/strata-demo                  # cluster and dashboard on port 8090
build/strata-chaos --seconds 30    # kill and partition a cluster, then check the history
build/strata-cluster-bench         # the cluster table above
```

The RocksDB comparison compiles RocksDB, which takes a while:

```sh
docker build -f bench/Dockerfile -t stratadb-bench .
docker run --rm stratadb-bench --entries 5000000 --rounds 3
```

## HTTP API

| Request | Effect |
|---|---|
| `GET /v1/kv/{key}` | Linearizable read |
| `PUT /v1/kv/{key}` | Write the request body |
| `PUT /v1/kv/{key}?expect=old` | Write only if the value is `old`, otherwise 409 |
| `PUT /v1/kv/{key}?expect_absent` | Write only if the key does not exist, otherwise 409 |
| `DELETE /v1/kv/{key}` | Delete |
| `GET /v1/scan?prefix=&start=&limit=` | Keys in order, as JSON |
| `GET /v1/status`, `GET /metrics` | State as JSON, and in Prometheus format |

A follower answers 421 with the leader's id in `X-Strata-Leader`. To make retries safe, send a
client id in `X-Strata-Client` and a number that grows with every write in `X-Strata-Sequence`.

## Layout

```
src/storage   the LSM engine, usable as a library
src/raft      consensus as a pure state machine, plus its log file
src/server    one node: Raft thread, apply thread, HTTP API
src/control   runs a local cluster, the workload and the dashboard
src/verify    linearizability checker
src/tools     command line client, chaos test, cluster benchmark
```

[docs/design.md](docs/design.md) covers how it works, why, and what it does not do.
