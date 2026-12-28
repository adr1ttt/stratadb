# Design

StrataDB is two systems stacked on each other. At the bottom is a storage engine: a library that
keeps ordered key-value pairs on one disk. On top is a replicated server: three processes that each
run that engine and use Raft to agree on what goes into it.

```mermaid
flowchart LR
  client[Client] -->|HTTP| api
  subgraph leader [Leader]
    api[HTTP API] --> raft[Raft thread]
    raft -->|fsync| rlog[(raft.log)]
    raft -->|committed entries| apply[Apply thread]
    apply --> db[(Storage engine)]
  end
  raft <-->|TCP| f1[Follower]
  raft <-->|TCP| f2[Follower]
```

## Storage engine

`src/storage`

### Write path

1. The write joins a queue. Whoever is at the front becomes the group leader and takes everything
   behind it along, up to 1 MiB.
2. The group is appended to the write-ahead log as one record: checksum, length, payload.
3. If anyone asked for durability, the leader calls `fdatasync` once for the whole group. With 16
   writers this is what turns 16 disk syncs into one.
4. The group goes into the memtable, and the visible sequence number advances. Readers see all of a
   batch or none of it.

When the memtable reaches its size limit it is frozen, a new log file and memtable take over, and a
background thread writes the frozen one out as a table in level 0.

### Files

| File | Contents |
|---|---|
| `NNNNNN.wal` | Write-ahead log, one per memtable |
| `NNNNNN.sst` | Sorted table: 4 KiB prefix-compressed blocks, Bloom filter, block index |
| `MANIFEST-N` | Log of changes to the set of live tables |
| `CURRENT` | Name of the live manifest, replaced with an atomic rename |

Every block and every log record carries a CRC-32C. Damage is reported as an error, never returned
as data.

### Read path

A lookup tries the memtable, then frozen memtables, then level 0 from newest to oldest, then one
table per deeper level. Each table is asked through its Bloom filter first, so a table without the
key usually costs one cache miss and no disk read.

Readers take no lock while searching. They grab a reference to an immutable view (memtables plus
the current set of tables), and flushes and compactions publish a new view instead of changing the
old one. A table made obsolete by a compaction is unlinked when the last view that mentions it goes
away.

### Compaction

Leveled, like LevelDB: level 0 holds overlapping flushes, and each deeper level is sorted, disjoint
and ten times larger. When a level outgrows its limit, the file that overlaps least with the next
level is merged down. Old versions are dropped once no snapshot can see them. Tombstones are dropped
once nothing older can exist below.

### Recovery

The recovered state has to be a prefix of the write history. Losing the last unsynced writes is
allowed. Losing one from the middle is not.

- A log is replayed up to its first bad checksum, which is what a torn write looks like.
- Sequence numbers are contiguous. If the next log does not start exactly where the previous one
  ended, the previous one lost its tail, and replay stops there.
- When a memtable rotates, the old log may still be in the page cache. A sync write in the new log
  syncs the old one first. Otherwise a power failure could keep the acknowledged write and lose
  something before it.
- Directory entries are synced before anything relies on them.
- If `fsync` fails, the engine turns read-only. After a failed sync the kernel may mark dirty pages
  clean, so calling it again and getting success proves nothing.

## Replication

`src/raft`, `src/server`

### Raft as a pure function

`raft::Raft` has no threads, sockets, files or clock. Messages and ticks go in; a `Ready` comes out
that says what to store, what to send and what to apply. The server drives it with real I/O, and
the tests drive it with a simulated network and a random seed.

It implements leader election with pre-vote, log replication with pipelining, log compaction,
snapshots, and ReadIndex. Membership is fixed at startup.

- **Pre-vote.** A node asks whether it could win before it raises its term. Without this, a node that
  was cut off would come back with a high term and depose a healthy leader.
- **Quorum check.** A leader that has not heard from a majority for one election timeout steps down.
- **Parallel disk write.** The leader sends entries to followers while its own `fdatasync` is still
  running. This is safe because it does not count itself towards the majority until the sync is done.

### Two logs

A write is stored twice on each node: in the Raft log and in the engine's own log. Syncing both
would double the cost, so only the Raft log is synced. The engine records the index of the last
applied entry in the same atomic batch as that entry's effects. After a power failure the engine
comes back at some earlier index, and the Raft log replays the rest.

The Raft log can therefore be cut only up to an index the engine has explicitly synced.

### Snapshots

A follower that needs entries the leader has already dropped gets a full copy instead. The leader
streams an iterator over its database, and the follower builds a second database beside the live one
and switches with an atomic rename.

A crash can hit between that switch and the reset of the Raft log. The log on disk then disagrees
with the database, possibly holding entries the snapshot overruled. At startup the node compares the
term of the last applied entry in both places and discards the log if they differ. The simulator
found this case, not a code review.

### Linearizable reads

A leader cannot answer from local state right away, because it may have been replaced without
noticing. It notes the current commit index, confirms with one heartbeat round that a majority still
follows it, waits until that index is applied, and then reads. All reads that arrive together share
one round, and no disk write is needed.

### Retries

If a leader dies after committing a write but before answering, the client cannot know whether the
write happened. Clients number their writes, and the state machine remembers the last number and
result per client. A resent write returns the first answer and changes nothing. This table is
replicated and included in snapshots, so it also works across a leader change.

### Threads

Each node has a Raft thread and an apply thread. The Raft thread never touches the database, so a
write stall in the engine cannot delay heartbeats and cause an election.

## Limits

- Membership is fixed. Adding a node means restarting the cluster with a new list.
- One Raft group holds all the data, so capacity is one machine's disk. There is no sharding.
- No compression, reverse iteration, or transactions across more than one key.
- No authentication or encryption on the wire. Run it on a trusted network.
- Linux only.
