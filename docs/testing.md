# Testing

The claims this database makes are about bad days: power cuts, dead processes, split networks. Each
layer has a test that produces those days on purpose.

## Power failure

`tests/crash_test.cc`, `tests/crash_env.h`

Killing a process does not test durability, because the page cache survives. The storage engine does
all its I/O through an interface, and `CrashEnv` implements that interface as an in-memory disk that
forgets everything a real one may forget:

- bytes appended but not synced are kept up to a random point, sometimes with garbage at the end
- files created, renamed or deleted without a directory sync may or may not have changed, each
  independently of the others

One test runs workloads and cuts the power at a random operation, over and over on the same database.
Another cuts it at every single I/O operation of a fixed workload. After each reboot:

- every write acknowledged with `sync` must be there
- the contents must equal the state after some prefix of the writes, with no holes
- batches must be complete or absent

A third test turns `fsync` into a no-op and expects the harness to notice. A test that cannot fail
proves nothing.

`tests/server_test.cc` repeats the exercise for a whole replica, with the Raft log, the engine and
log compaction working together.

## Simulated clusters

`tests/raft_test.cc`

Clusters of three or five nodes run in one thread on a virtual clock. The network drops, delays,
duplicates, reorders and partitions. Nodes lose power between any two steps. All randomness comes
from one seed, so every failure can be replayed. The simulator checks that

- no term has two leaders
- no two nodes ever apply different entries at the same index
- no read misses a write that was chosen before the read began
- every cluster makes progress and converges once the faults stop

Two bugs were found this way, both in how a snapshot interacts with entries that are already in the
follower's log. They showed up about once in 5,000 clusters.

To check the checker, I broke the Raft code on purpose. Forgetting the vote, skipping the
up-to-date check, and answering reads without a quorum were each caught within 300 clusters. Two
other mistakes were too rare to rely on chance (counting replicas for entries of an old term, and
dropping acknowledged entries when a snapshot arrives), so those have their own directed tests.

## Real processes

`strata-chaos` starts three `stratad` processes and sends them `SIGKILL`, cuts their network, or
kills all of them at once, while clients read, write, delete and compare-and-set a handful of keys.
Every call is recorded with its start and end time. Afterwards:

- a checker (`src/verify`) searches for an order of the calls that respects real time and explains
  every result, which is the definition of linearizability
- all three replicas must have the same checksum at the same log index

## Running it

```sh
ctest --test-dir build -j 4

STRATA_CRASH_ITERATIONS=3000 build/tests/crash_test
STRATA_RAFT_SEEDS=10000 build/tests/raft_test --gtest_filter='*Chaos*'
build/strata-chaos --seconds 60
```

CI runs everything with GCC, Clang, AddressSanitizer with UndefinedBehaviorSanitizer, and
ThreadSanitizer.
