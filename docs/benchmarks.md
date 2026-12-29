# Reproducible benchmarks

OmniKV publishes a reproducible benchmark workflow so performance discussions
can refer to raw, structured evidence instead of screenshots or one-off claims.

## Quick smoke

```bash
cargo bench -p omnikv-engine --bench reproducible_bench -- --profile smoke --json-out target/omnikv-benchmark-smoke.json
```

The smoke profile is small enough for local validation and CI. It proves that
the harness builds, runs all workload categories, and emits structured JSON.

## Standard local run

```bash
cargo bench -p omnikv-engine --bench reproducible_bench -- --profile standard --json-out target/omnikv-benchmark-standard.json
```

Use the standard profile before publishing performance numbers. Always record:

- OmniKV version and Git commit SHA;
- OS, kernel, architecture, and filesystem;
- CPU model and core count;
- memory size;
- disk model or cloud volume type;
- Rust version;
- build flags;
- thermal/power mode for laptops;
- whether the run used an empty machine or shared workstation.

## Workloads

| Workload | Mode | What it measures |
| --- | --- | --- |
| `write-heavy-128b` | single-node | one 128-byte key/value per committed batch |
| `read-heavy-random-hit` | single-node | random point reads over a preloaded keyspace |
| `mixed-80r-20w` | single-node | mixed workload with 80% reads and 20% writes |
| `range-scan-full-prefix` | single-node | repeated range scans over a preloaded prefix |
| `compaction-l0-to-l1` | single-node | memtable flushes plus L0-to-L1 compaction cost |
| `transaction-commit` | single-node | SSI transaction set+commit overhead |
| `raft-replicated-simulated` | replicated-simulated | local Raft log append, two-follower fan-out, apply, and mark-applied |

`replicated-simulated` is intentionally not called a full cluster benchmark. It
does not include network transport, real leader election, separate processes,
or partition behavior. Use it as a repeatable lower-level Raft storage signal.

## JSON schema

The benchmark emits:

```json
{
  "schema_version": 1,
  "generated_at_unix_seconds": 0,
  "metadata": {
    "package_version": "0.4.0",
    "profile": "smoke",
    "os": "linux",
    "arch": "x86_64",
    "rustc_version": "rustc ...",
    "git_commit": "...",
    "notes": []
  },
  "workload_scale": {},
  "results": [
    {
      "name": "write-heavy-128b",
      "mode": "single-node",
      "operations": 300,
      "successful_operations": 300,
      "errors": 0,
      "elapsed_ms": 0,
      "throughput_ops_per_sec": 0.0,
      "latency_us": { "samples": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "p999": null },
      "resources": {
        "rss_bytes_start": null,
        "rss_bytes_end": null,
        "cpu_user_ms_delta": null,
        "cpu_system_ms_delta": null,
        "data_dir_bytes_start": 0,
        "data_dir_bytes_end": 0,
        "disk_growth_bytes": 0,
        "wal_bytes_end": 0
      },
      "compaction": null,
      "notes": []
    }
  ]
}
```

Linux runs populate process RSS and CPU deltas from `/proc`. Other operating
systems may emit `null` for those fields; use OS-native profilers for formal
publication.

## Compaction measurements

Latency percentiles use nearest rank on sorted observations. Earlier reports
used the next sample at exact rank boundaries. Re-run both versions with the
same harness. `p999` is null below 1,000 samples. Even 1,000 observations
provide little evidence about the tail.

The `compaction-l0-to-l1` workload issues writes and maintenance serially.
Its latency samples time write attempts, excluding the separate flush and
merge steps. It cannot establish performance under concurrent compaction.

| Field under `compaction` | Measurement |
| --- | --- |
| `logical_bytes` | Successful local batch key and value bytes before compression |
| `published_bytes` | Newly published SSTables and Bloom filters from flush and merge |
| `device.major_minor` | Linux block device associated with the temporary database directory |
| `device.bytes` | Change in completed [512-byte write sectors](https://docs.kernel.org/block/stat.html) across the workload |
| `device.bytes_per_second` | Device bytes divided by workload seconds |
| `device.bytes_per_logical_byte` | Device bytes divided by logical input, null for zero input |

The device object is null when counters are unavailable, the device changes
or the counter goes backwards. Measure on a quiet, dedicated volume by setting
`TMPDIR`. Device traffic includes filesystem and unrelated writes and can miss
delayed writeback. It cannot measure SSD-internal writes. On a shared volume or
VM, treat this ratio only as a diagnostic. Directory growth, published output
and device traffic answer different questions.

For a comparative [write amplification](https://github.com/facebook/rocksdb/wiki/RocksDB-Tuning-Guide)
study, hold offered load, durability, compression and hardware constant.
Include catch-up time, rejected requests and remaining backlog in the report.

### Foreground commit and L0 worker timing

Use a separate Cargo target directory for each revision to avoid reusing
build artifacts. If the baseline lacks the benchmark, copy
`crates/omnikv-engine/benches/l0_overlap.rs` to the same path there and
add only the following target declaration. Leave the engine code unchanged.

```toml
# crates/omnikv-engine/Cargo.toml
[[bench]]
name = "l0_overlap"
path = "benches/l0_overlap.rs"
harness = false
```

From the root of each worktree, run

```sh
cargo bench --target-dir ./target --locked -p omnikv-engine --bench l0_overlap
```

Each of five trials flushes four tables of 10,000 distinct keys with
64-byte values. The worker starts a timer, signals the foreground thread,
calls L0-to-L1 compaction and samples the timer after the call returns.
The foreground thread targets one commit 1 ms after the timer starts.
Each trial reopens the database and checks a foreground key and two merged keys.

The CSV reports the commit start offset, commit duration, worker window
and total merge mutex hold time in microseconds. `started_in_worker_window`
and `finished_in_worker_window` compare the commit timestamps with the
worker timer. Scheduling gaps before or after the compaction call can fall
inside this window. Neither flag proves the calls overlapped. Include all
attempts and compare summed lock time per merge across revisions. This
probe cannot establish sustained throughput or tail latency under load.

### Foreground commit and base compaction

For an L1-to-base merge, use the same harness in both worktrees, including
the `--base` option below. A revision with the earlier L0-only harness will
ignore this option. Copy the updated `l0_overlap.rs` into the baseline first.

```sh
cargo bench --target-dir ./target --locked -p omnikv-engine --bench l0_overlap -- --base
```

The first 10,000 keys form the existing base. The next three sets of
10,000 keys become separate L1 tables. The timed worker merges those
tables into the base. Setup is excluded from the mutex total. Each trial
checks one key from the old base, one from L1 and the foreground commit
after reopening. Keep results for the two workloads in separate files.

### Sustained writes during compaction

Pass `--sustained-rate` to run only the fixed-rate write workload. Use a
positive integer in writes per second. A full run at 200 writes/s offers
20,000 writes over 100 seconds. Allow more time for overload, the final
merge and verification. Use `--profile smoke` for a 512-write wiring check.

```sh
cargo bench --locked -p omnikv-engine --bench reproducible_bench -- --profile standard --sustained-rate 200 --json-out target/sustained.json
python3 scripts/check_sustained_benchmark.py target/sustained.json
```

Each run starts with an empty temporary database. A single writer commits
one unique key and a deterministic 128-byte alphanumeric value per batch.
Attempt `i` is due at `floor(i * 1e9 / rate)` nanoseconds from the start,
with the first due at zero. The writer starts the next attempt only after
the previous call returns. Missed deadlines accumulate as schedule
lateness. The harness does not submit a queue of concurrent client
requests. It keeps the original deadlines and never retries a stall.

For standard and smoke runs, a separate worker receives a flush request
every 128 or 16 attempts respectively. Requests coalesce if a notification
is already queued.
After flushing, the worker checks the engine's L0 and L1 merge triggers.
This measures the storage calls under a controlled schedule. It excludes
heap GC, replication and the server's periodic maintenance loop.

| Field | Interpretation |
| --- | --- |
| `commit_us` | Successful calls from entry to return, including any backpressure wait |
| `scheduled_to_finish_us` | Successful writes from scheduled arrival to return, including accumulated delay and any batch preparation after arrival |
| `stalled_commit_us` | Time inside commit calls that returned `WriteStall` |
| `stalled_scheduled_to_finish_us` | Scheduled arrival to rejection for those same attempts |
| `outstanding_at_window_end` | Scheduled attempts unfinished at the nominal end, including any the writer has yet to start |
| `write_stalls` | Rejected attempts, excluded from successful throughput and successful write percentiles |
| `foreground_writes_per_sec` | Successes divided by time through the last attempt |
| `drained_writes_per_sec` | Successes divided by time through the final base merge |
| `catch_up_ns` | Additional time after the last attempt to join the worker and drain the memtable, L0 and L1 |
| `backlog_at_stop` | Memtable and table counts sampled separately after the writer stops, while maintenance can still run |
| `stages` | Call counts, published bytes and writer mutex time by stage, including drain work |

Read the rejection count alongside both sets of latency percentiles.
Each distribution is null without samples, and its `p999` is null below
1,000 samples in that group.

Sustained report schemas 2 and 3 use `completed_by_foreground_end` for the
number of calls in each stage that finished at or before the end of the
last write attempt, including a rejected final attempt. The checker also
accepts schema 1 reports with the original `completed_before_last_commit`
field. The raw `attempts` and `maintenance` arrays share a monotonic clock.
Overlapping windows alone cannot attribute a slow commit to compaction.
The device counters cover writes through drain and share the limitations above.

The harness checks the drained backlog, reopens the database and verifies
every successful key and the absence of any rejected key outside the timed
interval. Unexpected errors abort the run. The checker recomputes the
percentiles, throughput and counts from the trace. By default, it accepts
consistent reports even if all maintenance calls finish after writes stop.

#### Comparing maintenance schedules

Repeat the same smoke or standard command with `--defer-maintenance` and
a different output path. This control keeps the key sequence, write
deadlines and durability settings. It skips foreground flush requests
(`flush_every_attempts` is null) and drains all levels after the writer
finishes. Every successful key must still be in the memtable at writer
stop. The control changes memory use, WAL rotation, the number of tables
built and total bytes rewritten. Compare foreground and drained throughput
together. This comparison cannot isolate the cost of a single merge.

#### Checking concurrency

CI uses a 10 microsecond deadline interval (100,000 scheduled writes/s)
for both smoke runs. Achieved throughput is reported separately.
CI checks accounting regardless of thread scheduling. The failure
injection test `both_merges_publish_during_a_foreground_commit` pauses
a write before heap sync, publishes both merge levels, resumes the write
and checks both keys after reopening. This pause never runs in timed workloads.

For a local trace, `--require-merge-overlap` requires an L0-to-L1 or
L1-to-base merge to finish by the end of the last attempt and share a
positive interval with a successful commit. A flush, a merge between
commits or touching timestamps do not qualify. The weaker
`--require-maintenance-before-stop` option accepts a completed flush.

CI also runs a deterministic rejection check in a fresh process.

```sh
cargo bench --locked -p omnikv-engine --bench reproducible_bench -- --profile stall-check --sustained-rate 1000 --json-out target/omnikv-stall-check.json
python3 scripts/check_sustained_benchmark.py target/omnikv-stall-check.json
```

The `stall-check` profile flushes two writes synchronously and defers
merges. With a two-table L0 limit and zero wait budget, the third write
must return `WriteStall`. After draining and reopening, the first two keys
must be present and the third absent. This profile checks accounting and
recovery only. Its timings are unsuitable for performance comparisons.

#### Where slow commits spend time

Build with `commit-timing` to record phase durations on the single writer.
The default build keeps schema 2 and skips the extra clock reads.

```sh
cargo bench --locked -p omnikv-engine --bench reproducible_bench --features commit-timing -- --profile standard --sustained-rate 200 --json-out target/timed.json
python3 scripts/check_sustained_benchmark.py target/timed.json --phase-summary
```

Schema 3 adds `phases_ns` to each attempt. Times are elapsed nanoseconds
on the writer thread, including any time the OS deschedules that thread.

| Phase | Timed operation |
| --- | --- |
| `reserve_lock` | Acquire the writer mutex before reserving sequence numbers and heap offsets |
| `group_join` | Join the commit group, including any wait for a leader |
| `heap_sync` | Call `sync_data()` on the heap file |
| `wal_sync` | Call `wal.sync()`, including WAL durability bookkeeping |
| `publish_lock` | Reacquire the writer mutex before memtable publication |

Both lock measurements end at acquisition. Each successful write in this
single-writer workload leads its own sync group. A rejected write stops
before reservation and has nulls for all five phases. A zero duration
means the phase ran within one clock tick.

The checker sums the same phases for all successful commits and for the
slowest 1% by call duration, rounding the sample count up. It breaks ties
in submission order. `other` is the remaining call time, including validation,
L0 backpressure, heap and WAL writes, file lock acquisition, publication,
metrics and timing overhead. Scheduled lateness is outside the call.

Divide a phase total by the corresponding group's `commit_ns` to get its
share of elapsed call time. A long lock acquisition alone cannot identify
the lock holder. Compare like builds and repeat runs before drawing
conclusions. Add `--defer-maintenance` to the benchmark for a control run.

### Concurrent group commit

Use a fresh local database to measure commit groups and heap/WAL sync
pairs. Keep the profile fixed across writer counts.

```sh
cargo bench --locked -p omnikv-engine --bench reproducible_bench --features commit-timing -- --profile smoke --group-writers 8 --json-out target/group-eight.json
python3 scripts/check_group_commit.py target/group-eight.json --writers 8 --phase-summary
```

`--group-writers` accepts 1 to 64 writers. Use 1 as the control. The
smoke profile distributes 512 writes across the workers and standard
distributes 20,000. Writer `i` owns keys with index modulo the writer
count equal to `i`. Each worker prepares its next batch only after the
previous commit returns. This closed-loop workload has no offered rate,
scheduled maintenance or stall retries. Any commit error fails the run.

Once all workers signal readiness, the coordinator publishes one shared
start timestamp to release them. Scheduling can still delay a worker.
Throughput covers that signal through the last return, including worker
wake-up and row preparation. Latency covers each
commit call. The benchmark reopens the database and verifies every key
outside the timed interval. This checks recovery after an orderly close.

Group-commit reports record the sync epoch and leader flag from
the engine. Each epoch has one leader. A follower waits in `group_join`
and has null sync fields. Writers arriving during an active epoch queue
for the next one. A leader can reuse a prior sync when it covers every
append in the group. Epochs are local to this database instance. Cluster
gateway calls do not expose the apply thread's local group or timings.

With `commit-timing` enabled, Rust callers can use
`commit_batch_timed_with_group` to get the commit result, the five phase
durations and an optional group identity. Always check the commit result
before treating the write as durable. `commit_batch_timed` returns the
result and durations alone.

The checker reconstructs groups, validates writer order and phase
timing, and prints a histogram of group sizes. A follower can return
after a later epoch completes. `writes_per_group`
counts successful writes per epoch. A value of one is valid even
with several writers. A separate test queues writers deterministically.
Compare throughput alongside p99 latency, since a larger group can also
mean more waiting. The fixed-rate single-writer benchmark above keeps
its own schemas and requires all five timings on timed successful writes.

#### Reading the group commit timeline

Group-commit schemas 2 through 6 store `windows` in place of `phases_ns`. Each
window has `start_ns` and `end_ns` offsets from the common monotonic
start. Rust callers can pass that start to `commit_batch_with_timeline`.
Use an origin that precedes every call. The checker still accepts schema
1 reports without `--phase-summary` and checks their timing bounds.

| Window | Measured operation |
| --- | --- |
| `reserve_lock` | Acquire the writer mutex for sequence and offset reservation |
| `reserve` (schemas 3–6) | Check conflicts, allocate sequences, reserve heap space and register in-flight writes under the writer mutex |
| `heap_write_lock`, `heap_write` | Acquire the heap mutex, then write the batch at its reserved offsets |
| `wal_append_lock`, `wal_append` | Acquire the WAL mutex, then append the batch without syncing |
| `group_join` | Join a group and, for followers, wait for the leader's result |
| `sync_heap_lock`, `sync_wal_lock` | Leader acquires the heap mutex, then the WAL mutex |
| `sync_coverage` (schema 6) | Leader checks whether the durable WAL prefix covers the group while holding both mutexes |
| `heap_sync`, `wal_sync` | Leader syncs the heap and then the WAL while holding both mutexes. Both are null when reusing a sync |
| `publish_lock`, `publish` | Reacquire the writer mutex, then publish to the memtable and finish bookkeeping |

The checker rejects overlapping windows within a call, overlapping known
critical sections on the same mutex and followers that return before
the leader confirms durability. All leader-only windows are null for
followers. In schemas 3–6, reservations and publications share the same
writer mutex. Their protected intervals can touch but cannot overlap. Schema 2 measures
only the wait for reservation, so the checker can compare publications
with each other but cannot check them against reservations.

Schemas 4–6 record group transitions under the group state mutex. A leader
opens its epoch during `group_join` and closes it after confirming durability,
before requesting the publication lock. Only leaders have `opened_ns`
and `closed_ns`. Every queued writer records `queued_ns` and its target
epoch in `queued_for`, including a waiter promoted to leader. A writer
that immediately becomes leader has null queue fields.

Schemas 5 and 6 record byte offsets under the WAL mutex. Each writer reports
`events.wal_end` after appending. The leader reports `events.durable_end`
after a successful sync or reuse. In this single-segment benchmark the
checker compares these positions against append order and lock times.
It requires every member's batch to be covered and rejects reuse that
advances the durable end.

`sync_pairs` counts physical heap and WAL sync pairs. `reused_groups`
counts epochs that reused an earlier pair. Their sum is `sync_groups`.
Divide `verified_after_reopen` by `sync_pairs` for writes per physical
pair. Schemas 1–4 have one pair per epoch.

For reused groups, schema 6 checks both locks from acquisition through
the end of `sync_coverage`. Schema 5 can only verify the heap lock through
WAL lock acquisition and has no duration for the WAL lock on reuse.
For groups that sync, both intervals extend through `wal_sync`. These
bounds exclude any time between the last measured operation and unlock.

Registration for epoch N must occur while N−1 is active. A follower
must stay in `group_join` through the close of N. Timestamps can tie at
the clock's resolution. Schemas 2 and 3 only bound the previous close
between WAL sync and publication. They cannot distinguish registration
after close from registration just before it. The extra clock reads can
affect contention, so keep the schema fixed when comparing trials.

The summary totals each window for all calls and for the slowest 1% by
call duration, rounding the count up and breaking ties by key index.
Divide each total by that group's `commit_ns` to get its share of summed
writer time. Concurrent calls overlap, so these totals can exceed the
elapsed runtime. `other` includes preparation inside the engine, validation
outside the measured phases, metrics and gaps between windows. In schema
2 it also includes reservation work. Lock acquisition
time includes scheduling delay. A long acquisition alone cannot identify
the lock holder or establish how much time the device spent servicing I/O.

## Snapshot transport

Run the loopback probe with a payload size in MiB, chunk size in KiB,
round-trip delay in milliseconds and bandwidth in Mbit/s.

```bash
cargo run --locked --release -p omnikv-server --example snapshot_transport -- 100 1024 10 1000
```

The CSV row contains the four inputs, JSON request count, raw request
count, total request-body bytes and elapsed seconds. The receiver checks
the offsets, payload bytes and final flag. It adds the requested delay
plus the calculated transmission time for each encoded body. The sender
uses a five-second Raft budget and stops on the first error.

Compare chunk sizes with the same input and link settings. The probe
streams generated bytes over local HTTP. It excludes snapshot creation,
peer contention, retries and disk installation. The results cannot
predict full replica recovery time.

## Raft recovery under write load

The baseline uses three voters, three learners, one writer and the usual
two outbound snapshot slots. In the control all replicas receive the seed
writes. In recovery runs the leader disconnects selected learners, takes
a snapshot after seeding, purges the covered log and reconnects the
learners as foreground writes start.

After the initial election the two other voters keep replicating and
voting but do not start elections. The slot settings and trace are local
to the initial leader. The benchmark rejects a change of term or leader.
Quorum requirements are unchanged. Exercise failover separately.

Run one case per process from the workspace root. Choose a fresh directory
for each pass. Rotate the order on subsequent passes.

```bash
mkdir -p target
reports=$(mktemp -d "$PWD/target/recovery.XXXXXX") || exit 1
for peers in 0 1 3; do
  export OMNIKV_RECOVERY_LEARNERS="$peers"
  export OMNIKV_RECOVERY_REPORT="$reports/$peers.json"
  cargo test --locked --release -p omnikv-server --bin omnikv-server \
    --features raft-guarded-writes \
    raft_node::guarded_cluster::recovery::recovery_under_load \
    -- --exact --ignored --test-threads=1 || exit 1
  python3 scripts/check_raft_recovery.py "$OMNIKV_RECOVERY_REPORT" --learners "$peers" \
    --expect-profile benchmark --require-attempts || exit 1
done
```

Schema 4 links incoming requests to sender attempts. Use `--require-attempts`
to reject older reports. Without this flag the checker also reads schema 3
(write IDs, per-writer latencies and sender timings) and schema 2 (the
original single-writer baseline). The harness
labels builds with debug assertions `smoke` and other builds `benchmark`.
CI checks the smoke profile for correctness. Use the release command above
for latency comparisons and keep the same compiler settings across runs.
The label alone cannot identify custom optimization settings.

| Variable | Default | Meaning |
| --- | ---: | --- |
| `OMNIKV_RECOVERY_LEARNER_COUNT` | 3 | Total learners (3 or 4) |
| `OMNIKV_RECOVERY_LEARNERS` | 1 | Disconnected learners (0 to learner count) |
| `OMNIKV_RECOVERY_SLOTS` | 2 | Outbound snapshot slots on the benchmark leader (1, 2 or 4) |
| `OMNIKV_RECOVERY_WRITERS` | 1 | Writer threads (1–32, at most one per batch) |
| `OMNIKV_RECOVERY_ROWS` | 64 | 32 KiB seed values (1–1024) |
| `OMNIKV_RECOVERY_CHUNK_KIB` | 256 | Snapshot chunk size on the leader and learners (64–4096) |
| `OMNIKV_RECOVERY_DELAY_MS` | 20 | Delay before handling each snapshot request (0–1000 ms) |
| `OMNIKV_RECOVERY_RATE` | 25 | Total scheduled batches per second (1–10000) |
| `OMNIKV_RECOVERY_WRITES` | 100 | Foreground batches (2–100000) |
| `OMNIKV_RECOVERY_TIMEOUT_SECS` | 15 | Seconds to wait for learners after the writer finishes (1–86400) |
| `OMNIKV_RECOVERY_SAMPLE_DURING_WRITES` | 1 | Sample throughout the run (1) or only after the writer finishes (0) |

For large snapshots or slow links, increase `OMNIKV_RECOVERY_TIMEOUT_SECS`.
Allow for the delay on each request, time to install the snapshot and
queueing when recovering learners outnumber slots. The report records this
limit in `workload.timeout_secs`. Raft RPC deadlines stay unchanged.

Batch `id` goes to writer `id % writers` at its original scheduled time.
Each writer waits for its own outstanding commit. A late writer keeps
its schedule. Each batch creates a key and overwrites `latest`. Batch
zero deletes `seed`, verified present on every node before disconnection.
The report lists writes in Raft index order. The highest index determines
the expected value of `latest`, even when replies arrive out of order.
The harness checks every node and reopens each learner's storage.
A failed commit aborts the run.

### Comparing snapshot send limits

Keep four learners even for the control so all four slots can be exercised
without changing membership between runs. Use a fresh directory per pass.
Rotate slot order and repeat with `OMNIKV_RECOVERY_SAMPLE_DURING_WRITES=1`
for progress and resource data.

```bash
(
  set -e
  mkdir -p target
  reports=$(mktemp -d "$PWD/target/recovery.XXXXXX")
  export OMNIKV_RECOVERY_LEARNER_COUNT=4 OMNIKV_RECOVERY_WRITERS=4
  export OMNIKV_RECOVERY_RATE=100 OMNIKV_RECOVERY_WRITES=401
  export OMNIKV_RECOVERY_DELAY_MS=50 OMNIKV_RECOVERY_SAMPLE_DURING_WRITES=0
  for slots in 1 2 4; do
    for peers in 0 4; do
      export OMNIKV_RECOVERY_SLOTS="$slots" OMNIKV_RECOVERY_LEARNERS="$peers"
      export OMNIKV_RECOVERY_REPORT="$reports/$slots-$peers.json"
      cargo test --locked --release -p omnikv-server --bin omnikv-server \
        --features raft-guarded-writes raft_node::guarded_cluster::recovery::recovery_under_load \
        -- --exact --ignored --test-threads=1
      checks=(--require-concurrent --require-attempts)
      if [[ "$peers" == 4 ]]; then
        checks+=(--require-slot-coverage)
      fi
      python3 scripts/check_raft_recovery.py "$OMNIKV_RECOVERY_REPORT" --learners "$peers" \
        --learner-count 4 --writers 4 --slots "$slots" --expect-profile benchmark "${checks[@]}"
    done
  done
)
```

The comparison and CI use `--require-concurrent` for all four-writer runs.
At least two commit call windows must overlap. These include time waiting for
the gateway to serialize proposals. If calls finish before the next
scheduled write, raise the offered rate and increase the write count
proportionally to preserve the run duration. The benchmark does not
measure maximum capacity.

CI and the manual comparison both test one, two and four slots with
four recovering learners. `--require-slot-coverage` checks that all slots
were held at once. When recovering learners outnumber slots, at least
one acquisition must have returned pending and its wait must overlap
a period when other learners held every slot. Omit this flag for controls
or experiments where the offered load may leave slots idle.

Each `transfers` entry covers one acquired sender slot. Subtract
`queued_ns` from `acquired_ns` for the observed wait, and `acquired_ns`
from `finished_ns` for the observed hold time. The sender records the end
time just before decrementing the active count and releasing the permit.
It publishes the event after release, including on cancellation. The
benchmark drains the channel after shutdown until all senders disconnect.
Cancellation before acquisition produces no event. Schema 4 retains earlier
attempts so late arrivals can still be identified. Slot summaries and
coverage exclude attempts that ended at or before reconnection.
A negative `queued_ns` means the attempt entered the queue before
reconnection. A negative `acquired_ns` means it acquired a slot before
reconnection. It still held that slot at reconnection only if
`finished_ns` is positive.

Each acquired attempt gets an `attempt_id` local to the traced leader.
The sender numbers each HTTP request within that attempt, including
retries, raw continuations and JSON fallback. The test receiver records
`attempt_id`, `sequence` and `at_ns` in each learner's `requests` array.
The optional `x-omnikv-bench-attempt` header carries the two numbers.
It requires no change to the snapshot body or the receiver's reply.

The checker matches each recorded arrival to its learner and attempt.
The sender increments `requests_prepared` when building each HTTP request.
Some requests never reach the learner, so sequence numbers can have gaps.
The checker also accepts the earlier schema 4 name `requests_started`.

Receiver tracing starts at reconnection. For `completed` and `higher_vote`
attempts acquired at or after that point, the trace must include the final
request. For earlier acquisitions, the final request may predate the trace.
In both cases the sender must have prepared at least one request, and any
observed final request must precede sender completion.

Earlier requests may arrive later, even on a completed
transfer. For example, sequence 1 can time out, sequence 2 can succeed,
and the learner can then observe sequence 1. Both retain their original
attempt ID. Failed and cancelled attempts need no final reply.
Only a `completed` attempt with an observed final request can establish
write overlap for a recovering learner. A higher vote stops the transfer early.
The test independently verifies the data after reopening each learner.

Schema 3 has no attempt IDs. Its checker requires at least one arrival
inside a recorded send interval per recovering learner.

The checker reports peak active sends, total slot holds, acquisitions
that returned pending (`was_pending`), positive wait durations and the
maximum wait in nanoseconds. Even an immediate acquisition can take
measurable time. Older schema 3 reports lack `was_pending` and show an
unknown queued count. Slot holds include cancelled sends and do not
count successful installations.
The server's development dependency and the engine transport tests enable
`snapshot-bench`. A benchmark must call `benchmark_snapshot_sends` once
on an idle network before starting transfers to enable tracing.

### Measuring the cost of request IDs

Run this comparison on an otherwise idle host.

```bash
cargo test --locked --release -p omnikv-engine --lib --features snapshot-bench \
  snapshot_request_overhead -- --ignored --nocapture --test-threads=1
```

After warming up both paths, the test alternates which runs first in
12 pairs. Both build and drop 20,000 authenticated HTTP requests to
the raw snapshot route per pair. The traced path also increments the
sequence counter and formats and inserts the attempt header. Divide
`traced_ns - plain_ns` by `requests` for each pair and report the median
and range. The test excludes payloads, network I/O, receiver processing
and event publication. It measures sender preparation only.

### Interpreting recovery reports

With recovering learners, the snapshot must exceed the smaller of the
configured chunk size and 256 KiB. Increase `OMNIKV_RECOVERY_ROWS` if it
fits in the initial JSON request. Healthy learners must receive no snapshot requests.

For each recovering learner, schema 4 requires a whole commit within a
single completed snapshot send. The commit must start at or after slot
acquisition and finish by slot release, with a positive duration.
`writes_between_requests` counts commits between the first and last
request arrivals. Late requests can extend that window after the sender
finishes. Only schemas 2 and 3 use this count to establish overlap.

Increase the write count or delay if the transfer window is too short.
If a queued learner starts after the last write, increase the write
count to keep the writer active. A longer timeout alone cannot add overlap.

Times are relative to the start of reconnection. `call_ns` measures
commit duration. `scheduled_to_finish_ns` includes backlog. Both use
nearest-rank percentiles. At 100 samples p99.9 is the maximum. Throughput
uses the longer of the offered interval and time to the last reply.

`samples.progress` follows the order of `peers`. It records when the
sampler first observes the first and final writes and when the learner
first reaches a sampled leader index beyond the snapshot. If the learner
has already applied the final write before catch-up was observed, the
sampler records catch-up at that final index in the same observation.
Request arrival times include reconnect and scheduling delays. Use the
sender timings to measure queueing.

The sampler reads the three snapshot gauges directly and sleeps 10 ms
between observations. It can miss short peaks. To estimate its effect on
latency, repeat the same workload with `OMNIKV_RECOVERY_SAMPLE_DURING_WRITES`
set to 0 and 1, alternating the order. With 0, progress and resource
sampling start after the writer finishes. Compare write latencies only.
Request tracing, overlap checks and data verification run in both modes.

On Linux, `rss_kib_max` is the largest RSS sample during the run and
`process_hwm_kib` is the process high-water mark through the last sample.
The high-water mark includes setup. Both cover the test harness and all
nodes and can be null when procfs is unavailable. Snapshot buffer
capacity is a separate gauge. Each learner's `max_raw_body_bytes` includes
the header and newline.

To exercise two concurrent 4 MiB transfers, use two recovering learners,
256 seed rows and 4096 KiB chunks. Check that `active_max` reached two
and each recovering peer saw a raw body larger than 4 MiB. The number
of active transfers alone cannot show that both large frames were in
memory simultaneously.

This fixture uses local HTTP, temporary storage, short election timers and
a one-entry replication lag threshold. The injected delay applies only to
snapshot requests. Use separate hosts for deployment sizing.

## Regression process

Use benchmark results as trend evidence, not single-run truth.

Recommended process:

1. Run the standard profile at least five times on the same quiet machine.
2. Compare medians for throughput and p99 latency.
3. Treat a sustained throughput drop greater than 10% as a warning.
4. Treat a sustained p99 latency increase greater than 20% as a warning.
5. Treat any new benchmark errors as a blocking regression.
6. Attach raw JSON files to the PR, release, or issue.
7. If a regression is expected, document the tradeoff in the PR.

CI runs a non-blocking benchmark smoke so benchmark code stays buildable without
turning noisy hosted-runner variance into failed pull requests.

## Checked-in reports

- [2026-07-14 smoke report](benchmark-reports/2026-07-14-smoke.md)

Published benchmark numbers should live in release notes or `docs/benchmark-reports/`
with the raw JSON attached or copied alongside the summary.
