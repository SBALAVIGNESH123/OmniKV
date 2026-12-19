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

### One commit during an L0 merge

```sh
cargo bench --locked -p omnikv-engine --bench l0_overlap
```

Each of five trials flushes four tables of 10,000 distinct keys with
64-byte values, starts one L0-to-L1 merge and targets one foreground commit
1 ms after the merge starts. Each trial reopens the database and checks
the foreground key and a merged key.

The CSV reports the actual commit start offset, commit and merge durations,
and total write mutex hold time for the merge in microseconds. The two
booleans measure overlap with the merge call, including scheduling delays.
Keep missed overlaps in the results. Use the same harness on both revisions
and compare total mutex time per merge. A sample of individual lock holds
can cover only part of the merge. This probe cannot establish sustained
throughput or tail latency under load.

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
