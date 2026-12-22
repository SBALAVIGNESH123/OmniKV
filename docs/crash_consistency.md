# OmniKV Crash Consistency & Failure Injection

## Overview

This document describes OmniKV's crash-consistency guarantees, the
deterministic failure-injection harness, and how to run and extend the
crash-consistency test suite.

## Guarantees

| Scenario | Guarantee |
|---|---|
| Clean shutdown | All committed data is readable after restart |
| Mid-write process death | Only committed entries are replayed; partial writes are discarded |
| WAL tail corruption | Detected on open; prior committed data is recovered |
| Manifest truncation | Rejected; engine falls back to last valid manifest |
| SSTable corruption | Detected via CRC32 checksum; block is rejected with explicit error |
| Compaction crash | Original SSTs remain intact; incomplete temp files are discarded |
| Backup/restore | Restored state matches exact backup point; no post-backup writes |
| Path traversal in restore | Rejected with explicit error |

## When an earlier sync covers a group

Writers finish heap writes before WAL append and append before entering
the commit queue. A leader may therefore sync batches belonging to a
later epoch. Every leader still acquires the heap and WAL locks in that
order. It can reuse the earlier sync only with an open, nonempty WAL,
no pending bytes and an unfenced engine. A new append makes the next
sync mandatory. The transition guard excludes rotation, heap replacement
and snapshot installation while the writers are active.

`recover_after_sync_reuse_before_publication` blocks memtable publication
in a child process. After the queued group reuses a sync, the parent kills
the child and reopens the database. All three values must be recoverable.
The OS page cache survives this test.

### Simulated power loss after sync reuse

`recover_reused_prefix` records a copy of each file immediately after its
own sync succeeds. Three queued writers reuse one sync pair and return
success. A fourth batch overwrites one key, deletes another and inserts
a compressed value. The child exits during that batch, before publication.
The parent replaces both files with their last synced copies before opening
the database.

| Cut during the fourth batch | Recovered state in this model |
| --- | --- |
| Before heap sync | All three earlier values |
| After heap sync, before WAL sync | All three earlier values, even though the new heap payloads survived |
| After WAL sync, before acknowledgement | All three changes in the fourth batch |

Each case checks the earlier read sequence, the latest state and a new
commit across a second reopen. The model discards all unsynced bytes.
Real devices can persist some of those bytes early. This test assumes
successful syncs persist the corresponding file and leaves the manifest
and directory entries intact.

```sh
cargo test --locked -p omnikv-engine --lib --features failpoints,commit-timing -- --exact storage::core::tests::power_loss::recover_reused_prefix
```

## When a shared sync fails

The engine blocks further writes before waking the affected writers.
No writer in the failed group publishes its batch to the live memtable.
If the WAL rollback succeeds, the writers receive the original sync error.
If rollback also fails, the embedded engine returns an `OmniError::IoError`
with both failures and reports `group commit outcome unknown`.

Reopen the database and reconcile the affected writes before retrying a
non-idempotent operation. A complete WAL batch can replay even when the
caller received an error. For example, if an earlier sync covered three
writers and a fourth appended later, successful rollback of a failed
group sync preserves the first three batches. A failed sync of the
truncation leaves its durability uncertain even if the shorter file is
visible to the OS.

The queued-writer test injects failures before each sync and immediately
after a successful syscall, before accepting the result as durable.
The latter simulates an ambiguous completion.
For each, it checks successful rollback, failure before truncation
(`wal::truncate_open`), and failure after truncation but before syncing
the shortened file (`wal::truncate_sync`). It checks an orderly reopen
with the OS page cache intact. Power loss can produce different outcomes.

## Failure Injection Harness

The harness lives in `crates/omnikv-engine/src/runtime/failpoints.rs`. It uses a process-global registry
gated by the `failpoints` Cargo feature. When the feature is disabled (the default
for release builds), all injection points compile away to no-ops. If you build
with `--features failpoints`, the hooks are compiled in regardless of profile.

### Usage

```rust
use omni_engine::failpoints::FailRegistry;

// Arm a point to make every matching operation fail until it is disarmed:
let registry = FailRegistry::new();
registry.arm("wal::sync");

// Run the code under test
// ...

// Always clean up
registry.reset();
```

### Adding a Failure Point to Production Code

```rust
// In production code:
use crate::failpoints::maybe_fail;

pub fn sync(&mut self) -> io::Result<()> {
    maybe_fail("wal::sync")?;   // no-op unless armed
    self.writer.flush()?;
    self.writer.get_ref().sync_data()
}
```

## Running the Tests

```bash
# All crash-consistency tests (single-threaded for determinism):
cargo test -p omnikv-engine --test crash_consistency -- --test-threads=1 --nocapture

# With failure-injection feature enabled:
cargo test -p omnikv-engine --test crash_consistency --features failpoints -- --test-threads=1 --nocapture

# Three writers sharing a failed sync:
cargo test -p omnikv-engine --lib --features failpoints,commit-timing --locked -- storage::core::tests::failed_group_sync_fences_all_queued_writers_and_recovers --exact

# Full storage suite:
cargo test -p omnikv-engine --test durability_evidence -- --test-threads=1 --nocapture
cargo test -p omnikv-engine --test backup_restore -- --test-threads=1 --nocapture
cargo test -p omnikv-engine --test crash_consistency -- --test-threads=1 --nocapture
```

## Test Inventory

| Test | What it proves |
|---|---|
| `test_committed_data_survives_clean_shutdown` | Baseline durability |
| `test_wal_tail_corruption_detected_on_restart` | Corruption detection + prior commit recovery |
| `test_manifest_truncation_handled_safely` | Manifest partial-write safety |
| `test_uncommitted_data_not_visible_after_crash` | Uncommitted isolation |
| `recover_reused_prefix` | In three simulated power cuts, the acknowledged snapshot survives and the next batch replays in full only after WAL sync |
| `test_100_crash_restart_cycles_no_data_loss` | Repeated crash/restart stability |
| `test_sstable_corruption_detected` | CRC32 checksum validation |
| `test_compaction_interruption_no_data_loss` | Compaction atomicity |
| `test_backup_restore_consistency` | Snapshot point-in-time correctness |
| `test_restore_rejects_path_traversal` | Restore security |
| `test_failure_point_harness_disarmed_is_noop` | Harness contract |

## Acceptance Criteria

- [x] Failure-injection harness exists and is documented (`crates/omnikv-engine/src/runtime/failpoints.rs`)
- [x] WAL tail corruption recovery is tested
- [x] Manifest corruption/truncation behaviour is tested
- [x] SSTable corruption detection is tested
- [x] Compaction interruption cannot lose acknowledged writes
- [x] Tests run in CI (`OmniKV CI / Storage Tests` job)
- [x] Root cause documented in source files
