# Upgrades and rollbacks runbook

Use this runbook when moving OmniKV between versions.

## Storage format compatibility

Check the manifest on every replica. A bound `wal_path` requires at least
version 2 and must point to an existing WAL when the database opens.

| Manifest `format_version` | Current behavior |
| --- | --- |
| Missing or `1` | Accepts only a caller-supplied WAL path. |
| `2` | Supports an optional manifest-bound WAL path. |
| `3` | Protects guarded Raft protocol records. Older v1 and v2 readers refuse to open it. |
| `> 3` | Fails with `UnsupportedVersion`. |

Opening a v1 or v2 database can upgrade it to v3 if a saved observation or
retained protocol entry exists. A replica can publish v3 before a proposal
commits, even if the caller sees an error. Upgrade all voters, learners
and recovery tools before recording protocol support.
See the [storage format reference](../storage-format.md#version-compatibility)
and [Raft recovery guide](../cluster.md#downgrades-and-recovery).

## Upgrade preflight

Before upgrading:

1. Read the release notes for storage, WAL, manifest, SSTable, backup, SQL, and
   Raft changes.
2. Confirm whether the release changes on-disk format.
3. Create a backup with WAL before opening the data with the new release.
   Test it with the intended rollback binary in a fresh, isolated directory.
4. Run the Docker Compose smoke against the target image.
5. Record the current image digest, binary version, Git SHA, and config.
6. Confirm rollback is possible for the target release.

Validation commands:

```bash
cargo test -p omnikv-engine --test backup_restore -- --test-threads=1 --nocapture
cargo test -p omnikv-engine --test storage_format_versioning -- --test-threads=1
bash scripts/docker-compose-smoke.sh
```

On Windows:

```powershell
.\scripts\docker-compose-smoke.ps1
```

## Single-node upgrade

1. Stop write traffic or enter a maintenance window.
2. Create a backup with WAL.
3. Run the restore drill into a temporary directory.
4. Stop the old process.
5. Start the new binary or container with the same `OMNIKV_DATA_DIR`.
6. Check `/health`, `/ready`, and `/metrics`.
7. Run authenticated write/read smoke.
8. Watch compaction backlog, write stalls, latency, and errors for at least one
   operational window.

## Rollback

For an in-place rollback, verify that the previous binary supports every
persisted format and Raft command in use. If the storage format changed,
proceed only when the release notes explicitly support that downgrade.

### In-place rollback on compatible storage

1. Stop the new process.
2. Start the previous binary with the same data directory.
3. Run read smoke checks.
4. Run a write smoke check.
5. Watch `/ready`, latency, and compaction metrics.

### Recovery after a v3 upgrade

If any replica uses v3, keep the live data on a v3-compatible build.
Never edit the manifest to lower its version. Purging the log or clearing
the observation does not remove protection. Backups of v3 storage retain
v3, and restoring an older backup over a protected directory preserves v3.

The current restore tool binds the WAL even in a fresh directory, so its
output requires at least v2. A v1-only reader cannot open that output.

To recover on a binary that supports v2 but cannot read v3, follow these steps.

1. Stop writes and preserve the current data directories. Isolate the
   restored environment from live Raft peers and clients.
2. Restore a verified, compatible pre-upgrade backup into a **fresh directory**.
   Check the restored manifest and WAL against the target binary.
3. Validate the restored data and account for all acknowledged writes
   since the backup. The backup alone cannot recover those later writes.
   If any acknowledged writes are missing, stop here and recover the
   current cluster with a compatible build.
4. Verify membership, quorum and application state before resuming traffic.
   Discard pending guarded retries if the restore created a different history.

## Storage-format change checklist

Any PR that changes manifest, WAL, heap, SSTable, backup archive, or Raft state
encoding must:

- bump or document format compatibility deliberately;
- add tests for old version loading;
- add tests for future version rejection if applicable;
- update [Storage format reference](../storage-format.md);
- update this runbook if rollback behavior changes;
- prove backup/restore compatibility;
- mention downgrade support or non-support in release notes.

## Failed upgrade response

Rollback or restore if:

- the process fails to start;
- `/ready` remains unavailable;
- storage format errors appear;
- read smoke fails;
- write smoke fails;
- compaction backlog grows without recovery;
- Raft membership or leader state becomes ambiguous in a multi-node setup.
