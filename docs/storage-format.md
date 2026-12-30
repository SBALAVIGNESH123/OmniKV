# OmniKV Storage Format Reference

## Manifest (`manifest.json`)

The manifest declares the minimum storage format a reader must support.

- `MANIFEST_FORMAT_VERSION = 1` uses the caller's WAL path.
- `MANIFEST_FORMAT_VERSION_WITH_WAL_PATH = 2` allows the manifest to bind a WAL path.
- `MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL = 3` protects guarded Raft protocol records, with or without a bound WAL path.
- `MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES = 4` protects the embedded namespace encoding.

### Schema (v1 through v4)

```json
{
  "heap_path": "/var/lib/omnikv/manifest.json_heap.bin",
  "base_path": "/var/lib/omnikv/manifest.json_base.bin",
  "sstables": ["/var/lib/omnikv/l0_0001.sst"],
  "l1_sstables": ["/var/lib/omnikv/l1_0001.sst"],
  "max_seq": 42,
  "wal_checkpoint_seq": 40,
  "read_seq_floor": 0,
  "wal_path": "/var/lib/omnikv/wal.bin",
  "format_version": 2
}
```

| Field | Type | Description |
|---|---|---|
| `heap_path` | `string` | Path to heap/value log |
| `base_path` | `string` | Path to base SSTable |
| `sstables` | `string[]` | L0 SSTable paths |
| `l1_sstables` | `string[]` | L1 SSTable paths |
| `max_seq` | `u64` | Highest committed sequence number |
| `wal_checkpoint_seq` | `u64` | Highest sequence checkpointed into SSTables (optional, default `0`) |
| `read_seq_floor` | `u64` | Minimum readable snapshot floor after snapshot install (optional, default `0`) |
| `wal_path` | `string` | Manifest-bound WAL path (optional; requires `format_version >= 2`) |
| `format_version` | `u32` | Defaults to `1`. A bound WAL requires at least `2`. Protected storage retains its minimum reader version. |

### Version compatibility

| `format_version` | Behaviour |
|---|---|
| Missing or 1 | Uses the caller's WAL path. A bound `wal_path` is invalid. |
| 2 | A bound `wal_path` must exist on open. |
| 3 | The same WAL rules apply. Readers supporting only v1 or v2 reject the manifest before WAL replay. |
| 4 | Readers supporting only v1 through v3 reject the manifest before WAL replay. |
| Greater than 4 | Load and save return `OmniError::UnsupportedVersion`. A rejected save leaves the existing manifest intact. |

Embedded namespace v2 stores `__omnikv_ns;<name>!<key>`. Names cannot
contain `!`. The suffix preserves application key order. The key
`__omnikv_ns;` holds `v2` or an in-progress migration plan fingerprint.
The version floor alone does not establish migration completion. An
overwrite restore retains the higher reader requirement of the backup
and destination. See [upgrading namespaces](embedded-api.md#upgrade-existing-namespaces).

Each replica publishes v3 before storing its first guarded protocol entry.
Opening v1 or v2 storage also upgrades it if recovery finds a saved
observation or a retained protocol entry, even one awaiting application.
Ordinary writes and guarded data writes alone do not trigger the upgrade.

Backups of v3 storage retain v3. Restore binds the WAL, so the restored
manifest requires at least v2 even in a fresh directory. Restoring an older
backup over a protected directory preserves v3 even if the restored state
has no protocol record.
Raft snapshot versions are independent of the manifest version.
See [Downgrades and recovery](cluster.md#downgrades-and-recovery).

### Supported Platform Durability & Containment Contract

| Guarantee | Unix (Linux / macOS — Production Target) | Windows (Development / Trusted-Directory Target) |
|---|---|---|
| File durability (`File::sync_all` / `sync_data`) | Enforced | Enforced |
| Directory entry durability (`fsync` on parent dirs + `.omnikv_dir_sync_pending` retry barrier) | Enforced | **Not supported** (directory `fsync` is a no-op on Windows) |
| Single-writer exclusion (`LOCK`) | Enforced | Enforced |
| Restore symlink containment against concurrent non-`LOCK`-honoring local writers | Enforced via descriptor-relative `openat(O_DIRECTORY \| O_NOFOLLOW)`, `mkdirat`, `statat(AT_SYMLINK_NOFOLLOW)`, `linkat`+`unlinkat` (no-overwrite), `renameat` (overwrite manifest swap), `fsync(dirfd)` | **Not guaranteed** — Windows uses path-based pre-flight/leaf checks + `hard_link`/`remove_file` + `DatabaseLock` and assumes a trusted local directory without concurrent adversarial symlink swappers |
| Plain backup / restore memory bound | Bounded (streaming tar + read-only `mmap` validation) | Bounded (streaming tar + read-only `mmap` validation) |
| Encrypted backup / restore memory bound | Buffers compressed archive in memory for whole-archive AEAD encryption/decryption | Buffers compressed archive in memory for whole-archive AEAD encryption/decryption |

- **Non-overwrite restore & retirement ownership**: When restoring into a
  directory without an existing `manifest.json`, OmniKV refuses to overwrite
  any pre-existing regular file colliding with an archive entry (preserving
  pre-existing files byte-identical). During overwrite restores, retirement
  deletes only paths explicitly referenced by the previous manifest (including
  `wal_path` only when explicitly bound) or tracked in the restore-generation
  ledger — it never guesses or deletes an unbound `wal.bin`.
- **Directory `fsync` retry barrier (Unix)**: Newly created database and restore
  directories carry a `.omnikv_dir_sync_pending` marker until their required
  parent directory sync completes, ensuring retries fail closed rather than
  bypassing `PermissionDenied` on an unsynced parent.
- **Heap value bounds**: Uncompressed heap values (`UNCOMPRESSED_FLAG` set) are
  capped at `MAX_VALUE_SIZE` (10 MiB = `10_485_760` bytes). LZ4-compressed heap
  payloads (`UNCOMPRESSED_FLAG` clear) are capped at `MAX_ENCODED_VALUE_SIZE`
  (20 MiB = `20_971_520` bytes) on disk and `MAX_VALUE_SIZE` (10 MiB) decoded.

## Database Directory Lock (`LOCK`)

Every OmniKV database directory contains a `LOCK` file. It is not part of the
logical data model; it exists to protect the physical files in the directory.

On `OmniKV::open()`, the engine:

1. resolves the parent directory of the manifest path,
2. creates or opens `<database-directory>/LOCK`,
3. acquires a non-blocking exclusive OS lock,
4. only then starts manifest recovery, WAL replay, heap opening, and SSTable
   mmap creation.

If another live engine already owns the lock, open fails with
`OmniError::DatabaseAlreadyOpen`. The lock is held for the full lifetime of the
`OmniKV` handle and is released only after mmap-bearing storage roots and file
handles are dropped.

---

## WAL (`wal.bin`) — v2 layout

```
[record_count: u32 LE][record_0]...[record_n][batch_crc32: u32 LE]
```

CRC32 covers `record_count` through all encoded records. Corrupt batches
are skipped; all valid batches before corruption are replayed.

---

## Heap (`heap.bin`)

Append-only raw value blobs. Each value pointer in the memtable holds
`(offset, length, crc32, expiry)`. CRC32 mismatch signals corruption.

---

## SSTables (`*.sst`)

Sorted key-value pairs with Bloom filter footer. No explicit version byte
in v1 — future incompatible changes require a `SSTABLE_FORMAT_VERSION` magic prefix.

### mmap Safety Invariants

OmniKV maps SSTable/base files read-only. The format relies on these invariants:

- A database-directory `LOCK` prevents two OmniKV processes from opening and
  mutating the same database files concurrently.
- Mapped SSTable/base files are immutable. New content is written to new files,
  synced, mapped, and then installed through an atomic root swap.
- Compaction and garbage collection never truncate a file that might still have
  a live mapping. Old files are removed only after the root has moved away, and
  live readers keep `Arc<Mmap>` handles until they finish.
- Corrupt or truncated SSTable records fail closed during decode. Readers stop
  at the invalid record instead of panicking or reading past the mapped slice.
- Unix, Linux, macOS, and Windows all use the same high-level invariant: no
  mutable writer may operate on an actively mapped database file. Windows may
  reject deletion of a still-mapped file; cleanup treats that as a safe deferred
  deletion rather than a correctness failure.

### MVCC Compaction and Tombstone Retention

Compaction must preserve every version that can still be observed by an active
snapshot or by a lagging replica that has pinned a retention floor. For each
key, OmniKV keeps:

- the latest version overall,
- every version at or newer than the oldest retention floor, and
- the newest predecessor at or before the oldest retention floor.

That predecessor rule is important. If the oldest active snapshot is sequence
`7` and a key has versions at `1`, `5`, `8`, and `10`, snapshot `7` must still
see version `5`; keeping only versions `>= 7` would break snapshot isolation.

Replica catch-up uses the same retention rule. Replication code can call
`pin_replica_retention(replica_id, seq)` while a follower still needs history at
or after `seq`, then `release_replica_retention(replica_id)` after the follower
catches up or switches to snapshot install. The effective compaction floor is
the minimum of active local snapshots and replica retention pins.

Tombstones and expired-value markers are deletion markers. L0-to-L1 compaction
preserves them so lower-level values cannot reappear. L1-to-base compaction and
heap garbage collection may drop deletion markers only when no active snapshot
or replica retention floor requires retained history; while any retention floor
is active, deletion markers remain in the compacted table so latest reads do not
resurrect older values.

### Scan Iterator Ownership and Buffer Reuse

SSTable range iterators own a lightweight handle to their backing table data.
Production table reads keep an `Arc<Mmap>` handle; tests and byte-slice callers
copy into `Arc<[u8]>`. This keeps iterator state independent from temporary
reader objects and prevents references into mapped pages from escaping their
owning storage handle.

`scan_iter` still performs candidate collection and newest-version
deduplication before lazy heap reads; the heap-read scratch buffer is
borrowed from a small per-database pool. A range scan reuses one `Vec<u8>`
across all yielded values, then returns it to the pool when the iterator is
dropped. This removes repeated per-row heap-read buffer allocation from the
scan hot path while preserving the existing lazy I/O behavior.

The `scan_buffer_pool` benchmark can be used to compare future scan changes:

```bash
cargo bench -p omnikv-engine --bench scan_buffer_pool -- --rows 20000 --rounds 20
```

---

## Checksums

| File | Algorithm | Scope |
|---|---|---|
| WAL batch | CRC32 | `record_count` + all records |
| Heap payload | CRC32 | raw value bytes |
| Manifest | none | atomic rename provides safety |
