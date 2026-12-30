# Embedded API for SketchLog integration

OmniKV exposes a stable embedded Rust facade through `omni_engine::embedded`.
This is the recommended integration path for applications such as SketchLog.
It avoids coupling callers to manifest paths, WAL paths, SSTable internals, or
low-level storage batches.

Status: beta. The embedded facade is intended for durable local state,
telemetry replay buffers, edge collectors, demos, and non-critical prototypes.
It is not yet a recommendation to store critical production data without an
operator-managed backup, restore, and soak-test process.

## Open a namespaced store

Use a standalone directory. Rust and Python refuse to open a Raft store,
even when the node is stopped. Local writes would bypass consensus.
Use the cluster API to access a replica.

```rust
use omni_engine::{EmbeddedConfig, EmbeddedOmniKv};

let store = EmbeddedOmniKv::open(
    EmbeddedConfig::new("./data/omnikv").namespace("sketchlog"),
)?;
```

Namespace names accept ASCII letters, digits, `-`, `_`, `.` and `:`.
Namespace `a` with key `b:k` and namespace `a:b` with key `k` address
different rows. Unscoped KV scans skip both namespace ranges before
counting the limit. Unscoped point operations reject keys beginning
with `__omnikv_ns:` or `__omnikv_ns;`.

Any handle can call `scoped` with another name. SQL, backups, raw engine
access and server interfaces do not enforce embedded scopes. Use separate
database directories and access controls for mutually untrusted tenants.

Read [the migration instructions](#upgrade-existing-namespaces) before
upgrading an existing store. The new format prevents in-place downgrades.

```rust
let tenant_a = store.scoped("tenant_a")?;
let tenant_b = store.scoped("tenant_b")?;

tenant_a.put("streams/api/latest-p95", "42.5")?;
tenant_b.put("streams/api/latest-p95", "97.2")?;
```

## Upgrade existing namespaces

Earlier releases stored `__omnikv_ns:<name>:<key>`. Both `a` + `b:k` and
`a:b` + `k` produced `__omnikv_ns:a:b:k`. The value alone cannot identify
its owner. Check application records and backups before assigning ownership.

Ordinary Rust and Python opens refuse live legacy rows and incomplete
migrations. Upgrades are explicit and require exclusive access. Run the
commands below from the repository root. Opens, preflight and apply
refuse any live key under `__sys__/raft/`. An older node stopped before
writing its first Raft record is indistinguishable from a standalone
store. Check the directory's origin before using it.

### Rehearse on a copy

Make and verify a backup with the previous release. Allow extra disk for
the restored copy, rewritten values, WAL and compaction. The staging
command restores a plain backup into a new directory and refuses an
existing target. A failed restore removes the new directory if empty.
If files remain, inspect them and retry with a fresh path.
Use a trusted parent directory. For an encrypted archive,
use `NamespacePlan::stage_backup(archive, target, Some(passphrase))` in Rust.

```bash
cargo run --locked -p omnikv-engine --example migrate_namespaces -- --stage backup.tar.gz ./candidate
```

The source may keep serving traffic during rehearsal. For a real cutover,
stop writes before the final backup and keep them stopped through
verification and switching directories. Changes after the backup do not
follow the copy. Once writes resume on the new store, going back to the
original requires reconciling those writes.

Check for unscoped data in both reserved ranges first. A raw key matching
a legacy namespace is indistinguishable from a scoped row. Export and
rename such keys with the old application before upgrading.

### Upgrade unambiguous rows

If every live legacy key has one valid split, no inventory file is needed.
Check first, then apply. These commands still perform normal engine open
and WAL recovery. Only the second command migrates rows.

```bash
cargo run --locked -p omnikv-engine --example migrate_namespaces -- ./candidate --auto
cargo run --locked -p omnikv-engine --example migrate_namespaces -- ./candidate --auto --apply
```

Alternatively, Rust callers can use `EmbeddedOmniKv::open_upgrading(config)`
and Python callers can use `omnikv.EmbeddedOmniKv.open_upgrading(path, "a")`.
This checks and migrates the entire directory before returning a handle.
Rerun the same operation after an interruption. If any row has multiple
valid splits, automatic preflight stops before rewriting any namespace rows.

### Inspect a collision before applying a plan

Export retained versions of one legacy suffix **before migrating or
compacting**. Use a new private file outside the database. It contains
plaintext values even if the original backup was encrypted. The CLI
publishes the file only after the export succeeds and never overwrites
an existing file. Use a private directory. A forced process exit can
leave a temporary file there.

```bash
cargo run --locked -p omnikv-engine --example migrate_namespaces -- ./candidate --export-history 'a:b:k' ./versions.jsonl
```

Each JSON line contains the suffix, sequence, absolute Unix expiry
(`0` means no expiry) and value, newest first. The walk stops at a
visible delete, expired version or the snapshot floor. A read at the
floor includes the value visible there even if its write sequence is
older. The exporter never requests a read below the floor. Compaction can
leave gaps or only one version. A sequence identifies a write, never
its owner. Verify ownership against independent evidence before restoring
an earlier value to its own key. Preserve its original expiry. If the
version is gone, look for an earlier backup or application log.

### Resolve ambiguous rows

Save a plan as `owners.json`. List the historical namespaces, including
retired names. When two valid splits exist, the tool requires an explicit
decision even if you list only one possible name. Each pair in `owners`
gives the entire suffix after `__omnikv_ns:` followed by the chosen
namespace. This example assigns the current value to `a:b`, key `k`.

```json
{"namespaces":["a","a:b"],"owners":[["a:b:k","a:b"]]}
```

Check the plan without moving rows. The check stops at the first missing
or ambiguous owner, invalid decision or retained destination version.
This includes deletes and expired values. Resolve conflicts using the
original store and independent records before staging another copy.
Compaction may have discarded older evidence of a deletion.

```bash
cargo run --locked -p omnikv-engine --example migrate_namespaces -- ./candidate owners.json
```

Review the count and decisions, then apply the plan.

```bash
cargo run --locked -p omnikv-engine --example migrate_namespaces -- ./candidate owners.json --apply
```

Verify surviving values in each namespace before resuming traffic.
The tool preserves absolute expirations. Each batch commits the new
keys and old-key deletions together. If interrupted, rerun with the
same plan and list order. The reported count covers remaining live
rows. Keep the backup until verification passes.

Applying a migration or starting the first scoped write raises the
[manifest reader requirement](storage-format.md#version-compatibility)
to v4 before writing namespace metadata. A failed operation can leave the
requirement in place. To return to an older binary, restore a compatible
pre-upgrade backup into a fresh directory and reconcile subsequent writes.
Never lower the version by editing the manifest.

## Store telemetry and sketch state

```rust
store.put(
    "telemetry/api/00000000000000000001",
    r#"{"latency_ms":42,"status":200}"#,
)?;

store.put("sketches/api/p99", "91.4")?;

let latest = store.get("sketches/api/p99")?;
```

For multiple updates, use an atomic batch:

```rust
use omni_engine::EmbeddedBatch;

store.write_batch(
    EmbeddedBatch::new()
        .put("streams/api/cardinality", "128")
        .put("streams/api/p95", "42.5")
        .put("streams/api/p99", "91.4"),
)?;
```

## Scan replay buffers

SketchLog can scan a stream prefix after restart to rebuild bounded-memory
sketches or replay recent buffered telemetry.

```rust
let rows = store.scan_prefix("telemetry/api/", Some(1_000))?;
for row in rows {
    println!("{} {}", row.key, row.value);
}
```

Embedded `scan(start, end, limit)` includes the start key and excludes
the end key. REST and TCP include both keys. For embedded range, prefix
and full scans, `Some(0)` returns an empty vector. `None` collects every
match. Choose a row limit when the result may be large. Embedded calls
do not use the network response byte cap.

## Snapshot reads

Snapshots provide repeatable reads across a sequence. The embedded snapshot is
RAII-based; dropping it unregisters the snapshot.

```rust
let snapshot = store.snapshot();
let before = store.get_at("sketches/api/p99", &snapshot)?;
store.put("sketches/api/p99", "95.0")?;
let still_before = store.get_at("sketches/api/p99", &snapshot)?;
drop(snapshot);
```

## Backup and restore

Backups include the WAL so restored directories can be opened directly.

```rust
let backup = store.create_backup("./backups/sketchlog.tar.gz")?;
drop(store);

let restored = EmbeddedOmniKv::restore_from_backup(
    backup,
    "./restore/omnikv",
)?
.scoped("sketchlog")?;
```

Encrypted backups are also available:

```rust
store.create_encrypted_backup("./backups/sketchlog.enc", passphrase)?;

let restored = EmbeddedOmniKv::restore_from_encrypted_backup(
    "./backups/sketchlog.enc",
    "./restore/omnikv",
    passphrase,
)?
.scoped("sketchlog")?;
```

## SQL execution

`execute_sql` is available for engine-global SQL tables:

```rust
store.execute_sql("CREATE TABLE metrics (id INT PRIMARY KEY, name TEXT)")?;
store.execute_sql("INSERT INTO metrics (id, name) VALUES (1, 'api')")?;
let rows = store.execute_sql("SELECT name FROM metrics WHERE id = 1")?;
```

Key-value namespaces do not rewrite SQL table/catalog storage. Use SQL for
engine-global analytical tables. Use `put`, `write_batch`, and `scan_prefix`
for namespaced SketchLog event and sketch-state payloads.

## Operational stats

```rust
let stats = store.stats();
println!(
    "seq={} memtable={} l0={} l1={}",
    stats.sequence,
    stats.memtable_size,
    stats.l0_sstables,
    stats.l1_sstables
);
```

These stats are intended for local health checks, dashboards, and release smoke
tests. Formal performance claims should still use the reproducible benchmark
workflow.

## Contract tests

The embedded API is guarded by:

```bash
cargo test -p omnikv-engine --test embedded_api -- --test-threads=1
```

The test suite covers namespaced writes, scoped tenant isolation, reopen
durability, plain backup/restore, encrypted backup/restore, and SQL execution.
