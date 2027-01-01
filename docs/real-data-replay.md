# Real-data replay harness

The real-data replay harness turns copied production-like data into repeatable
OmniKV evidence. It imports JSONL records, verifies exact reads, reopens the
database, optionally runs compaction and heap garbage collection, then verifies
again.

Use a finished export or a copy of shadow data. Keep the original safe.
The tool captures the input once in a private temporary file. It checks
size and modification time during capture, but concurrent edits can escape
those checks. Stop the exporter first.

## Quick start

Create a JSONL file:

```jsonl
{"id":"evt-1","tenant":"acme","service":"api","latency_ms":42}
{"id":"evt-2","tenant":"acme","service":"worker","latency_ms":330}
{"id":"evt-3","tenant":"globex","service":"api","latency_ms":17}
```

Run the harness:

```bash
cargo run -p omnikv-engine --bin real_data_replay -- \
  --input events.jsonl \
  --workdir target/omnikv-real-data-replay \
  --reset \
  --key-field id \
  --key-prefix event: \
  --report target/omnikv-real-data-replay-report.json
```

The command prints a JSON report. A successful run includes these fields.

```json
{
  "status": "passed",
  "key_buffer_mib": 16,
  "input_rows": 3,
  "distinct_keys": 3,
  "collisions": 0,
  "rows_imported": 3,
  "verify_after_import": { "stored_rows": 3, "mismatches": 0 },
  "verify_after_reopen": { "stored_rows": 3, "mismatches": 0 },
  "verify_after_compaction": { "stored_rows": 3, "mismatches": 0 }
}
```

## What it proves

Before resetting or opening the workdir, the tool validates every nonblank
line, derives its storage key and checks uniqueness. It stores the original
JSON text without the LF or CRLF line ending. Blank lines still count
toward physical line numbers.

Each verification phase compares every captured value with a point read.
A separate ordered scan counts all stored keys, including keys outside
the requested prefix. The scan computes the checksum from stored keys
and values. A pass requires exact point reads, strictly increasing scan
keys and matching counts and checksums. An extra row can fail the run
even when the point-read `mismatches` count is zero.

Checks run after import and reopen, then after flush, compaction and
heap garbage collection unless `--no-compact` is set. This is an orderly
reopen test. The additive CRC32 checksum is a diagnostic.

## Key selection

By default, keys are generated from line numbers:

```text
real:00000000000000000001
real:00000000000000000002
```

For real event exports, prefer a stable top-level JSON id:

```bash
--key-field id --key-prefix event:
```

That stores records under keys such as:

```text
event:evt-1
event:evt-2
```

With `--key-field`, uniqueness applies to the derived key across the
whole file. For example, the JSON number `1` and string `"1"` both yield
`event:1`. Identical repeated rows are also duplicates. Each occurrence
after the first counts as one collision. Up to ten pairs of original and
duplicate line numbers appear in `collision_samples`. Omit `--key-field`
when repeated IDs are intentional and every line should be preserved.

Duplicates and empty inputs produce a failed report with zero rows imported
and null verification phases. Invalid input, path errors and storage errors
can exit before producing a report. Check the exit code as well as the new
report. A nonzero exit never certifies the run.

## Memory and temporary storage

With `--key-field`, the report records the selected sorting budget in
`key_buffer_mib`. Line-number mode reports `null`. The default is 16 MiB.
Set `--key-buffer-mib` to an integer from
1 to 1024 to trade memory for temporary I/O. The limit counts retained
key bytes and occupied entry slots. Allow extra memory for unused capacity,
allocator overhead, merge buffers, JSON parsing and the database.
Line-number mode skips the key index.

Replay starts with a hash table for the first 256 KiB of distinct keys
and entries. If the keys fit, repeated IDs add no sort or disk work.
Otherwise the sorter takes over with each key's first line number.
When a chunk fills, replay writes sorted runs to temporary files and
merges them by full key and line number. Each chunk stores at most eleven
occurrences of a key. Replay counts later copies immediately because ten
earlier duplicates already exist in that chunk. The first ten duplicate
lines still appear in input order. A short read, unexpected trailing bytes or
a CRC32 mismatch in a run stops validation before reset. Groups of eight
runs merge as they fill. The final merge reads the remaining runs together,
so the number of open files grows logarithmically with the chunk count.

Keep the system temporary directory private. The captured export and
temporary keys are plaintext. In addition to the full export, budget up
to two copies of the key runs during a merge. Each copy uses the derived
key length (including the prefix) plus ten bytes per record, before
filesystem overhead. The runs close before the database opens. Allow
space for database files and compaction separately. Batches accept
1–10,000 records and flush early after reaching 8 MiB of keys and values.

## Workdir safety

Use a dedicated local directory under a trusted, writable parent. Keep
input and reports outside it. Give each report a new filename in an
existing directory. Keep other tools out of the workdir during replay.

For an existing run, `--reset` checks the marker, contents and locks, then
builds and verifies a replacement in a sibling directory. Budget space
for both databases at once. The old database stays locked through report
publication. A failed import, verification or report file operation leaves
the previous database at its original path. An initial import into an
empty directory has no previous database and can leave partial files.

On Unix, reset installs a private directory (mode `0700` before umask)
owned by the account running replay. It does not copy the previous
directory's mode, ownership, ACLs, extended attributes or security
labels. Run replay as the intended owner. Check access and reapply any
required group or service permissions before handing off the replacement.

Replay syncs the report file, publishes it without replacing another
file and, on Unix, syncs the report directory. Only then can it install
the replacement. **Check the exit code.** The report records verification
of the staged data. A report saying `passed` can remain if directory sync
or installation fails. Report and database publication are separate
filesystem operations.

On Linux, Android and Apple platforms the filesystem must support atomic
directory exchange. Other platforms use two separate renames. Replay
first moves the previous workdir aside, then installs the replacement.
On Unix it syncs the parent after the first move. If that sync or the
second rename fails, replay tries to restore the original name and syncs
the parent again on Unix. If rollback sync fails, the old directory is
visible but its name may not survive power loss. Preserve the files and
verify the database before retrying.

On Windows, replay reserves a sibling file such as `db.omnikv-replay.lock`
until the run ends. This keeps other replay processes out while Windows
requires the files inside both directories to be closed for renaming.
An existing lock file blocks replay. Never remove it during a run.
Stop database clients before reset. They do not use this sibling lock.

On Windows and other non-Unix systems replay does not sync directories.
Rollback there covers process errors only. Neither a successful rename
nor a successful rollback guarantees the names will survive power loss.

A process exit between the two renames can leave the workdir missing.
For a workdir named `db`, replay refuses to recreate it when
`db.omnikv-replay.previous` exists. Stop other users of the directory,
confirm that the sibling is the intact previous run and that `db` is
absent, then rename the sibling back to `db`. Verify it before retrying
with a new report path. Preserve any leftover staging directory until
recovery is verified. Never open a moved store under its temporary name,
because its manifest refers to the original paths.

Unix builds sync the parent before removing the old files. If that sync
fails, the command prints the location of the retained files. Preserve
both directories for recovery. A cleanup error means the replacement is
already installed. Check the reported path and removal count before acting.
Partially deleted files cannot serve as a backup. A final sync or stdout
error can also occur after installation.

## Recommended evidence ladder

Start small and grow:

1. 1,000 copied records.
2. 100,000 copied records.
3. Full exported non-critical dataset.
4. Shadow writes from a real application while reads still use the existing
   database.
5. Canary reads for one non-critical tenant or workload.

For each run, keep the report file as evidence and compare row counts,
checksums, and mismatch samples over time.
