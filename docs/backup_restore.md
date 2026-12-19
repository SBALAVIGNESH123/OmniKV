# Backup and restore

OmniKV provides a library-level backup and restore contract for creating self-contained restore points.

For the operator workflow, restore drills, failure response, and release evidence, see
[Backup and restore runbook](runbooks/backup-restore.md).

The backup format is a gzip-compressed tar archive containing:

- `manifest.json` rewritten for restore portability
- heap and base storage files
- L0/L1 SSTables and Bloom filters referenced by the manifest
- optional `wal.bin`
- `omnikv-backup.json` metadata with format version, file sizes, and CRC32 checksums

Each backup must contain one gzip member. Restore accepts zero padding inside
the member after the tar end marker. It rejects nonzero data there and any
bytes after the gzip trailer, including a second compressed backup. These
checks run before publication for plain, encrypted and legacy restores.

## Status

This is a beta-grade recovery feature. It is suitable for development, demos, and non-critical validation flows.

For strict production use, pair this with the remaining durability work:

- deterministic failure-injection tests
- restore drills under crash/restart loops
- long-soak validation
- documented upgrade and migration guarantees

## Plain backup

Prefer `create_backup_with_wal` so the restore directory contains both `manifest.json` and `wal.bin`.

```rust
use omni_engine::backup::{create_backup_with_wal, restore_backup};
use omni_engine::OmniKV;

let db = OmniKV::open("data/manifest.json", "data/wal.bin")?;

create_backup_with_wal(
    &db,
    "data/manifest.json",
    "data/wal.bin",
    "backups/omnikv.tar.gz",
)?;

restore_backup("backups/omnikv.tar.gz", "restore")?;

let restored = OmniKV::open("restore/manifest.json", "restore/wal.bin")?;
```

## REST operator endpoints

The REST server stores plain backups under the configured `storage.backup_dir`.
`POST /admin/backup` requires a `backup` or `admin` token and returns only the
generated backup filename, not a host filesystem path. `POST /admin/restore`
requires a `restore` or `admin` token and accepts a JSON body such as:

```json
{
  "backup_path": "backup_1730000000000.tar.gz",
  "restore_dir": "restore-drill"
}
```

Both paths are relative to their configured roots. Absolute paths, parent
traversal, current-directory components, and symlink escapes are rejected. The
restore endpoint writes into a new directory; do not point it at the active
database directory.

## Encrypted backup

Encrypted backups use AES-256-GCM with Argon2id-based key derivation.

```rust
use omni_engine::backup::{
    create_encrypted_backup_with_wal,
    restore_encrypted_backup,
};

create_encrypted_backup_with_wal(
    &db,
    "data/manifest.json",
    "data/wal.bin",
    "backups/omnikv.tar.gz.enc",
    "correct horse battery staple",
)?;

restore_encrypted_backup(
    "backups/omnikv.tar.gz.enc",
    "restore",
    "correct horse battery staple",
)?;
```

## Restore safety

Restore rejects archive entries that are unsafe for a database restore target:

- absolute paths
- `..` parent traversal
- Windows path prefixes
- symlinks and other non-file/non-directory entries
- metadata checksum or size mismatches
- unsupported backup format versions

After unpacking, OmniKV rewrites restored manifest paths to point inside the restore directory. This lets callers open the restored database with:

```rust
let restored = OmniKV::open("restore/manifest.json", "restore/wal.bin")?;
```

## Operational guidance

- Store backups outside the active data directory.
- Test restores regularly; a backup is not proven until it has been restored.
- Treat encrypted backup passphrases as production secrets.
- Keep backup archives immutable after creation.
- Do not rely on this feature for critical production data until the P0 durability roadmap is complete.
