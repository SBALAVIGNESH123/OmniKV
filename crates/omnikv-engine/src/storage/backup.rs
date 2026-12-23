//! Backup and restore support.
//!
//! The backup format is a gzip-compressed tar archive containing a rewritten
//! database manifest, the storage files referenced by that manifest, an optional
//! WAL, and a small metadata file used for restore-time verification.

use crate::storage::core::{BloomFilter, SSTableReader, SSTableWriter, bloom_path_for_base};
use crate::{Manifest, OmniKV};
use flate2::Compression;
use flate2::bufread::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Cursor, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tar::{Archive, Builder, Header};

static NEXT_STAGING_TOKEN: AtomicU64 = AtomicU64::new(1);

const BACKUP_FORMAT_VERSION: u32 = 1;
const MANIFEST_ENTRY: &str = "manifest.json";
const METADATA_ENTRY: &str = "omnikv-backup.json";
const HEAP_ENTRY: &str = "heap.bin";
const BASE_ENTRY: &str = "base.bin";
const BASE_BLOOM_ENTRY: &str = "base.bloom";
const WAL_ENTRY: &str = "wal.bin";
const LOCK_ENTRY: &str = "LOCK";
const RESTORE_GEN_DIR_PREFIX: &str = "restore_gen_";
const RESTORE_GEN_WAL_PREFIX: &str = "wal.restore_gen_";

/// Metadata stored inside every OmniKV backup archive.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupMetadata {
    pub format_version: u32,
    pub created_at_unix_secs: u64,
    pub includes_wal: bool,
    pub source_manifest_path: String,
    pub source_wal_path: Option<String>,
    /// Indicates that the backup was created after `OMNIV2**` base tables
    /// became mandatory, so a 4096-byte zero `base.bin` can never be a valid
    /// untouched legacy placeholder.
    #[serde(default)]
    pub base_format_v2: bool,
    pub files: Vec<BackupFileMetadata>,
}

/// Per-file restore verification metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFileMetadata {
    pub path: String,
    pub bytes: u64,
    pub crc32: u32,
}

/// Create a compressed backup of the database.
///
/// This compatibility wrapper preserves the original API. Prefer
/// [`create_backup_with_wal`] for production use so the restore directory can
/// receive a WAL file alongside the manifest and SSTable data.
pub fn create_backup(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    output_path: &str,
) -> Result<String, String> {
    create_backup_internal(db, manifest_path, None, output_path)
}

/// Create a compressed backup that also includes the WAL file.
///
/// The function briefly takes the storage transition barrier, flushes the
/// active memtable to disk, syncs the heap, then archives the manifest-owned
/// files. This gives callers a quiesced, self-contained restore point.
pub fn create_backup_with_wal(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    wal_path: &str,
    output_path: &str,
) -> Result<String, String> {
    create_backup_internal(db, manifest_path, Some(wal_path), output_path)
}

#[cfg_attr(not(unix), allow(dead_code))]
enum StagingModePolicy<'a> {
    /// Preserve an existing regular destination file's Unix mode bits (`& 0o777`);
    /// for new destinations, keep the process default umask mode.
    PreserveDestination(&'a str),
    /// Internal transient staging file (never published): owner-only `0o600` on Unix.
    OwnerOnly,
}

fn create_unique_staging_file(
    output_path: &str,
    label: &str,
    mode_policy: StagingModePolicy<'_>,
) -> Result<(String, File), String> {
    #[cfg(unix)]
    let explicit_mode: Option<u32> = {
        use std::os::unix::fs::PermissionsExt;
        match mode_policy {
            StagingModePolicy::PreserveDestination(dest) => std::fs::symlink_metadata(dest)
                .ok()
                .filter(std::fs::Metadata::is_file)
                .map(|meta| meta.permissions().mode() & 0o777),
            StagingModePolicy::OwnerOnly => Some(0o600),
        }
    };
    #[cfg(not(unix))]
    let _ = mode_policy;

    let pid = std::process::id();
    for _ in 0..64 {
        let token = NEXT_STAGING_TOKEN.fetch_add(1, Ordering::Relaxed);
        let candidate = format!("{output_path}.{label}.{pid}.{token}.tmp");
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        if let Some(mode) = explicit_mode {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        match options.open(&candidate) {
            Ok(file) => {
                #[cfg(unix)]
                if let Some(mode) = explicit_mode {
                    use std::os::unix::fs::PermissionsExt;
                    if let Err(err) = file.set_permissions(std::fs::Permissions::from_mode(mode)) {
                        drop(file);
                        let _ = std::fs::remove_file(&candidate);
                        return Err(format!(
                            "Set permissions on temporary backup file {candidate}: {err}"
                        ));
                    }
                }
                return Ok((candidate, file));
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(format!(
                    "Cannot create temporary backup file {candidate}: {err}"
                ));
            }
        }
    }
    Err(format!(
        "Cannot allocate unique temporary backup file for {output_path}"
    ))
}

fn publish_staged_file(staged_path: &str, output_path: &str, kind: &str) -> Result<(), String> {
    std::fs::rename(staged_path, output_path)
        .map_err(|e| format!("Publish {kind} {output_path}: {e}"))?;
    #[cfg(unix)]
    {
        let parent = Path::new(output_path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|e| format!("Sync {kind} parent directory: {e}"))?;
    }
    Ok(())
}

fn write_backup_archive_to_file(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    wal_path: Option<&str>,
    file: File,
) -> Result<(), String> {
    let backup_guard = db
        .transition_guard
        .write()
        .map_err(|_| "storage transition lock poisoned while creating backup".to_string())?;

    // Keep every manifest input available until the archive has been written.
    let _merge = db.lock_table_merges().map_err(|e| e.to_string())?;
    db.compact_sstables_locked()
        .map_err(|e| format!("Flush active memtable before backup: {e}"))?;
    db.sync_all_locked(&backup_guard)
        .map_err(|e| format!("Sync storage before backup: {e}"))?;

    let source_manifest =
        Manifest::load(manifest_path).map_err(|e| format!("Load manifest for backup: {e}"))?;
    let source_manifest_dir = Path::new(manifest_path)
        .parent()
        .unwrap_or_else(|| Path::new("."));

    let (backup_manifest, file_plan) =
        build_backup_plan(&source_manifest, source_manifest_dir, wal_path)?;
    let source_heap_path = file_plan
        .iter()
        .find_map(|(src, archive_path)| (archive_path == HEAP_ENTRY).then_some(src.as_path()))
        .ok_or_else(|| "Backup plan missing heap file".to_string())?;
    let mut heap_validator =
        crate::wal::HeapValidator::open_required(source_heap_path).map_err(|e| {
            format!(
                "Validate source heap {} for backup: {e}",
                source_heap_path.display()
            )
        })?;

    let allow_legacy_base =
        OmniKV::manifest_allows_legacy_zero_base(&source_manifest, manifest_path);
    let encoder = GzEncoder::new(file, Compression::default());
    let mut tar = Builder::new(encoder);

    let planned_wal_source = file_plan.iter().find_map(|(src, archive_path)| {
        (archive_path == WAL_ENTRY).then(|| src.to_string_lossy().into_owned())
    });

    let mut metadata = BackupMetadata {
        format_version: BACKUP_FORMAT_VERSION,
        created_at_unix_secs: unix_timestamp_secs(),
        includes_wal: planned_wal_source.is_some(),
        source_manifest_path: manifest_path.to_string(),
        source_wal_path: planned_wal_source,
        base_format_v2: true,
        files: Vec::new(),
    };

    let manifest_bytes = serde_json::to_vec_pretty(&backup_manifest)
        .map_err(|e| format!("Serialize backup manifest: {e}"))?;
    append_bytes(&mut tar, MANIFEST_ENTRY, &manifest_bytes, &mut metadata)?;

    for (source, archive_path) in file_plan {
        append_validated_backup_entry(
            &mut tar,
            &source,
            &archive_path,
            allow_legacy_base,
            source_manifest.wal_checkpoint_seq,
            &mut heap_validator,
            &mut metadata,
        )?;
    }

    let metadata_bytes = serde_json::to_vec_pretty(&metadata)
        .map_err(|e| format!("Serialize backup metadata: {e}"))?;
    append_bytes(&mut tar, METADATA_ENTRY, &metadata_bytes, &mut metadata)?;

    tar.finish()
        .map_err(|e| format!("Finalize backup archive: {e}"))?;
    let encoder = tar
        .into_inner()
        .map_err(|e| format!("Finalize backup tar stream: {e}"))?;
    let file = encoder
        .finish()
        .map_err(|e| format!("Finalize compressed backup: {e}"))?;
    file.sync_all()
        .map_err(|e| format!("Sync backup archive: {e}"))?;
    Ok(())
}

fn create_backup_internal(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    wal_path: Option<&str>,
    output_path: &str,
) -> Result<String, String> {
    let (temp_output, file) = create_unique_staging_file(
        output_path,
        "writing",
        StagingModePolicy::PreserveDestination(output_path),
    )?;
    let _temp_cleanup = TempFileCleanup::new(temp_output.clone());
    write_backup_archive_to_file(db, manifest_path, wal_path, file)?;
    publish_staged_file(&temp_output, output_path, "backup archive")?;
    Ok(output_path.to_string())
}

fn verify_sstable_heap_record(
    rec: &crate::OmniRecord,
    heap_validator: &mut crate::wal::HeapValidator,
) -> Result<(), crate::OmniError> {
    if !heap_validator.verify_record(rec)? {
        return Err(crate::OmniError::IoError(format!(
            "corrupt or out-of-bounds heap payload referenced by record seq={} offset={} len={}",
            rec.seq, rec.offset, rec.length
        )));
    }
    Ok(())
}

struct Crc32Reader<R> {
    inner: R,
    hasher: crc32fast::Hasher,
    bytes_read: u64,
}

impl<R: Read> Crc32Reader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: crc32fast::Hasher::new(),
            bytes_read: 0,
        }
    }

    fn finish(self) -> (u64, u32) {
        (self.bytes_read, self.hasher.finalize())
    }
}

impl<R: Read> Read for Crc32Reader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 {
            self.hasher.update(&buf[..n]);
            self.bytes_read = self.bytes_read.saturating_add(n as u64);
        }
        Ok(n)
    }
}

fn append_streamed_heap<W: Write>(
    tar: &mut Builder<W>,
    source: &Path,
    archive_path: &str,
    heap_validator: &mut crate::wal::HeapValidator,
    metadata: &mut BackupMetadata,
) -> Result<(), String> {
    validate_archive_path(Path::new(archive_path))?;
    let expected_len = heap_validator.len();
    let file = heap_validator
        .file_for_streaming_read()
        .map_err(|e| format!("Prepare source heap {} for backup: {e}", source.display()))?;

    let mut header = Header::new_gnu();
    header.set_size(expected_len);
    header.set_mode(0o600);
    header.set_mtime(unix_timestamp_secs());
    header.set_cksum();

    let mut crc_reader = Crc32Reader::new(file.take(expected_len));
    tar.append_data(&mut header, archive_path, &mut crc_reader)
        .map_err(|e| format!("Append {archive_path} to backup: {e}"))?;
    let (actual_len, file_crc) = crc_reader.finish();
    if actual_len != expected_len {
        return Err(format!(
            "Validate source heap {} for backup: heap length changed during streaming ({actual_len} != {expected_len})",
            source.display()
        ));
    }

    metadata.files.push(BackupFileMetadata {
        path: archive_path.to_string(),
        bytes: actual_len,
        crc32: file_crc,
    });
    Ok(())
}

/// Opens an immutable regular file read-only and memory-maps it without copying
/// the entire file into a heap `Vec<u8>`. Returns `Ok(None)` for 0-byte regular
/// files because OS `mmap` rejects zero-length mappings.
fn open_readonly_mmap(path: &Path, label: &str) -> Result<Option<memmap2::Mmap>, String> {
    let file = File::open(path).map_err(|e| format!("Open {label} '{}': {e}", path.display()))?;
    let meta = file
        .metadata()
        .map_err(|e| format!("Stat {label} '{}': {e}", path.display()))?;
    if !meta.is_file() {
        return Err(format!(
            "{label} '{}' is not a regular file",
            path.display()
        ));
    }
    if meta.len() == 0 {
        return Ok(None);
    }
    // SAFETY: Callers invoke this only on immutable files under exclusive
    // ownership (`transition_guard.write()` + `DatabaseLock` during backup, or
    // this restore's private `staging_root` before promotion), and drop the
    // mapping before any rename or cleanup.
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file) }
        .map_err(|e| format!("Map {label} '{}': {e}", path.display()))?;
    Ok(Some(mmap))
}

fn append_validated_backup_entry<W: Write>(
    tar: &mut Builder<W>,
    source: &Path,
    archive_path: &str,
    allow_legacy_base: bool,
    wal_checkpoint_seq: u64,
    heap_validator: &mut crate::wal::HeapValidator,
    metadata: &mut BackupMetadata,
) -> Result<(), String> {
    if archive_path == HEAP_ENTRY {
        return append_streamed_heap(tar, source, archive_path, heap_validator, metadata);
    }
    if archive_path == BASE_ENTRY {
        let base_mmap = open_readonly_mmap(source, "backup source base SSTable")?;
        let base_bytes: &[u8] = base_mmap.as_deref().unwrap_or(&[]);
        SSTableReader::validate_all_records_with(base_bytes, allow_legacy_base, |rec| {
            verify_sstable_heap_record(rec, heap_validator)
        })
        .map_err(|e| {
            format!(
                "Validate source base SSTable {} for backup: {e}",
                source.display()
            )
        })?;
        if allow_legacy_base && base_bytes.len() == 4096 && base_bytes.iter().all(|&b| b == 0) {
            let empty_v2 = SSTableWriter::empty_table_bytes();
            return append_bytes(tar, archive_path, &empty_v2, metadata);
        }
        return append_bytes(tar, archive_path, base_bytes, metadata);
    }
    if archive_path.starts_with("sstables/")
        && Path::new(archive_path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
    {
        let sst_mmap = open_readonly_mmap(source, "backup source SSTable")?;
        let sst_bytes: &[u8] = sst_mmap.as_deref().unwrap_or(&[]);
        SSTableReader::validate_all_records_with(sst_bytes, false, |rec| {
            verify_sstable_heap_record(rec, heap_validator)
        })
        .map_err(|e| {
            format!(
                "Validate source SSTable {} for backup: {e}",
                source.display()
            )
        })?;
        return append_bytes(tar, archive_path, sst_bytes, metadata);
    }
    if archive_path == WAL_ENTRY {
        let wal_mmap = open_readonly_mmap(source, "backup source WAL")?;
        let wal_bytes: &[u8] = wal_mmap.as_deref().unwrap_or(&[]);
        crate::wal::WriteAheadLog::validate_complete_bytes(
            wal_bytes,
            heap_validator,
            Some(wal_checkpoint_seq),
        )
        .map_err(|e| format!("Validate source WAL {} for backup: {e}", source.display()))?;
        return append_bytes(tar, archive_path, wal_bytes, metadata);
    }
    append_existing_file(tar, source, archive_path, metadata)
}

fn build_backup_plan(
    source_manifest: &Manifest,
    source_manifest_dir: &Path,
    wal_path: Option<&str>,
) -> Result<(Manifest, Vec<(PathBuf, String)>), String> {
    let mut plan = Vec::new();
    let mut backup_manifest = source_manifest.clone();

    backup_manifest.heap_path = HEAP_ENTRY.to_string();
    backup_manifest.base_path = BASE_ENTRY.to_string();
    // Portable archives always store the WAL canonically as `wal.bin` and never
    // leak a host-specific generation-bound `wal_path` or v2 requirement.
    backup_manifest.wal_path = None;
    backup_manifest.format_version = backup_manifest.required_version();

    plan.push((
        resolve_source_path(source_manifest_dir, &source_manifest.heap_path)?,
        HEAP_ENTRY.to_string(),
    ));
    plan.push((
        resolve_source_path(source_manifest_dir, &source_manifest.base_path)?,
        BASE_ENTRY.to_string(),
    ));

    let source_base_bloom = bloom_path_for_base(&source_manifest.base_path);
    if let Ok(path) = resolve_source_path(source_manifest_dir, &source_base_bloom)
        && path.exists()
    {
        plan.push((path, BASE_BLOOM_ENTRY.to_string()));
    }

    backup_manifest.sstables = source_manifest
        .sstables
        .iter()
        .enumerate()
        .map(|(idx, source_sst)| {
            let entry = format!("sstables/l0_{idx:06}.sst");
            plan.push((
                resolve_source_path(source_manifest_dir, source_sst)?,
                entry.clone(),
            ));

            let source_bloom = bloom_path_for_sstable(source_sst);
            if let Ok(path) = resolve_source_path(source_manifest_dir, &source_bloom)
                && path.exists()
            {
                plan.push((path, bloom_path_for_sstable(&entry)));
            }

            Ok(entry)
        })
        .collect::<Result<Vec<_>, String>>()?;

    backup_manifest.l1_sstables = source_manifest
        .l1_sstables
        .iter()
        .enumerate()
        .map(|(idx, source_sst)| {
            let entry = format!("sstables/l1_{idx:06}.sst");
            plan.push((
                resolve_source_path(source_manifest_dir, source_sst)?,
                entry.clone(),
            ));

            let source_bloom = bloom_path_for_sstable(source_sst);
            if let Ok(path) = resolve_source_path(source_manifest_dir, &source_bloom)
                && path.exists()
            {
                plan.push((path, bloom_path_for_sstable(&entry)));
            }

            Ok(entry)
        })
        .collect::<Result<Vec<_>, String>>()?;

    if let Some(caller_wal_path) = wal_path {
        let effective_wal = source_manifest
            .wal_path
            .as_deref()
            .unwrap_or(caller_wal_path);
        plan.push((
            resolve_source_path(source_manifest_dir, effective_wal)?,
            WAL_ENTRY.to_string(),
        ));
    }

    Ok((backup_manifest, plan))
}

/// Restore a database from a compressed backup.
///
/// # Platform Contract
/// - **Unix (`#[cfg(unix)]`, production target):** validates staged contents
///   before promotion and promotes files via descriptor-relative
///   `openat(O_DIRECTORY | O_NOFOLLOW)` / `mkdirat` / `statat(AT_SYMLINK_NOFOLLOW)`
///   / `linkat` + `unlinkat` (no-overwrite for data files and fresh manifests) /
///   `renameat` (overwrite `manifest.json` publication) / `fsync(dirfd)` to
///   prevent parent-directory symlink swaps, prevent overwriting pre-existing
///   regular files, and ensure directory entries survive power loss.
/// - **Windows (`#[cfg(not(unix))]`, development / trusted-directory target):**
///   enforces `DatabaseLock`, pre-flight/leaf symlink & existing-file checks,
///   and `hard_link` + `remove_file` no-overwrite promotion; directory `fsync`
///   and TOCTOU containment against concurrent local writers that do not honor
///   `LOCK` are explicitly outside the Windows support contract.
pub fn restore_backup(backup_path: &str, restore_dir: &str) -> Result<(), String> {
    let file = File::open(backup_path).map_err(|e| format!("Cannot open backup: {e}"))?;
    restore_backup_reader(file, restore_dir, false)
}

/// Explicitly restores a pre-v2 compressed backup whose untouched 4096-byte
/// zero `base.bin` placeholder has no accompanying `base.bloom` sidecar.
///
/// Modern backups (`base_format_v2 == true`), backups with
/// `wal_checkpoint_seq > 0`, and archives whose `base.bloom` records keys or is
/// corrupt still fail closed.
pub fn restore_legacy_backup_allowing_zero_base(
    backup_path: &str,
    restore_dir: &str,
) -> Result<(), String> {
    let file = File::open(backup_path).map_err(|e| format!("Cannot open backup: {e}"))?;
    restore_backup_reader(file, restore_dir, true)
}

/// Create an encrypted backup.
///
/// This compatibility wrapper preserves the original API. Prefer
/// [`create_encrypted_backup_with_wal`] when creating a restore point intended
/// to be opened directly.
///
/// Note: Unlike plain backups (which stream/mmap with bounded memory),
/// encrypted backups currently buffer the compressed archive in memory for
/// whole-archive AEAD encryption.
pub fn create_encrypted_backup(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    output_path: &str,
    passphrase: &str,
) -> Result<String, String> {
    create_encrypted_backup_internal(db, manifest_path, None, output_path, passphrase)
}

/// Create an encrypted backup that includes the WAL file.
///
/// Note: Encrypted backups currently buffer the compressed archive in memory
/// for whole-archive AEAD encryption.
pub fn create_encrypted_backup_with_wal(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    wal_path: &str,
    output_path: &str,
    passphrase: &str,
) -> Result<String, String> {
    create_encrypted_backup_internal(db, manifest_path, Some(wal_path), output_path, passphrase)
}

fn create_encrypted_backup_internal(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    wal_path: Option<&str>,
    output_path: &str,
    passphrase: &str,
) -> Result<String, String> {
    let (plain_temp_path, plain_file) =
        create_unique_staging_file(output_path, "plain", StagingModePolicy::OwnerOnly)?;
    let _plain_cleanup = TempFileCleanup::new(plain_temp_path.clone());
    write_backup_archive_to_file(db, manifest_path, wal_path, plain_file)?;

    let mut data = Vec::new();
    File::open(&plain_temp_path)
        .and_then(|mut f| f.read_to_end(&mut data))
        .map_err(|e| format!("Read temporary backup: {e}"))?;

    let encrypted = crate::crypto::encrypt(&data, passphrase)?;

    let (enc_temp_path, enc_file) = create_unique_staging_file(
        output_path,
        "enc",
        StagingModePolicy::PreserveDestination(output_path),
    )?;
    let _enc_cleanup = TempFileCleanup::new(enc_temp_path.clone());
    {
        let mut enc_file = enc_file;
        enc_file
            .write_all(&encrypted)
            .map_err(|e| format!("Write encrypted backup: {e}"))?;
        enc_file
            .sync_all()
            .map_err(|e| format!("Sync encrypted backup: {e}"))?;
    }
    publish_staged_file(&enc_temp_path, output_path, "encrypted backup")?;

    Ok(output_path.to_string())
}

struct TempFileCleanup {
    path: String,
}

impl TempFileCleanup {
    fn new(path: String) -> Self {
        Self { path }
    }
}

impl Drop for TempFileCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

struct TempDirCleanup {
    path: PathBuf,
}

impl TempDirCleanup {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl Drop for TempDirCleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct OverwriteRollbackGuard {
    restore_root: PathBuf,
    gen_dir: PathBuf,
    gen_wal_path: PathBuf,
    gen_record: crate::storage::core::RestoreGenerationRecord,
    active: bool,
}

impl OverwriteRollbackGuard {
    fn new(
        restore_root: PathBuf,
        gen_dir: PathBuf,
        gen_wal_path: PathBuf,
        gen_record: crate::storage::core::RestoreGenerationRecord,
    ) -> Self {
        Self {
            restore_root,
            gen_dir,
            gen_wal_path,
            gen_record,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

fn remove_generation_from_ledger_if_confirmed_absent_and_synced(
    restore_root: &Path,
    gen_dir: &Path,
    gen_wal_path: &Path,
    gen_record: &crate::storage::core::RestoreGenerationRecord,
) {
    let wal_gone = matches!(
        std::fs::symlink_metadata(gen_wal_path),
        Err(ref err) if err.kind() == std::io::ErrorKind::NotFound
    );
    let dir_gone = matches!(
        std::fs::symlink_metadata(gen_dir),
        Err(ref err) if err.kind() == std::io::ErrorKind::NotFound
    );
    if wal_gone && dir_gone && crate::storage::core::sync_dir_path(restore_root).is_ok() {
        crate::storage::core::remove_restore_generation_from_ledger(restore_root, gen_record);
    }
}

struct FileRollbackGuard {
    path: PathBuf,
    active: bool,
}

impl FileRollbackGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for FileRollbackGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl Drop for OverwriteRollbackGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = std::fs::remove_file(&self.gen_wal_path);
            let _ = std::fs::remove_dir_all(&self.gen_dir);
            remove_generation_from_ledger_if_confirmed_absent_and_synced(
                &self.restore_root,
                &self.gen_dir,
                &self.gen_wal_path,
                &self.gen_record,
            );
        }
    }
}

/// Rolls back files newly promoted into `restore_root` during a non-overwrite
/// restore if a subsequent step fails before `manifest.json` is published.
/// Never touches pre-existing files because entries are recorded only after
/// atomic no-overwrite promotion succeeds.
struct NonOverwriteRollbackGuard {
    restore_root: PathBuf,
    promoted_rels: Vec<PathBuf>,
    active: bool,
}

impl NonOverwriteRollbackGuard {
    fn new(restore_root: PathBuf) -> Self {
        Self {
            restore_root,
            promoted_rels: Vec::new(),
            active: true,
        }
    }

    fn record(&mut self, rel: PathBuf) {
        self.promoted_rels.push(rel);
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for NonOverwriteRollbackGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        for rel in self.promoted_rels.iter().rev() {
            #[cfg(unix)]
            unix_fd_promote::unlink_regular_file_rel(&self.restore_root, rel);
            #[cfg(not(unix))]
            {
                let path = self.restore_root.join(rel);
                if let Ok(meta) = std::fs::symlink_metadata(&path)
                    && !meta.file_type().is_symlink()
                    && meta.is_file()
                {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        let _ = crate::storage::core::sync_dir_path(&self.restore_root);
    }
}

fn is_reserved_top_level_component(relative: &Path, reserved: &str) -> bool {
    relative
        .components()
        .find_map(|component| match component {
            Component::CurDir => None,
            Component::Normal(part) => Some(part),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => None,
        })
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|part| part.eq_ignore_ascii_case(reserved))
}

fn is_reserved_lock_path(relative: &Path) -> bool {
    is_reserved_top_level_component(relative, LOCK_ENTRY)
}

fn is_reserved_ledger_path(relative: &Path) -> bool {
    is_reserved_top_level_component(relative, crate::storage::core::RESTORE_GENERATIONS_LEDGER)
}

fn is_reserved_dir_sync_marker_path(relative: &Path) -> bool {
    is_reserved_top_level_component(relative, crate::storage::core::DIR_SYNC_PENDING_MARKER)
}

/// Read-only pre-flight containment and symlink check over every existing
/// component of `relative` beneath canonicalized `root`. Prevents creating
/// directories or promoting earlier files when a later entry collides with a
/// symlink or non-directory component.
fn precheck_contained_target_path(
    root: &Path,
    relative: &Path,
    is_dir_entry: bool,
) -> Result<(), String> {
    let mut current = root.to_path_buf();
    let components: Vec<_> = relative.components().collect();
    for (idx, component) in components.iter().enumerate() {
        let is_last = idx + 1 == components.len();
        match component {
            Component::CurDir => {}
            Component::Normal(part) => {
                let next = current.join(part);
                match std::fs::symlink_metadata(&next) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(format!(
                                "Restore target path component is a symlink: {}",
                                next.display()
                            ));
                        }
                        let must_be_dir = is_dir_entry || !is_last;
                        if must_be_dir && !meta.is_dir() {
                            return Err(format!(
                                "Restore target path component is not a directory: {}",
                                next.display()
                            ));
                        }
                        if !must_be_dir {
                            if meta.is_dir() {
                                return Err(format!(
                                    "Restore target file path is a directory: {}",
                                    next.display()
                                ));
                            }
                            return Err(format!(
                                "Restore target file already exists: {}",
                                next.display()
                            ));
                        }
                        let canonical = std::fs::canonicalize(&next).map_err(|e| {
                            format!("Canonicalize restore target {}: {e}", next.display())
                        })?;
                        if !canonical.starts_with(root) {
                            return Err(format!(
                                "Restore target escapes restore root: {}",
                                relative.display()
                            ));
                        }
                        current = canonical;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
                    Err(err) => {
                        return Err(format!("Inspect restore target {}: {err}", next.display()));
                    }
                }
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!(
                    "Unsafe relative restore target path: {}",
                    relative.display()
                ));
            }
        }
    }
    Ok(())
}

fn create_unique_staging_dir(restore_root: &Path) -> Result<PathBuf, String> {
    let pid = std::process::id();
    for _ in 0..64 {
        let token = NEXT_STAGING_TOKEN.fetch_add(1, Ordering::Relaxed);
        let candidate = restore_root.join(format!(".omnikv_restore_staging.{pid}.{token}"));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(format!(
                    "Cannot create restore staging directory {}: {err}",
                    candidate.display()
                ));
            }
        }
    }
    Err(format!(
        "Cannot allocate unique restore staging directory in {}",
        restore_root.display()
    ))
}

fn allocate_recorded_generation_paths(
    restore_root: &Path,
) -> Result<
    (
        PathBuf,
        PathBuf,
        crate::storage::core::RestoreGenerationRecord,
    ),
    String,
> {
    let pid = std::process::id();
    for _ in 0..64 {
        let token = NEXT_STAGING_TOKEN.fetch_add(1, Ordering::Relaxed);
        let dir_name = format!("{RESTORE_GEN_DIR_PREFIX}{pid}_{token}");
        let wal_name = format!("{RESTORE_GEN_WAL_PREFIX}{pid}_{token}.bin");
        let gen_dir = restore_root.join(&dir_name);
        let gen_wal = restore_root.join(&wal_name);
        match std::fs::symlink_metadata(&gen_dir) {
            Ok(_) => continue,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "Inspect candidate restore generation directory {}: {err}",
                    gen_dir.display()
                ));
            }
        }
        match std::fs::symlink_metadata(&gen_wal) {
            Ok(_) => continue,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "Inspect candidate restore generation WAL {}: {err}",
                    gen_wal.display()
                ));
            }
        }
        let gen_record = crate::storage::core::RestoreGenerationRecord { dir_name, wal_name };
        // Journal OmniKV ownership in the durable ledger BEFORE creating
        // `gen_dir` so even an abrupt power loss immediately after `mkdir`
        // leaves a positively owned record that startup scavenging can reclaim.
        crate::storage::core::record_restore_generation_in_ledger(restore_root, gen_record.clone())
            .map_err(|e| format!("Record restore generation ledger: {e}"))?;
        match std::fs::create_dir(&gen_dir) {
            Ok(()) => {
                let canonical_dir = std::fs::canonicalize(&gen_dir).map_err(|e| {
                    let _ = std::fs::remove_dir(&gen_dir);
                    remove_generation_from_ledger_if_confirmed_absent_and_synced(
                        restore_root,
                        &gen_dir,
                        &gen_wal,
                        &gen_record,
                    );
                    format!(
                        "Canonicalize restore generation directory {}: {e}",
                        gen_dir.display()
                    )
                })?;
                return Ok((canonical_dir, gen_wal, gen_record));
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                crate::storage::core::remove_restore_generation_from_ledger(
                    restore_root,
                    &gen_record,
                );
            }
            Err(err) => {
                remove_generation_from_ledger_if_confirmed_absent_and_synced(
                    restore_root,
                    &gen_dir,
                    &gen_wal,
                    &gen_record,
                );
                return Err(format!(
                    "Cannot create restore generation directory {}: {err}",
                    gen_dir.display()
                ));
            }
        }
    }
    Err(format!(
        "Cannot allocate unique restore generation directory in {}",
        restore_root.display()
    ))
}

/// Walks `relative` component by component beneath an already-canonicalized
/// `root`, rejecting symlinks, non-directories, or paths escaping `root`
/// BEFORE creating any missing child directory.
///
/// Records every parent whose directory entries changed as well as every newly
/// created directory in `sync_dirs`.
fn create_contained_dir_checked(
    root: &Path,
    relative: &Path,
    sync_dirs: &mut HashSet<PathBuf>,
) -> Result<PathBuf, String> {
    let mut current = root.to_path_buf();
    for component in relative.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => {
                let next = current.join(part);
                match std::fs::symlink_metadata(&next) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(format!(
                                "Restore target directory component is a symlink: {}",
                                next.display()
                            ));
                        }
                        if !meta.is_dir() {
                            return Err(format!(
                                "Restore target path component is not a directory: {}",
                                next.display()
                            ));
                        }
                        let canonical = std::fs::canonicalize(&next).map_err(|e| {
                            format!("Canonicalize restore directory {}: {e}", next.display())
                        })?;
                        if !canonical.starts_with(root) {
                            return Err(format!(
                                "Restored directory escapes restore root: {}",
                                relative.display()
                            ));
                        }
                        // Also record every traversed existing directory and
                        // its parent so retries after an earlier failed dir
                        // sync still sync the full chain before publishing
                        // `manifest.json`.
                        sync_dirs.insert(current.clone());
                        sync_dirs.insert(canonical.clone());
                        current = canonical;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        std::fs::create_dir(&next).map_err(|e| {
                            format!("Create restored directory {}: {e}", next.display())
                        })?;
                        sync_dirs.insert(current.clone());
                        let canonical = std::fs::canonicalize(&next).map_err(|e| {
                            format!("Canonicalize restore directory {}: {e}", next.display())
                        })?;
                        if !canonical.starts_with(root) {
                            return Err(format!(
                                "Restored directory escapes restore root: {}",
                                relative.display()
                            ));
                        }
                        sync_dirs.insert(canonical.clone());
                        current = canonical;
                    }
                    Err(err) => {
                        return Err(format!(
                            "Inspect restored directory {}: {err}",
                            next.display()
                        ));
                    }
                }
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!(
                    "Unsafe relative restore directory path: {}",
                    relative.display()
                ));
            }
        }
    }
    Ok(current)
}

/// Restore a database from an encrypted backup.
///
/// Note: Encrypted restore currently buffers the ciphertext and decrypted
/// compressed archive in memory for whole-archive AEAD verification before
/// streaming extraction, and follows the same platform durability/containment
/// contract as [`restore_backup`].
pub fn restore_encrypted_backup(
    encrypted_backup_path: &str,
    restore_dir: &str,
    passphrase: &str,
) -> Result<(), String> {
    let mut encrypted = Vec::new();
    File::open(encrypted_backup_path)
        .and_then(|mut f| f.read_to_end(&mut encrypted))
        .map_err(|e| format!("Read encrypted backup: {e}"))?;

    let plaintext = crate::crypto::decrypt(&encrypted, passphrase)?;
    restore_backup_reader(Cursor::new(plaintext), restore_dir, false)
}

/// Explicitly restores an encrypted pre-v2 backup whose untouched 4096-byte
/// zero `base.bin` placeholder has no accompanying `base.bloom` sidecar.
///
/// Note: Buffers the encrypted/decrypted archive in memory for whole-archive
/// AEAD verification and follows the platform contract of [`restore_backup`].
pub fn restore_encrypted_legacy_backup_allowing_zero_base(
    encrypted_backup_path: &str,
    restore_dir: &str,
    passphrase: &str,
) -> Result<(), String> {
    let mut encrypted = Vec::new();
    File::open(encrypted_backup_path)
        .and_then(|mut f| f.read_to_end(&mut encrypted))
        .map_err(|e| format!("Read encrypted backup: {e}"))?;

    let plaintext = crate::crypto::decrypt(&encrypted, passphrase)?;
    restore_backup_reader(Cursor::new(plaintext), restore_dir, true)
}

struct CreatedDirsRollbackGuard {
    dirs: Vec<PathBuf>,
    active: bool,
}

impl CreatedDirsRollbackGuard {
    fn new(dirs: Vec<PathBuf>) -> Self {
        Self { dirs, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for CreatedDirsRollbackGuard {
    fn drop(&mut self) {
        if self.active {
            crate::storage::core::rollback_created_sync_dirs(&self.dirs);
        }
    }
}

fn restore_backup_reader<R: Read>(
    reader: R,
    restore_dir: &str,
    allow_bloomless_legacy_zero_base: bool,
) -> Result<(), String> {
    let created_root_sync_dirs =
        crate::storage::core::create_dir_all_collecting_sync_dirs(Path::new(restore_dir))
            .map_err(|e| format!("Cannot create restore directory: {e}"))?;
    let mut created_dirs_guard = CreatedDirsRollbackGuard::new(created_root_sync_dirs.clone());
    let restore_root = Path::new(restore_dir)
        .canonicalize()
        .map_err(|e| format!("Canonicalize restore directory: {e}"))?;

    // Unpack, fsync, verify, and validate manifest inside a same-filesystem
    // staging directory so any archive/CRC/metadata error cleans up cleanly
    // without clobbering `restore_root`, and promotion publishes data files
    // and synced directories strictly BEFORE renaming `manifest.json`.
    let staging_dir = create_unique_staging_dir(&restore_root)?;
    let _staging_cleanup = TempDirCleanup::new(staging_dir.clone());
    let staging_root = staging_dir
        .canonicalize()
        .map_err(|e| format!("Canonicalize restore staging directory: {e}"))?;

    let decoder = GzDecoder::new(BufReader::new(reader));
    let mut archive = Archive::new(decoder);
    let mut extracted_files: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut extracted_dirs: Vec<PathBuf> = Vec::new();
    let mut staging_sync_dirs: HashSet<PathBuf> = HashSet::new();

    for entry in archive
        .entries()
        .map_err(|e| format!("Read backup archive: {e}"))?
    {
        let mut entry = entry.map_err(|e| format!("Read backup entry: {e}"))?;
        let raw_path_ends_with_slash = entry.path_bytes().ends_with(b"/");
        let entry_path = entry
            .path()
            .map_err(|e| format!("Read backup entry path: {e}"))?
            .into_owned();
        let safe_path = validate_archive_path(&entry_path)?;
        if is_reserved_lock_path(&safe_path) {
            return Err(format!(
                "Backup archive cannot contain reserved database lock path: {}",
                entry_path.display()
            ));
        }
        if is_reserved_ledger_path(&safe_path) {
            return Err(format!(
                "Backup archive cannot contain reserved restore ledger path: {}",
                entry_path.display()
            ));
        }
        if is_reserved_dir_sync_marker_path(&safe_path) {
            return Err(format!(
                "Backup archive cannot contain reserved directory sync marker path: {}",
                entry_path.display()
            ));
        }

        if entry.header().entry_type().is_dir() {
            create_contained_dir_checked(&staging_root, &safe_path, &mut staging_sync_dirs)?;
            extracted_dirs.push(safe_path);
            continue;
        }

        if !entry.header().entry_type().is_file() || raw_path_ends_with_slash {
            return Err(format!(
                "Unsupported backup entry type for {}",
                entry_path.display()
            ));
        }

        let path_key = extracted_path_key(&safe_path);
        if extracted_files.contains_key(&path_key) {
            return Err(format!(
                "Duplicate backup archive entry: {}",
                entry_path.display()
            ));
        }

        if let Some(parent_rel) = safe_path.parent()
            && !parent_rel.as_os_str().is_empty()
        {
            create_contained_dir_checked(&staging_root, parent_rel, &mut staging_sync_dirs)?;
        }

        let output_path = staging_root.join(&safe_path);
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut out_file = options
            .open(&output_path)
            .map_err(|e| format!("Create staged restore file {}: {e}", entry_path.display()))?;
        std::io::copy(&mut entry, &mut out_file)
            .map_err(|e| format!("Unpack {}: {e}", entry_path.display()))?;
        out_file
            .sync_all()
            .map_err(|e| format!("Sync restored file {}: {e}", entry_path.display()))?;
        extracted_files.insert(path_key, safe_path);
    }

    verify_archive_end(archive.into_inner())?;

    let metadata = verify_restored_metadata(&staging_root, &extracted_files)?;
    let archive_generation = match metadata {
        Some(meta) if meta.base_format_v2 => BackupArchiveGeneration::ModernV2,
        Some(meta) => {
            let has_verified_entry = |target: &str| {
                let target_key = extracted_path_key(Path::new(target));
                extracted_files.contains_key(&target_key)
                    && meta.files.iter().any(|file| {
                        validate_archive_path(Path::new(&file.path))
                            .is_ok_and(|rel| extracted_path_key(&rel) == target_key)
                    })
            };
            let base_bloom_verified = has_verified_entry(MANIFEST_ENTRY)
                && has_verified_entry(BASE_ENTRY)
                && has_verified_entry(BASE_BLOOM_ENTRY);
            BackupArchiveGeneration::VerifiedPreV2 {
                base_bloom_verified,
            }
        }
        None => BackupArchiveGeneration::MetadataMissing,
    };
    let validated_manifest = validate_and_prepare_staged_manifest(
        &staging_root,
        &extracted_files,
        archive_generation,
        allow_bloomless_legacy_zero_base,
    )?;
    validate_staged_storage_layout(&staging_root, &extracted_files, &validated_manifest)?;

    promote_staged_restore(
        &staging_root,
        &restore_root,
        &created_root_sync_dirs,
        &extracted_dirs,
        &extracted_files,
        &validated_manifest,
    )?;
    created_dirs_guard.disarm();

    Ok(())
}

fn verify_archive_end<R: BufRead>(mut decoder: GzDecoder<R>) -> Result<(), String> {
    // Tar stops at the first zero header. Read through the gzip trailer to verify CRC and size.
    let mut padding = [0; 8192];
    loop {
        let n = match decoder.read(&mut padding) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("Verify backup gzip trailer: {e}")),
        };
        if padding[..n].iter().any(|&byte| byte != 0) {
            return Err("Invalid backup: nonzero data after tar end".into());
        }
    }
    let mut input = decoder.into_inner();
    match input.fill_buf() {
        Ok([]) => Ok(()),
        Ok(_) => Err("Invalid backup: trailing data after gzip member".into()),
        Err(e) => Err(format!("Verify backup length: {e}")),
    }
}

struct StagedManifestPlan {
    manifest_rel: PathBuf,
    template: Manifest,
    heap_rel: PathBuf,
    base_rel: PathBuf,
    l0_rels: Vec<PathBuf>,
    l1_rels: Vec<PathBuf>,
}

fn create_empty_wal_file(path: &Path) -> Result<(), std::io::Error> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let empty_wal = options.open(path)?;
    empty_wal.sync_all()
}

fn create_non_overwrite_empty_wal(
    restore_root: &Path,
    extracted_files: &HashMap<PathBuf, PathBuf>,
) -> Result<PathBuf, String> {
    let default_wal = restore_root.join(WAL_ENTRY);
    match create_empty_wal_file(&default_wal) {
        Ok(()) => return Ok(default_wal),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(err) => {
            return Err(format!(
                "Create empty restored WAL {}: {err}",
                default_wal.display()
            ));
        }
    }

    let pid = std::process::id();
    for _ in 0..64 {
        let token = NEXT_STAGING_TOKEN.fetch_add(1, Ordering::Relaxed);
        let candidate_name = format!("{RESTORE_GEN_WAL_PREFIX}{pid}_{token}.bin");
        if extracted_files_contains(extracted_files, Path::new(&candidate_name)) {
            continue;
        }
        let candidate = restore_root.join(&candidate_name);
        match create_empty_wal_file(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(format!(
                    "Create empty restored WAL {}: {err}",
                    candidate.display()
                ));
            }
        }
    }

    Err(format!(
        "Cannot allocate unique empty WAL file in {}",
        restore_root.display()
    ))
}

fn validate_staged_sstable(
    staging_root: &Path,
    rel: &Path,
    label: &str,
    heap_validator: &mut crate::wal::HeapValidator,
) -> Result<(), String> {
    let staged_path = staging_root.join(rel);
    let Some(mmap) = open_readonly_mmap(&staged_path, &format!("staged {label}"))? else {
        return Err(format!("corrupt empty {label} '{}'", rel.display()));
    };
    crate::SSTableReader::validate_all_records_with(&mmap, false, |rec| {
        verify_sstable_heap_record(rec, heap_validator)
    })
    .map_err(|e| format!("corrupt {label} '{}': {e}", rel.display()))?;
    drop(mmap);
    Ok(())
}

/// Validates the complete staged database storage layout (heap file, base
/// SSTable, every L0/L1 SSTable and all referenced heap records, plus any
/// included WAL) using bounded memory (streaming heap + read-only `mmap`)
/// BEFORE promoting files into `restore_root` or retiring any existing working
/// generation.
fn validate_staged_storage_layout(
    staging_root: &Path,
    extracted_files: &HashMap<PathBuf, PathBuf>,
    plan: &StagedManifestPlan,
) -> Result<(), String> {
    let staged_heap = staging_root.join(&plan.heap_rel);
    let mut heap_validator = crate::wal::HeapValidator::open_required(&staged_heap)
        .map_err(|e| format!("corrupt staged heap '{}': {e}", plan.heap_rel.display()))?;

    validate_staged_sstable(
        staging_root,
        &plan.base_rel,
        "base SSTable",
        &mut heap_validator,
    )?;
    for rel in &plan.l0_rels {
        validate_staged_sstable(staging_root, rel, "L0 SSTable", &mut heap_validator)?;
    }
    for rel in &plan.l1_rels {
        validate_staged_sstable(staging_root, rel, "L1 SSTable", &mut heap_validator)?;
    }
    if let Some(wal_rel) = extracted_files_get(extracted_files, Path::new(WAL_ENTRY)) {
        let wal_path = staging_root.join(wal_rel);
        if let Some(wal_mmap) = open_readonly_mmap(&wal_path, "staged WAL")? {
            crate::wal::WriteAheadLog::validate_complete_bytes(
                &wal_mmap,
                &mut heap_validator,
                Some(plan.template.wal_checkpoint_seq),
            )
            .map_err(|e| format!("corrupt WAL '{}': {e}", wal_rel.display()))?;
            drop(wal_mmap);
        }
    }
    drop(heap_validator);
    Ok(())
}

fn prune_retired_restore_generations(
    restore_root: &Path,
    active_gen_record: &crate::storage::core::RestoreGenerationRecord,
) {
    // Sync `restore_root` BEFORE pruning retired generation entries so POSIX
    // cannot persist the ledger removal while losing the earlier unlinks.
    if crate::storage::core::sync_dir_path(restore_root).is_err() {
        return;
    }
    if let Ok(existing_ledger) =
        crate::storage::core::load_restore_generation_ledger_strict(restore_root)
    {
        let mut retained = existing_ledger.map(|l| l.generations).unwrap_or_default();
        let path_not_confirmed_gone = |path: &Path| {
            !matches!(
                std::fs::symlink_metadata(path),
                Err(ref err) if err.kind() == std::io::ErrorKind::NotFound
            )
        };
        retained.retain(|rec| {
            rec == active_gen_record
                || path_not_confirmed_gone(&restore_root.join(&rec.dir_name))
                || path_not_confirmed_gone(&restore_root.join(&rec.wal_name))
        });
        if !retained.contains(active_gen_record) {
            retained.push(active_gen_record.clone());
        }
        let _ = crate::storage::core::save_restore_generation_ledger(
            restore_root,
            &crate::storage::core::RestoreGenerationLedger {
                generations: retained,
            },
        );
    }
}

fn write_rebased_staged_manifest(
    staged_manifest_path: &Path,
    plan: &StagedManifestPlan,
    data_root: &Path,
    wal_path_override: Option<String>,
    previous: Option<&Manifest>,
) -> Result<(), String> {
    let join_utf8 = |rel: &Path| -> Result<String, String> {
        data_root
            .join(rel)
            .to_str()
            .map(ToOwned::to_owned)
            .ok_or_else(|| "Restored storage path is not valid UTF-8".to_string())
    };
    let mut manifest = plan.template.clone();
    if let Some(previous) = previous {
        manifest.format_version = manifest.format_version.max(previous.format_version);
    }
    manifest.heap_path = join_utf8(&plan.heap_rel)?;
    manifest.base_path = join_utf8(&plan.base_rel)?;
    manifest.sstables = plan
        .l0_rels
        .iter()
        .map(|rel| join_utf8(rel))
        .collect::<Result<Vec<_>, String>>()?;
    manifest.l1_sstables = plan
        .l1_rels
        .iter()
        .map(|rel| join_utf8(rel))
        .collect::<Result<Vec<_>, String>>()?;
    manifest.wal_path = wal_path_override;

    let manifest_path_str = staged_manifest_path
        .to_str()
        .ok_or_else(|| "Restore manifest path is not valid UTF-8".to_string())?;
    manifest
        .save(manifest_path_str)
        .map_err(|e| format!("Rewrite restored manifest: {e}"))
}

#[cfg(unix)]
mod unix_fd_promote {
    use rustix::fd::{AsFd, BorrowedFd, OwnedFd};
    use rustix::fs::{
        AtFlags, CWD, FileType, Mode, OFlags, fsync, linkat, mkdirat, openat, renameat, statat,
        unlinkat,
    };
    use rustix::io::Errno;
    use std::ffi::OsStr;
    use std::path::{Component, Path};

    pub(super) enum DirHandle<'a> {
        Borrowed(BorrowedFd<'a>),
        Owned(OwnedFd),
    }

    impl DirHandle<'_> {
        pub(super) fn as_fd(&self) -> BorrowedFd<'_> {
            match self {
                Self::Borrowed(fd) => *fd,
                Self::Owned(fd) => fd.as_fd(),
            }
        }
    }

    pub(super) fn open_root_dir_nofollow(path: &Path, label: &str) -> Result<OwnedFd, String> {
        openat(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| format!("Open {label} '{}': {e}", path.display()))
    }

    pub(super) fn open_child_dir_nofollow(
        parent: BorrowedFd<'_>,
        name: &OsStr,
        label: &str,
    ) -> Result<OwnedFd, String> {
        openat(
            parent,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| format!("Open {label} '{}': {e}", Path::new(name).display()))
    }

    fn open_existing_dir_rel<'a>(
        root: BorrowedFd<'a>,
        rel: &Path,
        label: &str,
    ) -> Result<DirHandle<'a>, String> {
        let mut current = DirHandle::Borrowed(root);
        for component in rel.components() {
            match component {
                Component::CurDir => {}
                Component::Normal(part) => {
                    let next = openat(
                        current.as_fd(),
                        part,
                        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                        Mode::empty(),
                    )
                    .map_err(|e| format!("Open {label} '{}': {e}", rel.display()))?;
                    current = DirHandle::Owned(next);
                }
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(format!("Unsafe relative {label} path: {}", rel.display()));
                }
            }
        }
        Ok(current)
    }

    /// Walks `rel` relative to `root` component-by-component using
    /// `openat(O_DIRECTORY | O_NOFOLLOW)` and `mkdirat`, returning the leaf
    /// directory fd and every intermediate traversed fd so callers can perform
    /// descriptor-relative `renameat` and `fsync` without path re-resolution.
    pub(super) fn ensure_dir_rel_and_collect_sync_fds<'a>(
        root: BorrowedFd<'a>,
        rel: &Path,
    ) -> Result<(DirHandle<'a>, Vec<OwnedFd>), String> {
        let mut current = DirHandle::Borrowed(root);
        let mut traversed: Vec<OwnedFd> = Vec::new();
        let dir_mode = Mode::RUSR
            | Mode::WUSR
            | Mode::XUSR
            | Mode::RGRP
            | Mode::XGRP
            | Mode::ROTH
            | Mode::XOTH;
        for component in rel.components() {
            match component {
                Component::CurDir => {}
                Component::Normal(part) => {
                    let next = match openat(
                        current.as_fd(),
                        part,
                        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                        Mode::empty(),
                    ) {
                        Ok(fd) => fd,
                        Err(Errno::NOENT) => {
                            match mkdirat(current.as_fd(), part, dir_mode) {
                                Ok(()) | Err(Errno::EXIST) => {}
                                Err(e) => {
                                    return Err(format!(
                                        "Create restore directory '{}': {e}",
                                        rel.display()
                                    ));
                                }
                            }
                            openat(
                                current.as_fd(),
                                part,
                                OFlags::RDONLY
                                    | OFlags::DIRECTORY
                                    | OFlags::NOFOLLOW
                                    | OFlags::CLOEXEC,
                                Mode::empty(),
                            )
                            .map_err(|e| match e {
                                Errno::LOOP | Errno::NOTDIR => format!(
                                    "Restore target path component is a symlink or not a directory: {}",
                                    rel.display()
                                ),
                                other => format!(
                                    "Open created restore directory '{}': {other}",
                                    rel.display()
                                ),
                            })?
                        }
                        Err(Errno::LOOP | Errno::NOTDIR) => {
                            return Err(format!(
                                "Restore target path component is a symlink or not a directory: {}",
                                rel.display()
                            ));
                        }
                        Err(e) => {
                            return Err(format!(
                                "Inspect restore directory '{}': {e}",
                                rel.display()
                            ));
                        }
                    };
                    if let DirHandle::Owned(prev) = current {
                        traversed.push(prev);
                    }
                    current = DirHandle::Owned(next);
                }
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(format!(
                        "Unsafe relative restore target path: {}",
                        rel.display()
                    ));
                }
            }
        }
        Ok((current, traversed))
    }

    pub(super) fn ensure_dir_rel_synced(root: BorrowedFd<'_>, rel: &Path) -> Result<(), String> {
        let (leaf, traversed) = ensure_dir_rel_and_collect_sync_fds(root, rel)?;
        fsync(leaf.as_fd())
            .map_err(|e| format!("Sync restore directory '{}': {e}", rel.display()))?;
        for fd in traversed.iter().rev() {
            fsync(fd.as_fd()).map_err(|e| format!("Sync restore parent directory: {e}"))?;
        }
        Ok(())
    }

    fn reject_symlink_or_dir_leaf(
        parent: BorrowedFd<'_>,
        leaf: &OsStr,
        display_rel: &Path,
    ) -> Result<(), String> {
        match statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                let ft = FileType::from_raw_mode(stat.st_mode);
                if ft == FileType::Symlink {
                    return Err(format!(
                        "Restore target file path is a symlink: {}",
                        display_rel.display()
                    ));
                }
                if ft == FileType::Directory {
                    return Err(format!(
                        "Restore target file path is a directory: {}",
                        display_rel.display()
                    ));
                }
                Ok(())
            }
            Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(format!(
                "Inspect restore target '{}': {e}",
                display_rel.display()
            )),
        }
    }

    fn reject_existing_leaf(
        parent: BorrowedFd<'_>,
        leaf: &OsStr,
        display_rel: &Path,
    ) -> Result<(), String> {
        match statat(parent, leaf, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                let ft = FileType::from_raw_mode(stat.st_mode);
                if ft == FileType::Symlink {
                    return Err(format!(
                        "Restore target file path is a symlink: {}",
                        display_rel.display()
                    ));
                }
                if ft == FileType::Directory {
                    return Err(format!(
                        "Restore target file path is a directory: {}",
                        display_rel.display()
                    ));
                }
                Err(format!(
                    "Restore target file already exists: {}",
                    display_rel.display()
                ))
            }
            Err(Errno::NOENT) => Ok(()),
            Err(e) => Err(format!(
                "Inspect restore target '{}': {e}",
                display_rel.display()
            )),
        }
    }

    fn link_no_replace_and_unlink(
        src_parent: BorrowedFd<'_>,
        src_leaf: &OsStr,
        dst_parent: BorrowedFd<'_>,
        dst_leaf: &OsStr,
        label: &str,
    ) -> Result<(), String> {
        linkat(src_parent, src_leaf, dst_parent, dst_leaf, AtFlags::empty()).map_err(|e| {
            if e == Errno::EXIST {
                format!("Restore target file already exists while promoting {label}")
            } else {
                format!("Promote {label}: {e}")
            }
        })?;
        // Once `linkat` succeeds, the destination entry is live on disk.
        // Removing the staging link is best-effort (and `TempDirCleanup` also
        // removes the staging/scratch directory) so a transient unlink failure
        // cannot trigger rollback of an already-published `manifest.json`.
        let _ = unlinkat(src_parent, src_leaf, AtFlags::empty());
        Ok(())
    }

    pub(super) fn promote_file_rel(
        staging_root: BorrowedFd<'_>,
        target_root: BorrowedFd<'_>,
        rel: &Path,
    ) -> Result<(), String> {
        let leaf = rel
            .file_name()
            .ok_or_else(|| format!("Restore file path has no file name: {}", rel.display()))?;
        let parent_rel = rel.parent().unwrap_or_else(|| Path::new(""));
        let src_parent = open_existing_dir_rel(staging_root, parent_rel, "staged directory")?;
        let (dst_parent, traversed) = ensure_dir_rel_and_collect_sync_fds(target_root, parent_rel)?;
        reject_existing_leaf(dst_parent.as_fd(), leaf, rel)?;
        let label = format!("restored file {}", rel.display());
        link_no_replace_and_unlink(src_parent.as_fd(), leaf, dst_parent.as_fd(), leaf, &label)?;
        if let Err(e) = fsync(dst_parent.as_fd()) {
            let _ = unlinkat(dst_parent.as_fd(), leaf, AtFlags::empty());
            return Err(format!(
                "Sync restored directory for {}: {e}",
                rel.display()
            ));
        }
        for fd in traversed.iter().rev() {
            if let Err(e) = fsync(fd.as_fd()) {
                let _ = unlinkat(dst_parent.as_fd(), leaf, AtFlags::empty());
                return Err(format!("Sync restored parent directory: {e}"));
            }
        }
        Ok(())
    }

    pub(super) fn promote_rel_to_named_child(
        staging_root: BorrowedFd<'_>,
        src_rel: &Path,
        dst_dir: BorrowedFd<'_>,
        dst_name: &OsStr,
        label: &str,
    ) -> Result<(), String> {
        let src_leaf = src_rel.file_name().ok_or_else(|| {
            format!(
                "Restore source path has no file name: {}",
                src_rel.display()
            )
        })?;
        let src_parent_rel = src_rel.parent().unwrap_or_else(|| Path::new(""));
        let src_parent = open_existing_dir_rel(staging_root, src_parent_rel, "staged directory")?;
        reject_existing_leaf(dst_dir, dst_name, Path::new(dst_name))?;
        link_no_replace_and_unlink(src_parent.as_fd(), src_leaf, dst_dir, dst_name, label)
    }

    pub(super) fn promote_named_file(
        src_dir: BorrowedFd<'_>,
        src_name: &OsStr,
        dst_dir: BorrowedFd<'_>,
        dst_name: &OsStr,
        label: &str,
        allow_overwrite: bool,
    ) -> Result<(), String> {
        if allow_overwrite {
            reject_symlink_or_dir_leaf(dst_dir, dst_name, Path::new(dst_name))?;
            renameat(src_dir, src_name, dst_dir, dst_name)
                .map_err(|e| format!("Promote {label}: {e}"))?;
            Ok(())
        } else {
            reject_existing_leaf(dst_dir, dst_name, Path::new(dst_name))?;
            link_no_replace_and_unlink(src_dir, src_name, dst_dir, dst_name, label)
        }
    }

    pub(super) fn unlink_regular_file_rel_fd(root_fd: BorrowedFd<'_>, rel: &Path) {
        let Some(leaf) = rel.file_name() else {
            return;
        };
        let parent_rel = rel.parent().unwrap_or_else(|| Path::new(""));
        let Ok(parent_fd) = open_existing_dir_rel(root_fd, parent_rel, "unlink dir") else {
            return;
        };
        if let Ok(stat) = statat(parent_fd.as_fd(), leaf, AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
        {
            let _ = unlinkat(parent_fd.as_fd(), leaf, AtFlags::empty());
            let _ = fsync(parent_fd.as_fd());
        }
    }

    pub(super) fn unlink_regular_file_rel(root_path: &Path, rel: &Path) {
        let Ok(root_fd) = open_root_dir_nofollow(root_path, "restore root rollback") else {
            return;
        };
        unlink_regular_file_rel_fd(root_fd.as_fd(), rel);
    }

    pub(super) fn rmdir_rel_fd(root_fd: BorrowedFd<'_>, rel: &Path) {
        let Some(leaf) = rel.file_name() else {
            return;
        };
        let parent_rel = rel.parent().unwrap_or_else(|| Path::new(""));
        let Ok(parent_fd) = open_existing_dir_rel(root_fd, parent_rel, "rmdir parent") else {
            return;
        };
        if let Ok(stat) = statat(parent_fd.as_fd(), leaf, AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(stat.st_mode) == FileType::Directory
        {
            let _ = unlinkat(parent_fd.as_fd(), leaf, AtFlags::REMOVEDIR);
            let _ = fsync(parent_fd.as_fd());
        }
    }

    pub(super) fn sync_dir_fd(fd: BorrowedFd<'_>, label: &str) -> Result<(), String> {
        fsync(fd).map_err(|e| format!("Sync {label}: {e}"))
    }
}

fn reject_reserved_promotion_paths(
    extracted_dirs: &[PathBuf],
    extracted_files: &HashMap<PathBuf, PathBuf>,
) -> Result<(), String> {
    for rel_dir in extracted_dirs {
        if is_reserved_lock_path(rel_dir) {
            return Err(format!(
                "Backup archive cannot promote reserved database lock path: {}",
                rel_dir.display()
            ));
        }
        if is_reserved_ledger_path(rel_dir) {
            return Err(format!(
                "Backup archive cannot promote reserved restore ledger path: {}",
                rel_dir.display()
            ));
        }
        if is_reserved_dir_sync_marker_path(rel_dir) {
            return Err(format!(
                "Backup archive cannot promote reserved directory sync marker path: {}",
                rel_dir.display()
            ));
        }
    }
    for rel in extracted_files.values() {
        if is_reserved_lock_path(rel) {
            return Err(format!(
                "Backup archive cannot promote reserved database lock path: {}",
                rel.display()
            ));
        }
        if is_reserved_ledger_path(rel) {
            return Err(format!(
                "Backup archive cannot promote reserved restore ledger path: {}",
                rel.display()
            ));
        }
        if is_reserved_dir_sync_marker_path(rel) {
            return Err(format!(
                "Backup archive cannot promote reserved directory sync marker path: {}",
                rel.display()
            ));
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn promote_file_no_overwrite_non_unix(src: &Path, dst: &Path, label: &str) -> Result<(), String> {
    match std::fs::symlink_metadata(dst) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "Restore target file path is a symlink: {}",
                    dst.display()
                ));
            }
            if meta.is_dir() {
                return Err(format!(
                    "Restore target file path is a directory: {}",
                    dst.display()
                ));
            }
            return Err(format!(
                "Restore target file already exists: {}",
                dst.display()
            ));
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!("Inspect restore target {}: {err}", dst.display()));
        }
    }
    match std::fs::hard_link(src, dst) {
        Ok(()) => {
            // Once `hard_link` succeeds, the destination file is live on disk.
            // Removing the staging copy is best-effort (and `TempDirCleanup`
            // removes the staging/scratch directory) so a transient sharing
            // violation on Windows cannot trigger rollback of a published manifest.
            let _ = std::fs::remove_file(src);
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Err(format!(
            "Restore target file already exists: {}",
            dst.display()
        )),
        Err(err) if err.kind() == std::io::ErrorKind::Unsupported => {
            std::fs::rename(src, dst).map_err(|e| format!("Promote {label}: {e}"))
        }
        Err(err) => Err(format!("Promote {label}: {err}")),
    }
}

#[cfg(not(unix))]
fn promote_directory_and_files(
    staging_root: &Path,
    target_root: &Path,
    extracted_dirs: &[PathBuf],
    data_files: &[&PathBuf],
    dirs_to_sync: &mut HashSet<PathBuf>,
    mut rollback_guard: Option<&mut NonOverwriteRollbackGuard>,
) -> Result<(), String> {
    for rel_dir in extracted_dirs {
        let created = create_contained_dir_checked(target_root, rel_dir, dirs_to_sync)?;
        dirs_to_sync.insert(created);
    }
    for rel in data_files {
        if let Some(parent_rel) = rel.parent()
            && !parent_rel.as_os_str().is_empty()
        {
            let parent_dir = create_contained_dir_checked(target_root, parent_rel, dirs_to_sync)?;
            dirs_to_sync.insert(parent_dir);
        }
        let dst = target_root.join(rel);
        let src = staging_root.join(rel);
        let label = format!("restored file {}", rel.display());
        promote_file_no_overwrite_non_unix(&src, &dst, &label)?;
        if let Some(ref mut guard) = rollback_guard {
            guard.record((*rel).clone());
        }
    }
    Ok(())
}

fn promote_staged_restore(
    staging_root: &Path,
    restore_root: &Path,
    created_root_sync_dirs: &[PathBuf],
    extracted_dirs: &[PathBuf],
    extracted_files: &HashMap<PathBuf, PathBuf>,
    manifest_plan: &StagedManifestPlan,
) -> Result<(), String> {
    let manifest_rel = &manifest_plan.manifest_rel;
    let live_manifest = restore_root.join(manifest_rel);
    let live_manifest_str = live_manifest
        .to_str()
        .ok_or_else(|| "Restore target manifest path is not valid UTF-8".to_string())?;
    // Acquire the exclusive database lock before modifying `restore_root` so
    // restore can never overwrite files underneath an actively open `OmniKV`.
    let _restore_lock =
        crate::storage::core::DatabaseLock::acquire(live_manifest_str).map_err(|e| {
            format!(
                "Cannot lock restore directory {}: {e}",
                restore_root.display()
            )
        })?;

    reject_reserved_promotion_paths(extracted_dirs, extracted_files)?;

    let mut dirs_to_sync: HashSet<PathBuf> = HashSet::new();
    dirs_to_sync.insert(restore_root.to_path_buf());
    for dir in created_root_sync_dirs {
        let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
        dirs_to_sync.insert(canonical);
    }

    let overwriting_existing_manifest = match std::fs::symlink_metadata(&live_manifest) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "Restore target manifest path is a symlink: {}",
                    live_manifest.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "Restore target manifest path is not a regular file: {}",
                    live_manifest.display()
                ));
            }
            true
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => {
            return Err(format!(
                "Inspect restore target manifest {}: {err}",
                live_manifest.display()
            ));
        }
    };
    let old_manifest = if overwriting_existing_manifest {
        Some(Manifest::load(live_manifest_str).map_err(|error| {
            format!("Cannot determine the target manifest version: {error}. Restore into a fresh directory.")
        })?)
    } else {
        None
    };

    // Write the rebased manifest inside an isolated same-filesystem scratch
    // directory so `Manifest::save` can never collide with any staged archive
    // entry (e.g., an archive whose heap or SSTable is named `manifest.json.tmp`).
    let manifest_scratch_dir = create_unique_staging_dir(restore_root)?;
    let _manifest_scratch_cleanup = TempDirCleanup::new(manifest_scratch_dir.clone());
    let staged_manifest = manifest_scratch_dir.join(MANIFEST_ENTRY);
    let manifest_key = extracted_path_key(manifest_rel);
    let wal_key = extracted_path_key(Path::new(WAL_ENTRY));
    let mut data_files: Vec<&PathBuf> = extracted_files
        .iter()
        .filter_map(|(key, rel)| (*key != manifest_key).then_some(rel))
        .collect();
    data_files.sort();

    // Open root directory handles on Unix up front so every directory check,
    // file rename, WAL promotion, and manifest publication stays descriptor-
    // relative (`openat(O_NOFOLLOW | O_DIRECTORY)` + `renameat` + `fsync`).
    #[cfg(unix)]
    let (restore_root_fd, staging_root_fd, manifest_scratch_fd) = (
        unix_fd_promote::open_root_dir_nofollow(restore_root, "restore root directory")?,
        unix_fd_promote::open_root_dir_nofollow(staging_root, "restore staging directory")?,
        unix_fd_promote::open_root_dir_nofollow(
            &manifest_scratch_dir,
            "restore manifest scratch directory",
        )?,
    );

    // When overwriting an existing closed database, promote every replacement
    // data file into a fresh non-conflicting generation directory and place
    // the replacement WAL under a non-conflicting filename in `restore_root`
    // referenced via `manifest.wal_path`. The previous `manifest.json`, data
    // files, and WAL remain 100% untouched and openable until the single
    // atomic manifest rename publishes the new generation.
    let mut overwrite_guard: Option<OverwriteRollbackGuard> = None;
    let mut non_overwrite_guard: Option<NonOverwriteRollbackGuard> = None;
    let mut empty_wal_guard: Option<FileRollbackGuard> = None;
    let active_gen_paths: Option<(
        PathBuf,
        PathBuf,
        crate::storage::core::RestoreGenerationRecord,
    )> = if overwriting_existing_manifest {
        let (gen_dir, gen_wal_path, gen_record) = allocate_recorded_generation_paths(restore_root)?;
        dirs_to_sync.insert(gen_dir.clone());
        let gen_wal_str = gen_wal_path
            .to_str()
            .ok_or_else(|| "Restore generation WAL path is not valid UTF-8".to_string())?
            .to_string();
        let guard = OverwriteRollbackGuard::new(
            restore_root.to_path_buf(),
            gen_dir.clone(),
            gen_wal_path.clone(),
            gen_record.clone(),
        );
        overwrite_guard = Some(guard);

        write_rebased_staged_manifest(
            &staged_manifest,
            manifest_plan,
            &gen_dir,
            Some(gen_wal_str),
            old_manifest.as_ref(),
        )?;

        let mut promoted_wal = false;
        let mut gen_files: Vec<&PathBuf> = Vec::with_capacity(data_files.len());
        for rel in &data_files {
            if extracted_path_key(rel) == wal_key {
                #[cfg(unix)]
                {
                    use rustix::fd::AsFd;
                    unix_fd_promote::promote_rel_to_named_child(
                        staging_root_fd.as_fd(),
                        rel,
                        restore_root_fd.as_fd(),
                        std::ffi::OsStr::new(&gen_record.wal_name),
                        "restored WAL",
                    )?;
                }
                #[cfg(not(unix))]
                {
                    let src = staging_root.join(rel);
                    let label = format!("restored WAL {}", rel.display());
                    promote_file_no_overwrite_non_unix(&src, &gen_wal_path, &label)?;
                }
                dirs_to_sync.insert(restore_root.to_path_buf());
                promoted_wal = true;
                continue;
            }
            gen_files.push(rel);
        }

        #[cfg(unix)]
        {
            use rustix::fd::AsFd;
            let gen_dir_fd = unix_fd_promote::open_child_dir_nofollow(
                restore_root_fd.as_fd(),
                std::ffi::OsStr::new(&gen_record.dir_name),
                "restore generation directory",
            )?;
            for rel_dir in extracted_dirs {
                unix_fd_promote::ensure_dir_rel_synced(gen_dir_fd.as_fd(), rel_dir)?;
            }
            for rel in &gen_files {
                unix_fd_promote::promote_file_rel(
                    staging_root_fd.as_fd(),
                    gen_dir_fd.as_fd(),
                    rel,
                )?;
            }
            unix_fd_promote::sync_dir_fd(gen_dir_fd.as_fd(), "restore generation directory")?;
        }
        #[cfg(not(unix))]
        promote_directory_and_files(
            staging_root,
            &gen_dir,
            extracted_dirs,
            &gen_files,
            &mut dirs_to_sync,
            None,
        )?;

        if !promoted_wal {
            // For WAL-less overwrites, create and sync an empty generation WAL
            // file BEFORE publishing the manifest so `OmniKV::open` can require
            // every manifest-bound WAL to exist and fail closed if a committed
            // generation WAL is later deleted.
            create_empty_wal_file(&gen_wal_path).map_err(|e| {
                format!(
                    "Create and sync empty generation WAL {}: {e}",
                    gen_wal_path.display()
                )
            })?;
            dirs_to_sync.insert(restore_root.to_path_buf());
        }
        Some((gen_dir, gen_wal_path, gen_record))
    } else {
        // Pre-flight every target directory and file path for symlinks or
        // type conflicts BEFORE creating directories or promoting any file.
        for rel_dir in extracted_dirs {
            if is_reserved_top_level_component(rel_dir, WAL_ENTRY) {
                return Err(format!(
                    "Backup archive cannot promote directory at reserved WAL path: {}",
                    rel_dir.display()
                ));
            }
            precheck_contained_target_path(restore_root, rel_dir, true)?;
        }
        for rel in &data_files {
            precheck_contained_target_path(restore_root, rel, false)?;
        }

        // Always bind the restored manifest to the actual WAL restored from the
        // archive or to a newly created, synced empty WAL so `OmniKV::open`
        // cannot replay an unrelated custom WAL or ignore an archived WAL.
        let bound_wal_path =
            if let Some(wal_rel) = extracted_files_get(extracted_files, Path::new(WAL_ENTRY)) {
                restore_root.join(wal_rel)
            } else {
                let empty_wal = create_non_overwrite_empty_wal(restore_root, extracted_files)?;
                empty_wal_guard = Some(FileRollbackGuard::new(empty_wal.clone()));
                empty_wal
            };
        let bound_wal_str = bound_wal_path
            .to_str()
            .ok_or_else(|| "Restored WAL path is not valid UTF-8".to_string())?
            .to_string();

        write_rebased_staged_manifest(
            &staged_manifest,
            manifest_plan,
            restore_root,
            Some(bound_wal_str),
            None,
        )?;

        let mut promoted_guard = NonOverwriteRollbackGuard::new(restore_root.to_path_buf());
        #[cfg(unix)]
        {
            use rustix::fd::AsFd;
            for rel_dir in extracted_dirs {
                unix_fd_promote::ensure_dir_rel_synced(restore_root_fd.as_fd(), rel_dir)?;
            }
            for rel in &data_files {
                unix_fd_promote::promote_file_rel(
                    staging_root_fd.as_fd(),
                    restore_root_fd.as_fd(),
                    rel,
                )?;
                promoted_guard.record((*rel).clone());
            }
        }
        #[cfg(not(unix))]
        promote_directory_and_files(
            staging_root,
            restore_root,
            extracted_dirs,
            &data_files,
            &mut dirs_to_sync,
            Some(&mut promoted_guard),
        )?;
        non_overwrite_guard = Some(promoted_guard);
        None
    };

    // Sync deepest directories first, then parent directories up through
    // `restore_root` and any newly created ancestors, BEFORE publishing
    // `manifest.json`.
    let mut sorted_dirs: Vec<PathBuf> = dirs_to_sync.into_iter().collect();
    sorted_dirs.sort_by(|a, b| {
        b.components()
            .count()
            .cmp(&a.components().count())
            .then_with(|| a.cmp(b))
    });
    for dir in &sorted_dirs {
        crate::storage::core::sync_dir_path(dir)
            .map_err(|e| format!("Sync restored directory {}: {e}", dir.display()))?;
    }
    #[cfg(unix)]
    {
        use rustix::fd::AsFd;
        unix_fd_promote::sync_dir_fd(restore_root_fd.as_fd(), "restore root directory")?;
    }
    if !overwriting_existing_manifest || !created_root_sync_dirs.is_empty() {
        crate::storage::core::sync_dir_and_ancestors_until_durable(
            restore_root,
            created_root_sync_dirs,
        )
        .map_err(|e| {
            format!(
                "Sync restore root ancestor chain {}: {e}",
                restore_root.display()
            )
        })?;
    }

    crate::failpoints::maybe_fail("backup::restore_before_manifest_promote")
        .map_err(|e| format!("Restore failure point before manifest promote: {e}"))?;

    #[cfg(unix)]
    {
        use rustix::fd::AsFd;
        let manifest_leaf = manifest_rel.file_name().ok_or_else(|| {
            format!(
                "Restore manifest path has no file name: {}",
                manifest_rel.display()
            )
        })?;
        unix_fd_promote::promote_named_file(
            manifest_scratch_fd.as_fd(),
            std::ffi::OsStr::new(MANIFEST_ENTRY),
            restore_root_fd.as_fd(),
            manifest_leaf,
            "restored manifest",
            overwriting_existing_manifest,
        )?;
    }
    #[cfg(not(unix))]
    {
        if overwriting_existing_manifest {
            if let Ok(meta) = std::fs::symlink_metadata(&live_manifest)
                && meta.file_type().is_symlink()
            {
                return Err(format!(
                    "Restore target manifest path is a symlink: {}",
                    live_manifest.display()
                ));
            }
            std::fs::rename(&staged_manifest, &live_manifest).map_err(|e| {
                format!("Promote restored manifest {}: {e}", manifest_rel.display())
            })?;
        } else {
            let label = format!("restored manifest {}", manifest_rel.display());
            promote_file_no_overwrite_non_unix(&staged_manifest, &live_manifest, &label)?;
        }
    }

    if let Some(mut guard) = overwrite_guard {
        guard.disarm();
    }
    if let Some(mut guard) = non_overwrite_guard {
        guard.disarm();
    }
    if let Some(mut guard) = empty_wal_guard {
        guard.disarm();
    }
    #[cfg(unix)]
    {
        use rustix::fd::AsFd;
        unix_fd_promote::sync_dir_fd(
            restore_root_fd.as_fd(),
            "restore root after manifest promote",
        )?;
    }
    #[cfg(not(unix))]
    crate::storage::core::sync_dir_path(restore_root)
        .map_err(|e| format!("Sync restore root after manifest promote: {e}"))?;

    if let Some((ref active_gen_dir, ref active_gen_wal, ref active_gen_record)) = active_gen_paths
    {
        #[cfg(unix)]
        {
            use rustix::fd::AsFd;
            retire_previous_generation(
                restore_root,
                restore_root_fd.as_fd(),
                &live_manifest,
                active_gen_dir,
                active_gen_wal,
                old_manifest.as_ref(),
            );
        }
        #[cfg(not(unix))]
        retire_previous_generation(
            restore_root,
            &live_manifest,
            active_gen_dir,
            active_gen_wal,
            old_manifest.as_ref(),
        );
        prune_retired_restore_generations(restore_root, active_gen_record);
    }

    Ok(())
}

/// Best-effort cleanup of the previous database generation strictly AFTER the
/// replacement `manifest.json` has been atomically published and fsynced.
fn retire_previous_generation(
    restore_root: &Path,
    #[cfg(unix)] restore_root_fd: rustix::fd::BorrowedFd<'_>,
    live_manifest: &Path,
    active_gen_dir: &Path,
    active_gen_wal: &Path,
    old_manifest: Option<&Manifest>,
) {
    let lock_path = restore_root.join(LOCK_ENTRY);
    let ledger_path = restore_root.join(crate::storage::core::RESTORE_GENERATIONS_LEDGER);
    let canonical_manifest =
        std::fs::canonicalize(live_manifest).unwrap_or_else(|_| live_manifest.to_path_buf());
    let canonical_lock = std::fs::canonicalize(&lock_path).unwrap_or_else(|_| lock_path.clone());
    let canonical_ledger =
        std::fs::canonicalize(&ledger_path).unwrap_or_else(|_| ledger_path.clone());
    let canonical_active_wal =
        std::fs::canonicalize(active_gen_wal).unwrap_or_else(|_| active_gen_wal.to_path_buf());

    let mut candidate_files: Vec<PathBuf> = Vec::new();
    let mut candidate_dirs: HashSet<PathBuf> = HashSet::new();

    if let Some(old) = old_manifest {
        // Resolve every path recorded in `old_manifest` identically to
        // `OmniKV::recover_storage_roots` (relative paths resolve against the
        // process working directory, NOT relative to `restore_root`), then
        // enforce canonical containment inside `restore_root` below.
        let resolve_old = |path_str: &str| PathBuf::from(path_str);
        let mut add_table = |path_str: &str| {
            candidate_files.push(resolve_old(path_str));
            candidate_files.push(resolve_old(&bloom_path_for_base(path_str)));
        };
        add_table(&old.base_path);
        for sst in &old.sstables {
            add_table(sst);
        }
        for sst in &old.l1_sstables {
            add_table(sst);
        }
        candidate_files.push(resolve_old(&old.heap_path));
        if let Some(ref old_wal) = old.wal_path {
            candidate_files.push(resolve_old(old_wal));
        }
        let resolved_base = resolve_old(&old.base_path);
        if let Some(base_parent) = resolved_base.parent()
            && base_parent
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with(RESTORE_GEN_DIR_PREFIX))
        {
            candidate_files.push(base_parent.join(METADATA_ENTRY));
        }
    }
    // Do NOT guess and delete an unbound top-level `wal.bin` when
    // `old_manifest` has `wal_path: None` (or failed to parse): an unbound v1
    // database may have used a caller-supplied custom WAL path while
    // `restore_root/wal.bin` holds an unrelated regular file. Because the newly
    // published v2 manifest always binds its own generation WAL, leaving an
    // unowned `wal.bin` untouched preserves user data without contaminating
    // recovery.

    for path in candidate_files {
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        let Ok(canonical) = std::fs::canonicalize(&path) else {
            continue;
        };
        if !canonical.starts_with(restore_root)
            || canonical.starts_with(active_gen_dir)
            || canonical == canonical_manifest
            || canonical == canonical_lock
            || canonical == canonical_ledger
            || canonical == canonical_active_wal
        {
            continue;
        }
        #[cfg(unix)]
        if let Ok(rel) = canonical.strip_prefix(restore_root) {
            unix_fd_promote::unlink_regular_file_rel_fd(restore_root_fd, rel);
        }
        #[cfg(not(unix))]
        let _ = std::fs::remove_file(&canonical);
        let mut dir = canonical.parent();
        while let Some(parent) = dir {
            if parent == restore_root || !parent.starts_with(restore_root) {
                break;
            }
            if parent != active_gen_dir && !parent.starts_with(active_gen_dir) {
                candidate_dirs.insert(parent.to_path_buf());
            }
            dir = parent.parent();
        }
    }

    let mut dirs_to_prune: Vec<PathBuf> = candidate_dirs.into_iter().collect();
    dirs_to_prune.sort_by(|a, b| {
        b.components()
            .count()
            .cmp(&a.components().count())
            .then_with(|| a.cmp(b))
    });
    for dir in dirs_to_prune {
        // `unlinkat(REMOVEDIR)` / `remove_dir` succeeds only when empty, never
        // removing unrelated files.
        #[cfg(unix)]
        if let Ok(rel_dir) = dir.strip_prefix(restore_root) {
            unix_fd_promote::rmdir_rel_fd(restore_root_fd, rel_dir);
        }
        #[cfg(not(unix))]
        let _ = std::fs::remove_dir(&dir);
    }
    #[cfg(unix)]
    let _ = unix_fd_promote::sync_dir_fd(restore_root_fd, "restore root after retirement");
    #[cfg(not(unix))]
    let _ = crate::storage::core::sync_dir_path(restore_root);
}

fn extracted_path_key(relative: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let mut normalized = PathBuf::new();
        for component in relative.components() {
            if let Component::Normal(part) = component {
                if let Some(s) = part.to_str() {
                    normalized.push(s.to_ascii_lowercase());
                } else {
                    normalized.push(part);
                }
            }
        }
        normalized
    }
    #[cfg(not(windows))]
    {
        relative.to_path_buf()
    }
}

fn extracted_files_get<'a>(
    extracted_files: &'a HashMap<PathBuf, PathBuf>,
    relative: &Path,
) -> Option<&'a PathBuf> {
    extracted_files.get(&extracted_path_key(relative))
}

fn extracted_files_contains(extracted_files: &HashMap<PathBuf, PathBuf>, relative: &Path) -> bool {
    extracted_files.contains_key(&extracted_path_key(relative))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackupArchiveGeneration {
    ModernV2,
    VerifiedPreV2 { base_bloom_verified: bool },
    MetadataMissing,
}

fn append_existing_file<W: Write>(
    tar: &mut Builder<W>,
    source_path: &Path,
    archive_path: &str,
    metadata: &mut BackupMetadata,
) -> Result<(), String> {
    let bytes = std::fs::read(source_path)
        .map_err(|e| format!("Read backup source {}: {e}", source_path.display()))?;
    append_bytes(tar, archive_path, &bytes, metadata)
}

fn append_bytes<W: Write>(
    tar: &mut Builder<W>,
    archive_path: &str,
    bytes: &[u8],
    metadata: &mut BackupMetadata,
) -> Result<(), String> {
    validate_archive_path(Path::new(archive_path))?;

    let mut header = Header::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o600);
    header.set_mtime(unix_timestamp_secs());
    header.set_cksum();

    tar.append_data(&mut header, archive_path, Cursor::new(bytes))
        .map_err(|e| format!("Append {archive_path} to backup: {e}"))?;

    metadata.files.push(BackupFileMetadata {
        path: archive_path.to_string(),
        bytes: bytes.len() as u64,
        crc32: crc32(bytes),
    });

    Ok(())
}

fn verify_restored_metadata(
    restore_root: &Path,
    extracted_files: &HashMap<PathBuf, PathBuf>,
) -> Result<Option<BackupMetadata>, String> {
    let Some(metadata_rel) = extracted_files_get(extracted_files, Path::new(METADATA_ENTRY)) else {
        return Ok(None);
    };
    let metadata_key = extracted_path_key(Path::new(METADATA_ENTRY));

    let metadata_path = restore_root.join(metadata_rel);
    let metadata_bytes =
        std::fs::read(&metadata_path).map_err(|e| format!("Read backup metadata: {e}"))?;
    let metadata: BackupMetadata = serde_json::from_slice(&metadata_bytes)
        .map_err(|e| format!("Parse backup metadata: {e}"))?;

    if metadata.format_version != BACKUP_FORMAT_VERSION {
        return Err(format!(
            "Unsupported backup format version {}",
            metadata.format_version
        ));
    }

    let mut verified_keys = HashSet::new();
    for file in &metadata.files {
        let relative = validate_archive_path(Path::new(&file.path))?;
        let key = extracted_path_key(&relative);
        if key == metadata_key {
            continue;
        }
        let Some(extracted_rel) = extracted_files.get(&key) else {
            return Err(format!(
                "Restored archive is missing file {} declared in metadata",
                file.path
            ));
        };
        let restored_path = restore_root.join(extracted_rel);
        let (actual_bytes, actual_crc) = stream_file_len_and_crc32(&restored_path)
            .map_err(|e| format!("Read restored file {}: {e}", file.path))?;

        if actual_bytes != file.bytes {
            return Err(format!(
                "Restored file {} has {} bytes, expected {}",
                file.path, actual_bytes, file.bytes
            ));
        }

        if actual_crc != file.crc32 {
            return Err(format!(
                "Restored file {} has crc32 {}, expected {}",
                file.path, actual_crc, file.crc32
            ));
        }
        verified_keys.insert(key);
    }

    for (key, rel) in extracted_files {
        if *key != metadata_key && !verified_keys.contains(key) {
            return Err(format!(
                "Restored archive contains unverified entry {} absent from metadata",
                rel.display()
            ));
        }
    }

    Ok(Some(metadata))
}

/// Counts bytes and computes IEEE CRC-32 in one bounded buffered pass so
/// restoring multi-gigabyte backups never loads `heap.bin` into a `Vec`.
fn stream_file_len_and_crc32(path: &Path) -> std::io::Result<(u64, u32)> {
    let mut file = File::open(path)?;
    let mut hasher = crc32fast::Hasher::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut total_bytes = 0u64;
    loop {
        let read = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        hasher.update(&buf[..read]);
        total_bytes = total_bytes.checked_add(read as u64).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "restored file size overflow",
            )
        })?;
    }
    Ok((total_bytes, hasher.finalize()))
}

fn validate_and_prepare_staged_manifest(
    staging_root: &Path,
    extracted_files: &HashMap<PathBuf, PathBuf>,
    archive_generation: BackupArchiveGeneration,
    allow_bloomless_legacy_zero_base: bool,
) -> Result<StagedManifestPlan, String> {
    let Some(manifest_rel) = extracted_files_get(extracted_files, Path::new(MANIFEST_ENTRY)) else {
        return Err(format!("Backup archive is missing {MANIFEST_ENTRY}"));
    };
    let manifest_path = staging_root.join(manifest_rel);
    let manifest_path_str = manifest_path
        .to_str()
        .ok_or_else(|| "Restore manifest path is not valid UTF-8".to_string())?;
    let manifest =
        Manifest::load(manifest_path_str).map_err(|e| format!("Load restored manifest: {e}"))?;

    let validate_extracted_rel = |stored_path: &str, label: &str| -> Result<PathBuf, String> {
        let rel = normalize_restored_relative_path(stored_path)?;
        if is_reserved_top_level_component(&rel, WAL_ENTRY) {
            return Err(format!(
                "Backup manifest {label} must not reference {WAL_ENTRY}: {}",
                rel.display()
            ));
        }
        if is_reserved_top_level_component(&rel, MANIFEST_ENTRY) {
            return Err(format!(
                "Backup manifest {label} must not reference {MANIFEST_ENTRY}: {}",
                rel.display()
            ));
        }
        if is_reserved_top_level_component(&rel, METADATA_ENTRY) {
            return Err(format!(
                "Backup manifest {label} must not reference {METADATA_ENTRY}: {}",
                rel.display()
            ));
        }
        if is_reserved_lock_path(&rel) {
            return Err(format!(
                "Backup manifest {label} must not reference reserved database lock path: {}",
                rel.display()
            ));
        }
        if is_reserved_ledger_path(&rel) {
            return Err(format!(
                "Backup manifest {label} must not reference reserved restore ledger path: {}",
                rel.display()
            ));
        }
        if is_reserved_dir_sync_marker_path(&rel) {
            return Err(format!(
                "Backup manifest {label} must not reference reserved directory sync marker path: {}",
                rel.display()
            ));
        }
        if !extracted_files_contains(extracted_files, &rel) {
            return Err(format!(
                "Backup archive is missing {label} referenced by manifest: {}",
                rel.display()
            ));
        }
        Ok(rel)
    };

    let heap_rel = validate_extracted_rel(&manifest.heap_path, "heap file")?;
    let base_rel = validate_extracted_rel(&manifest.base_path, "base SSTable")?;
    let l0_rels = manifest
        .sstables
        .iter()
        .map(|path| validate_extracted_rel(path, "L0 SSTable"))
        .collect::<Result<Vec<_>, String>>()?;
    let l1_rels = manifest
        .l1_sstables
        .iter()
        .map(|path| validate_extracted_rel(path, "L1 SSTable"))
        .collect::<Result<Vec<_>, String>>()?;

    maybe_upgrade_legacy_zero_base(
        staging_root,
        &base_rel,
        &manifest,
        extracted_files,
        archive_generation,
        allow_bloomless_legacy_zero_base,
    )?;

    Ok(StagedManifestPlan {
        manifest_rel: manifest_rel.clone(),
        template: manifest,
        heap_rel,
        base_rel,
        l0_rels,
        l1_rels,
    })
}

/// Upgrades a restored pre-v2 untouched 4096-byte zero placeholder `base.bin`
/// into a valid 24-byte `OMNIV2**` empty SSTable only when positive evidence
/// from the current archive confirms the archive is a legacy empty-base
/// placeholder.
///
/// Never upgrades:
/// - modern backups (`BackupArchiveGeneration::ModernV2`),
/// - backups with `wal_checkpoint_seq != 0`,
/// - bases that are not the canonical top-level `base.bin` extracted by the
///   current archive, or
/// - backups whose current-archive `base.bloom` records any key or is corrupt.
///
/// When `base.bloom` is absent from the current archive (or was not
/// authenticated by the current archive's `omnikv-backup.json`), upgrades only
/// if the manifest itself proves an empty database (`max_seq == 0`,
/// `read_seq_floor == 0`, and no L0/L1 tables) or the caller explicitly opted
/// in via [`restore_legacy_backup_allowing_zero_base`]. Otherwise leaves the
/// 4096-byte zero file untouched so `OmniKV::open` fails closed.
fn maybe_upgrade_legacy_zero_base(
    staging_root: &Path,
    base_rel: &Path,
    manifest: &Manifest,
    extracted_files: &HashMap<PathBuf, PathBuf>,
    archive_generation: BackupArchiveGeneration,
    allow_bloomless_legacy_zero_base: bool,
) -> Result<(), String> {
    if archive_generation == BackupArchiveGeneration::ModernV2 || manifest.wal_checkpoint_seq != 0 {
        return Ok(());
    }
    if !extracted_files_contains(extracted_files, Path::new(MANIFEST_ENTRY))
        || !extracted_files_contains(extracted_files, Path::new(BASE_ENTRY))
    {
        return Ok(());
    }
    let is_canonical_top_level_base = extracted_path_key(base_rel) == Path::new(BASE_ENTRY);
    if !is_canonical_top_level_base {
        return Ok(());
    }
    let staged_base_path = staging_root.join(base_rel);
    let manifest_proves_empty_db = manifest.max_seq == 0
        && manifest.read_seq_floor == 0
        && manifest.sstables.is_empty()
        && manifest.l1_sstables.is_empty();
    let extracted_bloom_rel = extracted_files_get(extracted_files, Path::new(BASE_BLOOM_ENTRY));
    let verified_pre_v2_bloom = extracted_bloom_rel.is_some()
        && matches!(
            archive_generation,
            BackupArchiveGeneration::VerifiedPreV2 {
                base_bloom_verified: true
            }
        );

    if let Some(bloom_rel) = extracted_bloom_rel {
        let bloom_path = staging_root.join(bloom_rel);
        let Some(bloom_path_str) = bloom_path.to_str() else {
            return Ok(());
        };
        match BloomFilter::load(bloom_path_str) {
            Ok(bloom) if !bloom.has_any_bit_set() => {
                // Only trust an empty `base.bloom` automatically when the
                // current archive extracted and CRC-verified `manifest.json`,
                // canonical top-level `base.bin`, and `base.bloom`. Leftover or
                // untracked `base.bloom` files cannot authorize conversion.
                if !verified_pre_v2_bloom
                    && !manifest_proves_empty_db
                    && !allow_bloomless_legacy_zero_base
                {
                    return Ok(());
                }
            }
            _ => return Ok(()),
        }
    } else if !manifest_proves_empty_db && !allow_bloomless_legacy_zero_base {
        return Ok(());
    }

    OmniKV::upgrade_legacy_zero_base_file(&staged_base_path)
        .map(|_| ())
        .map_err(|e| {
            format!(
                "Upgrade restored legacy empty base {}: {e}",
                staged_base_path.display()
            )
        })
}

fn normalize_restored_relative_path(stored_path: &str) -> Result<PathBuf, String> {
    let bytes = stored_path.as_bytes();
    let is_windows_abs = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/');
    let is_unix_abs = stored_path.starts_with('/');
    let path = Path::new(stored_path);

    if path.is_absolute() || is_unix_abs || is_windows_abs {
        let base_name = stored_path
            .rsplit(['/', '\\'])
            .find(|seg| !seg.is_empty())
            .ok_or_else(|| format!("Cannot rebase absolute restored path {stored_path}"))?;
        validate_archive_path(Path::new(base_name))
    } else {
        validate_archive_path(path)
    }
}

fn validate_archive_path(path: &Path) -> Result<PathBuf, String> {
    let mut safe = PathBuf::new();

    for component in path.components() {
        match component {
            Component::Normal(part) => safe.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!("Unsafe backup archive path: {}", path.display()));
            }
        }
    }

    if safe.as_os_str().is_empty() {
        return Err("Backup archive path cannot be empty".to_string());
    }

    Ok(safe)
}

fn resolve_source_path(manifest_dir: &Path, stored_path: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(stored_path);
    if path.exists() || path.is_absolute() {
        return Ok(path);
    }

    let relative_to_manifest = manifest_dir.join(stored_path);
    if relative_to_manifest.exists() {
        return Ok(relative_to_manifest);
    }

    Err(format!("Backup source path does not exist: {stored_path}"))
}

fn bloom_path_for_sstable(path: &str) -> String {
    bloom_path_for_base(path)
}

fn unix_timestamp_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

#[cfg(all(test, unix))]
mod unix_promote_tests {
    use super::*;
    use rustix::fd::AsFd;
    use std::os::unix::fs::symlink;

    #[test]
    fn unix_fd_promote_blocks_parent_symlink_swap_escape() {
        let root = tempfile::tempdir().expect("temp root");
        let staging = root.path().join("staging");
        let target = root.path().join("target");
        let outside = root.path().join("outside");
        std::fs::create_dir_all(staging.join("sub")).expect("create staging/sub");
        std::fs::create_dir_all(target.join("sub")).expect("create target/sub");
        std::fs::create_dir_all(&outside).expect("create outside");
        std::fs::write(staging.join("sub/a.bin"), b"payload-a").expect("write a");
        std::fs::write(staging.join("sub/b.bin"), b"payload-b").expect("write b");

        let staging_fd =
            unix_fd_promote::open_root_dir_nofollow(&staging, "staging").expect("open staging fd");
        let target_fd =
            unix_fd_promote::open_root_dir_nofollow(&target, "target").expect("open target fd");

        // 1. Capture verified directory fd for `target/sub`, then simulate an
        //    uncooperative local racer swapping `target/sub` for a symlink to `outside`.
        let (held_sub_fd, _) = unix_fd_promote::ensure_dir_rel_and_collect_sync_fds(
            target_fd.as_fd(),
            Path::new("sub"),
        )
        .expect("open target/sub fd");
        let displaced = root.path().join("displaced_sub");
        std::fs::rename(target.join("sub"), &displaced).expect("move genuine sub aside");
        symlink(&outside, target.join("sub")).expect("swap target/sub with outside symlink");

        // Descriptor-relative promotion against the held fd writes ONLY into the
        // original verified directory inode (`displaced`), NEVER into `outside`.
        let staging_sub_fd = unix_fd_promote::open_child_dir_nofollow(
            staging_fd.as_fd(),
            std::ffi::OsStr::new("sub"),
            "staging/sub",
        )
        .expect("open staging/sub");
        unix_fd_promote::promote_named_file(
            staging_sub_fd.as_fd(),
            std::ffi::OsStr::new("a.bin"),
            held_sub_fd.as_fd(),
            std::ffi::OsStr::new("a.bin"),
            "held-fd file",
            false,
        )
        .expect("linkat+unlinkat against held directory fd succeeds on original inode");
        assert!(
            !outside.join("a.bin").exists(),
            "held-fd linkat must never escape into swapped symlink target"
        );
        assert_eq!(
            std::fs::read(displaced.join("a.bin")).expect("read original inode file"),
            b"payload-a"
        );

        // 2. Subsequent promotion traversing `sub` through `target_fd` rejects
        //    the swapped symlink via `O_NOFOLLOW | O_DIRECTORY` without writing
        //    anything into `outside`.
        let err = unix_fd_promote::promote_file_rel(
            staging_fd.as_fd(),
            target_fd.as_fd(),
            Path::new("sub/b.bin"),
        )
        .expect_err("swapped parent symlink must be rejected by openat(O_NOFOLLOW|O_DIRECTORY)");
        assert!(
            err.contains("symlink or not a directory"),
            "unexpected symlink rejection error: {err}"
        );
        assert!(
            !outside.join("b.bin").exists(),
            "rejected promotion must never touch outside directory"
        );

        // 3. Descriptor-relative retirement cleanup (`unlink_regular_file_rel_fd`
        //    and `rmdir_rel_fd`) must also refuse to traverse the swapped parent
        //    symlink, leaving files/directories inside `outside` untouched.
        std::fs::write(outside.join("victim.bin"), b"keep-outside")
            .expect("write outside victim file");
        std::fs::create_dir(outside.join("victim_dir")).expect("create outside victim dir");
        unix_fd_promote::unlink_regular_file_rel_fd(target_fd.as_fd(), Path::new("sub/victim.bin"));
        unix_fd_promote::rmdir_rel_fd(target_fd.as_fd(), Path::new("sub/victim_dir"));
        assert_eq!(
            std::fs::read(outside.join("victim.bin")).expect("outside victim file preserved"),
            b"keep-outside"
        );
        assert!(
            outside.join("victim_dir").is_dir(),
            "outside victim dir must not be removed through swapped parent symlink"
        );
    }

    #[test]
    fn unix_fd_promote_refuses_to_overwrite_existing_regular_files_and_allows_manifest_swap() {
        let root = tempfile::tempdir().expect("temp root");
        let staging = root.path().join("staging");
        let target = root.path().join("target");
        std::fs::create_dir_all(staging.join("sub")).expect("create staging/sub");
        std::fs::create_dir_all(target.join("sub")).expect("create target/sub");

        let sentinel_data = b"pre-existing-unrelated-user-file-bytes";
        let sentinel_manifest = b"{\"old\":\"manifest\"}";
        std::fs::write(target.join("sub/existing.bin"), sentinel_data)
            .expect("write existing data");
        std::fs::write(target.join("manifest.json"), sentinel_manifest)
            .expect("write existing manifest");
        std::fs::write(staging.join("sub/existing.bin"), b"staged-replacement")
            .expect("write staged data");
        std::fs::write(staging.join("manifest.json"), b"{\"new\":\"manifest\"}")
            .expect("write staged manifest");

        let staging_fd =
            unix_fd_promote::open_root_dir_nofollow(&staging, "staging").expect("open staging fd");
        let target_fd =
            unix_fd_promote::open_root_dir_nofollow(&target, "target").expect("open target fd");

        let data_err = unix_fd_promote::promote_file_rel(
            staging_fd.as_fd(),
            target_fd.as_fd(),
            Path::new("sub/existing.bin"),
        )
        .expect_err("promote_file_rel must refuse to overwrite an existing regular file");
        assert!(
            data_err.contains("already exists"),
            "unexpected existing-file error: {data_err}"
        );
        assert_eq!(
            std::fs::read(target.join("sub/existing.bin")).expect("read existing data"),
            sentinel_data,
            "existing regular file must stay byte-identical after rejected promotion"
        );

        let manifest_no_overwrite_err = unix_fd_promote::promote_named_file(
            staging_fd.as_fd(),
            std::ffi::OsStr::new("manifest.json"),
            target_fd.as_fd(),
            std::ffi::OsStr::new("manifest.json"),
            "fresh manifest",
            false,
        )
        .expect_err("non-overwrite manifest promote must refuse existing manifest");
        assert!(
            manifest_no_overwrite_err.contains("already exists"),
            "unexpected manifest existing error: {manifest_no_overwrite_err}"
        );
        assert_eq!(
            std::fs::read(target.join("manifest.json")).expect("read existing manifest"),
            sentinel_manifest
        );

        unix_fd_promote::promote_named_file(
            staging_fd.as_fd(),
            std::ffi::OsStr::new("manifest.json"),
            target_fd.as_fd(),
            std::ffi::OsStr::new("manifest.json"),
            "overwrite manifest",
            true,
        )
        .expect("overwrite manifest swap must succeed via renameat");
        assert_eq!(
            std::fs::read(target.join("manifest.json")).expect("read swapped manifest"),
            b"{\"new\":\"manifest\"}"
        );
    }
}
