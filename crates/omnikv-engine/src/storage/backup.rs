//! Backup and restore support.
//!
//! The backup format is a gzip-compressed tar archive containing a rewritten
//! database manifest, the storage files referenced by that manifest, an optional
//! WAL, and a small metadata file used for restore-time verification.

use crate::storage::core::{BloomFilter, SSTableReader, SSTableWriter, bloom_path_for_base};
use crate::{Manifest, OmniKV};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Cursor, Read, Write};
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
    let _backup_guard = db
        .transition_guard
        .write()
        .map_err(|_| "storage transition lock poisoned while creating backup".to_string())?;

    db.compact_sstables_locked()
        .map_err(|e| format!("Flush active memtable before backup: {e}"))?;
    db.sync_all_locked()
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

    let mut metadata = BackupMetadata {
        format_version: BACKUP_FORMAT_VERSION,
        created_at_unix_secs: unix_timestamp_secs(),
        includes_wal: wal_path.is_some(),
        source_manifest_path: manifest_path.to_string(),
        source_wal_path: wal_path.map(ToOwned::to_owned),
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
        let base_bytes = std::fs::read(source)
            .map_err(|e| format!("Read backup source {}: {e}", source.display()))?;
        SSTableReader::validate_all_records_with(&base_bytes, allow_legacy_base, |rec| {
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
        return append_bytes(tar, archive_path, &base_bytes, metadata);
    }
    if archive_path.starts_with("sstables/")
        && Path::new(archive_path)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
    {
        let sst_bytes = std::fs::read(source)
            .map_err(|e| format!("Read backup source {}: {e}", source.display()))?;
        SSTableReader::validate_all_records_with(&sst_bytes, false, |rec| {
            verify_sstable_heap_record(rec, heap_validator)
        })
        .map_err(|e| {
            format!(
                "Validate source SSTable {} for backup: {e}",
                source.display()
            )
        })?;
        return append_bytes(tar, archive_path, &sst_bytes, metadata);
    }
    if archive_path == WAL_ENTRY {
        let wal_bytes = std::fs::read(source)
            .map_err(|e| format!("Read backup source {}: {e}", source.display()))?;
        crate::wal::WriteAheadLog::validate_complete_bytes(
            &wal_bytes,
            heap_validator,
            Some(wal_checkpoint_seq),
        )
        .map_err(|e| format!("Validate source WAL {} for backup: {e}", source.display()))?;
        return append_bytes(tar, archive_path, &wal_bytes, metadata);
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

    if let Some(wal_path) = wal_path {
        plan.push((
            resolve_source_path(source_manifest_dir, wal_path)?,
            WAL_ENTRY.to_string(),
        ));
    }

    Ok((backup_manifest, plan))
}

/// Restore a database from a compressed backup.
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
pub fn create_encrypted_backup(
    db: &Arc<OmniKV>,
    manifest_path: &str,
    output_path: &str,
    passphrase: &str,
) -> Result<String, String> {
    create_encrypted_backup_internal(db, manifest_path, None, output_path, passphrase)
}

/// Create an encrypted backup that includes the WAL file.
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

/// Restore a database from an encrypted backup.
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

fn restore_backup_reader<R: Read>(
    reader: R,
    restore_dir: &str,
    allow_bloomless_legacy_zero_base: bool,
) -> Result<(), String> {
    std::fs::create_dir_all(restore_dir)
        .map_err(|e| format!("Cannot create restore directory: {e}"))?;
    let restore_root = Path::new(restore_dir)
        .canonicalize()
        .map_err(|e| format!("Canonicalize restore directory: {e}"))?;

    // Unpack, fsync, verify, and rewrite manifest inside a same-filesystem
    // staging directory so any archive/CRC/metadata error cleans up cleanly
    // without clobbering `restore_root`, and promotion publishes data files
    // and synced directories strictly BEFORE renaming `manifest.json`.
    let staging_dir = create_unique_staging_dir(&restore_root)?;
    let _staging_cleanup = TempDirCleanup::new(staging_dir.clone());
    let staging_root = staging_dir
        .canonicalize()
        .map_err(|e| format!("Canonicalize restore staging directory: {e}"))?;

    let decoder = GzDecoder::new(reader);
    let mut archive = Archive::new(decoder);
    let mut extracted_files: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut extracted_dirs: Vec<PathBuf> = Vec::new();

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
        let output_path = staging_root.join(&safe_path);

        if entry.header().entry_type().is_dir() {
            std::fs::create_dir_all(&output_path)
                .map_err(|e| format!("Create restore directory entry: {e}"))?;
            let canonical_dir = std::fs::canonicalize(&output_path)
                .map_err(|e| format!("Canonicalize restore directory entry: {e}"))?;
            if !canonical_dir.starts_with(&staging_root) {
                return Err(format!(
                    "Backup directory entry escapes restore directory: {}",
                    entry_path.display()
                ));
            }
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

        if let Some(parent) = output_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Create restore parent directory: {e}"))?;
            let canonical_parent = std::fs::canonicalize(parent)
                .map_err(|e| format!("Canonicalize restore parent directory: {e}"))?;
            if !canonical_parent.starts_with(&staging_root) {
                return Err(format!(
                    "Backup entry parent escapes restore directory: {}",
                    entry_path.display()
                ));
            }
        }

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

    // Drain any trailing gzip stream bytes so flate2 verifies the gzip CRC32
    // and ISIZE trailer (tar stops at the two zero EOF blocks).
    let mut decoder = archive.into_inner();
    std::io::copy(&mut decoder, &mut std::io::sink())
        .map_err(|e| format!("Verify backup gzip trailer: {e}"))?;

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
    let manifest_rel = rewrite_restored_manifest(
        &staging_root,
        &restore_root,
        &extracted_files,
        archive_generation,
        allow_bloomless_legacy_zero_base,
    )?;

    promote_staged_restore(
        &staging_root,
        &restore_root,
        &extracted_dirs,
        &extracted_files,
        &manifest_rel,
    )?;

    Ok(())
}

fn promote_staged_restore(
    staging_root: &Path,
    restore_root: &Path,
    extracted_dirs: &[PathBuf],
    extracted_files: &HashMap<PathBuf, PathBuf>,
    manifest_rel: &Path,
) -> Result<(), String> {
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

    // If `restore_root` already holds an older `manifest.json`, unlink it and
    // sync `restore_root` BEFORE overwriting data files so a crash mid-promote
    // can never expose the old manifest pointing at newly overwritten data.
    match std::fs::remove_file(&live_manifest) {
        Ok(()) => {
            crate::storage::core::sync_dir_path(restore_root)
                .map_err(|e| format!("Sync restore root after clearing old manifest: {e}"))?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(format!(
                "Clear pre-existing manifest {} before restore promotion: {e}",
                live_manifest.display()
            ));
        }
    }

    // When restoring a WAL-less archive into a reused directory, remove any
    // stale leftover `wal.bin` so `OmniKV::open` cannot replay an earlier
    // database's WAL against the newly restored heap.
    if !extracted_files_contains(extracted_files, Path::new(WAL_ENTRY)) {
        let stale_wal = restore_root.join(WAL_ENTRY);
        match std::fs::remove_file(&stale_wal) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(format!(
                    "Remove stale WAL {} before WAL-less restore: {e}",
                    stale_wal.display()
                ));
            }
        }
    }

    let mut dirs_to_sync: HashSet<PathBuf> = HashSet::new();
    dirs_to_sync.insert(restore_root.to_path_buf());

    for rel_dir in extracted_dirs {
        let live_dir = restore_root.join(rel_dir);
        std::fs::create_dir_all(&live_dir)
            .map_err(|e| format!("Create restored directory {}: {e}", rel_dir.display()))?;
        let canonical_dir = std::fs::canonicalize(&live_dir)
            .map_err(|e| format!("Canonicalize restored directory {}: {e}", rel_dir.display()))?;
        if !canonical_dir.starts_with(restore_root) {
            return Err(format!(
                "Restored directory escapes restore root: {}",
                rel_dir.display()
            ));
        }
        dirs_to_sync.insert(canonical_dir);
    }

    let manifest_key = extracted_path_key(manifest_rel);
    let mut data_files: Vec<&PathBuf> = extracted_files
        .iter()
        .filter_map(|(key, rel)| (*key != manifest_key).then_some(rel))
        .collect();
    data_files.sort();

    for rel in data_files {
        let src = staging_root.join(rel);
        let dst = restore_root.join(rel);
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Create target parent directory {}: {e}", parent.display()))?;
            let canonical_parent = std::fs::canonicalize(parent).map_err(|e| {
                format!(
                    "Canonicalize target parent directory {}: {e}",
                    parent.display()
                )
            })?;
            if !canonical_parent.starts_with(restore_root) {
                return Err(format!(
                    "Restored file target escapes restore root: {}",
                    rel.display()
                ));
            }
            dirs_to_sync.insert(canonical_parent);
        }
        std::fs::rename(&src, &dst)
            .map_err(|e| format!("Promote restored file {}: {e}", rel.display()))?;
    }

    // Make every promoted data file's directory entry durable BEFORE publishing
    // `manifest.json`, so power loss never exposes a manifest referencing
    // unsynced or missing storage files.
    let mut sorted_dirs: Vec<PathBuf> = dirs_to_sync.into_iter().collect();
    sorted_dirs.sort();
    for dir in &sorted_dirs {
        crate::storage::core::sync_dir_path(dir)
            .map_err(|e| format!("Sync restored directory {}: {e}", dir.display()))?;
    }

    crate::failpoints::maybe_fail("backup::restore_before_manifest_promote")
        .map_err(|e| format!("Restore failure point before manifest promote: {e}"))?;

    let staged_manifest = staging_root.join(manifest_rel);
    std::fs::rename(&staged_manifest, &live_manifest)
        .map_err(|e| format!("Promote restored manifest {}: {e}", manifest_rel.display()))?;
    crate::storage::core::sync_dir_path(restore_root)
        .map_err(|e| format!("Sync restore root after manifest promote: {e}"))?;

    Ok(())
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
        let bytes = std::fs::read(&restored_path)
            .map_err(|e| format!("Read restored file {}: {e}", file.path))?;

        if bytes.len() as u64 != file.bytes {
            return Err(format!(
                "Restored file {} has {} bytes, expected {}",
                file.path,
                bytes.len(),
                file.bytes
            ));
        }

        let actual_crc = crc32(&bytes);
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

fn rewrite_restored_manifest(
    staging_root: &Path,
    restore_root: &Path,
    extracted_files: &HashMap<PathBuf, PathBuf>,
    archive_generation: BackupArchiveGeneration,
    allow_bloomless_legacy_zero_base: bool,
) -> Result<PathBuf, String> {
    let Some(manifest_rel) = extracted_files_get(extracted_files, Path::new(MANIFEST_ENTRY)) else {
        return Err(format!("Backup archive is missing {MANIFEST_ENTRY}"));
    };
    let manifest_path = staging_root.join(manifest_rel);
    let manifest_path_str = manifest_path
        .to_str()
        .ok_or_else(|| "Restore manifest path is not valid UTF-8".to_string())?;
    let mut manifest =
        Manifest::load(manifest_path_str).map_err(|e| format!("Load restored manifest: {e}"))?;

    let ensure_extracted = |rebased: &str, label: &str| -> Result<(), String> {
        let rel = Path::new(rebased)
            .strip_prefix(restore_root)
            .map_err(|_| format!("Restored {label} path escapes restore root: {rebased}"))?;
        if !extracted_files_contains(extracted_files, rel) {
            return Err(format!(
                "Backup archive is missing {label} referenced by manifest: {}",
                rel.display()
            ));
        }
        Ok(())
    };

    manifest.heap_path = rebase_restored_path(restore_root, &manifest.heap_path)?;
    ensure_extracted(&manifest.heap_path, "heap file")?;
    manifest.base_path = rebase_restored_path(restore_root, &manifest.base_path)?;
    ensure_extracted(&manifest.base_path, "base SSTable")?;
    manifest.sstables = manifest
        .sstables
        .iter()
        .map(|path| {
            let rebased = rebase_restored_path(restore_root, path)?;
            ensure_extracted(&rebased, "L0 SSTable")?;
            Ok(rebased)
        })
        .collect::<Result<Vec<_>, String>>()?;
    manifest.l1_sstables = manifest
        .l1_sstables
        .iter()
        .map(|path| {
            let rebased = rebase_restored_path(restore_root, path)?;
            ensure_extracted(&rebased, "L1 SSTable")?;
            Ok(rebased)
        })
        .collect::<Result<Vec<_>, String>>()?;

    maybe_upgrade_legacy_zero_base(
        staging_root,
        restore_root,
        &manifest,
        extracted_files,
        archive_generation,
        allow_bloomless_legacy_zero_base,
    )?;

    manifest
        .save(manifest_path_str)
        .map_err(|e| format!("Rewrite restored manifest: {e}"))?;

    Ok(manifest_rel.clone())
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
    restore_root: &Path,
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
    let base_path = Path::new(&manifest.base_path);
    let Ok(base_rel) = base_path.strip_prefix(restore_root) else {
        return Ok(());
    };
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

fn rebase_restored_path(restore_root: &Path, stored_path: &str) -> Result<String, String> {
    let bytes = stored_path.as_bytes();
    let is_windows_abs = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/');
    let is_unix_abs = stored_path.starts_with('/');
    let path = Path::new(stored_path);

    let relative = if path.is_absolute() || is_unix_abs || is_windows_abs {
        let base_name = stored_path
            .rsplit(['/', '\\'])
            .find(|seg| !seg.is_empty())
            .ok_or_else(|| format!("Cannot rebase absolute restored path {stored_path}"))?;
        validate_archive_path(Path::new(base_name))?
    } else {
        validate_archive_path(path)?
    };

    restore_root
        .join(relative)
        .to_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| "Restored storage path is not valid UTF-8".to_string())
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
