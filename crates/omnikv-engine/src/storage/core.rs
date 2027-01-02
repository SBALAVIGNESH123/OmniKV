#![expect(
    dead_code,
    reason = "Storage core intentionally carries staged LSM, compaction, transaction, and compatibility paths while the module is being split into smaller production components."
)]

use crate::{metrics_prometheus, wal};
use arc_swap::ArcSwap;
use crossbeam_skiplist::SkipMap;
use memmap2::{Mmap, MmapOptions};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io::{BufWriter, ErrorKind, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, Weak};

/// Local epoch assigned to a write attempt, scoped to an open database.
/// A leader can report its epoch even when its sync fails.
#[cfg(feature = "commit-timing")]
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct CommitGroup {
    pub epoch: u64,
    pub leader: bool,
}

/// Per-call wall times in nanoseconds. A missing value means the phase did not run.
#[cfg(feature = "commit-timing")]
#[derive(Default, Debug, serde::Serialize)]
pub struct CommitTimings {
    pub reserve_lock: Option<u64>,
    pub group_join: Option<u64>,
    pub heap_sync: Option<u64>,
    pub wal_sync: Option<u64>,
    pub publish_lock: Option<u64>,
}

/// Start and end offsets in nanoseconds from the caller's monotonic origin.
#[cfg(feature = "commit-timing")]
#[derive(Debug, serde::Serialize)]
pub struct CommitWindow {
    pub start_ns: u64,
    pub end_ns: u64,
}

/// Group transitions in nanoseconds and WAL positions in bytes.
#[cfg(feature = "commit-timing")]
#[derive(Default, Debug, serde::Serialize)]
#[non_exhaustive]
pub struct GroupEvents {
    pub queued_for: Option<u64>,
    pub queued_ns: Option<u64>,
    pub opened_ns: Option<u64>,
    pub closed_ns: Option<u64>,
    /// End of this writer's batch in the current WAL segment.
    pub wal_end: Option<u64>,
    /// End covered by a successful leader, including a reused sync.
    pub durable_end: Option<u64>,
}

#[cfg(feature = "commit-timing")]
#[derive(Default, Debug, serde::Serialize)]
pub struct CommitTimeline {
    pub windows: CommitWindows,
    pub events: GroupEvents,
}

/// Local commit operations in execution order. Skipped operations have no window.
#[cfg(feature = "commit-timing")]
#[derive(Default, Debug, serde::Serialize)]
#[non_exhaustive]
pub struct CommitWindows {
    pub reserve_lock: Option<CommitWindow>,
    pub reserve: Option<CommitWindow>,
    pub heap_write_lock: Option<CommitWindow>,
    pub heap_write: Option<CommitWindow>,
    pub wal_append_lock: Option<CommitWindow>,
    pub wal_append: Option<CommitWindow>,
    pub group_join: Option<CommitWindow>,
    pub sync_heap_lock: Option<CommitWindow>,
    pub sync_wal_lock: Option<CommitWindow>,
    pub sync_coverage: Option<CommitWindow>,
    pub heap_sync: Option<CommitWindow>,
    pub wal_sync: Option<CommitWindow>,
    pub publish_lock: Option<CommitWindow>,
    pub publish: Option<CommitWindow>,
}

#[derive(Default)]
struct CommitTrace {
    #[cfg(feature = "commit-timing")]
    phases: CommitTimings,
    #[cfg(feature = "commit-timing")]
    group: Option<CommitGroup>,
    #[cfg(feature = "commit-timing")]
    origin: Option<std::time::Instant>,
    #[cfg(feature = "commit-timing")]
    windows: CommitWindows,
    #[cfg(feature = "commit-timing")]
    events: crate::hardening::GroupTrace,
    #[cfg(feature = "commit-timing")]
    wal_end: Option<u64>,
    #[cfg(feature = "commit-timing")]
    durable_end: Option<u64>,
}

#[cfg(feature = "commit-timing")]
struct WindowTimer<'a> {
    origin: std::time::Instant,
    start: std::time::Instant,
    slot: &'a mut Option<CommitWindow>,
}

#[cfg(feature = "commit-timing")]
impl Drop for WindowTimer<'_> {
    fn drop(&mut self) {
        let end = std::time::Instant::now();
        *self.slot = Some(CommitWindow::new(self.origin, self.start, end));
    }
}

#[cfg(feature = "commit-timing")]
fn offset_ns(origin: std::time::Instant, t: std::time::Instant) -> u64 {
    u64::try_from(t.duration_since(origin).as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(feature = "commit-timing")]
impl CommitWindow {
    fn new(origin: std::time::Instant, start: std::time::Instant, end: std::time::Instant) -> Self {
        Self {
            start_ns: offset_ns(origin, start),
            end_ns: offset_ns(origin, end),
        }
    }
}

#[cfg(feature = "commit-timing")]
impl CommitTrace {
    fn timer(
        &mut self,
        field: impl FnOnce(&mut CommitWindows) -> &mut Option<CommitWindow>,
    ) -> Option<WindowTimer<'_>> {
        Some(WindowTimer {
            origin: self.origin?,
            start: std::time::Instant::now(),
            slot: field(&mut self.windows),
        })
    }
}

macro_rules! time_io {
    ($times:ident.$field:ident, $operation:expr) => {{
        #[cfg(feature = "commit-timing")]
        let _timer = $times.timer(|w| &mut w.$field);
        $operation
    }};
}

macro_rules! time_phase {
    ($times:ident.$field:ident, $operation:expr) => {{
        #[cfg(feature = "commit-timing")]
        let start = std::time::Instant::now();
        let result = $operation;
        #[cfg(feature = "commit-timing")]
        {
            let end = std::time::Instant::now();
            $times.phases.$field =
                Some(u64::try_from(end.duration_since(start).as_nanos()).unwrap_or(u64::MAX));
            if let Some(origin) = $times.origin {
                $times.windows.$field = Some(CommitWindow::new(origin, start, end));
            }
        }
        result
    }};
}

pub struct FnvHasher(u64);
impl Default for FnvHasher {
    fn default() -> Self {
        Self(0xcbf29ce484222325)
    }
}
impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= b as u64;
            self.0 = self.0.wrapping_mul(0x100000001b3);
        }
    }
}
#[derive(Debug, Clone)]
pub enum OmniError {
    IoError(String),
    DatabaseAlreadyOpen {
        lock_path: String,
    },
    BatchTooLarge(usize),
    ValueTooLarge(usize),
    KeyNotFound,
    HashCollision,
    LockPoisoned(String),
    WriteStall,
    InvalidCompactionPolicy(String),
    /// A clustered write was rejected because this node is not the
    /// leader. Unlike most errors this one is **client-caused and safe
    /// to expose**: the caller needs `leader_id` to retry there, and it
    /// carries no internal state. `None` means the cluster has no leader
    /// yet (an election in progress).
    NotLeader {
        leader_id: Option<u64>,
    },
    /// The on-disk format version is newer than this binary understands.
    /// The `found` version was read; `supported` is the maximum this build accepts.
    UnsupportedVersion {
        found: u32,
        supported: u32,
    },
    /// A read or read-only commit attempted to use an MVCC `read_seq` older
    /// than the currently installed snapshot's minimum readable sequence floor.
    StaleSnapshot {
        read_seq: u64,
        floor: u64,
    },
}

impl std::fmt::Display for OmniError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OmniError::DatabaseAlreadyOpen { lock_path } => {
                write!(f, "database is already open: lock file {lock_path}")
            }
            OmniError::UnsupportedVersion { found, supported } => write!(
                f,
                "unsupported manifest version {found}: this build supports up to {supported}"
            ),
            OmniError::StaleSnapshot { read_seq, floor } => write!(
                f,
                "stale MVCC snapshot: read_seq {read_seq} precedes installed snapshot floor {floor}"
            ),
            OmniError::InvalidCompactionPolicy(reason) => {
                write!(f, "invalid compaction policy: {reason}")
            }
            OmniError::NotLeader { leader_id } => match leader_id {
                Some(id) => write!(f, "not the leader; the leader is node {id}"),
                None => write!(f, "not the leader; no leader elected yet"),
            },
            other => write!(f, "{other:?}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionPolicy {
    pub l0_compaction_trigger: usize,
    pub l1_compaction_trigger: usize,
    pub l0_write_stall_threshold: usize,
    pub write_stall_wait_attempts: u32,
    pub write_stall_wait_ms: u64,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            l0_compaction_trigger: 4,
            l1_compaction_trigger: 4,
            l0_write_stall_threshold: 12,
            write_stall_wait_attempts: 50,
            write_stall_wait_ms: 100,
        }
    }
}

impl CompactionPolicy {
    pub fn validate(self) -> Result<Self, OmniError> {
        if self.l0_compaction_trigger == 0 {
            return Err(OmniError::InvalidCompactionPolicy(
                "l0_compaction_trigger must be greater than 0".into(),
            ));
        }
        if self.l1_compaction_trigger == 0 {
            return Err(OmniError::InvalidCompactionPolicy(
                "l1_compaction_trigger must be greater than 0".into(),
            ));
        }
        if self.l0_write_stall_threshold <= self.l0_compaction_trigger {
            return Err(OmniError::InvalidCompactionPolicy(
                "l0_write_stall_threshold must be greater than l0_compaction_trigger".into(),
            ));
        }
        Ok(self)
    }
}

// Fields drop in order, so histogram updates run after unlocking.
struct MaintenanceLock<'a> {
    _guard: MutexGuard<'a, ()>,
    _timer: prometheus::HistogramTimer,
}

#[derive(Default)]
struct CompactionStats {
    referenced_bytes: u64,
    table_bytes: u64,
    bloom_bytes: u64,
    heap_bytes: u64,
    tombstones: u64,
    expired_records_dropped: u64,
}

impl CompactionStats {
    fn record(&self, stage: &str, started_at: std::time::Instant, backlog_sstables: usize) {
        metrics_prometheus::record_compaction(
            stage,
            started_at.elapsed(),
            self.referenced_bytes,
            self.tombstones,
            self.expired_records_dropped,
            backlog_sstables,
        );
        for (file, bytes) in [
            ("sstable", self.table_bytes),
            ("bloom", self.bloom_bytes),
            ("heap", self.heap_bytes),
        ] {
            metrics_prometheus::COMPACTION_OUTPUT_BYTES_TOTAL
                .with_label_values(&[stage, file])
                .inc_by(bytes);
        }
    }
}

static PROCESS_DB_LOCKS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

fn process_db_locks() -> &'static Mutex<HashSet<PathBuf>> {
    PROCESS_DB_LOCKS.get_or_init(|| Mutex::new(HashSet::new()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CleanupDeleteOutcome {
    Deleted,
    NotFound,
    Failed,
}

fn cleanup_obsolete_file(path: impl AsRef<Path>, context: &'static str) -> CleanupDeleteOutcome {
    cleanup_obsolete_file_with(path.as_ref(), context, |path| std::fs::remove_file(path))
}

/// Return the Bloom sidecar path for a base file. Base files use `.bin` in a
/// fresh database and `.sst` after L1-to-base compaction, so replacing only
/// `.bin` would make a reopen treat the SSTable itself as the Bloom file.
pub(crate) fn bloom_path_for_base(path: &str) -> String {
    let extension_is = |expected: &str| {
        Path::new(path)
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case(expected))
    };
    if extension_is("sst") || extension_is("bin") {
        Path::new(path)
            .with_extension("bloom")
            .to_string_lossy()
            .into_owned()
    } else {
        format!("{path}.bloom")
    }
}

const CLEANUP_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

const WORKER_RETRY_MILLIS: [u64; 3] = [10, 50, 200];
const DELETE_RETRY_SECONDS: [u64; 5] = [1, 2, 4, 5, 5];

struct RetiredFiles {
    delete_retries: usize,
    deadline: std::time::Instant,
    paths: Vec<String>,
    context: &'static str,
}

#[derive(Default)]
struct CleanupQueue {
    pending: VecDeque<RetiredFiles>,
    retry_delay: std::time::Duration,
}

#[derive(Default)]
struct CleanupState {
    scheduled: CleanupQueue,
    sleeping: HashMap<std::thread::ThreadId, CleanupQueue>,
    worker_running: bool,
}

impl CleanupState {
    fn collect_pending(&mut self, current: Option<CleanupQueue>) {
        let mut needs_sort = false;
        for work in current
            .into_iter()
            .chain(self.sleeping.drain().map(|(_, work)| work))
        {
            if self.scheduled.pending.is_empty() {
                self.scheduled = work;
            } else {
                needs_sort = true;
                self.scheduled.retry_delay = self.scheduled.retry_delay.max(work.retry_delay);
                self.scheduled.pending.extend(work.pending);
            }
        }
        if needs_sort {
            self.scheduled.sort_by_deadline();
        }
    }
}

enum CleanupMode {
    Scheduled,
    WorkerUnavailable,
    Final,
}

impl CleanupQueue {
    fn sort_by_deadline(&mut self) {
        self.pending
            .make_contiguous()
            .sort_unstable_by_key(|batch| batch.deadline);
    }

    // Keep the queue locked through unlink. Snapshot promotion and database
    // close drain this same queue before any old filename can be reused.
    fn drain(&mut self, manifest_path: &str, wal_path: &str, mode: CleanupMode) {
        let now = std::time::Instant::now();
        let count = self
            .pending
            .iter()
            .take_while(|batch| !matches!(mode, CleanupMode::Scheduled) || batch.deadline <= now)
            .count();
        if count == 0 {
            return;
        }
        let manifest = match Manifest::load(manifest_path) {
            Ok(manifest) => manifest,
            Err(error) => {
                if matches!(mode, CleanupMode::Final) {
                    // Retrying after close or snapshot promotion could delete reused names.
                    tracing::warn!(%error, batches = count, "manifest unreadable on final cleanup attempt, leaving retired files on disk");
                    self.pending.clear();
                    self.retry_delay = std::time::Duration::ZERO;
                } else if let Some(first) = self.pending.front_mut() {
                    self.retry_delay = (self.retry_delay * 2)
                        .clamp(std::time::Duration::from_secs(1), CLEANUP_DELAY);
                    first.deadline = std::time::Instant::now() + self.retry_delay;
                    tracing::warn!(%error, retry_in = ?self.retry_delay, "deferring cleanup until the manifest is readable");
                }
                return;
            }
        };
        self.retry_delay = std::time::Duration::ZERO;
        let mut live = HashSet::from([
            manifest_path.to_owned(),
            wal_path.to_owned(),
            manifest.heap_path,
        ]);
        live.extend(manifest.wal_path);
        for table in std::iter::once(manifest.base_path)
            .chain(manifest.sstables)
            .chain(manifest.l1_sstables)
        {
            live.insert(bloom_path_for_base(&table));
            live.insert(table);
        }
        let mut retries = Vec::new();
        for mut batch in self.pending.drain(..count) {
            batch.paths.retain(|path| {
                !live.contains(path)
                    && cleanup_obsolete_file(path, batch.context) == CleanupDeleteOutcome::Failed
            });
            if batch.paths.is_empty() || matches!(mode, CleanupMode::Final) {
                continue;
            }
            if let Some(&seconds) = DELETE_RETRY_SECONDS.get(batch.delete_retries) {
                batch.delete_retries += 1;
                batch.deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(seconds);
                retries.push(batch);
            } else {
                tracing::warn!(
                    context = batch.context,
                    paths = batch.paths.len(),
                    "obsolete file deletion retries exhausted"
                );
            }
        }
        if !retries.is_empty() {
            self.pending.extend(retries);
            self.sort_by_deadline();
        }
    }
}

/// Removes newly-created compaction outputs if publication fails. A failed
/// compaction must not leave orphaned data or Bloom sidecars that accumulate
/// across retries and eventually exhaust the database volume.
struct CompactionOutputGuard {
    paths: Vec<String>,
}

impl CompactionOutputGuard {
    fn new(paths: Vec<String>) -> Self {
        Self { paths }
    }

    fn disarm(&mut self) {
        self.paths.clear();
    }
}

impl Drop for CompactionOutputGuard {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn cleanup_obsolete_file_with<F>(
    path: &Path,
    context: &'static str,
    remove_file: F,
) -> CleanupDeleteOutcome
where
    F: FnOnce(&Path) -> std::io::Result<()>,
{
    match remove_file(path) {
        Ok(()) => CleanupDeleteOutcome::Deleted,
        Err(err) if err.kind() == ErrorKind::NotFound => CleanupDeleteOutcome::NotFound,
        Err(err) => {
            let error_kind = err.kind();
            metrics_prometheus::record_cleanup_delete_failure(context, error_kind);
            tracing::warn!(
                cleanup_context = context,
                path = %path.display(),
                error = %err,
                error_kind = ?error_kind,
                "best-effort cleanup failed to delete obsolete file"
            );
            CleanupDeleteOutcome::Failed
        }
    }
}

fn database_lock_path(manifest_path: &str) -> Result<PathBuf, OmniError> {
    let manifest_path = Path::new(manifest_path);
    let manifest_exists = manifest_path.exists();
    let dir = manifest_path.parent().filter(|p| !p.as_os_str().is_empty());
    let dir = dir.unwrap_or_else(|| Path::new("."));
    let created_sync_dirs = create_dir_all_collecting_sync_dirs(dir)?;
    let pending_marker_exists =
        std::fs::symlink_metadata(dir.join(DIR_SYNC_PENDING_MARKER)).is_ok();
    if (!created_sync_dirs.is_empty() || !manifest_exists || pending_marker_exists)
        && let Err(err) = sync_dir_and_ancestors_until_durable(dir, &created_sync_dirs)
    {
        // Roll back any empty directories created by this call so a retry
        // starts cleanly, while preserving `.omnikv_dir_sync_pending` inside
        // any directory that could not be removed so future retries still fail
        // closed until its parent directory is durably synced.
        rollback_created_sync_dirs(&created_sync_dirs);
        return Err(err);
    }
    Ok(std::fs::canonicalize(dir)?.join("LOCK"))
}

pub(crate) struct DatabaseLock {
    file: File,
    path: PathBuf,
}

impl DatabaseLock {
    pub(crate) fn acquire(manifest_path: &str) -> Result<Self, OmniError> {
        let path = database_lock_path(manifest_path)?;
        {
            let mut locks = process_db_locks()
                .lock()
                .map_err(|_| OmniError::LockPoisoned("process database lock registry".into()))?;
            if locks.contains(&path) {
                return Err(OmniError::DatabaseAlreadyOpen {
                    lock_path: path.display().to_string(),
                });
            }
            locks.insert(path.clone());
        }

        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|err| {
                let _ = release_process_db_lock(&path);
                OmniError::IoError(format!("open database lock {}: {err}", path.display()))
            })?;

        if let Err(_err) = fs2::FileExt::try_lock_exclusive(&file) {
            let _ = release_process_db_lock(&path);
            return Err(OmniError::DatabaseAlreadyOpen {
                lock_path: path.display().to_string(),
            });
        }

        Ok(Self { file, path })
    }
}

impl Drop for DatabaseLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.file);
        let _ = release_process_db_lock(&self.path);
    }
}

fn release_process_db_lock(path: &Path) -> Result<(), OmniError> {
    let mut locks = process_db_locks()
        .lock()
        .map_err(|_| OmniError::LockPoisoned("process database lock registry".into()))?;
    locks.remove(path);
    Ok(())
}

impl std::error::Error for OmniError {}

impl From<std::io::Error> for OmniError {
    fn from(e: std::io::Error) -> Self {
        OmniError::IoError(e.to_string())
    }
}

pub fn string_to_key(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

pub fn key_to_string(key: &[u8]) -> String {
    String::from_utf8_lossy(key).to_string()
}

fn bounded_utf8(bytes: &[u8]) -> String {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return text.to_owned();
    }
    let mut text = String::with_capacity(3 * bytes.len());
    for chunk in bytes.utf8_chunks() {
        text.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            text.push(char::REPLACEMENT_CHARACTER);
        }
    }
    text
}

pub use omnikv_codec::OmniRecord;

/// Platform-independent fixed-width little-endian FNV-1a key hash for Bloom
/// filters so SHA-256-bound `.bloom` sidecars remain portable across 32-bit,
/// 64-bit, endianness, and future Rust stdlib `Hash` changes.
pub(crate) fn bloom_key_hash(key: &[u8]) -> u64 {
    let mut h = FnvHasher::default();
    h.write(&(key.len() as u64).to_le_bytes());
    h.write(key);
    h.finish()
}

const BLOOM_BINDING_VERSION: u8 = 2;

#[derive(serde::Serialize, serde::Deserialize)]
pub struct BloomFilter {
    bitset: Vec<u64>,
    num_bits: usize,
    num_hashes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest_version: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    table_len: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    table_sha256: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bloom_sha256: Option<[u8; 32]>,
}

#[derive(Debug)]
enum AtomicReplaceError {
    BeforeRename(OmniError),
    AfterRenameSyncFailed(OmniError),
}

impl AtomicReplaceError {
    fn into_omni_error(self) -> OmniError {
        match self {
            Self::BeforeRename(err) | Self::AfterRenameSyncFailed(err) => err,
        }
    }
}

#[cfg(unix)]
fn sync_dir_path_io(dir: &Path) -> std::io::Result<()> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let handle = File::open(dir)?;
    handle.sync_all()
}

#[cfg(not(unix))]
fn sync_dir_path_io(_dir: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Synchronizes a directory handle on Unix so file creations, truncations,
/// and renames inside `dir` reach stable directory metadata.
pub(crate) fn sync_dir_path(dir: &Path) -> Result<(), OmniError> {
    sync_dir_path_io(dir)
        .map_err(|e| OmniError::IoError(format!("directory fsync '{}': {e}", dir.display())))
}

/// Marker written inside each newly created database/restore directory until
/// its parent directory entry has been durably fsynced. If parent `fsync`
/// fails and cleanup cannot remove the directory (or the process crashes),
/// subsequent opens observe this marker and refuse to bypass `PermissionDenied`
/// on the parent directory until durability is genuinely established.
pub(crate) const DIR_SYNC_PENDING_MARKER: &str = ".omnikv_dir_sync_pending";
const DIR_INIT_STAGING_PREFIX: &str = ".omnikv_dir_init.";
static NEXT_DIR_INIT_TOKEN: AtomicU64 = AtomicU64::new(0);

fn write_dir_sync_pending_marker(dir: &Path) -> Result<(), OmniError> {
    crate::failpoints::maybe_fail("dir_sync::write_pending_marker")
        .map_err(|e| OmniError::IoError(format!("directory sync pending marker failpoint: {e}")))?;
    let marker = dir.join(DIR_SYNC_PENDING_MARKER);
    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&marker).map_err(|e| {
        OmniError::IoError(format!(
            "create directory sync pending marker '{}': {e}",
            marker.display()
        ))
    })?;
    file.write_all(b"pending_parent_dir_sync\n")?;
    file.sync_all()?;
    drop(file);
    sync_dir_path(dir)?;
    Ok(())
}

fn cleanup_dir_init_staging(staging_dir: &Path) {
    let _ = std::fs::remove_file(staging_dir.join(DIR_SYNC_PENDING_MARKER));
    let _ = std::fs::remove_dir(staging_dir);
}

enum AtomicDirCreateOutcome {
    Created,
    AlreadyExists,
}

/// Atomically publishes a newly created directory `target` inside `parent` so
/// `target` can NEVER exist on disk without a durably synced
/// `.omnikv_dir_sync_pending` marker inside it — even if writing the marker
/// fails or power is lost mid-initialization.
fn create_dir_with_pending_marker_atomically(
    parent: &Path,
    target: &Path,
) -> Result<AtomicDirCreateOutcome, OmniError> {
    let pid = std::process::id();
    let mut staging_dir: Option<PathBuf> = None;
    for _ in 0..64 {
        let token = NEXT_DIR_INIT_TOKEN.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!("{DIR_INIT_STAGING_PREFIX}{pid}.{token}"));
        match std::fs::create_dir(&candidate) {
            Ok(()) => {
                staging_dir = Some(candidate);
                break;
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
    }
    let staging_dir = staging_dir.ok_or_else(|| {
        OmniError::IoError(format!(
            "cannot allocate unique directory init staging dir in '{}'",
            parent.display()
        ))
    })?;

    if let Err(err) = write_dir_sync_pending_marker(&staging_dir) {
        cleanup_dir_init_staging(&staging_dir);
        return Err(err);
    }

    #[cfg(target_os = "linux")]
    let publish_res = {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        use rustix::io::Errno;
        match renameat_with(CWD, &staging_dir, CWD, target, RenameFlags::NOREPLACE) {
            Ok(()) => Ok(AtomicDirCreateOutcome::Created),
            Err(Errno::EXIST) => Ok(AtomicDirCreateOutcome::AlreadyExists),
            Err(Errno::NOSYS | Errno::INVAL | Errno::OPNOTSUPP) => {
                if std::fs::symlink_metadata(target).is_ok() {
                    Ok(AtomicDirCreateOutcome::AlreadyExists)
                } else {
                    std::fs::rename(&staging_dir, target)
                        .map(|()| AtomicDirCreateOutcome::Created)
                        .or_else(|e| {
                            if matches!(
                                e.kind(),
                                ErrorKind::AlreadyExists | ErrorKind::DirectoryNotEmpty
                            ) {
                                Ok(AtomicDirCreateOutcome::AlreadyExists)
                            } else {
                                Err(e)
                            }
                        })
                }
            }
            Err(e) => Err(std::io::Error::from_raw_os_error(e.raw_os_error())),
        }
    };
    #[cfg(not(target_os = "linux"))]
    let publish_res = if std::fs::symlink_metadata(target).is_ok() {
        Ok(AtomicDirCreateOutcome::AlreadyExists)
    } else {
        std::fs::rename(&staging_dir, target)
            .map(|()| AtomicDirCreateOutcome::Created)
            .or_else(|e| {
                if matches!(
                    e.kind(),
                    ErrorKind::AlreadyExists | ErrorKind::DirectoryNotEmpty
                ) || std::fs::symlink_metadata(target).is_ok()
                {
                    Ok(AtomicDirCreateOutcome::AlreadyExists)
                } else {
                    Err(e)
                }
            })
    };

    match publish_res {
        Ok(AtomicDirCreateOutcome::Created) => Ok(AtomicDirCreateOutcome::Created),
        Ok(AtomicDirCreateOutcome::AlreadyExists) => {
            cleanup_dir_init_staging(&staging_dir);
            Ok(AtomicDirCreateOutcome::AlreadyExists)
        }
        Err(err) => {
            cleanup_dir_init_staging(&staging_dir);
            Err(err.into())
        }
    }
}

fn dir_has_pending_sync_marker(dir: &Path) -> Result<bool, OmniError> {
    let marker = dir.join(DIR_SYNC_PENDING_MARKER);
    match std::fs::symlink_metadata(&marker) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(OmniError::IoError(format!(
                    "invalid directory sync pending marker '{}': expected regular file",
                    marker.display()
                )));
            }
            Ok(true)
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(OmniError::IoError(format!(
            "inspect directory sync pending marker '{}': {err}",
            marker.display()
        ))),
    }
}

pub(crate) fn rollback_created_sync_dirs(created_sync_dirs: &[PathBuf]) {
    for idx in (1..created_sync_dirs.len()).rev() {
        let created = &created_sync_dirs[idx];
        let parent = created
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        // Unconditionally require `parent` to sync BEFORE unlinking the
        // pending marker or removing `created`. Even if the marker were
        // somehow absent, never remove an unsynced directory without first
        // proving `parent` can be durably synced; otherwise a crash after
        // marker removal and before `rmdir` persists could leave `created`
        // visible without durable parent sync or a pending marker.
        if sync_dir_path(parent).is_err() {
            break;
        }
        let marker = created.join(DIR_SYNC_PENDING_MARKER);
        let had_marker = std::fs::symlink_metadata(&marker).is_ok();
        if had_marker && std::fs::remove_file(&marker).is_err() {
            break;
        }
        if std::fs::remove_dir(created).is_err() {
            if had_marker {
                let _ = write_dir_sync_pending_marker(created);
            }
            break;
        }
        if sync_dir_path(parent).is_err() {
            break;
        }
    }
}

/// Synchronizes `dir`, every directory in `must_sync`, and the containing
/// ancestor directory chain on the same filesystem upward to establish
/// durability for a newly created or not-yet-initialized database/restore
/// directory (including retries after a previous attempt created directories
/// and failed or crashed before syncing their parents).
///
/// Propagates every I/O error (including `PermissionDenied`) on `must_sync`,
/// `dir` itself, and any ancestor required by a `.omnikv_dir_sync_pending`
/// marker; on pre-existing higher ancestors with no pending marker stops
/// cleanly at filesystem mount boundaries (`st_dev` change on Unix) or when an
/// ancestor directory is unreadable (`PermissionDenied`, e.g. a `0711` parent
/// pre-created by another user), while still propagating all other I/O errors
/// (`EIO`, `ENOSPC`, etc.).
pub(crate) fn sync_dir_and_ancestors_until_durable(
    dir: &Path,
    must_sync: &[PathBuf],
) -> Result<(), OmniError> {
    let mut synced: HashSet<PathBuf> = HashSet::new();
    for path in must_sync.iter().rev() {
        sync_dir_path(path)?;
        let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        synced.insert(canonical);
    }

    let target = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let canonical_target = std::fs::canonicalize(target)?;
    #[cfg(unix)]
    let target_dev = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(&canonical_target)?.dev()
    };
    let mut mandatory_depth = must_sync.len().saturating_sub(1);
    let mut markers_to_clear: Vec<PathBuf> = Vec::new();
    let mut cur = Some(canonical_target.as_path());
    let mut depth_above_target = 0usize;
    while let Some(ancestor) = cur {
        let is_mandatory = depth_above_target <= mandatory_depth;
        #[cfg(unix)]
        if depth_above_target >= 1 {
            use std::os::unix::fs::MetadataExt;
            match std::fs::metadata(ancestor) {
                Ok(meta) if !is_mandatory && meta.dev() != target_dev => break,
                Ok(_) => {}
                Err(err) if !is_mandatory && err.kind() == ErrorKind::PermissionDenied => break,
                Err(err) => {
                    return Err(OmniError::IoError(format!(
                        "directory metadata '{}': {err}",
                        ancestor.display()
                    )));
                }
            }
        }
        match dir_has_pending_sync_marker(ancestor) {
            Ok(true) => {
                mandatory_depth = mandatory_depth.max(depth_above_target + 1);
                markers_to_clear.push(ancestor.to_path_buf());
            }
            Ok(false) => {}
            Err(err) => {
                if is_mandatory {
                    return Err(err);
                }
                break;
            }
        }
        if !synced.contains(ancestor) {
            match sync_dir_path_io(ancestor) {
                Ok(()) => {
                    synced.insert(ancestor.to_path_buf());
                }
                Err(err)
                    if !is_mandatory
                        && depth_above_target >= 1
                        && err.kind() == ErrorKind::PermissionDenied =>
                {
                    break;
                }
                Err(err) => {
                    return Err(OmniError::IoError(format!(
                        "directory fsync '{}': {err}",
                        ancestor.display()
                    )));
                }
            }
        }
        depth_above_target += 1;
        cur = ancestor.parent();
    }

    if depth_above_target <= mandatory_depth {
        return Err(OmniError::IoError(format!(
            "cannot establish required parent directory durability for '{}'",
            canonical_target.display()
        )));
    }

    for marked_dir in markers_to_clear {
        let marker = marked_dir.join(DIR_SYNC_PENDING_MARKER);
        match std::fs::remove_file(&marker) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                return Err(OmniError::IoError(format!(
                    "remove directory sync pending marker '{}': {err}",
                    marker.display()
                )));
            }
        }
        sync_dir_path(&marked_dir)?;
    }

    Ok(())
}

/// Creates `dir` and any missing ancestor directories, writing a durable
/// `.omnikv_dir_sync_pending` marker inside each newly created directory and
/// returning every directory whose metadata must be fsynced to make all newly
/// created directory entries durable — ordered from the deepest pre-existing
/// ancestor down to `dir` itself.
///
/// Returns an empty vector if `dir` already existed.
pub(crate) fn create_dir_all_collecting_sync_dirs(dir: &Path) -> Result<Vec<PathBuf>, OmniError> {
    if dir.as_os_str().is_empty() {
        return Ok(Vec::new());
    }
    let mut missing_segments: Vec<PathBuf> = Vec::new();
    let mut cursor = dir.to_path_buf();
    while matches!(
        std::fs::symlink_metadata(&cursor),
        Err(ref err) if err.kind() == ErrorKind::NotFound
    ) {
        missing_segments.push(cursor.clone());
        match cursor.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => {
                cursor = parent.to_path_buf();
            }
            _ => {
                cursor = PathBuf::from(".");
                break;
            }
        }
    }
    if missing_segments.is_empty() {
        return Ok(Vec::new());
    }
    let mut sync_dirs = Vec::with_capacity(missing_segments.len() + 1);
    sync_dirs.push(cursor);
    for created in missing_segments.into_iter().rev() {
        let parent = created
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        match create_dir_with_pending_marker_atomically(parent, &created) {
            Ok(AtomicDirCreateOutcome::Created) => {
                sync_dirs.push(created);
            }
            Ok(AtomicDirCreateOutcome::AlreadyExists) => {
                if sync_dirs.len() == 1 {
                    sync_dirs[0] = created;
                }
            }
            Err(err) => {
                rollback_created_sync_dirs(&sync_dirs);
                return Err(err);
            }
        }
    }
    Ok(sync_dirs)
}

/// Synchronizes the parent directory of `path` on Unix so file creations,
/// truncations, and renames reach stable directory metadata before any
/// manifest or WAL pointer referencing them is published.
pub(crate) fn sync_parent_dir(path: &Path) -> Result<(), OmniError> {
    let dir = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    sync_dir_path(dir)
}

static NEXT_ATOMIC_TMP_TOKEN: AtomicU64 = AtomicU64::new(0);

fn create_unique_atomic_tmp(target_path: &str) -> Result<(PathBuf, File), OmniError> {
    let target = Path::new(target_path);
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = target.file_name().and_then(|n| n.to_str()).ok_or_else(|| {
        OmniError::IoError(format!(
            "atomic replace target has invalid file name: {target_path}"
        ))
    })?;
    let pid = std::process::id();
    for _ in 0..64 {
        let token = NEXT_ATOMIC_TMP_TOKEN.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{file_name}.omnikv_tmp.{pid}.{token}"));
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
            Err(err) => {
                return Err(OmniError::IoError(format!(
                    "create atomic temp file '{}': {err}",
                    candidate.display()
                )));
            }
        }
    }
    Err(OmniError::IoError(format!(
        "cannot allocate unique temporary file for '{target_path}'"
    )))
}

/// Atomically publish a small metadata file after its contents have reached
/// stable storage, distinguishing failures before `rename()` from failures in
/// post-rename directory durability.
fn atomic_replace_checked(
    path: &str,
    content: &[u8],
    before_rename_failpoint: Option<&str>,
    after_rename_failpoint: Option<&str>,
) -> Result<(), AtomicReplaceError> {
    let (tmp_path, mut file) =
        create_unique_atomic_tmp(path).map_err(AtomicReplaceError::BeforeRename)?;
    let before_rename = (|| {
        file.write_all(content)?;
        file.sync_all()?;
        drop(file);
        if let Some(fp) = before_rename_failpoint {
            crate::failpoints::maybe_fail(fp)?;
        }
        std::fs::rename(&tmp_path, path)?;
        Ok::<(), OmniError>(())
    })();

    if let Err(err) = before_rename {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(AtomicReplaceError::BeforeRename(err));
    }

    // `rename()` has already made the new file visible at `path`. Any failure
    // from this point on leaves publication durability uncertain, so callers
    // must preserve newly referenced files and stop accepting writes under a
    // superseded in-memory topology.
    if let Some(fp) = after_rename_failpoint
        && let Err(err) = crate::failpoints::maybe_fail(fp)
    {
        return Err(AtomicReplaceError::AfterRenameSyncFailed(
            OmniError::IoError(format!("post-rename directory sync failed: {err}")),
        ));
    }

    // On Unix, syncing the directory makes the rename durable across a
    // sudden power loss as well as making the file contents durable.
    #[cfg(unix)]
    {
        let parent = Path::new(path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let sync_res: Result<(), std::io::Error> = (|| {
            let dir = File::open(parent)?;
            dir.sync_all()
        })();
        if let Err(err) = sync_res {
            return Err(AtomicReplaceError::AfterRenameSyncFailed(
                OmniError::IoError(format!(
                    "post-rename directory sync failed for '{}': {err}",
                    parent.display()
                )),
            ));
        }
    }

    Ok(())
}

/// Atomically publish a small metadata file after its contents have reached
/// stable storage. Readers either see the previous complete file or the new
/// complete file; they never observe a partially-written JSON sidecar.
fn atomic_replace(path: &str, content: &[u8]) -> Result<(), OmniError> {
    atomic_replace_checked(path, content, None, None).map_err(AtomicReplaceError::into_omni_error)
}

const MAX_BLOOM_WORDS: usize = 8 * 1024 * 1024; // 64 MiB bitset cap (~536M bits)
const MAX_BLOOM_HASHES: usize = 64;

impl BloomFilter {
    pub fn save(&self, path: &str) -> Result<(), OmniError> {
        self.save_with_size(path).map(|_| ())
    }

    fn save_with_size(&self, path: &str) -> Result<u64, OmniError> {
        let content = serde_json::to_string(self)
            .map_err(|e| OmniError::IoError(format!("Bloom filter serialize: {}", e)))?;
        atomic_replace(path, content.as_bytes())?;
        Ok(content.len() as u64)
    }

    pub fn load(path: &str) -> Result<Self, OmniError> {
        let content = std::fs::read_to_string(path)?;
        let bloom: Self =
            serde_json::from_str(&content).map_err(|e| OmniError::IoError(e.to_string()))?;
        if bloom.bitset.is_empty()
            || bloom.bitset.len() > MAX_BLOOM_WORDS
            || bloom.num_bits == 0
            || bloom.bitset.len().checked_mul(64) != Some(bloom.num_bits)
            || !(1..=MAX_BLOOM_HASHES).contains(&bloom.num_hashes)
        {
            return Err(OmniError::IoError(format!(
                "corrupt bloom filter metadata in '{path}' (words={}, num_bits={}, num_hashes={})",
                bloom.bitset.len(),
                bloom.num_bits,
                bloom.num_hashes
            )));
        }
        Ok(bloom)
    }

    pub(crate) fn has_any_bit_set(&self) -> bool {
        self.bitset.iter().any(|&word| word != 0)
    }

    fn compute_integrity_sha256(&self, table_len: u64, table_sha256: [u8; 32]) -> [u8; 32] {
        use sha2::{Digest, Sha256};

        let mut hasher = Sha256::new();
        hasher.update(b"omnikv-bloom-v2");
        hasher.update([BLOOM_BINDING_VERSION]);
        hasher.update((self.num_bits as u64).to_le_bytes());
        hasher.update((self.num_hashes as u64).to_le_bytes());
        hasher.update((self.bitset.len() as u64).to_le_bytes());
        for &word in &self.bitset {
            hasher.update(word.to_le_bytes());
        }
        hasher.update(table_len.to_le_bytes());
        hasher.update(table_sha256);
        hasher.finalize().into()
    }

    pub(crate) fn bind_to_table(&mut self, table_len: u64, table_sha256: [u8; 32]) {
        self.digest_version = Some(BLOOM_BINDING_VERSION);
        self.table_len = Some(table_len);
        self.table_sha256 = Some(table_sha256);
        self.bloom_sha256 = Some(self.compute_integrity_sha256(table_len, table_sha256));
    }

    pub(crate) fn matches_table(
        &self,
        has_records: bool,
        table_len: u64,
        table_sha256: [u8; 32],
    ) -> bool {
        if has_records && !self.has_any_bit_set() {
            return false;
        }
        self.digest_version == Some(BLOOM_BINDING_VERSION)
            && self.table_len == Some(table_len)
            && self.table_sha256 == Some(table_sha256)
            && self.bloom_sha256 == Some(self.compute_integrity_sha256(table_len, table_sha256))
    }

    pub fn new(expected_elements: usize) -> Self {
        let elements = expected_elements.max(1);
        let p = 0.01_f64;
        let max_bits = MAX_BLOOM_WORDS * 64;
        let ideal_bits = (-(elements as f64) * p.ln() / (2.0_f64.ln().powi(2))).ceil();
        let words = if !ideal_bits.is_finite() || ideal_bits >= max_bits as f64 {
            MAX_BLOOM_WORDS
        } else {
            (ideal_bits.max(1.0) as usize)
                .div_ceil(64)
                .clamp(1, MAX_BLOOM_WORDS)
        };
        let num_bits_total = words * 64;
        let num_hashes = ((2.0_f64.ln() * (num_bits_total as f64) / (elements as f64)).ceil()
            as usize)
            .clamp(1, MAX_BLOOM_HASHES);
        let bitset = vec![0; words];
        Self {
            bitset,
            num_bits: num_bits_total,
            num_hashes,
            digest_version: None,
            table_len: None,
            table_sha256: None,
            bloom_sha256: None,
        }
    }

    fn hashes(&self, key: u64) -> Vec<usize> {
        let mut h = FnvHasher::default();
        h.write(&key.to_le_bytes());
        let hash1 = h.finish();

        let mut h2 = FnvHasher::default();
        h2.write(&hash1.to_le_bytes());
        let hash2 = h2.finish();

        let count = self.num_hashes.min(MAX_BLOOM_HASHES);
        let mut res = Vec::with_capacity(count);
        for i in 0..count {
            let combined = hash1.wrapping_add((i as u64).wrapping_mul(hash2));
            res.push((combined % self.num_bits as u64) as usize);
        }
        res
    }

    pub fn add(&mut self, key: u64) {
        if self.num_bits == 0
            || self.num_hashes == 0
            || self.bitset.len().saturating_mul(64) < self.num_bits
        {
            return;
        }
        for idx in self.hashes(key) {
            self.bitset[idx / 64] |= 1u64 << (idx % 64);
        }
    }

    pub fn might_contain(&self, key: u64) -> bool {
        // Fail safe on malformed in-memory filters: return `true` so callers
        // check the underlying SSTable rather than risking a false negative.
        if self.num_bits == 0
            || self.num_hashes == 0
            || self.bitset.len().saturating_mul(64) < self.num_bits
        {
            return true;
        }
        for idx in self.hashes(key) {
            if self.bitset[idx / 64] & (1u64 << (idx % 64)) == 0 {
                return false;
            }
        }
        true
    }
}

/// Per-batch op cap. Exceeding it is a caller bug — `commit_batch` and
/// friends reject the batch — but the raft storage adapter must never
/// construct one bigger: follower catch-up, log purge, and snapshot
/// install can carry far more ops than a client batch, so they commit
/// in chunks of this size (`WriteBatch::MAX_OPS`).
pub const MAX_BATCH_SIZE: usize = 10_000;
pub use omnikv_codec::MAX_KEY_SIZE;
pub(crate) use omnikv_codec::{MAX_ENCODED_VALUE_SIZE, MAX_VALUE_SIZE, UNCOMPRESSED_FLAG};
const NUM_SHARDS: usize = 16;

pub(crate) fn validate_key_len(key: &[u8]) -> Result<(), OmniError> {
    if key.len() > MAX_KEY_SIZE {
        return Err(OmniError::IoError(format!(
            "key length {} exceeds maximum representable length {MAX_KEY_SIZE}",
            key.len()
        )));
    }
    Ok(())
}

type ValuePointer = (u64, u64, u32, u64);
type BlockCacheKey = (u64, u64, u64, u32);
type VersionedValuePointers = std::collections::BTreeMap<u64, ValuePointer>;
type MemtableShard = SkipMap<(Vec<u8>, Reverse<u64>), ValuePointer>;
type Memtable = [MemtableShard; NUM_SHARDS];
type SharedMemtable = Arc<Memtable>;
type SstableHandle = (Arc<Mmap>, Arc<BloomFilter>, String);
type SharedSstables = Arc<Vec<SstableHandle>>;

struct PendingL0Merge<'a> {
    inputs: SharedSstables,
    heap_generation: u64,
    retention_floor: u64,
    output: Option<(SstableHandle, CompactionOutputGuard)>,
    stats: CompactionStats,
    started_at: std::time::Instant,
    // Keep staged files protected from snapshot replacement through cleanup.
    _merge: MutexGuard<'a, ()>,
}

struct PendingBaseMerge<'a> {
    inputs: SharedSstables,
    base: Arc<Mmap>,
    base_path: String,
    heap_generation: u64,
    retention_floor: u64,
    output: SstableHandle,
    cleanup: CompactionOutputGuard,
    stats: CompactionStats,
    started_at: std::time::Instant,
    _merge: MutexGuard<'a, ()>,
}

fn matches_table_prefix(
    inputs: &[SstableHandle],
    live: &[SstableHandle],
    paths: &[String],
) -> bool {
    live.len() >= inputs.len()
        && inputs
            .iter()
            .zip(live)
            .all(|(a, b)| Arc::ptr_eq(&a.0, &b.0) && a.2 == b.2)
        && paths.iter().eq(live.iter().map(|file| &file.2))
}

fn retain_versions_needed_by_floor(
    versions: &mut VersionedValuePointers,
    retention_floor: Option<u64>,
) {
    let Some(latest_seq) = versions.keys().next_back().copied() else {
        return;
    };
    let predecessor_for_retention_floor =
        retention_floor.and_then(|floor| versions.range(..=floor).next_back().map(|(&seq, _)| seq));

    versions.retain(|seq, _| {
        *seq == latest_seq
            || retention_floor.is_some_and(|floor| *seq >= floor)
            || predecessor_for_retention_floor == Some(*seq)
    });
}

fn insert_record_version(merged: &mut BTreeMap<Vec<u8>, VersionedValuePointers>, rec: &OmniRecord) {
    merged.entry(rec.key.clone()).or_default().insert(
        rec.seq,
        (rec.offset, rec.length, rec.payload_crc32, rec.expiry),
    );
}

#[inline]
pub fn shard_idx(key: &[u8]) -> usize {
    let mut h = FnvHasher::default();
    key.hash(&mut h);
    (h.finish() as usize) % NUM_SHARDS
}

#[derive(Default)]
struct BatchKeyIndex {
    positions: HashMap<Vec<u8>, Vec<usize>>,
    active: bool,
    indexed_len: usize,
}

impl BatchKeyIndex {
    fn clear(&mut self) {
        self.positions.clear();
        self.active = false;
        self.indexed_len = 0;
    }

    fn invalidate(&mut self) {
        self.positions.clear();
        self.active = false;
        self.indexed_len = 0;
    }

    fn rebuild<'a>(&mut self, keys: impl ExactSizeIterator<Item = &'a [u8]>) {
        self.positions.clear();
        let len = keys.len();
        for (idx, key) in keys.enumerate() {
            self.positions.entry(key.to_vec()).or_default().push(idx);
        }
        self.active = true;
        self.indexed_len = len;
    }

    fn record_push(&mut self, key: &[u8], idx: usize, new_len: usize) -> bool {
        if !self.active {
            return true;
        }
        if self.indexed_len + 1 != new_len {
            return false;
        }
        self.positions.entry(key.to_vec()).or_default().push(idx);
        self.indexed_len = new_len;
        true
    }
}

/// A single buffered write entry `(raw_key_bytes, value, expiry_epoch_secs)`.
pub type BufferedWrite = (Vec<u8>, String, u64);

#[derive(Default)]
pub struct WriteBatch {
    pub(crate) buffered_writes: Vec<BufferedWrite>,
    pub(crate) buffered_deletes: Vec<Vec<u8>>,
    write_index: BatchKeyIndex,
    delete_index: BatchKeyIndex,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the buffered `(key_bytes, value, expiry)` writes in staging order.
    pub fn writes(&self) -> &[BufferedWrite] {
        &self.buffered_writes
    }

    /// Returns the buffered raw delete keys in staging order.
    pub fn deletes(&self) -> &[Vec<u8>] {
        &self.buffered_deletes
    }

    /// Consumes the batch and returns `(buffered_writes, buffered_deletes)`.
    pub fn into_parts(self) -> (Vec<BufferedWrite>, Vec<Vec<u8>>) {
        (self.buffered_writes, self.buffered_deletes)
    }

    /// Constructs a `WriteBatch` directly from raw write/delete vectors without
    /// running `set*`/`delete` preflight checks (used for internal merges and
    /// commit-path validation tests).
    #[doc(hidden)]
    pub fn from_raw_parts(
        buffered_writes: Vec<BufferedWrite>,
        buffered_deletes: Vec<Vec<u8>>,
    ) -> Self {
        Self {
            buffered_writes,
            buffered_deletes,
            write_index: BatchKeyIndex::default(),
            delete_index: BatchKeyIndex::default(),
        }
    }

    pub(crate) fn retain_writes(&mut self, mut predicate: impl FnMut(&[u8]) -> bool) {
        self.buffered_writes
            .retain(|(key, _, _)| predicate(key.as_slice()));
        self.write_index.invalidate();
    }

    fn rebuild_write_index(&mut self) {
        self.write_index
            .rebuild(self.buffered_writes.iter().map(|(k, _, _)| k.as_slice()));
    }

    fn rebuild_delete_index(&mut self) {
        self.delete_index
            .rebuild(self.buffered_deletes.iter().map(Vec::as_slice));
    }

    fn ensure_write_index(&mut self) {
        if !self.write_index.active || self.write_index.indexed_len != self.buffered_writes.len() {
            self.rebuild_write_index();
        }
    }

    fn ensure_delete_index(&mut self) {
        if !self.delete_index.active || self.delete_index.indexed_len != self.buffered_deletes.len()
        {
            self.rebuild_delete_index();
        }
    }

    fn remove_key_from_writes(&mut self, key_bytes: &[u8]) {
        let Some(mut indices) = self.write_index.positions.remove(key_bytes) else {
            return;
        };
        indices.sort_unstable();
        for idx in indices.into_iter().rev() {
            let Some(last_idx) = self.buffered_writes.len().checked_sub(1) else {
                self.rebuild_write_index();
                return;
            };
            let matches_idx = self
                .buffered_writes
                .get(idx)
                .is_some_and(|(k, _, _)| k.as_slice() == key_bytes);
            let safe_swap = matches_idx
                && (idx == last_idx
                    || self
                        .write_index
                        .positions
                        .get(&self.buffered_writes[last_idx].0)
                        .is_some_and(|pos| pos.len() == 1 && pos[0] == last_idx));
            if !safe_swap {
                self.buffered_writes
                    .retain(|(k, _, _)| k.as_slice() != key_bytes);
                self.rebuild_write_index();
                return;
            }
            self.buffered_writes.swap_remove(idx);
            if idx != last_idx {
                let moved_key = &self.buffered_writes[idx].0;
                if let Some(moved_positions) = self.write_index.positions.get_mut(moved_key) {
                    moved_positions[0] = idx;
                }
            }
        }
        self.write_index.indexed_len = self.buffered_writes.len();
    }

    fn remove_key_from_deletes(&mut self, key_bytes: &[u8]) {
        let Some(mut indices) = self.delete_index.positions.remove(key_bytes) else {
            return;
        };
        indices.sort_unstable();
        for idx in indices.into_iter().rev() {
            let Some(last_idx) = self.buffered_deletes.len().checked_sub(1) else {
                self.rebuild_delete_index();
                return;
            };
            if self
                .buffered_deletes
                .get(idx)
                .is_none_or(|k| k.as_slice() != key_bytes)
            {
                self.buffered_deletes.retain(|k| k.as_slice() != key_bytes);
                self.rebuild_delete_index();
                return;
            }
            self.buffered_deletes.swap_remove(idx);
            if idx != last_idx {
                let moved_key = &self.buffered_deletes[idx];
                if let Some(moved_positions) = self.delete_index.positions.get_mut(moved_key)
                    && let Some(slot) = moved_positions.iter_mut().find(|p| **p == last_idx)
                {
                    *slot = idx;
                }
            }
        }
        self.delete_index.indexed_len = self.buffered_deletes.len();
    }

    fn push_write_inner(
        &mut self,
        key: &str,
        value: String,
        expiry: u64,
        enforce_max_ops: bool,
    ) -> Result<(), OmniError> {
        validate_key_len(key.as_bytes())?;
        if value.len() > MAX_VALUE_SIZE {
            return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
        }
        let key_bytes = string_to_key(key);
        let removed = if self.buffered_deletes.is_empty() {
            0
        } else {
            self.ensure_delete_index();
            self.delete_index
                .positions
                .get(&key_bytes)
                .map_or(0, Vec::len)
        };
        if enforce_max_ops && self.op_count().saturating_sub(removed) >= MAX_BATCH_SIZE {
            return Err(OmniError::BatchTooLarge(MAX_BATCH_SIZE));
        }
        if removed > 0 {
            self.remove_key_from_deletes(&key_bytes);
        }
        let write_idx = self.buffered_writes.len();
        self.buffered_writes.push((key_bytes, value, expiry));
        let new_len = self.buffered_writes.len();
        if !self
            .write_index
            .record_push(&self.buffered_writes[write_idx].0, write_idx, new_len)
        {
            self.rebuild_write_index();
        }
        Ok(())
    }

    pub fn set(&mut self, key: &str, value: String) -> Result<(), OmniError> {
        self.set_with_ttl(key, value, 0)
    }
    pub fn set_with_ttl(
        &mut self,
        key: &str,
        value: String,
        ttl_secs: u64,
    ) -> Result<(), OmniError> {
        let expiry = if ttl_secs > 0 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                .saturating_add(ttl_secs)
        } else {
            0
        };
        self.push_write_inner(key, value, expiry, true)
    }
    /// Writes a key with an ABSOLUTE unix-expiry timestamp (0 = never),
    /// the storage-level primitive `set_with_ttl` computes from now.
    /// The raft apply path needs this: a replicated entry carries the
    /// expiry the originating node computed, and re-deriving it from
    /// `now + ttl` on every follower would drift the expiry forward by
    /// the replication delay on every hop.
    pub fn set_with_expiry(
        &mut self,
        key: &str,
        value: String,
        expiry: u64,
    ) -> Result<(), OmniError> {
        self.push_write_inner(key, value, expiry, true)
    }

    /// Appends an internal metadata write (such as Raft's `last_applied`
    /// bookmark) that must commit atomically with a full user batch, even when
    /// the user entry already reached [`MAX_OPS`](Self::MAX_OPS). Still
    /// enforces [`MAX_KEY_SIZE`] and [`MAX_VALUE_SIZE`].
    pub(crate) fn set_internal_meta(&mut self, key: &str, value: String) -> Result<(), OmniError> {
        self.push_write_inner(key, value, 0, false)
    }

    pub fn delete(&mut self, key: &str) -> Result<(), OmniError> {
        validate_key_len(key.as_bytes())?;
        let key_bytes = string_to_key(key);
        let removed = if self.buffered_writes.is_empty() {
            0
        } else {
            self.ensure_write_index();
            self.write_index
                .positions
                .get(&key_bytes)
                .map_or(0, Vec::len)
        };
        if self.op_count().saturating_sub(removed) >= MAX_BATCH_SIZE {
            return Err(OmniError::BatchTooLarge(MAX_BATCH_SIZE));
        }
        if removed > 0 {
            self.remove_key_from_writes(&key_bytes);
        }
        let del_idx = self.buffered_deletes.len();
        self.buffered_deletes.push(key_bytes);
        let new_len = self.buffered_deletes.len();
        if !self
            .delete_index
            .record_push(&self.buffered_deletes[del_idx], del_idx, new_len)
        {
            self.rebuild_delete_index();
        }
        Ok(())
    }
    pub fn is_empty(&self) -> bool {
        self.buffered_writes.is_empty() && self.buffered_deletes.is_empty()
    }
    /// Number of operations staged so far. The raft storage adapter
    /// flushes and starts a fresh batch before this reaches
    /// [`MAX_OPS`](Self::MAX_OPS).
    pub fn op_count(&self) -> usize {
        self.buffered_writes.len() + self.buffered_deletes.len()
    }
    /// Empties the batch (e.g. after a chunk was committed), keeping
    /// capacity for the next chunk.
    pub fn clear(&mut self) {
        self.buffered_writes.clear();
        self.buffered_deletes.clear();
        self.write_index.clear();
        self.delete_index.clear();
    }

    /// The op cap every commit path enforces. Raft-side callers that can
    /// legitimately exceed one client batch (catch-up appends, purges,
    /// snapshot installs) chunk their work at this size.
    pub const MAX_OPS: usize = MAX_BATCH_SIZE;
}

/// Baseline on-disk manifest format version (caller-supplied WAL path).
pub const MANIFEST_FORMAT_VERSION: u32 = 1;
/// Manifest format version required whenever `wal_path` is explicitly bound in
/// the manifest, ensuring older v1-only binaries fail closed instead of opening
/// a stale fallback `wal.bin`.
pub const MANIFEST_FORMAT_VERSION_WITH_WAL_PATH: u32 = 2;
/// Readers must understand guarded Raft protocol records before replaying the WAL.
pub const MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL: u32 = 3;
/// Readers must understand the disjoint embedded namespace key ranges.
pub const MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES: u32 = 4;

fn default_manifest_format_version() -> u32 {
    MANIFEST_FORMAT_VERSION
}

/// Database-owned ledger file recording restore generations created by OmniKV's
/// crash-atomic overwrite restore so startup scavenging only reclaims
/// positively owned generations and never deletes unrecognized user entries.
pub(crate) const RESTORE_GENERATIONS_LEDGER: &str = ".omnikv_restore_generations.json";

#[derive(Debug, Default, serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RestoreGenerationLedger {
    pub generations: Vec<RestoreGenerationRecord>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RestoreGenerationRecord {
    pub dir_name: String,
    pub wal_name: String,
}

pub(crate) fn is_safe_restore_gen_dir_name(name: &str) -> bool {
    let mut comps = Path::new(name).components();
    matches!(comps.next(), Some(std::path::Component::Normal(_)))
        && comps.next().is_none()
        && name.starts_with("restore_gen_")
}

pub(crate) fn is_safe_restore_gen_wal_name(name: &str) -> bool {
    let mut comps = Path::new(name).components();
    matches!(comps.next(), Some(std::path::Component::Normal(_)))
        && comps.next().is_none()
        && name.starts_with("wal.restore_gen_")
        && Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("bin"))
}

pub(crate) fn load_restore_generation_ledger_strict(
    data_dir: &Path,
) -> Result<Option<RestoreGenerationLedger>, OmniError> {
    let ledger_path = data_dir.join(RESTORE_GENERATIONS_LEDGER);
    let meta = match std::fs::symlink_metadata(&ledger_path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(OmniError::IoError(format!(
                "inspect restore generation ledger '{}': {err}",
                ledger_path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(OmniError::IoError(format!(
            "restore generation ledger '{}' is not a regular file",
            ledger_path.display()
        )));
    }
    let bytes = std::fs::read(&ledger_path).map_err(|e| {
        OmniError::IoError(format!(
            "read restore generation ledger '{}': {e}",
            ledger_path.display()
        ))
    })?;
    let ledger = serde_json::from_slice(&bytes).map_err(|e| {
        OmniError::IoError(format!(
            "parse restore generation ledger '{}': {e}",
            ledger_path.display()
        ))
    })?;
    Ok(Some(ledger))
}

pub(crate) fn save_restore_generation_ledger(
    data_dir: &Path,
    ledger: &RestoreGenerationLedger,
) -> Result<(), OmniError> {
    let ledger_path = data_dir.join(RESTORE_GENERATIONS_LEDGER);
    match std::fs::symlink_metadata(&ledger_path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_file() => {
            return Err(OmniError::IoError(format!(
                "refusing to overwrite non-regular restore generation ledger '{}'",
                ledger_path.display()
            )));
        }
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(OmniError::IoError(format!(
                "inspect restore generation ledger '{}': {err}",
                ledger_path.display()
            )));
        }
    }
    let ledger_path_str = ledger_path.to_str().ok_or_else(|| {
        OmniError::IoError("restore generation ledger path is not valid UTF-8".into())
    })?;
    let bytes = serde_json::to_vec(ledger)
        .map_err(|e| OmniError::IoError(format!("serialize restore generation ledger: {e}")))?;
    atomic_replace_checked(ledger_path_str, &bytes, None, None)
        .map_err(AtomicReplaceError::into_omni_error)
}

pub(crate) fn record_restore_generation_in_ledger(
    data_dir: &Path,
    record: RestoreGenerationRecord,
) -> Result<(), OmniError> {
    let mut ledger = load_restore_generation_ledger_strict(data_dir)?.unwrap_or_default();
    if !ledger.generations.contains(&record) {
        ledger.generations.push(record);
    }
    save_restore_generation_ledger(data_dir, &ledger)
}

pub(crate) fn remove_restore_generation_from_ledger(
    data_dir: &Path,
    record: &RestoreGenerationRecord,
) {
    let Ok(Some(mut ledger)) = load_restore_generation_ledger_strict(data_dir) else {
        return;
    };
    let before = ledger.generations.len();
    ledger.generations.retain(|existing| existing != record);
    if ledger.generations.len() == before {
        return;
    }
    if ledger.generations.is_empty() {
        let ledger_path = data_dir.join(RESTORE_GENERATIONS_LEDGER);
        if std::fs::symlink_metadata(&ledger_path)
            .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.is_file())
        {
            let _ = std::fs::remove_file(&ledger_path);
            let _ = sync_dir_path(data_dir);
        }
    } else {
        let _ = save_restore_generation_ledger(data_dir, &ledger);
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
pub struct Manifest {
    pub heap_path: String,
    pub base_path: String,
    pub sstables: Vec<String>,
    #[serde(default)]
    pub l1_sstables: Vec<String>,
    #[serde(default)]
    pub max_seq: u64,
    /// Highest MVCC sequence already rewritten into the current base/heap files
    /// by heap GC. WAL replay skips records with `seq <= wal_checkpoint_seq` so
    /// a crash before `wal.clear()` can never replay old-heap offsets into a
    /// replacement heap.
    #[serde(default)]
    pub wal_checkpoint_seq: u64,
    /// Minimum MVCC `read_seq` valid against the persisted storage topology,
    /// advanced by Raft snapshot installation so stale pre-install snapshots
    /// stay rejected even after restart.
    #[serde(default)]
    pub read_seq_floor: u64,
    /// A bound WAL requires manifest version 2 or later and must exist on open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_path: Option<String>,
    /// Format version. Missing in old manifests → treated as v1.
    #[serde(default = "default_manifest_format_version")]
    pub format_version: u32,
}

impl Manifest {
    pub fn load(path: &str) -> Result<Self, OmniError> {
        let content = std::fs::read_to_string(path)?;
        let m: Self =
            serde_json::from_str(&content).map_err(|e| OmniError::IoError(e.to_string()))?;
        m.check_supported_version()?;
        if m.wal_path.is_some() && m.format_version < MANIFEST_FORMAT_VERSION_WITH_WAL_PATH {
            return Err(OmniError::IoError(format!(
                "corrupt manifest: wal_path requires format_version >= {MANIFEST_FORMAT_VERSION_WITH_WAL_PATH}, found {}",
                m.format_version
            )));
        }
        Ok(m)
    }

    fn check_supported_version(&self) -> Result<(), OmniError> {
        if self.format_version > MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES {
            return Err(OmniError::UnsupportedVersion {
                found: self.format_version,
                supported: MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES,
            });
        }
        Ok(())
    }

    pub(crate) fn required_version(&self) -> u32 {
        if self.format_version >= MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL {
            self.format_version
        } else if self.wal_path.is_some() {
            MANIFEST_FORMAT_VERSION_WITH_WAL_PATH
        } else {
            MANIFEST_FORMAT_VERSION
        }
    }

    fn save_checked(&self, path: &str) -> Result<(), AtomicReplaceError> {
        self.check_supported_version()
            .map_err(AtomicReplaceError::BeforeRename)?;
        let mut to_save = self.clone();
        to_save.format_version = self.required_version();
        let content = serde_json::to_string(&to_save).map_err(|e| {
            AtomicReplaceError::BeforeRename(OmniError::IoError(format!(
                "Manifest serialize: {}",
                e
            )))
        })?;
        atomic_replace_checked(
            path,
            content.as_bytes(),
            Some("manifest::before_rename"),
            Some("manifest::sync_dir_after_rename"),
        )
    }

    pub fn save(&self, path: &str) -> Result<(), OmniError> {
        self.save_checked(path)
            .map_err(AtomicReplaceError::into_omni_error)
    }
}

pub struct Metrics {
    pub read_latencies: Mutex<hdrhistogram::Histogram<u64>>,
    pub commit_latencies: Mutex<hdrhistogram::Histogram<u64>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            read_latencies: Mutex::new(
                hdrhistogram::Histogram::<u64>::new_with_bounds(1, 10_000_000, 3).unwrap_or_else(
                    |_| {
                        hdrhistogram::Histogram::new(3)
                            .expect("default histogram precision must be valid")
                    },
                ),
            ),
            commit_latencies: Mutex::new(
                hdrhistogram::Histogram::<u64>::new_with_bounds(1, 10_000_000, 3).unwrap_or_else(
                    |_| {
                        hdrhistogram::Histogram::new(3)
                            .expect("default histogram precision must be valid")
                    },
                ),
            ),
        }
    }
}

const SCAN_BUFFER_INITIAL_CAPACITY: usize = 8 * 1024;
const SCAN_BUFFER_MAX_RETAINED: usize = 64 * 1024;
const SCAN_BUFFER_POOL_MAX_BUFFERS: usize = 64;

#[derive(Default)]
struct ScanBufferPool {
    buffers: Mutex<Vec<Vec<u8>>>,
}

impl ScanBufferPool {
    fn acquire(self: &Arc<Self>) -> PooledScanBuffer {
        let buffer = self
            .buffers
            .lock()
            .ok()
            .and_then(|mut buffers| buffers.pop())
            .unwrap_or_else(|| Vec::with_capacity(SCAN_BUFFER_INITIAL_CAPACITY));

        PooledScanBuffer {
            pool: self.clone(),
            buffer: Some(buffer),
        }
    }

    fn available(&self) -> usize {
        self.buffers
            .lock()
            .map(|buffers| buffers.len())
            .unwrap_or_default()
    }

    fn clear(&self) {
        if let Ok(mut buffers) = self.buffers.lock() {
            buffers.clear();
        }
    }

    fn release(&self, mut buffer: Vec<u8>) {
        if buffer.capacity() > SCAN_BUFFER_MAX_RETAINED {
            return;
        }
        buffer.clear();
        if let Ok(mut buffers) = self.buffers.lock()
            && buffers.len() < SCAN_BUFFER_POOL_MAX_BUFFERS
        {
            buffers.push(buffer);
        }
    }
}

struct PooledScanBuffer {
    pool: Arc<ScanBufferPool>,
    buffer: Option<Vec<u8>>,
}

impl PooledScanBuffer {
    fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        self.buffer
            .as_mut()
            .expect("pooled scan buffer is present until drop")
    }
}

impl Drop for PooledScanBuffer {
    fn drop(&mut self) {
        if let Some(buffer) = self.buffer.take() {
            self.pool.release(buffer);
        }
    }
}

struct ScanCandidate {
    key: Vec<u8>,
    seq: u64,
    offset: u64,
    length: u64,
    crc: u32,
    expiry: u64,
}

type MemShardRange<'a> = crossbeam_skiplist::map::Range<
    'a,
    (Vec<u8>, Reverse<u64>),
    std::ops::RangeFrom<(Vec<u8>, Reverse<u64>)>,
    (Vec<u8>, Reverse<u64>),
    ValuePointer,
>;

enum MergeSource<'a> {
    MemShard {
        iter: MemShardRange<'a>,
        last_key: Option<Vec<u8>>,
        exhausted: bool,
    },
    Sst {
        iter: SSTableIterator,
        peeked: Option<OmniRecord>,
        exhausted: bool,
    },
}

impl MergeSource<'_> {
    fn next_visible(
        &mut self,
        start_key: &[u8],
        end_bound: ScanEnd<'_>,
        read_seq: u64,
    ) -> Result<Option<ScanCandidate>, OmniError> {
        match self {
            Self::MemShard {
                iter,
                last_key,
                exhausted,
            } => {
                if *exhausted {
                    return Ok(None);
                }
                for entry in iter.by_ref() {
                    let (key, rev_seq) = entry.key();
                    if end_bound.is_past(key) {
                        *exhausted = true;
                        return Ok(None);
                    }
                    let seq = rev_seq.0;
                    if seq > read_seq {
                        continue;
                    }
                    if last_key.as_deref() == Some(key.as_slice()) {
                        continue;
                    }
                    let owned_key = key.clone();
                    *last_key = Some(owned_key.clone());
                    let val = entry.value();
                    return Ok(Some(ScanCandidate {
                        key: owned_key,
                        seq,
                        offset: val.0,
                        length: val.1,
                        crc: val.2,
                        expiry: val.3,
                    }));
                }
                *exhausted = true;
                Ok(None)
            }
            Self::Sst {
                iter,
                peeked,
                exhausted,
            } => {
                if *exhausted {
                    return Ok(None);
                }
                let mut best: Option<OmniRecord> = None;
                loop {
                    let rec = match peeked.take() {
                        Some(rec) => rec,
                        None => match iter.try_next()? {
                            Some(rec) => rec,
                            None => {
                                *exhausted = true;
                                break;
                            }
                        },
                    };
                    if end_bound.is_past(&rec.key) {
                        *exhausted = true;
                        break;
                    }
                    if rec.key.as_slice() < start_key {
                        continue;
                    }
                    if let Some(ref current) = best {
                        if rec.key == current.key {
                            if rec.is_valid() && rec.seq <= read_seq && rec.seq > current.seq {
                                best = Some(rec);
                            }
                            continue;
                        }
                        *peeked = Some(rec);
                        break;
                    }
                    if rec.is_valid() && rec.seq <= read_seq {
                        best = Some(rec);
                    }
                }
                Ok(best.map(|rec| ScanCandidate {
                    key: rec.key,
                    seq: rec.seq,
                    offset: rec.offset,
                    length: rec.length,
                    crc: rec.payload_crc32,
                    expiry: rec.expiry,
                }))
            }
        }
    }
}

struct MergeHeapEntry {
    candidate: ScanCandidate,
    source_id: usize,
}

impl PartialEq for MergeHeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.candidate.key == other.candidate.key
            && self.candidate.seq == other.candidate.seq
            && self.source_id == other.source_id
    }
}

impl Eq for MergeHeapEntry {}

impl Ord for MergeHeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .candidate
            .key
            .cmp(&self.candidate.key)
            .then_with(|| self.candidate.seq.cmp(&other.candidate.seq))
            .then_with(|| other.source_id.cmp(&self.source_id))
    }
}

impl PartialOrd for MergeHeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Copy)]
enum ScanEnd<'a> {
    Inclusive(&'a [u8]),
    Exclusive(&'a [u8]),
    Unbounded,
}

impl ScanEnd<'_> {
    #[inline]
    fn is_past(&self, key: &[u8]) -> bool {
        match *self {
            Self::Inclusive(end) => key > end,
            Self::Exclusive(end) => key >= end,
            Self::Unbounded => false,
        }
    }
}

fn next_unicode_scalar(ch: char) -> Option<char> {
    let code = ch as u32;
    if code == char::MAX as u32 {
        return None;
    }
    let next = if code == 0xD7FF { 0xE000 } else { code + 1 };
    char::from_u32(next)
}

/// A page holds keys and offsets. Fetch values individually from the pinned heap.
pub(crate) struct RangeCursor {
    roots: Arc<StorageRoots>,
    seq: u64,
    now: u64,
    first: Vec<u8>,
    end: Option<Vec<u8>>,
    start: Option<Vec<u8>>,
    page: std::vec::IntoIter<ScanCandidate>,
    buffer: PooledScanBuffer,
}

impl RangeCursor {
    const PAGE_ROWS: usize = 128;
    const PAGE_KEY_BYTES: usize = 64 * 1024;

    pub(crate) fn reset(&mut self) {
        self.start = Some(self.first.clone());
        self.page = Vec::new().into_iter();
    }

    pub(crate) fn try_next(&mut self, db: &OmniKV) -> Result<Option<(String, String)>, OmniError> {
        Ok(self
            .try_next_with_expiry(db)?
            .map(|(key, value, _)| (key, value)))
    }

    pub(crate) fn try_next_with_expiry(
        &mut self,
        db: &OmniKV,
    ) -> Result<Option<(String, String, u64)>, OmniError> {
        if self.page.len() == 0 {
            let Some(start) = self.start.take() else {
                return Ok(None);
            };
            let end = self
                .end
                .as_deref()
                .map_or(ScanEnd::Unbounded, ScanEnd::Exclusive);
            let mut page = Vec::new();
            let mut key_bytes = 0usize;
            db.visit_visible(&self.roots, start, end, self.seq, self.now, |candidate| {
                key_bytes = key_bytes.saturating_add(candidate.key.len());
                page.push(candidate);
                Ok(page.len() < Self::PAGE_ROWS && key_bytes < Self::PAGE_KEY_BYTES)
            })?;
            if (page.len() == Self::PAGE_ROWS || key_bytes >= Self::PAGE_KEY_BYTES)
                && let Some(last) = page.last()
            {
                // The smallest byte string strictly after this key includes a trailing NUL.
                let mut next = last.key.clone();
                next.push(0);
                self.start = Some(next);
            }
            self.page = page.into_iter();
        }
        let Some(candidate) = self.page.next() else {
            return Ok(None);
        };
        let value = db.read_from_heap_with_reader_into(
            &self.roots.heap_reader,
            self.roots.heap_generation,
            candidate.offset,
            candidate.length,
            candidate.crc,
            self.buffer.as_mut_vec(),
        )?;
        Ok(Some((
            key_to_string(&candidate.key),
            value,
            candidate.expiry,
        )))
    }
}

pub struct ScanIterator<'a> {
    db: &'a OmniKV,
    heap_reader: Arc<File>,
    heap_generation: u64,
    candidates: std::vec::IntoIter<ScanCandidate>,
    now: u64,
    read_buffer: PooledScanBuffer,
}

impl ScanIterator<'_> {
    pub(crate) fn try_next(&mut self) -> Result<Option<(String, String)>, OmniError> {
        Ok(self
            .try_next_with_expiry()?
            .map(|(key, value, _)| (key, value)))
    }

    pub(crate) fn try_next_with_expiry(
        &mut self,
    ) -> Result<Option<(String, String, u64)>, OmniError> {
        for candidate in self.candidates.by_ref() {
            if candidate.length == 0 || (candidate.expiry > 0 && candidate.expiry <= self.now) {
                continue;
            }
            let key = key_to_string(&candidate.key);
            let value = self.db.read_from_heap_with_reader_into(
                &self.heap_reader,
                self.heap_generation,
                candidate.offset,
                candidate.length,
                candidate.crc,
                self.read_buffer.as_mut_vec(),
            )?;
            return Ok(Some((key, value, candidate.expiry)));
        }
        Ok(None)
    }
}

impl Iterator for ScanIterator<'_> {
    type Item = (String, String);

    fn next(&mut self) -> Option<Self::Item> {
        // Preserve the legacy infallible iterator contract. Collected scans
        // use try_next directly so a heap error cannot become partial success.
        self.try_next().ok().flatten()
    }
}

#[derive(Clone)]
enum SSTableData {
    Mmap(Arc<Mmap>),
    Bytes(Arc<[u8]>),
}

impl SSTableData {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mmap(mmap) => mmap,
            Self::Bytes(bytes) => bytes,
        }
    }
}

use omnikv_codec::ValidatedSstableLayout;

pub struct SSTableReader {
    data: SSTableData,
}

#[derive(Clone, Copy)]
pub(crate) struct ValidatedTableSummary {
    pub has_records: bool,
    pub max_seq: u64,
    pub max_raft_log_seq: Option<u64>,
    pub table_len: u64,
    pub table_sha256: [u8; 32],
}

impl SSTableReader {
    /// Creates a reader from arbitrary bytes.
    ///
    /// This copies into an owned `Arc<[u8]>` so iterators derived from this
    /// reader can outlive the source byte slice. Production mmap paths should
    /// use `from_mmap` to avoid copying table files.
    pub fn new(data: &[u8]) -> Self {
        Self {
            data: SSTableData::Bytes(Arc::<[u8]>::from(data)),
        }
    }

    pub fn from_mmap(mmap: Arc<Mmap>) -> Self {
        Self {
            data: SSTableData::Mmap(mmap),
        }
    }

    /// Validates the complete `OMNIV2**` footer and sparse-index layout.
    ///
    /// Every valid `OMNIV2**` table writes:
    /// `records[0..index_offset]`, `num_entries: u64`, `num_entries` packed
    /// `(key_len: u16, key, offset: u64)` entries, `index_offset: u64`, and
    /// `b"OMNIV2**"`.
    /// - When `index_offset == 0`, requires `num_entries == 0 && data.len() == 24`
    ///   (matching `SSTableWriter::finish` on an empty table) so a zeroed footer
    ///   offset on a non-empty table fails closed.
    /// - When `index_offset > 0`, requires `num_entries >= 1`, exact byte
    ///   consumption of `index_offset..data.len() - 16`, `entries[0].1 == 0`,
    ///   strictly increasing offsets `< index_offset`, and non-decreasing keys.
    /// - Only accepts a 4096-byte all-zero file when `allow_legacy_zero_base`
    ///   is `true` (backed by manifest evidence that the table is an untouched
    ///   pre-v2 placeholder).
    fn parse_strict_sstable_layout(
        data: &[u8],
        allow_legacy_zero_base: bool,
    ) -> Result<ValidatedSstableLayout, OmniError> {
        omnikv_codec::parse_strict_sstable_layout(data, allow_legacy_zero_base)
            .map_err(|msg| OmniError::IoError(msg.into()))
    }

    /// Validates the `OMNIV2**` footer, sparse-index alignment, every record's
    /// CRC32 and `data_end` boundary, and strict non-decreasing key ordering
    /// once at table load or publication time so malformed tables fail closed
    /// before entering `StorageRoots`.
    ///
    /// Returns a [`ValidatedTableSummary`] containing whether the table holds
    /// records along with its byte length and full-table SHA-256 digest for
    /// versioned sidecar binding.
    pub(crate) fn validate_table_layout(
        data: &[u8],
        allow_legacy_zero_base: bool,
    ) -> Result<ValidatedTableSummary, OmniError> {
        use sha2::{Digest, Sha256};

        let mut max_seq = 0u64;
        let mut max_raft_log_seq = None;
        let has_records = Self::validate_all_records_with(data, allow_legacy_zero_base, |rec| {
            if rec.seq > max_seq {
                max_seq = rec.seq;
            }
            if rec
                .key
                .starts_with(crate::raft_storage::RAFT_LOG_PREFIX.as_bytes())
            {
                max_raft_log_seq = max_raft_log_seq.max(Some(rec.seq));
            }
            Ok(())
        })?;
        Ok(ValidatedTableSummary {
            has_records,
            max_seq,
            max_raft_log_seq,
            table_len: data.len() as u64,
            table_sha256: Sha256::digest(data).into(),
        })
    }

    /// Validates the SSTable layout and exhaustively decodes every record in
    /// place (verifying sparse-index alignment, every per-record CRC32,
    /// `data_end` boundary, and non-decreasing key order), preserving the
    /// legacy 4096-byte zero base exception when `allow_legacy_zero_base` is
    /// `true`. Returns `Ok(true)` when the table contains at least one record.
    pub(crate) fn validate_all_records(
        data: &[u8],
        allow_legacy_zero_base: bool,
    ) -> Result<bool, OmniError> {
        Self::validate_all_records_with(data, allow_legacy_zero_base, |_| Ok(()))
    }

    /// Same as [`Self::validate_all_records`], invoking `on_record` for every
    /// validated record (used by backup creation to verify heap payloads
    /// without parsing SSTables twice).
    pub(crate) fn validate_all_records_with<F>(
        data: &[u8],
        allow_legacy_zero_base: bool,
        mut on_record: F,
    ) -> Result<bool, OmniError>
    where
        F: FnMut(&OmniRecord) -> Result<(), OmniError>,
    {
        let layout = Self::parse_strict_sstable_layout(data, allow_legacy_zero_base)?;
        let mut offset = 0usize;
        let mut next_index_pos = 0usize;
        let mut prev_key: Option<&[u8]> = None;

        while offset < layout.data_end {
            if let Some((_, expected_off)) = layout.index_entries.get(next_index_pos)
                && offset > *expected_off
            {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable sparse index: block offset {expected_off} does not align with a record boundary"
                )));
            }
            let Some((rec, len)) = OmniRecord::decode(&data[offset..layout.data_end]) else {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable record at byte offset {offset} (data_end={})",
                    layout.data_end
                )));
            };
            let rec_start = offset;
            let rec_end = offset + len;
            let key_start = rec_start + 10;
            let key_slice = &data[key_start..key_start + rec.key.len()];
            if let Some(prev) = prev_key
                && key_slice < prev
            {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable record at byte offset {rec_start}: out-of-order key"
                )));
            }
            prev_key = Some(key_slice);

            if let Some((expected_key_range, expected_off)) =
                layout.index_entries.get(next_index_pos)
                && rec_start == *expected_off
            {
                if key_slice != &data[expected_key_range.clone()] {
                    return Err(OmniError::IoError(format!(
                        "corrupt SSTable sparse index: key mismatch at block offset {rec_start}"
                    )));
                }
                next_index_pos += 1;
            }
            if let Some((_, next_off)) = layout.index_entries.get(next_index_pos)
                && *next_off < rec_end
            {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable sparse index: block offset {next_off} falls inside record [{rec_start}..{rec_end})"
                )));
            }
            on_record(&rec)?;
            offset = rec_end;
        }

        if next_index_pos != layout.index_entries.len() {
            return Err(OmniError::IoError(
                "corrupt SSTable sparse index: unmatched trailing index entries".into(),
            ));
        }
        Ok(layout.data_end > 0)
    }

    /// Resolves `(data_end, start_offset)` for strict internal read paths
    /// (`find_with_seq`, `try_iter_from`).
    ///
    /// Fails closed on any malformed `OMNIV2**` footer/index or missing magic
    /// (unless `allow_legacy_zero_base` is `true` for a manifest-backed
    /// 4096-byte zero placeholder). Uses strict `<` so multiple MVCC versions
    /// of `target` spanning a sparse-index block boundary remain reachable from
    /// the preceding block.
    fn resolve_strict_read_offsets(
        data: &[u8],
        target: &[u8],
        allow_legacy_zero_base: bool,
    ) -> Result<(usize, usize), OmniError> {
        let mut start = 0;
        let mut searching = true;
        let end = omnikv_codec::validate_strict_sstable_layout_with(
            data,
            allow_legacy_zero_base,
            |key, offset, _| {
                if searching {
                    searching = &data[key] < target;
                    if searching {
                        start = offset;
                    }
                }
            },
        )
        .map_err(|msg| OmniError::IoError(msg.into()))?;
        Ok((end, start))
    }

    /// Resolves `(data_end, start_offset, fallback_offsets)` for the public
    /// infallible best-effort inspection APIs (`SSTableReader::find`,
    /// `SSTableReader::iter_from`).
    ///
    /// For `OMNIV2**` tables, parses and validates the complete sparse-index
    /// layout (returning `data_end = 0` on malformed footers or indices) and
    /// queues later matching block offsets so callers inspecting a single
    /// partially damaged table can recover intact blocks. For raw-record slices
    /// without `OMNIV2**` magic, scans linearly from `0..data.len()`.
    fn resolve_best_effort_read_offsets(
        data: &[u8],
        target: &[u8],
        only_equal_key: bool,
    ) -> (usize, usize, std::collections::VecDeque<usize>) {
        if data.len() >= 16 && &data[data.len() - 8..] == b"OMNIV2**" {
            let Ok(layout) = Self::parse_strict_sstable_layout(data, false) else {
                return (0, 0, std::collections::VecDeque::new());
            };
            if layout.data_end == 0 || layout.index_entries.is_empty() {
                return (layout.data_end, 0, std::collections::VecDeque::new());
            }

            let idx = layout
                .index_entries
                .partition_point(|(key_range, _)| &data[key_range.clone()] < target);
            let start = if idx == 0 {
                0
            } else {
                layout.index_entries[idx - 1].1
            };

            let mut fallbacks = std::collections::VecDeque::new();
            let mut last_queued = start;
            for (key_range, off) in &layout.index_entries[idx..] {
                if only_equal_key && &data[key_range.clone()] != target {
                    break;
                }
                if *off > last_queued && *off < layout.data_end {
                    fallbacks.push_back(*off);
                    last_queued = *off;
                }
            }
            return (layout.data_end, start, fallbacks);
        }

        (data.len(), 0, std::collections::VecDeque::new())
    }

    pub fn find(&self, target_key: &[u8], read_seq: u64) -> Option<(u64, u64, u32, u64)> {
        let data = self.data.as_slice();
        let (data_end, mut offset, mut fallback_offsets) =
            Self::resolve_best_effort_read_offsets(data, target_key, true);
        let mut best: Option<(u64, ValuePointer)> = None;

        'walk: while offset < data_end {
            if let Some((rec, len)) = OmniRecord::decode(&data[offset..data_end]) {
                offset += len;
                if rec.key.as_slice() > target_key {
                    break;
                }
                if rec.key.as_slice() == target_key
                    && rec.seq <= read_seq
                    && best.is_none_or(|(best_seq, _)| rec.seq > best_seq)
                {
                    best = Some((
                        rec.seq,
                        (rec.offset, rec.length, rec.payload_crc32, rec.expiry),
                    ));
                }
            } else {
                while let Some(fb) = fallback_offsets.pop_front() {
                    if fb > offset && fb < data_end {
                        offset = fb;
                        continue 'walk;
                    }
                }
                break;
            }
        }
        best.map(|(_, ptr)| ptr)
    }

    pub(crate) fn find_with_seq(
        &self,
        target_key: &[u8],
        read_seq: u64,
        allow_legacy_zero_base: bool,
    ) -> Result<Option<(u64, ValuePointer)>, OmniError> {
        let data = self.data.as_slice();
        let (data_end, mut offset) =
            Self::resolve_strict_read_offsets(data, target_key, allow_legacy_zero_base)?;
        let mut best: Option<(u64, ValuePointer)> = None;

        while offset < data_end {
            let Some((rec, len)) = OmniRecord::decode(&data[offset..data_end]) else {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable record at byte offset {offset} (data_end={data_end})"
                )));
            };
            offset += len;
            if rec.key.as_slice() > target_key {
                break;
            }
            if rec.key.as_slice() == target_key
                && rec.seq <= read_seq
                && best.is_none_or(|(best_seq, _)| rec.seq > best_seq)
            {
                best = Some((
                    rec.seq,
                    (rec.offset, rec.length, rec.payload_crc32, rec.expiry),
                ));
            }
        }
        Ok(best)
    }

    pub(crate) fn try_iter_from(
        &self,
        start_key: &[u8],
        allow_legacy_zero_base: bool,
    ) -> Result<SSTableIterator, OmniError> {
        let (data_end, offset) = Self::resolve_strict_read_offsets(
            self.data.as_slice(),
            start_key,
            allow_legacy_zero_base,
        )?;
        Ok(SSTableIterator {
            data: self.data.clone(),
            offset,
            data_end,
            fallback_offsets: std::collections::VecDeque::new(),
            strict: true,
        })
    }

    pub fn iter_from(&self, start_key: &[u8]) -> SSTableIterator {
        let (data_end, offset, fallback_offsets) =
            Self::resolve_best_effort_read_offsets(self.data.as_slice(), start_key, false);
        SSTableIterator {
            data: self.data.clone(),
            offset,
            data_end,
            fallback_offsets,
            strict: false,
        }
    }

    /// Strict fail-closed full-table scan for compaction, heap GC, and L0
    /// tombstone safety checks.
    ///
    /// Validates the complete `OMNIV2**` footer and sparse-index structure
    /// upfront, then verifies every record CRC and confirms every sparse-index
    /// entry aligns with an exact decoded record boundary and key. Pass
    /// `allow_legacy_zero_base = true` only when the manifest proves the base
    /// table is an untouched pre-v2 placeholder.
    pub(crate) fn try_iter_all(
        &self,
        allow_legacy_zero_base: bool,
    ) -> Result<SSTableCheckedIterator, OmniError> {
        let layout =
            Self::parse_strict_sstable_layout(self.data.as_slice(), allow_legacy_zero_base)?;
        Ok(SSTableCheckedIterator {
            data: self.data.clone(),
            offset: 0,
            data_end: layout.data_end,
            index_entries: layout.index_entries,
            next_index_pos: 0,
            prev_key: None,
            failed: false,
        })
    }
}

pub(crate) struct SSTableCheckedIterator {
    data: SSTableData,
    offset: usize,
    data_end: usize,
    index_entries: Vec<(std::ops::Range<usize>, usize)>,
    next_index_pos: usize,
    prev_key: Option<Vec<u8>>,
    failed: bool,
}

impl Iterator for SSTableCheckedIterator {
    type Item = Result<OmniRecord, OmniError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.offset >= self.data_end {
            if self.next_index_pos < self.index_entries.len() {
                self.failed = true;
                return Some(Err(OmniError::IoError(
                    "corrupt SSTable sparse index: unmatched trailing index entries".into(),
                )));
            }
            return None;
        }

        let data = self.data.as_slice();
        if let Some((_, expected_off)) = self.index_entries.get(self.next_index_pos)
            && self.offset > *expected_off
        {
            self.failed = true;
            return Some(Err(OmniError::IoError(format!(
                "corrupt SSTable sparse index: block offset {expected_off} does not align with a record boundary"
            ))));
        }

        let Some((rec, len)) = OmniRecord::decode(&data[self.offset..self.data_end]) else {
            self.failed = true;
            return Some(Err(OmniError::IoError(format!(
                "corrupt SSTable record at byte offset {} (data_end={})",
                self.offset, self.data_end
            ))));
        };

        let rec_start = self.offset;
        let rec_end = self.offset + len;
        if let Some(prev) = self.prev_key.as_deref()
            && rec.key.as_slice() < prev
        {
            self.failed = true;
            return Some(Err(OmniError::IoError(format!(
                "corrupt SSTable record at byte offset {rec_start}: out-of-order key"
            ))));
        }
        if let Some((expected_key_range, expected_off)) =
            self.index_entries.get(self.next_index_pos)
            && rec_start == *expected_off
        {
            if rec.key.as_slice() != &data[expected_key_range.clone()] {
                self.failed = true;
                return Some(Err(OmniError::IoError(format!(
                    "corrupt SSTable sparse index: key mismatch at block offset {rec_start}"
                ))));
            }
            self.next_index_pos += 1;
        }
        if let Some((_, next_off)) = self.index_entries.get(self.next_index_pos)
            && *next_off < rec_end
        {
            self.failed = true;
            return Some(Err(OmniError::IoError(format!(
                "corrupt SSTable sparse index: block offset {next_off} falls inside record [{rec_start}..{rec_end})"
            ))));
        }

        self.prev_key = Some(rec.key.clone());
        self.offset = rec_end;
        if self.offset == self.data_end && self.next_index_pos != self.index_entries.len() {
            self.failed = true;
            return Some(Err(OmniError::IoError(
                "corrupt SSTable sparse index: unmatched index entries at end of data section"
                    .into(),
            )));
        }

        Some(Ok(rec))
    }
}

pub struct SSTableIterator {
    data: SSTableData,
    offset: usize,
    data_end: usize,
    fallback_offsets: std::collections::VecDeque<usize>,
    strict: bool,
}

impl SSTableIterator {
    pub(crate) fn try_next(&mut self) -> Result<Option<OmniRecord>, OmniError> {
        let data = self.data.as_slice();
        'walk: loop {
            if self.offset >= self.data_end {
                return Ok(None);
            }
            if let Some((rec, len)) = OmniRecord::decode(&data[self.offset..self.data_end]) {
                self.offset += len;
                return Ok(Some(rec));
            }
            if self.strict {
                return Err(OmniError::IoError(format!(
                    "corrupt SSTable record at byte offset {} (data_end={})",
                    self.offset, self.data_end
                )));
            }
            while let Some(fb) = self.fallback_offsets.pop_front() {
                if fb > self.offset && fb < self.data_end {
                    self.offset = fb;
                    continue 'walk;
                }
            }
            self.offset = self.data_end;
            return Ok(None);
        }
    }
}

impl Iterator for SSTableIterator {
    type Item = OmniRecord;

    fn next(&mut self) -> Option<Self::Item> {
        self.try_next().ok().flatten()
    }
}

pub struct SSTableWriter<'a> {
    writer: BufWriter<&'a File>,
    offset: usize,
    index: Vec<(Vec<u8>, u64)>,
    current_block_start_key: Option<Vec<u8>>,
    last_key: Option<Vec<u8>>,
    block_size: usize,
}

impl<'a> SSTableWriter<'a> {
    pub(crate) fn empty_table_bytes() -> [u8; 24] {
        omnikv_codec::empty_sstable_bytes()
    }

    pub fn new(file: &'a File) -> Self {
        Self {
            writer: BufWriter::new(file),
            offset: 0,
            index: Vec::new(),
            current_block_start_key: None,
            last_key: None,
            block_size: 4096,
        }
    }

    pub fn append(&mut self, record: &OmniRecord) -> Result<(), OmniError> {
        validate_key_len(&record.key)?;
        if !record.is_valid() {
            return Err(OmniError::IoError("invalid SSTable record CRC32".into()));
        }
        if let Some(prev_key) = self.last_key.as_deref()
            && record.key.as_slice() < prev_key
        {
            return Err(OmniError::IoError(
                "SSTableWriter::append requires keys in non-decreasing order".into(),
            ));
        }
        let bytes = record
            .try_encode()
            .map_err(|e| OmniError::IoError(e.into()))?;

        if self.current_block_start_key.is_none() {
            self.current_block_start_key = Some(record.key.clone());
            self.index.push((record.key.clone(), self.offset as u64));
        }

        self.writer.write_all(&bytes)?;
        self.offset += bytes.len();
        self.last_key = Some(record.key.clone());

        if self.current_block_start_key.is_some()
            && self.offset as u64
                - self
                    .index
                    .last()
                    .expect("current block marker implies at least one index entry")
                    .1
                >= self.block_size as u64
        {
            self.current_block_start_key = None;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<(), OmniError> {
        let index_offset = self.offset as u64;
        self.writer
            .write_all(&(self.index.len() as u64).to_le_bytes())?;
        for (k, off) in &self.index {
            self.writer.write_all(&(k.len() as u16).to_le_bytes())?;
            self.writer.write_all(k)?;
            self.writer.write_all(&off.to_le_bytes())?;
        }
        self.writer.write_all(&index_offset.to_le_bytes())?;
        self.writer.write_all(b"OMNIV2**")?;
        self.writer.flush()?;
        Ok(())
    }
}

/// Single atomic snapshot of all read-visible storage topology.
/// Readers load this once and operate on stable Arc-owned handles — zero locking.
/// Snapshot install replaces this with a single `roots.store(Arc::new(new_roots))`.
/// No mixed-topology window is possible.
#[derive(Clone)]
pub struct StorageRoots {
    pub base_mmap: Arc<Mmap>,
    pub base_bloom: Arc<BloomFilter>,
    pub sstables: SharedSstables,    // L0
    pub l1_sstables: SharedSstables, // L1
    pub memtable: SharedMemtable,
    pub frozen_memtables: Arc<Vec<SharedMemtable>>,
    pub manifest: Arc<Manifest>,
    pub heap_reader: Arc<File>,
    /// Monotonic identifier for the underlying heap file (`heap_reader`),
    /// incremented whenever GC or Raft snapshot installation replaces the heap.
    /// Pairs with byte offsets in `block_cache` so reads captured from an older
    /// root snapshot never read or hit cache entries from a different heap.
    pub heap_generation: u64,
    /// Minimum MVCC `read_seq` valid against this topology. Advanced to the
    /// installed snapshot's floor by Raft `install_snapshot` so pre-install
    /// transactions cannot silently read records from the replacement snapshot.
    pub read_seq_floor: u64,
}

pub(crate) struct SampleChange {
    key: String,
    pointer: ValuePointer,
}

impl SampleChange {
    pub(crate) fn fits_budget(
        &self,
        roots: &StorageRoots,
        remaining: &mut u64,
    ) -> Result<bool, OmniError> {
        let (offset, length, _, _) = self.pointer;
        let encoded = length & !UNCOMPRESSED_FLAG;
        if encoded > *remaining {
            return Ok(false);
        }
        // LZ4 stores the decoded length in the first four bytes of the payload.
        let cost = if length != 0 && length & UNCOMPRESSED_FLAG == 0 {
            if encoded < 4 {
                return Ok(false);
            }
            let mut header = [0; 4];
            wal::read_exact_at_file(&roots.heap_reader, &mut header, offset)?;
            encoded.max(u64::from(u32::from_le_bytes(header)))
        } else {
            encoded
        };
        let Some(left) = remaining.checked_sub(cost) else {
            return Ok(false);
        };
        *remaining = left;
        Ok(true)
    }

    pub(crate) fn read(
        self,
        db: &OmniKV,
        roots: &StorageRoots,
    ) -> Result<(String, Option<String>), OmniError> {
        let (offset, length, crc, _) = self.pointer;
        let value = if length == 0 {
            None
        } else {
            Some(db.read_from_heap_with_reader(
                &roots.heap_reader,
                roots.heap_generation,
                offset,
                length,
                crc,
            )?)
        };
        Ok((self.key, value))
    }
}

impl StorageRoots {
    /// The caller must verify unchanged roots and history after using these keys.
    pub(crate) fn prefix_changes(
        &self,
        prefix: &str,
        after: u64,
        through: u64,
    ) -> Option<Vec<SampleChange>> {
        let end = OmniKV::prefix_successor_str(prefix)?;
        let start = (prefix.as_bytes().to_vec(), Reverse(u64::MAX));
        let end = (end.into_bytes(), Reverse(u64::MAX));
        let mut versions = 1024;
        let mut bytes = 16 * 1024usize;
        let mut changes = Vec::<SampleChange>::new();
        for shard in self.memtable.iter() {
            for entry in shard.range(start.clone()..end.clone()) {
                if versions == 0 {
                    return None;
                }
                versions -= 1;
                let (key, Reverse(seq)) = entry.key();
                if *seq <= after || *seq > through {
                    continue;
                }
                // A key belongs to one shard and all its versions are adjacent.
                if changes
                    .last()
                    .is_some_and(|last| last.key.as_bytes() == key)
                {
                    continue;
                }
                if changes.len() == 32 || entry.value().3 != 0 {
                    return None;
                }
                bytes = bytes.checked_sub(key.len())?;
                changes.push(SampleChange {
                    key: std::str::from_utf8(key).ok()?.to_owned(),
                    pointer: *entry.value(),
                });
            }
        }
        changes.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Some(changes)
    }

    fn merge_sources(&self) -> usize {
        (1 + self.frozen_memtables.len()) * NUM_SHARDS
            + self.sstables.len()
            + self.l1_sstables.len()
            + 1
    }

    fn merge_bytes(&self, start: usize, end: usize) -> usize {
        // Each heap candidate can coexist with one saved or peeked key.
        let per_source =
            size_of::<MergeSource<'_>>() + size_of::<MergeHeapEntry>() + 2 * MAX_KEY_SIZE;
        let shards = (1 + self.frozen_memtables.len()) * NUM_SHARDS;
        self.merge_sources()
            .saturating_mul(per_source)
            .saturating_add(start.saturating_mul(shards + 2))
            .saturating_add(end)
            // Popped and previous keys, temporary records and key conversion.
            .saturating_add(10 * MAX_KEY_SIZE)
    }
}

/// Pure storage recovery result — returned by recover_storage_from_path().
/// All topology data lives here; no background threads are started.
pub(crate) struct RecoveredStorage {
    pub max_raft_log_seq: Option<u64>,
    pub base_mmap: Arc<Mmap>,
    pub base_bloom: Arc<BloomFilter>,
    pub sstables: SharedSstables,
    pub l1_sstables: SharedSstables,
    pub manifest: Arc<Manifest>,
    pub heap_reader: Arc<File>,
    pub heap_file: File,
    pub heap_offset: u64,
    pub wal: wal::WriteAheadLog,
    pub memtable: SharedMemtable,
    pub max_seq: u64,
    /// Highest MVCC sequence actually observed in persisted SSTable records,
    /// WAL records/commit markers, `wal_checkpoint_seq`, or `read_seq_floor`
    /// (excluding `manifest.max_seq`). Used to distinguish a legacy pre-PR-172
    /// exhausted `manifest.max_seq == u64::MAX` (which stored the next sequence)
    /// from an actually overflowed observed sequence.
    pub observed_max_seq: u64,
}

#[derive(Default)]
struct SqlTableLockRegistry {
    locks: Mutex<HashMap<String, Weak<SqlTableLock>>>,
}

impl SqlTableLockRegistry {
    fn get(self: &Arc<Self>, table_name: &str) -> Result<Arc<SqlTableLock>, OmniError> {
        let name = table_name.to_lowercase();
        let mut locks = self
            .locks
            .lock()
            .map_err(|_| OmniError::LockPoisoned("sql_table_locks".into()))?;

        // Upgrade under the registry mutex so every holder and waiter shares
        // one allocation. Only a dead weak entry may be replaced. Do not drop
        // an upgraded Arc here: its last drop re-enters this registry.
        let lock = match locks.get(&name).and_then(Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = Arc::new(SqlTableLock {
                    mutex: Mutex::new(()),
                    name: name.clone(),
                    registry: Arc::downgrade(self),
                });
                locks.insert(name, Arc::downgrade(&lock));
                lock
            }
        };
        drop(locks);
        Ok(lock)
    }
}

pub(crate) struct SqlTableLock {
    mutex: Mutex<()>,
    name: String,
    registry: Weak<SqlTableLockRegistry>,
}

impl SqlTableLock {
    pub(crate) fn lock(&self) -> std::sync::LockResult<MutexGuard<'_, ()>> {
        self.mutex.lock()
    }
}

impl Drop for SqlTableLock {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let Ok(mut locks) = registry.locks.lock() else {
            return;
        };

        // A new lock for the same table may have replaced this dead weak
        // entry concurrently. Only remove the entry if it still points at
        // this exact allocation. Compare the weak pointer without upgrading:
        // dropping a temporary Arc here could recursively lock the registry.
        let is_this_lock = locks
            .get(&self.name)
            .is_some_and(|lock| std::ptr::eq(lock.as_ptr(), std::ptr::from_ref(self)));
        if is_this_lock {
            locks.remove(&self.name);
        }
    }
}

type InFlightWriteKeys = HashMap<Vec<u8>, BTreeMap<u64, usize>>;

struct InFlightWriteGuard<'a> {
    db: &'a OmniKV,
    entries: Vec<(Vec<u8>, u64)>,
}

impl Drop for InFlightWriteGuard<'_> {
    fn drop(&mut self) {
        self.db.unregister_in_flight_write(&self.entries);
    }
}

pub struct OmniKV {
    // ── Single atomic topology root (replaced atomically during snapshot install) ──
    // Reads: load roots once, work on stable Arc handles — zero locking needed.
    // Install: store a new Arc<StorageRoots> — single atomic publish, no mixed-state window.
    pub(crate) roots: ArcSwap<StorageRoots>,

    // ── Durable mutable write handles (outside topology, never root-swapped) ──
    pub(crate) global_seq: AtomicU64,
    pub(crate) heap_file: Mutex<File>,
    pub(crate) heap_offset: AtomicU64,
    pub(crate) wal: Mutex<wal::WriteAheadLog>,
    /// Per-table SQL write locks. The guard spans the read/check/transform/
    /// commit sequence so autocommit DML cannot race uniqueness checks,
    /// legacy-row migration, or DROP TABLE for the same table. Different
    /// tables remain independent. The registry stores weak references and
    /// each lock removes its own entry when the final statement releases it.
    sql_table_locks: Arc<SqlTableLockRegistry>,
    write_mutex: Mutex<()>,
    pub(crate) manifest_path: String,
    pub(crate) wal_path: String,
    pub metrics: Arc<Metrics>,
    pub(crate) active_snapshots: Mutex<std::collections::BTreeMap<u64, usize>>,
    pub(crate) replica_retention_floors: Mutex<BTreeMap<String, u64>>,
    /// Per-key sequence numbers reserved by batches that have released
    /// `write_mutex` for heap/WAL I/O and have not yet finished memtable
    /// publication (or definitively failed). Checked per key alongside active/
    /// frozen memtables and L0 SSTables so `compact_l1_to_l2` never drops a
    /// newer tombstone or expired record while an older version of that key
    /// exists in or can still publish into an unmerged upper tier.
    in_flight_write_keys: Mutex<InFlightWriteKeys>,
    pub(crate) block_cache: moka::sync::Cache<BlockCacheKey, String>,
    pub(crate) next_heap_generation: AtomicU64,
    /// Monotonically incremented under `transition_guard.write()` on every
    /// Raft snapshot installation so in-flight 2PC prepares detect any
    /// intervening snapshot replacement before voting `Commit`.
    pub(crate) snapshot_install_epoch: AtomicU64,
    scan_buffer_pool: Arc<ScanBufferPool>,
    compaction_policy: RwLock<CompactionPolicy>,
    // Lock order: transition_guard, base_merge, l0_merge, write_mutex.
    // Merges never wait for transition_guard. A stalled writer can hold it.
    base_merge: Mutex<()>,
    base_history_changed: AtomicBool,
    #[cfg(test)]
    pub(crate) before_backfill_insert: OnceLock<Box<dyn Fn() + Send + Sync>>,
    #[cfg(test)]
    pub(crate) after_replica_insert: OnceLock<Box<dyn Fn() + Send + Sync>>,
    history_revision: AtomicU64,
    l0_merge: Mutex<()>,
    cleanup: Arc<Mutex<CleanupState>>,

    // Wakes writers stalled on L0 compaction backlog.
    compaction_cv: (std::sync::Mutex<()>, std::sync::Condvar),

    // ── Group commit engine ──
    // Batches concurrent fsyncs: N writers → 1 fsync instead of N fsyncs.
    group_commit: crate::hardening::GroupCommitEngine,

    // ── Storage transition barrier ──
    // Quiesces commits and flushes. File replacement also locks both merges.
    pub(crate) transition_guard: RwLock<()>,
    /// When clustered: routes client writes through consensus before
    /// they touch local storage (the leader proposes, every node's raft
    /// state machine applies — including this one). `None` in
    /// single-node mode: commit_batch applies directly, exactly as
    /// before. Set once at server boot via
    /// [`OmniKV::set_cluster_gateway`].
    pub(crate) cluster_gateway:
        std::sync::OnceLock<std::sync::Arc<crate::raft_gateway::ClusterGateway>>,

    /// The SSI committed-transaction history. Created eagerly (not a
    /// OnceLock) because BOTH transaction paths need it from the first
    /// moment they can run: the leader's [`TransactionManager::commit`]
    /// records locally-committed transactions here, and the raft state
    /// machine's apply path records the [`SsiCommitRecord`] carried inside
    /// each replicated command — including on a follower that has not yet
    /// (and may never) run a local COMMIT. Sharing one store at the db
    /// level is what makes the two converge; see
    /// [`crate::transaction::SsiHistory`].
    pub(crate) ssi_history: std::sync::Arc<crate::transaction::SsiHistory>,

    /// Live in-flight 2PC coordinator transactions (`txn_id -> owner coordinator instance id`)
    /// shared across `TwoPhaseCoordinator` handles on this `OmniKV` instance so
    /// concurrent `recover_with` calls cannot presumed-abort a transaction while
    /// another coordinator handle on the same database is actively collecting votes.
    pub(crate) active_2pc_coord_txns: Mutex<HashMap<(u64, u64), u64>>,

    /// All live `TwoPhaseCoordinator` handles currently retaining a `txn_id` in
    /// their local `active_txns` map (`txn_id -> set of coordinator instance ids`).
    /// Prevents `gc_completed_logs` from deleting terminal `COMMIT`/`COMPLETE`
    /// records while another live coordinator handle can still act on `txn_id`.
    pub(crate) live_2pc_coord_handles: Mutex<HashMap<(u64, u64), HashSet<u64>>>,

    // Monotonic per-instance counter for compaction output filenames. The
    // wall clock alone is not unique: two flushes in the same millisecond
    // collide, and create_new(true) then fails with EEXIST.
    file_seq: std::sync::atomic::AtomicU64,

    // Fail-stop write fence tripped whenever on-disk durability or WAL state
    // becomes uncertain (post-rename manifest sync failure, group-commit fsync
    // failure, failed WAL partial-append rollback, post-truncation WAL
    // rotation sync failure, or read-only recovery at MVCC sequence u64::MAX),
    // halting all storage mutations until reopen.
    write_fenced: AtomicBool,
    write_fence_reason: Mutex<Option<String>>,
    // True only when opening a legacy database that already contains a
    // persisted record or floor at `u64::MAX`. Such databases open in explicit
    // read-only exhausted mode with `snapshot() == u64::MAX` so every record
    // remains readable for export/migration while all writes fail closed.
    sequence_exhausted: AtomicBool,

    // Must be declared last: Rust drops struct fields in declaration order, so
    // all mmap-bearing roots and files are released before the database LOCK
    // file is unlocked and closed.
    db_lock: DatabaseLock,
}

impl Drop for OmniKV {
    fn drop(&mut self) {
        self.drain_obsolete_files();
    }
}

/// RAII registration for a storage read snapshot. Keeping the registration
/// coupled to the sequence prevents compaction from discarding versions while
/// a statement still needs them, including when statement execution unwinds.
pub(crate) struct SnapshotGuard {
    db: Arc<OmniKV>,
    sequence: u64,
}

impl SnapshotGuard {
    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }
}

impl Drop for SnapshotGuard {
    fn drop(&mut self) {
        self.db.unregister_snapshot(self.sequence);
    }
}

impl OmniKV {
    /// Attaches the cluster gateway (server boot, before serving
    /// clients). After this, every `commit_batch` on this handle
    /// proposes through consensus instead of writing locally first.
    /// Idempotent-guarded: a second attach is a no-op.
    pub fn set_cluster_gateway(
        &self,
        gateway: std::sync::Arc<crate::raft_gateway::ClusterGateway>,
    ) {
        let _ = self.cluster_gateway.set(gateway);
    }

    /// Whether writes on this handle route through consensus.
    pub fn is_clustered(&self) -> bool {
        self.cluster_gateway.get().is_some()
    }

    /// The attached cluster gateway, when clustered. Engine internals
    /// (the SSI transaction manager's clustered commit path) use this
    /// to reach the gateway without re-cloning the OnceLock contents.
    pub fn cluster_gateway(&self) -> Option<std::sync::Arc<crate::raft_gateway::ClusterGateway>> {
        self.cluster_gateway.get().cloned()
    }

    /// The SSI committed-transaction history shared by the transaction
    /// manager (recording locally-committed transactions) and the raft
    /// state machine apply path (recording replicated
    /// [`crate::raft_command::SsiCommitRecord`]s). Both must land in the
    /// same store or a node promoted after a failover validates new
    /// transactions against a history missing the old leader's commits.
    pub fn ssi_history(&self) -> std::sync::Arc<crate::transaction::SsiHistory> {
        self.ssi_history.clone()
    }

    /// Fails closed if `manifest_path`'s directory contains an unfinished
    /// snapshot promotion or failed rollback directory, preventing `open()`
    /// from silently initializing an empty database over preserved recovery data.
    fn check_no_unfinished_snapshot_promotion(manifest_path: &str) -> Result<(), OmniError> {
        const LEGACY_OLD_SNAPSHOT_DIR: &str = "old_snapshot";
        const OLD_SNAPSHOT_DIR_PREFIX: &str = "old_snapshot_";
        const INSTALL_COMPLETE_MARKER: &str = ".install_complete";
        const ROLLBACK_FAILED_MARKER: &str = ".rollback_failed";

        let manifest_exists = Path::new(manifest_path).exists();
        let data_dir = Path::new(manifest_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let entries = match std::fs::read_dir(data_dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.into()),
        };

        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let is_rollback_dir = name == LEGACY_OLD_SNAPSHOT_DIR
                || name
                    .to_str()
                    .is_some_and(|s| s.starts_with(OLD_SNAPSHOT_DIR_PREFIX));
            if !is_rollback_dir {
                continue;
            }
            let path = entry.path();
            if manifest_exists && path.is_dir() && std::fs::read_dir(&path)?.next().is_none() {
                // Empty rollback directory left by a clean rollback or crash
                // right before removing the empty dir while the live manifest
                // is present; safe to clean up.
                let _ = std::fs::remove_dir(&path);
                continue;
            }
            let has_complete = std::fs::read(path.join(INSTALL_COMPLETE_MARKER))
                .ok()
                .as_deref()
                .is_some_and(|b| b == b"ok" || b == b"rolled_back");
            let has_failed = path.join(ROLLBACK_FAILED_MARKER).exists();
            if has_complete && !has_failed && manifest_exists {
                continue;
            }
            return Err(OmniError::IoError(format!(
                "cannot open database '{}': unfinished snapshot promotion/rollback directory '{}' exists; restore from the rollback directory or explicitly set it aside before reopening",
                manifest_path,
                path.display()
            )));
        }
        Ok(())
    }

    /// Removes orphaned restore generations positively recorded in the
    /// database-owned `.omnikv_restore_generations.json` ledger after an
    /// interrupted overwrite restore.
    ///
    /// Must only be called AFTER `DatabaseLock` is acquired and
    /// `recover_storage_roots` succeeds. Unrecognized files or directories not
    /// recorded in the ledger are NEVER touched, and `manifest_path`, `LOCK`,
    /// and every file/ancestor referenced by the live manifest or WAL are
    /// always protected (failing closed if any active path cannot be
    /// canonicalized).
    fn scavenge_orphaned_restore_generations(
        manifest_path: &str,
        manifest: &Manifest,
        effective_wal_path: &str,
    ) {
        let data_dir = Path::new(manifest_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let Ok(canonical_data_dir) = std::fs::canonicalize(data_dir) else {
            return;
        };

        let mut protected: HashSet<PathBuf> = HashSet::new();
        let insert_canonical_chain = |canonical: PathBuf, protected: &mut HashSet<PathBuf>| {
            let mut cur = Some(canonical.as_path());
            while let Some(path) = cur {
                protected.insert(path.to_path_buf());
                if path == canonical_data_dir || !path.starts_with(&canonical_data_dir) {
                    break;
                }
                cur = path.parent();
            }
        };
        let protect_traversed_components = |raw: &Path, protected: &mut HashSet<PathBuf>| {
            let anchored = if raw.is_absolute() {
                raw.to_path_buf()
            } else if let Ok(cwd) = std::env::current_dir() {
                cwd.join(raw)
            } else {
                raw.to_path_buf()
            };
            let mut prefix = PathBuf::new();
            for component in anchored.components() {
                prefix.push(component.as_os_str());
                if matches!(component, std::path::Component::Normal(_)) {
                    if let Ok(canonical_step) = std::fs::canonicalize(&prefix) {
                        insert_canonical_chain(canonical_step, protected);
                    }
                    if let Ok(meta) = std::fs::symlink_metadata(&prefix)
                        && meta.file_type().is_symlink()
                        && let Ok(link_target) = std::fs::read_link(&prefix)
                    {
                        let link_base = prefix.parent().unwrap_or_else(|| Path::new("."));
                        let mut link_prefix = if link_target.is_absolute() {
                            PathBuf::new()
                        } else {
                            link_base.to_path_buf()
                        };
                        for link_comp in link_target.components() {
                            link_prefix.push(link_comp.as_os_str());
                            if matches!(link_comp, std::path::Component::Normal(_))
                                && let Ok(canonical_link_step) = std::fs::canonicalize(&link_prefix)
                            {
                                insert_canonical_chain(canonical_link_step, protected);
                            }
                        }
                    }
                }
            }
        };
        let mut protect_path = |raw: &Path| -> Option<()> {
            protect_traversed_components(raw, &mut protected);
            let canonical = std::fs::canonicalize(raw).ok()?;
            insert_canonical_chain(canonical, &mut protected);
            Some(())
        };
        if protect_path(Path::new(manifest_path)).is_none()
            || protect_path(&canonical_data_dir.join("LOCK")).is_none()
            || protect_path(Path::new(&manifest.base_path)).is_none()
            || protect_path(Path::new(&manifest.heap_path)).is_none()
            || protect_path(Path::new(effective_wal_path)).is_none()
        {
            return;
        }
        for sst in &manifest.sstables {
            if protect_path(Path::new(sst)).is_none() {
                return;
            }
        }
        for sst in &manifest.l1_sstables {
            if protect_path(Path::new(sst)).is_none() {
                return;
            }
        }

        let ledger_path = canonical_data_dir.join(RESTORE_GENERATIONS_LEDGER);
        let Ok(ledger_meta) = std::fs::symlink_metadata(&ledger_path) else {
            return;
        };
        if ledger_meta.file_type().is_symlink() || !ledger_meta.is_file() {
            return;
        }
        let Ok(canonical_ledger) = std::fs::canonicalize(&ledger_path) else {
            return;
        };
        if protected.contains(&canonical_ledger) {
            return;
        }
        let Ok(Some(ledger)) = load_restore_generation_ledger_strict(&canonical_data_dir) else {
            return;
        };
        if ledger.generations.is_empty() {
            let _ = std::fs::remove_file(&canonical_ledger);
            let _ = sync_dir_path(&canonical_data_dir);
            return;
        }

        let mut retained: Vec<RestoreGenerationRecord> = Vec::new();
        let mut changed = false;

        for record in ledger.generations {
            if !is_safe_restore_gen_dir_name(&record.dir_name)
                || !is_safe_restore_gen_wal_name(&record.wal_name)
            {
                retained.push(record);
                continue;
            }
            let dir_path = canonical_data_dir.join(&record.dir_name);
            let wal_path = canonical_data_dir.join(&record.wal_name);

            let dir_meta = match std::fs::symlink_metadata(&dir_path) {
                Ok(meta) => Some(meta),
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(_) => {
                    retained.push(record);
                    continue;
                }
            };
            let wal_meta = match std::fs::symlink_metadata(&wal_path) {
                Ok(meta) => Some(meta),
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(_) => {
                    retained.push(record);
                    continue;
                }
            };

            if dir_meta
                .as_ref()
                .is_some_and(|m| m.file_type().is_symlink() || !m.is_dir())
                || wal_meta
                    .as_ref()
                    .is_some_and(|m| m.file_type().is_symlink() || !m.is_file())
            {
                retained.push(record);
                continue;
            }

            let dir_protected = dir_meta.as_ref().is_some_and(|_| {
                std::fs::canonicalize(&dir_path)
                    .map(|p| protected.contains(&p))
                    .unwrap_or(true)
            });
            let wal_protected = wal_meta.as_ref().is_some_and(|_| {
                std::fs::canonicalize(&wal_path)
                    .map(|p| protected.contains(&p))
                    .unwrap_or(true)
            });
            if dir_protected || wal_protected {
                retained.push(record);
                continue;
            }

            let mut fully_removed = true;
            if wal_meta.is_some() {
                if let Ok(canonical_wal) = std::fs::canonicalize(&wal_path)
                    && canonical_wal.starts_with(&canonical_data_dir)
                    && !protected.contains(&canonical_wal)
                {
                    if std::fs::remove_file(&canonical_wal).is_err() {
                        fully_removed = false;
                    }
                } else {
                    fully_removed = false;
                }
            }
            if dir_meta.is_some() {
                if let Ok(canonical_dir) = std::fs::canonicalize(&dir_path)
                    && canonical_dir.starts_with(&canonical_data_dir)
                    && canonical_dir != canonical_data_dir
                    && !protected.contains(&canonical_dir)
                {
                    if std::fs::remove_dir_all(&canonical_dir).is_err() {
                        fully_removed = false;
                    }
                } else {
                    fully_removed = false;
                }
            }
            if fully_removed {
                changed = true;
            } else {
                retained.push(record);
            }
        }

        if changed && sync_dir_path(&canonical_data_dir).is_ok() {
            if retained.is_empty() {
                let _ = std::fs::remove_file(&canonical_ledger);
            } else {
                let _ = save_restore_generation_ledger(
                    &canonical_data_dir,
                    &RestoreGenerationLedger {
                        generations: retained,
                    },
                );
            }
            let _ = sync_dir_path(&canonical_data_dir);
        }
    }

    /// Opens an OmniKV database from the given manifest and WAL paths.
    /// Recovers state from WAL and initializes the storage engine.
    pub fn open(manifest_path: &str, wal_path: &str) -> Result<Arc<Self>, OmniError> {
        let db_lock = DatabaseLock::acquire(manifest_path)?;
        Self::check_no_unfinished_snapshot_promotion(manifest_path)?;
        let recovered = Self::recover_storage_roots(manifest_path, wal_path)?;

        let persisted_read_seq_floor = recovered.manifest.read_seq_floor;
        let observed_max_seq = recovered
            .observed_max_seq
            .max(recovered.manifest.wal_checkpoint_seq)
            .max(persisted_read_seq_floor);
        let recovered_max_seq = recovered.max_seq.max(observed_max_seq);
        let (
            initial_global_seq,
            ssi_eviction_floor,
            sequence_exhausted,
            initial_write_fence_reason,
        ) = if observed_max_seq == u64::MAX {
            // Legacy databases written by older direct WAL or replica
            // ingestion APIs could persist records or floors at `u64::MAX`.
            // Open them in explicit read-only exhausted mode so every
            // record remains readable for export/migration while all
            // writes and compactions fail closed via the write fence.
            (
                u64::MAX,
                u64::MAX,
                true,
                Some(
                    "MVCC sequence space exhausted: database opened read-only at u64::MAX"
                        .to_string(),
                ),
            )
        } else if let Some(next_seq) = recovered_max_seq.checked_add(1) {
            (next_seq, recovered_max_seq, false, None)
        } else {
            // Legacy pre-PR-172 L0 flushes stored `global_seq` (the next sequence
            // to allocate) in `manifest.max_seq`. When the last valid write hit
            // `u64::MAX - 1`, `manifest.max_seq` became `u64::MAX` while every
            // observed record/checkpoint/floor remained `< u64::MAX`. Keep such
            // exhausted legacy databases openable for reads at `global_seq =
            // u64::MAX` while `allocate_seq_range` fails closed on new writes.
            (u64::MAX, u64::MAX - 1, false, None)
        };
        let effective_wal_path = recovered
            .manifest
            .wal_path
            .clone()
            .unwrap_or_else(|| wal_path.to_string());
        Self::scavenge_orphaned_restore_generations(
            manifest_path,
            &recovered.manifest,
            &effective_wal_path,
        );
        let initial_roots = StorageRoots {
            base_mmap: recovered.base_mmap,
            base_bloom: recovered.base_bloom,
            sstables: recovered.sstables,
            l1_sstables: recovered.l1_sstables,
            memtable: recovered.memtable,
            frozen_memtables: Arc::new(Vec::new()),
            manifest: recovered.manifest,
            heap_reader: recovered.heap_reader,
            heap_generation: 1,
            read_seq_floor: persisted_read_seq_floor,
        };

        let ssi_history = std::sync::Arc::new(crate::transaction::SsiHistory::default());
        ssi_history.advance_eviction_floor(ssi_eviction_floor);

        let db = Arc::new(Self {
            roots: ArcSwap::from_pointee(initial_roots),
            global_seq: AtomicU64::new(initial_global_seq),
            heap_file: Mutex::new(recovered.heap_file),
            heap_offset: AtomicU64::new(recovered.heap_offset),
            wal: Mutex::new(recovered.wal),
            sql_table_locks: Arc::new(SqlTableLockRegistry::default()),
            write_mutex: Mutex::new(()),
            manifest_path: manifest_path.to_string(),
            wal_path: effective_wal_path,
            metrics: Arc::new(Metrics::new()),
            active_snapshots: Mutex::new(std::collections::BTreeMap::new()),
            replica_retention_floors: Mutex::new(BTreeMap::new()),
            in_flight_write_keys: Mutex::new(HashMap::new()),
            block_cache: moka::sync::Cache::builder().max_capacity(100_000).build(),
            next_heap_generation: AtomicU64::new(2),
            snapshot_install_epoch: AtomicU64::new(0),
            scan_buffer_pool: Arc::new(ScanBufferPool::default()),
            compaction_policy: RwLock::new(CompactionPolicy::default()),
            cleanup: Arc::default(),
            base_merge: Mutex::new(()),
            base_history_changed: AtomicBool::new(false),
            #[cfg(test)]
            before_backfill_insert: OnceLock::new(),
            #[cfg(test)]
            after_replica_insert: OnceLock::new(),
            history_revision: AtomicU64::new(0),
            l0_merge: Mutex::new(()),
            compaction_cv: (std::sync::Mutex::new(()), std::sync::Condvar::new()),
            // Group commit: wait up to 200µs for more writers to join each batch.
            // On SSDs, this batches 5-50 concurrent writes into a single fsync.
            group_commit: crate::hardening::GroupCommitEngine::new(200),
            transition_guard: RwLock::new(()),
            cluster_gateway: std::sync::OnceLock::new(),
            ssi_history,
            active_2pc_coord_txns: Mutex::new(HashMap::new()),
            live_2pc_coord_handles: Mutex::new(HashMap::new()),
            // Start from a process-unique seed so reopening a database does
            // not immediately reuse the previous instance's token sequence.
            file_seq: std::sync::atomic::AtomicU64::new(rand::random()),
            write_fenced: AtomicBool::new(false),
            write_fence_reason: Mutex::new(None),
            sequence_exhausted: AtomicBool::new(sequence_exhausted),
            db_lock,
        });
        // Manifest publication consumes no MVCC sequence. Fence data writes before exposing the handle.
        db.protect_existing_raft_protocol(recovered.max_raft_log_seq)?;
        if let Some(reason) = initial_write_fence_reason {
            db.trip_write_fence(reason);
        }
        db.sync_prepared_2pc_reservations()?;
        db.scan_buffer_pool.clear();
        Ok(db)
    }

    // ── Topology accessor helpers ─────────────────────────────────────────────
    // These load a stable root snapshot once. Callers work on Arc handles with no locking.
    // Compaction and reads use these; snapshot install bypasses them and swaps roots directly.

    /// A per-instance token unique across concurrent and back-to-back
    /// compactions. The random seed also avoids immediately reusing the
    /// previous instance's token sequence after a reopen.
    fn next_file_token(&self) -> u64 {
        self.file_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Creates a compaction output with an exclusive create. The token makes
    /// normal output names unique; retrying on `AlreadyExists` makes that
    /// guarantee hold even if a previous process used the same random seed or
    /// left an output file behind after a crash.
    fn create_unique_output<F>(&self, mut path_for_token: F) -> Result<(String, File), OmniError>
    where
        F: FnMut(u64) -> String,
    {
        const MAX_ATTEMPTS: usize = 32;

        for _ in 0..MAX_ATTEMPTS {
            let path = path_for_token(self.next_file_token());
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .read(true)
                .open(&path)
            {
                Ok(file) => return Ok((path, file)),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => return Err(err.into()),
            }
        }

        Err(OmniError::IoError(
            "unable to allocate a unique compaction output path after 32 attempts".into(),
        ))
    }

    #[inline]
    pub fn load_roots(&self) -> arc_swap::Guard<Arc<StorageRoots>> {
        self.roots.load()
    }
    #[inline]
    pub(crate) fn memtable_arc(&self) -> SharedMemtable {
        self.roots.load().memtable.clone()
    }
    #[inline]
    pub fn sstable_count(&self) -> usize {
        self.roots.load().sstables.len()
    }
    #[inline]
    pub fn l1_sstable_count(&self) -> usize {
        self.roots.load().l1_sstables.len()
    }

    pub fn compaction_policy(&self) -> Result<CompactionPolicy, OmniError> {
        self.compaction_policy
            .read()
            .map(|policy| *policy)
            .map_err(|_| OmniError::LockPoisoned("compaction_policy".into()))
    }

    pub fn set_compaction_policy(&self, policy: CompactionPolicy) -> Result<(), OmniError> {
        let policy = policy.validate()?;
        let mut current = self
            .compaction_policy
            .write()
            .map_err(|_| OmniError::LockPoisoned("compaction_policy".into()))?;
        *current = policy;
        Ok(())
    }

    #[inline]
    fn compaction_backlog_sstables(&self) -> usize {
        let roots = self.roots.load();
        roots.sstables.len() + roots.l1_sstables.len()
    }

    fn maintenance_lock(
        &self,
        stage: &'static str,
        context: &'static str,
    ) -> Result<MaintenanceLock<'_>, OmniError> {
        let histogram =
            metrics_prometheus::COMPACTION_WRITE_LOCK_SECONDS.with_label_values(&[stage]);
        let guard = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned(context.into()))?;
        Ok(MaintenanceLock {
            _guard: guard,
            _timer: histogram.start_timer(),
        })
    }

    /// Returns `true` when this database instance has entered fail-stop
    /// read-only mode after an uncertain manifest, WAL, or group-commit fsync
    /// failure. Reopen the database to recover.
    pub fn is_write_fenced(&self) -> bool {
        self.write_fenced.load(Ordering::Acquire)
    }

    pub(crate) fn trip_write_fence(&self, reason: String) {
        if let Ok(mut guard) = self.write_fence_reason.lock()
            && guard.is_none()
        {
            *guard = Some(reason);
        }
        self.write_fenced.store(true, Ordering::Release);
        self.notify_compaction_waiters();
    }

    /// Trips the engine-wide write fence (`Release`) BEFORE poisoning
    /// `group_commit`, establishing a strict happens-before edge so any writer
    /// woken by poison (and dropping its `InFlightWriteGuard`) guarantees
    /// concurrent `compact_l1_to_l2` / `publish_manifest_or_fence` observes
    /// `write_fenced == true` (`Acquire`) and aborts before dropping tombstones.
    fn fence_and_poison_group_commit(&self, reason: String, group_err: Option<OmniError>) {
        self.trip_write_fence(reason.clone());
        self.group_commit
            .poison(group_err.unwrap_or(OmniError::IoError(reason)));
    }

    pub(crate) fn ensure_writes_not_fenced(&self) -> Result<(), OmniError> {
        if !self.write_fenced.load(Ordering::Acquire) {
            return Ok(());
        }
        let reason = self
            .write_fence_reason
            .lock()
            .ok()
            .and_then(|guard| guard.clone())
            .unwrap_or_else(|| {
                "storage writes fenced after an unrecovered durability failure; reopen required"
                    .into()
            });
        Err(OmniError::IoError(reason))
    }

    pub(crate) fn require_raft_protocol_manifest(&self) -> Result<(), OmniError> {
        self.require_manifest_version(MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL)
    }

    pub(crate) fn require_manifest_version(&self, minimum: u32) -> Result<(), OmniError> {
        if self.roots.load().manifest.format_version >= minimum {
            return Ok(());
        }
        let _transition = self
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _write = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("manifest upgrade".into()))?;
        let current = self.roots.load();
        if current.manifest.format_version >= minimum {
            return Ok(());
        }
        let mut manifest = current.manifest.as_ref().clone();
        manifest.format_version = minimum;
        self.publish_manifest_or_fence(&manifest, None)?;
        self.update_roots(|r| StorageRoots {
            manifest: Arc::new(manifest),
            ..r.clone()
        });
        Ok(())
    }

    fn publish_manifest_or_fence(
        &self,
        manifest: &Manifest,
        output_guard: Option<&mut CompactionOutputGuard>,
    ) -> Result<(), OmniError> {
        self.ensure_writes_not_fenced()?;
        match manifest.save_checked(&self.manifest_path) {
            Ok(()) => Ok(()),
            Err(AtomicReplaceError::BeforeRename(err)) => Err(err),
            Err(AtomicReplaceError::AfterRenameSyncFailed(err)) => {
                // `rename()` already made the replacement manifest visible on
                // disk. Never delete newly referenced compaction/GC outputs,
                // keep prior files intact for live readers, and fail-stop all
                // further writes until the database is reopened and recovered.
                if let Some(guard) = output_guard {
                    guard.disarm();
                }
                let reason = format!(
                    "manifest publication durability uncertain after rename ({err}); writes halted until database reopen"
                );
                self.fence_and_poison_group_commit(reason.clone(), None);
                Err(OmniError::IoError(reason))
            }
        }
    }

    fn remove_frozen_memtable(&self, target: &SharedMemtable) -> Result<(), OmniError> {
        let _guard = self.maintenance_lock("memtable_to_l0", "compact")?;
        let mut frozen = self.roots.load().frozen_memtables.clone().as_ref().clone();
        if let Some(pos) = frozen.iter().position(|entry| Arc::ptr_eq(entry, target)) {
            frozen.remove(pos);
            self.update_roots(|r| StorageRoots {
                frozen_memtables: Arc::new(frozen),
                ..r.clone()
            });
        }
        Ok(())
    }

    /// Compaction helper: apply a topology mutation function and publish the result atomically.
    /// Compaction methods call this instead of doing individual `.store()` calls,
    /// ensuring no mixed-state observability.
    pub(crate) fn update_roots(&self, f: impl FnOnce(&StorageRoots) -> StorageRoots) {
        let current = self.roots.load();
        let new_roots = f(&current);
        self.roots.store(Arc::new(new_roots));
    }

    /// Creates and durably syncs an empty valid `OMNIV2**` base SSTable (24
    /// bytes, non-empty for mmap) and empty heap file before an initial
    /// manifest referencing them is saved. Truncates any leftover partial file
    /// from an interrupted first-time initialization before rewriting.
    pub(crate) fn init_empty_storage_files(
        base_path: &str,
        heap_path: &str,
    ) -> Result<(), OmniError> {
        let base_parent = Path::new(base_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty());
        let heap_parent = Path::new(heap_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty());
        let base_created_dirs = base_parent
            .map(create_dir_all_collecting_sync_dirs)
            .transpose()?
            .unwrap_or_default();
        let heap_created_dirs = if heap_parent != base_parent {
            heap_parent
                .map(create_dir_all_collecting_sync_dirs)
                .transpose()?
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        let base_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(base_path)?;
        SSTableWriter::new(&base_file).finish()?;
        base_file.sync_all()?;

        let heap_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(heap_path)?;
        heap_file.sync_all()?;

        let base_dir = base_parent.unwrap_or_else(|| Path::new("."));
        sync_dir_and_ancestors_until_durable(base_dir, &base_created_dirs)?;
        if heap_parent != base_parent {
            let heap_dir = heap_parent.unwrap_or_else(|| Path::new("."));
            sync_dir_and_ancestors_until_durable(heap_dir, &heap_created_dirs)?;
        }
        Ok(())
    }

    /// Atomically upgrades a genuine untouched pre-v2 4096-byte all-zero base
    /// placeholder file in place to a valid 24-byte `OMNIV2**` empty SSTable.
    ///
    /// Callers must invoke this only after proving via manifest or restore-time
    /// bloom evidence that `base_path` is an untouched legacy placeholder, while
    /// holding exclusive ownership and BEFORE memory-mapping the file.
    pub(crate) fn upgrade_legacy_zero_base_file(base_path: &Path) -> Result<bool, OmniError> {
        let Ok(meta) = std::fs::metadata(base_path) else {
            return Ok(false);
        };
        if !meta.is_file() || meta.len() != 4096 {
            return Ok(false);
        }
        let base_bytes = std::fs::read(base_path)?;
        if base_bytes.len() != 4096 || !base_bytes.iter().all(|&b| b == 0) {
            return Ok(false);
        }

        let empty_v2 = SSTableWriter::empty_table_bytes();
        static NEXT_UPGRADE_TOKEN: AtomicU64 = AtomicU64::new(1);
        let pid = std::process::id();
        let mut created: Option<(String, File)> = None;
        for _ in 0..64 {
            let token = NEXT_UPGRADE_TOKEN.fetch_add(1, Ordering::Relaxed);
            let candidate = format!("{}.upgrade.{pid}.{token}.tmp", base_path.display());
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&candidate)
            {
                Ok(file) => {
                    created = Some((candidate, file));
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => {
                    return Err(OmniError::IoError(format!(
                        "failed to upgrade legacy empty base '{}': {err}",
                        base_path.display()
                    )));
                }
            }
        }
        let (tmp_path, mut tmp) = created.ok_or_else(|| {
            OmniError::IoError(format!(
                "failed to allocate unique upgrade staging file for '{}'",
                base_path.display()
            ))
        })?;
        let write_res: Result<(), std::io::Error> = (|| {
            tmp.write_all(&empty_v2)?;
            tmp.sync_all()?;
            drop(tmp);
            std::fs::rename(&tmp_path, base_path)?;
            #[cfg(unix)]
            {
                let parent = base_path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
                File::open(parent)?.sync_all()?;
            }
            Ok(())
        })();
        if let Err(err) = write_res {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(OmniError::IoError(format!(
                "failed to upgrade legacy empty base '{}': {err}",
                base_path.display()
            )));
        }
        Ok(true)
    }

    /// Pure storage recovery — no threads, no side effects.
    /// Returns raw storage handles that can be atomically installed.
    /// Used by install_snapshot to swap topology without restarting the engine.
    pub(crate) fn recover_storage_roots(
        manifest_path: &str,
        wal_path: &str,
    ) -> Result<RecoveredStorage, OmniError> {
        let manifest = if Path::new(manifest_path).exists() {
            Manifest::load(manifest_path)?
        } else {
            let m = Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                heap_path: format!("{}_heap.bin", manifest_path),
                base_path: format!("{}_base.bin", manifest_path),
                sstables: vec![],
                l1_sstables: vec![],
                max_seq: 0,
                wal_checkpoint_seq: 0,
                read_seq_floor: 0,
                wal_path: None,
            };
            Self::init_empty_storage_files(&m.base_path, &m.heap_path)?;
            m.save(manifest_path)?;
            m
        };

        // Upgrade any genuine untouched pre-v2 4096-byte zero placeholder base
        // in place to a valid 24-byte `OMNIV2**` empty SSTable BEFORE opening
        // or mapping it. This guarantees that a restored empty `base.bin`
        // (Case 3) remains a valid v2 table after the first L0 flush/backup
        // flips `manifest.sstables` non-empty.
        let allow_legacy_base = Self::manifest_allows_legacy_zero_base(&manifest, manifest_path);
        if allow_legacy_base {
            Self::upgrade_legacy_zero_base_file(Path::new(&manifest.base_path))?;
        }

        // Every file referenced by an existing manifest must be present and
        // readable; never fabricate an empty base/heap or silently skip missing
        // L0/L1 SSTables on recovery.
        let base_file = OpenOptions::new()
            .read(true)
            .open(&manifest.base_path)
            .map_err(|e| {
                OmniError::IoError(format!(
                    "missing or unreadable base SSTable '{}' referenced by manifest: {e}",
                    manifest.base_path
                ))
            })?;
        if base_file.metadata()?.len() == 0 {
            return Err(OmniError::IoError(format!(
                "corrupt empty base SSTable '{}' referenced by manifest",
                manifest.base_path
            )));
        }
        // SAFETY: The base SSTable file is mapped read-only after it is created
        // or opened. OmniKV holds the database LOCK before this point, so no
        // second engine instance can truncate or mutate the file while mapped.
        // Internal compaction never edits a mapped file in place; it writes a
        // new file, syncs it, maps it, and atomically publishes a new root.
        let base_mmap = Arc::new(unsafe { MmapOptions::new().map(&base_file) }.map_err(|e| {
            OmniError::IoError(format!(
                "failed to memory-map base SSTable '{}' referenced by manifest: {e}",
                manifest.base_path
            ))
        })?);

        let rebuild_bloom_checked = |reader: &SSTableReader,
                                     allow_legacy_base: bool,
                                     summary: ValidatedTableSummary|
         -> Result<BloomFilter, OmniError> {
            let mut hashes = Vec::new();
            for rec in reader.try_iter_all(allow_legacy_base)? {
                let rec = rec?;
                hashes.push(bloom_key_hash(&rec.key));
            }
            let mut bloom = BloomFilter::new(hashes.len().max(100));
            for hash in hashes {
                bloom.add(hash);
            }
            bloom.bind_to_table(summary.table_len, summary.table_sha256);
            Ok(bloom)
        };

        let reader = SSTableReader::from_mmap(base_mmap.clone());
        let base_bloom_path = bloom_path_for_base(&manifest.base_path);
        let base_summary = SSTableReader::validate_table_layout(&base_mmap, allow_legacy_base)
            .map_err(|e| {
                OmniError::IoError(format!(
                    "corrupt base SSTable '{}' referenced by manifest: {e}",
                    manifest.base_path
                ))
            })?;
        let mut sstable_max_seq = base_summary.max_seq;
        let mut max_raft_log_seq = base_summary.max_raft_log_seq;
        let base_bloom = match BloomFilter::load(&base_bloom_path) {
            Ok(b)
                if b.matches_table(
                    base_summary.has_records,
                    base_summary.table_len,
                    base_summary.table_sha256,
                ) =>
            {
                b
            }
            _ => {
                let bloom = rebuild_bloom_checked(&reader, allow_legacy_base, base_summary)?;
                let _ = bloom.save(&base_bloom_path);
                bloom
            }
        };

        let mut loaded_sstables = Vec::with_capacity(manifest.sstables.len());
        for sst_path in &manifest.sstables {
            let file = OpenOptions::new().read(true).open(sst_path).map_err(|e| {
                OmniError::IoError(format!(
                    "missing or unreadable L0 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?;
            if file.metadata()?.len() == 0 {
                return Err(OmniError::IoError(format!(
                    "corrupt empty L0 SSTable '{sst_path}' referenced by manifest"
                )));
            }
            // SAFETY: Recovered L0 SSTables are opened read-only and are
            // immutable once published in the manifest. The database LOCK
            // prevents concurrent OmniKV processes from mutating them.
            let mmap = Arc::new(unsafe { MmapOptions::new().map(&file) }.map_err(|e| {
                OmniError::IoError(format!(
                    "failed to memory-map L0 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?);
            let l0_summary = SSTableReader::validate_table_layout(&mmap, false).map_err(|e| {
                OmniError::IoError(format!(
                    "corrupt L0 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?;
            sstable_max_seq = sstable_max_seq.max(l0_summary.max_seq);
            max_raft_log_seq = max_raft_log_seq.max(l0_summary.max_raft_log_seq);
            let reader = SSTableReader::from_mmap(mmap.clone());
            let bloom_path = bloom_path_for_base(sst_path);
            let bloom = match BloomFilter::load(&bloom_path) {
                Ok(b)
                    if b.matches_table(
                        l0_summary.has_records,
                        l0_summary.table_len,
                        l0_summary.table_sha256,
                    ) =>
                {
                    b
                }
                _ => {
                    let b = rebuild_bloom_checked(&reader, false, l0_summary)?;
                    let _ = b.save(&bloom_path);
                    b
                }
            };
            loaded_sstables.push((mmap, Arc::new(bloom), sst_path.clone()));
        }

        let mut loaded_l1_sstables = Vec::with_capacity(manifest.l1_sstables.len());
        for sst_path in &manifest.l1_sstables {
            let file = OpenOptions::new().read(true).open(sst_path).map_err(|e| {
                OmniError::IoError(format!(
                    "missing or unreadable L1 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?;
            if file.metadata()?.len() == 0 {
                return Err(OmniError::IoError(format!(
                    "corrupt empty L1 SSTable '{sst_path}' referenced by manifest"
                )));
            }
            // SAFETY: Recovered L1 SSTables are immutable read-only table
            // files. They are replaced by publishing new root snapshots,
            // never by in-place mutation while mapped.
            let mmap = Arc::new(unsafe { MmapOptions::new().map(&file) }.map_err(|e| {
                OmniError::IoError(format!(
                    "failed to memory-map L1 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?);
            let l1_summary = SSTableReader::validate_table_layout(&mmap, false).map_err(|e| {
                OmniError::IoError(format!(
                    "corrupt L1 SSTable '{sst_path}' referenced by manifest: {e}"
                ))
            })?;
            sstable_max_seq = sstable_max_seq.max(l1_summary.max_seq);
            max_raft_log_seq = max_raft_log_seq.max(l1_summary.max_raft_log_seq);
            let reader = SSTableReader::from_mmap(mmap.clone());
            let bloom_path = bloom_path_for_base(sst_path);
            let bloom = match BloomFilter::load(&bloom_path) {
                Ok(b)
                    if b.matches_table(
                        l1_summary.has_records,
                        l1_summary.table_len,
                        l1_summary.table_sha256,
                    ) =>
                {
                    b
                }
                _ => {
                    let b = rebuild_bloom_checked(&reader, false, l1_summary)?;
                    let _ = b.save(&bloom_path);
                    b
                }
            };
            loaded_l1_sstables.push((mmap, Arc::new(bloom), sst_path.clone()));
        }

        let heap_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&manifest.heap_path)
            .map_err(|e| {
                OmniError::IoError(format!(
                    "missing or unreadable heap file '{}' referenced by manifest: {e}",
                    manifest.heap_path
                ))
            })?;
        let heap_offset = heap_file.metadata()?.len();

        let memtable = Arc::new(std::array::from_fn(|_| SkipMap::new()));
        let create_wal_if_missing = manifest.wal_path.is_none();
        let effective_wal_path = manifest.wal_path.as_deref().unwrap_or(wal_path);
        let wal_recovery = wal::WriteAheadLog::open_and_heal_since(
            effective_wal_path,
            &manifest.heap_path,
            Some(manifest.wal_checkpoint_seq),
            create_wal_if_missing,
        )?;
        let mut observed_max_seq = manifest
            .wal_checkpoint_seq
            .max(manifest.read_seq_floor)
            .max(sstable_max_seq)
            .max(wal_recovery.max_seq);

        let mut replayed_any = false;
        if !wal_recovery.records.is_empty() {
            for rec in wal_recovery.records {
                if rec.seq <= manifest.wal_checkpoint_seq {
                    continue;
                }
                if rec
                    .key
                    .starts_with(crate::raft_storage::RAFT_LOG_PREFIX.as_bytes())
                {
                    max_raft_log_seq = max_raft_log_seq.max(Some(rec.seq));
                }
                let shard = shard_idx(&rec.key);
                memtable[shard].insert(
                    (rec.key, Reverse(rec.seq)),
                    (rec.offset, rec.length, rec.payload_crc32, rec.expiry),
                );
                replayed_any = true;
                if rec.seq > observed_max_seq {
                    observed_max_seq = rec.seq;
                }
            }
        }
        let global_seq = observed_max_seq.max(manifest.max_seq);
        if replayed_any {
            // Ensure any page-cache heap writes recovered after a process crash
            // (e.g. SIGKILL before fsync) are durable before exposing them.
            heap_file.sync_data()?;
        }

        Ok(RecoveredStorage {
            max_raft_log_seq,
            base_mmap,
            base_bloom: Arc::new(base_bloom),
            sstables: Arc::new(loaded_sstables),
            l1_sstables: Arc::new(loaded_l1_sstables),
            heap_reader: Arc::new(OpenOptions::new().read(true).open(&manifest.heap_path)?),
            manifest: Arc::new(manifest),
            heap_file,
            heap_offset,
            wal: wal_recovery.wal,
            memtable,
            max_seq: global_seq,
            observed_max_seq,
        })
    }

    /// Returns the current global sequence number.
    pub fn get_seq(&self) -> u64 {
        self.global_seq.load(Ordering::SeqCst)
    }

    /// Returns the latest committed MVCC sequence visible to readers.
    ///
    /// Normally `global_seq` stores the next sequence to allocate, so the
    /// latest committed sequence is `global_seq.saturating_sub(1)` (including
    /// the legacy pre-PR-172 case where `manifest.max_seq == u64::MAX` while
    /// all observed records are `< u64::MAX`). When a legacy database was
    /// opened read-only with an observed record/floor at `u64::MAX`,
    /// `sequence_exhausted` is `true` and the latest visible sequence is
    /// `u64::MAX`.
    #[inline]
    fn latest_committed_seq(&self) -> u64 {
        if self.sequence_exhausted.load(Ordering::Acquire) {
            u64::MAX
        } else {
            self.global_seq.load(Ordering::SeqCst).saturating_sub(1)
        }
    }

    /// Returns the process-local SQL lock for one table. The caller keeps the
    /// returned `Arc` alive while locking it, so removing a table from the
    /// catalog cannot invalidate a lock that another statement is waiting on.
    pub(crate) fn sql_table_lock(&self, table_name: &str) -> Result<Arc<SqlTableLock>, OmniError> {
        self.sql_table_locks.get(table_name)
    }

    /// Captures a committed read point and pins its historical versions until
    /// the returned guard is dropped. SQL autocommit statements use this for
    /// statement-level snapshot consistency and compaction safety.
    pub(crate) fn snapshot_guard(self: &Arc<Self>) -> SnapshotGuard {
        self.local_snapshot_guard()
            .expect("FATAL: snapshot lock poisoned")
    }

    pub(crate) fn local_snapshot_guard(self: &Arc<Self>) -> Result<SnapshotGuard, OmniError> {
        Ok(SnapshotGuard {
            db: self.clone(),
            sequence: self.pin_latest_snapshot()?,
        })
    }

    pub fn snapshot(&self) -> u64 {
        self.pin_latest_snapshot()
            .expect("FATAL: snapshot lock poisoned")
    }

    fn pin_latest_snapshot(&self) -> Result<u64, OmniError> {
        // Drain in-flight reservations, then pin atomically with respect to L0 publication.
        let _transition = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _write = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("snapshot".into()))?;
        let seq = self.latest_committed_seq();
        let mut snaps = self
            .active_snapshots
            .lock()
            .map_err(|_| OmniError::LockPoisoned("active_snapshots".into()))?;
        *snaps.entry(seq).or_insert(0) += 1;
        Ok(seq)
    }

    pub fn unregister_snapshot(&self, seq: u64) {
        let mut snaps = self
            .active_snapshots
            .lock()
            .expect("FATAL: snapshot lock poisoned");
        if let Some(count) = snaps.get_mut(&seq) {
            *count -= 1;
            if *count == 0 {
                snaps.remove(&seq);
            }
        }
    }

    pub fn min_active_snapshot(&self) -> u64 {
        self.active_snapshots
            .lock()
            .expect("FATAL: snapshot lock poisoned")
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| self.latest_committed_seq())
    }

    fn oldest_active_snapshot(&self) -> Result<Option<u64>, OmniError> {
        self.active_snapshots
            .lock()
            .map_err(|_| OmniError::LockPoisoned("active_snapshots".into()))
            .map(|snapshots| snapshots.keys().next().copied())
    }

    /// Pins the oldest storage sequence that a replica or external catch-up
    /// consumer may still need. Compaction and heap GC treat this like an
    /// external snapshot until the caller releases it.
    ///
    /// Re-pinning the same replica id replaces its previous floor, which lets
    /// replication code advance the retention point as the follower catches up.
    pub fn pin_replica_retention(
        &self,
        replica_id: impl Into<String>,
        seq: u64,
    ) -> Result<(), OmniError> {
        let replica_id = replica_id.into();
        let replica_id = replica_id.trim();
        if replica_id.is_empty() {
            return Err(OmniError::IoError(
                "replica retention id must not be empty".into(),
            ));
        }

        // Unlike a new snapshot, a replica pin can move the retention floor backwards.
        let _transition_guard = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _merges = self.lock_table_merges()?;
        let floor = {
            let mut floors = self
                .replica_retention_floors
                .lock()
                .map_err(|_| OmniError::LockPoisoned("replica_retention_floors".into()))?;
            floors.insert(replica_id.to_owned(), seq);
            floors.values().min().copied()
        };
        metrics_prometheus::record_replica_retention_floor(floor);
        Ok(())
    }

    /// Releases a replica retention pin after that replica has caught up or
    /// switched to snapshot install. Releasing an unknown id is intentionally
    /// idempotent so recovery code can clean up defensively.
    pub fn release_replica_retention(&self, replica_id: &str) -> Result<(), OmniError> {
        let floor = {
            let mut floors = self
                .replica_retention_floors
                .lock()
                .map_err(|_| OmniError::LockPoisoned("replica_retention_floors".into()))?;
            floors.remove(replica_id.trim());
            floors.values().min().copied()
        };
        metrics_prometheus::record_replica_retention_floor(floor);
        Ok(())
    }

    /// Returns the oldest sequence retained for replica catch-up, if any.
    pub fn min_replica_retention(&self) -> Result<Option<u64>, OmniError> {
        self.replica_retention_floors
            .lock()
            .map_err(|_| OmniError::LockPoisoned("replica_retention_floors".into()))
            .map(|floors| floors.values().min().copied())
    }

    fn register_in_flight_write(
        &self,
        entries: Vec<(Vec<u8>, u64)>,
    ) -> Result<InFlightWriteGuard<'_>, OmniError> {
        let mut map = self
            .in_flight_write_keys
            .lock()
            .map_err(|_| OmniError::LockPoisoned("in_flight_write_keys".into()))?;
        for (key, seq) in &entries {
            *map.entry(key.clone()).or_default().entry(*seq).or_insert(0) += 1;
        }
        Ok(InFlightWriteGuard { db: self, entries })
    }

    fn unregister_in_flight_write(&self, entries: &[(Vec<u8>, u64)]) {
        if let Ok(mut map) = self.in_flight_write_keys.lock() {
            for (key, seq) in entries {
                if let Some(seqs) = map.get_mut(key) {
                    if let Some(count) = seqs.get_mut(seq) {
                        *count -= 1;
                        if *count == 0 {
                            seqs.remove(seq);
                        }
                    }
                    if seqs.is_empty() {
                        map.remove(key);
                    }
                }
            }
        }
    }

    /// Returns `true` only when `manifest` provides positive evidence that its
    /// `base_path` still references an untouched pre-v2 4096-byte empty base
    /// placeholder:
    /// 1. Untouched initial DB placeholder (`{manifest_path}_base.bin`,
    ///    `wal_checkpoint_seq == 0`, `read_seq_floor == 0`).
    /// 2. Untouched pre-v2 Raft snapshot install placeholder (`data_base.bin`,
    ///    `wal_checkpoint_seq == 0`; compaction and GC never write `data_base.bin`).
    /// 3. Restored pre-v2 empty backup (`base.bin`, `max_seq == 0`, no L0/L1,
    ///    `wal_checkpoint_seq == 0`, `read_seq_floor == 0`).
    ///
    /// Generated base tables (`_base_<ts>_<tok>.sst`, `_database_compacted_*`,
    /// or non-empty restored `base.bin`) always return `false`.
    pub(crate) fn manifest_allows_legacy_zero_base(
        manifest: &Manifest,
        manifest_path: &str,
    ) -> bool {
        fn file_names_match(a: &std::ffi::OsStr, b: &std::ffi::OsStr) -> bool {
            #[cfg(windows)]
            {
                if let (Some(a_str), Some(b_str)) = (a.to_str(), b.to_str()) {
                    return a_str.eq_ignore_ascii_case(b_str);
                }
            }
            a == b
        }

        let Some(actual_name) = Path::new(&manifest.base_path).file_name() else {
            return false;
        };
        if manifest.wal_checkpoint_seq != 0 {
            return false;
        }
        let expected_initial = format!("{manifest_path}_base.bin");
        if let Some(expected_name) = Path::new(&expected_initial).file_name()
            && file_names_match(actual_name, expected_name)
            && manifest.read_seq_floor == 0
        {
            return true;
        }
        if file_names_match(actual_name, std::ffi::OsStr::new("data_base.bin")) {
            return true;
        }
        file_names_match(actual_name, std::ffi::OsStr::new("base.bin"))
            && manifest.max_seq == 0
            && manifest.read_seq_floor == 0
            && manifest.sstables.is_empty()
            && manifest.l1_sstables.is_empty()
    }

    /// Runs a single strict checked pass over all L0 SSTables, validating every
    /// footer, sparse index, record boundary, and record CRC once per table and
    /// returning the minimum sequence number present in L0 for each key.
    fn collect_l0_min_seqs(sstables: &SharedSstables) -> Result<HashMap<Vec<u8>, u64>, OmniError> {
        let mut min_seqs: HashMap<Vec<u8>, u64> = HashMap::new();
        for (mmap, _, _) in sstables.iter() {
            let reader = SSTableReader::from_mmap(mmap.clone());
            for rec in reader.try_iter_all(false)? {
                let rec = rec?;
                min_seqs
                    .entry(rec.key)
                    .and_modify(|min_seq| *min_seq = (*min_seq).min(rec.seq))
                    .or_insert(rec.seq);
            }
        }
        Ok(min_seqs)
    }

    fn in_flight_min_seqs(&self) -> Result<HashMap<Vec<u8>, u64>, OmniError> {
        let keys = self
            .in_flight_write_keys
            .lock()
            .map_err(|_| OmniError::LockPoisoned("in_flight_write_keys".into()))?;
        self.ensure_writes_not_fenced()?;
        Ok(keys
            .iter()
            .filter_map(|(key, seqs)| seqs.keys().next().map(|seq| (key.clone(), *seq)))
            .collect())
    }

    // Captured memtables retain their entries across rotation, even if a flush
    // moves their data into L0 or L1 while the base is being built.
    fn has_older_version_above_l1(
        roots: &StorageRoots,
        in_flight: &HashMap<Vec<u8>, u64>,
        l0_min_seqs: &HashMap<Vec<u8>, u64>,
        key: &[u8],
        seq: u64,
    ) -> bool {
        if seq == 0 {
            return false;
        }
        let max_older = seq - 1;

        if in_flight.get(key).is_some_and(|&min_seq| min_seq < seq) {
            return true;
        }

        if l0_min_seqs.get(key).is_some_and(|&min_seq| min_seq < seq) {
            return true;
        }

        let shard = shard_idx(key);
        let active_non_empty = !roots.memtable[shard].is_empty();
        let frozen_non_empty = roots
            .frozen_memtables
            .iter()
            .any(|frozen| !frozen[shard].is_empty());
        if active_non_empty
            && let Some(entry) = roots.memtable[shard]
                .range((key.to_vec(), Reverse(max_older))..)
                .next()
            && entry.key().0.as_slice() == key
            && entry.key().1.0 < seq
        {
            return true;
        }
        if frozen_non_empty {
            let lower_bound = (key.to_vec(), Reverse(max_older));
            for frozen in roots.frozen_memtables.iter() {
                if !frozen[shard].is_empty()
                    && let Some(entry) = frozen[shard].range(lower_bound.clone()..).next()
                    && entry.key().0.as_slice() == key
                    && entry.key().1.0 < seq
                {
                    return true;
                }
            }
        }
        false
    }

    /// Returns the most conservative (minimum) retention floor across active
    /// MVCC snapshots and replica catch-up pins.
    fn compaction_retention_floor(&self) -> Result<Option<u64>, OmniError> {
        Ok([
            self.oldest_active_snapshot()?,
            self.min_replica_retention()?,
        ]
        .into_iter()
        .flatten()
        .min())
    }

    pub fn memtable_size(&self) -> usize {
        let roots = self.roots.load();
        let mut sum = roots
            .memtable
            .iter()
            .map(|shard| shard.len())
            .sum::<usize>();
        for frozen in roots.frozen_memtables.iter() {
            sum += frozen.iter().map(|shard| shard.len()).sum::<usize>();
        }
        sum
    }

    pub fn min_memtable_seq(&self) -> u64 {
        let mut min_seq = self.get_seq();
        let memtable = self.roots.load().memtable.clone();
        for shard in memtable.iter() {
            if let Some(entry) = shard.front() {
                let seq = entry.key().1.0;
                if seq < min_seq {
                    min_seq = seq;
                }
            }
        }
        min_seq
    }

    /// Collects the complete visible range, or returns the first heap read error.
    /// Computes the smallest valid UTF-8 string strictly greater than every
    /// UTF-8 string beginning with `prefix`, or `None` if `prefix` is empty or
    /// consists solely of `char::MAX` (`'\u{10ffff}'`).
    ///
    /// Because UTF-8 preserves Unicode scalar ordering and is prefix-free on
    /// scalar values, a valid UTF-8 key `k` starts with `prefix` if and only if
    /// `k >= prefix` and (`successor.is_none()` or `k < successor`).
    pub(crate) fn prefix_successor_str(prefix: &str) -> Option<String> {
        let mut chars: Vec<char> = prefix.chars().collect();
        while let Some(ch) = chars.pop() {
            if let Some(next_ch) = next_unicode_scalar(ch) {
                let mut out: String = chars.into_iter().collect();
                out.push(next_ch);
                return Some(out);
            }
        }
        None
    }

    /// Returns the half-open `[start, end)` range covering every valid UTF-8
    /// key with `prefix`.
    pub(crate) fn prefix_range_exclusive(prefix: &str) -> (String, Option<String>) {
        (prefix.to_string(), Self::prefix_successor_str(prefix))
    }

    /// Collects all visible entries whose keys begin with `prefix` at `read_seq`,
    /// including keys containing `'\u{10ffff}'` while excluding the bytewise
    /// prefix successor itself.
    pub(crate) fn scan_prefix(
        &self,
        prefix: &str,
        read_seq: u64,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let end = Self::prefix_successor_str(prefix);
        self.scan_exclusive(prefix, end.as_deref(), read_seq)
    }

    /// Collects all visible entries in the half-open lexical range
    /// `[start_key, end_exclusive)` (or `[start_key, +inf)` when `end_exclusive`
    /// is `None`).
    pub(crate) fn scan_exclusive(
        &self,
        start_key: &str,
        end_exclusive: Option<&str>,
        read_seq: u64,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let mut results = Vec::new();
        let end_bytes = end_exclusive.map(string_to_key);
        let end_bound = match end_bytes.as_deref() {
            Some(bytes) => ScanEnd::Exclusive(bytes),
            None => ScanEnd::Unbounded,
        };
        let mut iter = self.scan_iter_bounds(string_to_key(start_key), end_bound, read_seq)?;
        while let Some(entry) = iter.try_next()? {
            results.push(entry);
        }
        Ok(results)
    }

    /// Unlike the legacy `scan_iter`, errors cannot yield a successful prefix.
    pub fn scan(
        &self,
        start_key: &str,
        end_key: &str,
        read_seq: u64,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let mut results = Vec::new();
        let mut iter = self.scan_iter_inner(start_key, end_key, read_seq)?;
        while let Some(entry) = iter.try_next()? {
            results.push(entry);
        }
        Ok(results)
    }

    /// Collects up to `limit` visible entries in `[start_key, end_exclusive)` at `read_seq`
    /// using a bounded k-way streaming merge across memtables and SSTables.
    pub(crate) fn scan_exclusive_limit(
        &self,
        start_key: &str,
        end_exclusive: Option<&str>,
        read_seq: u64,
        limit: usize,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let end_bytes = end_exclusive.map(string_to_key);
        let end_bound = match end_bytes.as_deref() {
            Some(bytes) => ScanEnd::Exclusive(bytes),
            None => ScanEnd::Unbounded,
        };
        self.scan_bounds_limit(string_to_key(start_key), end_bound, read_seq, limit)
    }

    /// Collects up to `limit` visible entries whose keys begin with `prefix` at `read_seq`.
    pub(crate) fn scan_prefix_limit(
        &self,
        prefix: &str,
        read_seq: u64,
        limit: usize,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let end = Self::prefix_successor_str(prefix);
        self.scan_exclusive_limit(prefix, end.as_deref(), read_seq, limit)
    }

    /// Reads up to `limit` rows from one pinned local snapshot, without contacting a quorum.
    /// Both bounds are inclusive. An omitted end leaves the range open.
    pub fn scan_local_limit(
        self: &Arc<Self>,
        start: &str,
        end: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let mut rows = Vec::new();
        self.visit_local_scan(start, end, limit, |k, v| {
            rows.push((k, v));
            true
        })?;
        Ok(rows)
    }

    /// Visits up to `limit` rows in an inclusive local snapshot. Return false to stop.
    /// A later read error cannot undo callback effects. Buffer results until success.
    pub fn visit_local_scan(
        self: &Arc<Self>,
        start: &str,
        end: Option<&str>,
        limit: usize,
        visit: impl FnMut(String, String) -> bool,
    ) -> Result<(), OmniError> {
        self.try_visit_local_rows(start, end, limit, None, |_| true, visit)
            .map(|_| ())
    }

    /// Like `visit_local_scan`, but checks for another visible key after a full page.
    /// Returns true only if that key exists. Its heap value is never read.
    /// A zero limit or an early stop by the visitor skips the check and returns false.
    pub fn visit_local_page(
        self: &Arc<Self>,
        start: &str,
        end: Option<&str>,
        limit: usize,
        visit: impl FnMut(String, String) -> bool,
    ) -> Result<bool, OmniError> {
        let mut more = false;
        self.try_visit_local_rows(start, end, limit, Some(&mut more), |_| true, visit)?;
        Ok(more)
    }

    /// Calls `admit` with merge workspace bytes for the pinned storage roots.
    /// Returns false only if admission failed, before allocating iterators or visiting rows.
    /// Pass `more` to check for a visible row after the page without decoding its value.
    pub fn try_visit_local_rows(
        self: &Arc<Self>,
        start: &str,
        end: Option<&str>,
        limit: usize,
        mut more: Option<&mut bool>,
        admit: impl FnOnce(usize) -> bool,
        visit: impl FnMut(String, String) -> bool,
    ) -> Result<bool, OmniError> {
        if let Some(flag) = more.as_deref_mut() {
            *flag = false;
        }
        if limit == 0 {
            return Ok(true);
        }
        let snapshot = self.local_snapshot_guard()?;
        let roots = self.roots.load();
        if !admit(roots.merge_bytes(start.len(), end.map_or(0, str::len))) {
            return Ok(false);
        }
        let bound = end.map_or(ScanEnd::Unbounded, |key| ScanEnd::Inclusive(key.as_bytes()));
        self.visit_scan_bounds(
            &roots,
            (string_to_key(start), bound),
            snapshot.sequence(),
            limit,
            more,
            visit,
        )?;
        Ok(true)
    }

    /// Collects up to `limit` visible entries in the lexical range `[start_key, end_key]`
    /// using a bounded k-way streaming merge across memtables and SSTables.
    pub fn scan_limit(
        &self,
        start_key: &str,
        end_key: &str,
        read_seq: u64,
        limit: usize,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let end_bytes = string_to_key(end_key);
        self.scan_bounds_limit(
            string_to_key(start_key),
            ScanEnd::Inclusive(&end_bytes),
            read_seq,
            limit,
        )
    }

    pub(crate) fn prefix_cursor(&self, prefix: &str, seq: u64) -> Result<RangeCursor, OmniError> {
        self.range_cursor(prefix, Self::prefix_successor_str(prefix).as_deref(), seq)
    }

    pub(crate) fn range_cursor(
        &self,
        start: &str,
        end: Option<&str>,
        seq: u64,
    ) -> Result<RangeCursor, OmniError> {
        let roots = self.roots.load_full();
        if seq < roots.read_seq_floor {
            return Err(OmniError::StaleSnapshot {
                read_seq: seq,
                floor: roots.read_seq_floor,
            });
        }
        Ok(RangeCursor {
            roots,
            seq,
            now: std::time::UNIX_EPOCH
                .elapsed()
                .unwrap_or_default()
                .as_secs(),
            first: string_to_key(start),
            end: end.map(string_to_key),
            start: Some(string_to_key(start)),
            page: Vec::new().into_iter(),
            buffer: self.scan_buffer_pool.acquire(),
        })
    }

    fn scan_bounds_limit(
        &self,
        start_key: Vec<u8>,
        end_bound: ScanEnd<'_>,
        read_seq: u64,
        limit: usize,
    ) -> Result<Vec<(String, String)>, OmniError> {
        let mut results = Vec::with_capacity(limit.min(1024));
        self.visit_scan_bounds(
            &self.roots.load(),
            (start_key, end_bound),
            read_seq,
            limit,
            None,
            |key, value| {
                results.push((key, value));
                true
            },
        )?;
        Ok(results)
    }

    fn visit_scan_bounds(
        &self,
        roots: &StorageRoots,
        (start_key, end_bound): (Vec<u8>, ScanEnd<'_>),
        read_seq: u64,
        mut remaining: usize,
        mut more: Option<&mut bool>,
        mut visit: impl FnMut(String, String) -> bool,
    ) -> Result<(), OmniError> {
        if read_seq < roots.read_seq_floor {
            return Err(OmniError::StaleSnapshot {
                read_seq,
                floor: roots.read_seq_floor,
            });
        }
        if remaining == 0 {
            return Ok(());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let mut read_buffer = self.scan_buffer_pool.acquire();
        self.visit_visible(roots, start_key, end_bound, read_seq, now, |candidate| {
            if remaining == 0 {
                if let Some(found) = more.take() {
                    *found = true;
                }
                return Ok(false);
            }
            let key = bounded_utf8(&candidate.key);
            let value = self.read_from_heap_with_reader_into(
                &roots.heap_reader,
                roots.heap_generation,
                candidate.offset,
                candidate.length,
                candidate.crc,
                read_buffer.as_mut_vec(),
            )?;
            remaining -= 1;
            Ok(visit(key, value) && (remaining > 0 || more.is_some()))
        })
    }

    pub(crate) fn any_latest_in_range(
        &self,
        start: &str,
        end: &str,
        mut matches: impl FnMut(&str, &str) -> bool,
    ) -> Result<bool, OmniError> {
        let roots = self.roots.load();
        let mut buffer = self.scan_buffer_pool.acquire();
        let mut found = false;
        self.visit_visible(
            &roots,
            string_to_key(start),
            ScanEnd::Inclusive(end.as_bytes()),
            u64::MAX,
            std::time::UNIX_EPOCH
                .elapsed()
                .unwrap_or_default()
                .as_secs(),
            |candidate| {
                let value = self.read_from_heap_with_reader_into(
                    &roots.heap_reader,
                    roots.heap_generation,
                    candidate.offset,
                    candidate.length,
                    candidate.crc,
                    buffer.as_mut_vec(),
                )?;
                found = matches(&key_to_string(&candidate.key), &value);
                Ok(!found)
            },
        )?;
        Ok(found)
    }

    fn visit_visible(
        &self,
        roots: &StorageRoots,
        start_key: Vec<u8>,
        end_bound: ScanEnd<'_>,
        read_seq: u64,
        now: u64,
        mut visit: impl FnMut(ScanCandidate) -> Result<bool, OmniError>,
    ) -> Result<(), OmniError> {
        let active_mem = roots.memtable.clone();
        let frozen = roots.frozen_memtables.clone();
        let mem_start = Reverse(read_seq.saturating_add(1));

        let mut sources: Vec<MergeSource<'_>> = Vec::with_capacity(roots.merge_sources());
        for shard in active_mem.iter() {
            sources.push(MergeSource::MemShard {
                iter: shard.range((start_key.clone(), mem_start)..),
                last_key: None,
                exhausted: false,
            });
        }
        for f_mem in frozen.iter().rev() {
            for shard in f_mem.iter() {
                sources.push(MergeSource::MemShard {
                    iter: shard.range((start_key.clone(), mem_start)..),
                    last_key: None,
                    exhausted: false,
                });
            }
        }
        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);
        for (mmap, _, _) in roots.sstables.iter().rev() {
            let reader = SSTableReader::from_mmap(mmap.clone());
            sources.push(MergeSource::Sst {
                iter: reader.try_iter_from(&start_key, false)?,
                peeked: None,
                exhausted: false,
            });
        }
        for (mmap, _, _) in &**roots.l1_sstables {
            let reader = SSTableReader::from_mmap(mmap.clone());
            sources.push(MergeSource::Sst {
                iter: reader.try_iter_from(&start_key, false)?,
                peeked: None,
                exhausted: false,
            });
        }
        let base_reader = SSTableReader::from_mmap(roots.base_mmap.clone());
        sources.push(MergeSource::Sst {
            iter: base_reader.try_iter_from(&start_key, allow_legacy_base)?,
            peeked: None,
            exhausted: false,
        });

        let mut heap: BinaryHeap<MergeHeapEntry> = BinaryHeap::with_capacity(sources.len());
        for (source_id, source) in sources.iter_mut().enumerate() {
            if let Some(candidate) = source.next_visible(&start_key, end_bound, read_seq)? {
                heap.push(MergeHeapEntry {
                    candidate,
                    source_id,
                });
            }
        }

        let mut last_decided_key: Option<Vec<u8>> = None;
        while let Some(MergeHeapEntry {
            candidate,
            source_id,
        }) = heap.pop()
        {
            if last_decided_key.as_deref() != Some(candidate.key.as_slice()) {
                last_decided_key = Some(candidate.key.clone());
                let visible =
                    candidate.length != 0 && (candidate.expiry == 0 || candidate.expiry > now);
                if visible && !visit(candidate)? {
                    break;
                }
            }
            if let Some(next_candidate) =
                sources[source_id].next_visible(&start_key, end_bound, read_seq)?
            {
                heap.push(MergeHeapEntry {
                    candidate: next_candidate,
                    source_id,
                });
            }
        }
        Ok(())
    }

    fn mark_history_changed(&self, increment: u64) {
        self.base_history_changed.store(true, Ordering::Relaxed);
        self.history_revision
            .fetch_add(increment, Ordering::Release);
    }

    /// Backfills and sequence resets can change what an existing sequence sees.
    pub(crate) fn history_revision(&self) -> u64 {
        self.history_revision.load(Ordering::Acquire)
    }

    pub(crate) fn sample_history_changed(&self, roots: &Weak<StorageRoots>, revision: u64) -> bool {
        revision & 1 != 0
            || self.history_revision() != revision
            || roots.as_ptr() != Arc::as_ptr(&self.roots.load())
    }

    /// Replica insertion holds write_mutex from before the memtable change
    /// through revision publication. A busy writer makes the sample a miss.
    pub(crate) fn sample_is_current(&self, roots: &Weak<StorageRoots>, revision: u64) -> bool {
        let Ok(_write) = self.write_mutex.try_lock() else {
            return false;
        };
        !self.sample_history_changed(roots, revision)
    }

    /// Sets the next sequence number. Moving it backwards invalidates a pending base merge.
    ///
    /// # Panics
    /// Panics if a previous writer poisoned the write mutex.
    pub fn set_global_seq(&self, seq: u64) {
        let _write = self
            .write_mutex
            .lock()
            .expect("sequence reset lock poisoned");
        if seq < self.global_seq.swap(seq, Ordering::SeqCst) {
            self.mark_history_changed(2);
        }
    }

    fn allocate_seq_range(
        &self,
        num_records: u64,
    ) -> Result<omnikv_codec::SeqAllocation, OmniError> {
        let mut cur = self.global_seq.load(Ordering::SeqCst);
        loop {
            let Some(alloc) = omnikv_codec::checked_seq_allocation(cur, num_records) else {
                return Err(OmniError::IoError(
                    "MVCC sequence space exhausted: cannot allocate sequence range without u64 overflow"
                        .into(),
                ));
            };
            match self.global_seq.compare_exchange_weak(
                cur,
                alloc.next_seq,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(alloc),
                Err(observed) => cur = observed,
            }
        }
    }

    fn reserve_heap_offset(&self, bytes: u64) -> Result<u64, OmniError> {
        let mut cur = self.heap_offset.load(Ordering::SeqCst);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return Err(OmniError::IoError(
                    "heap byte offset space exhausted: cannot reserve heap bytes without u64 overflow"
                        .into(),
                ));
            };
            match self.heap_offset.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(prev) => return Ok(prev),
                Err(observed) => cur = observed,
            }
        }
    }

    pub fn total_records(&self) -> usize {
        self.memtable_size() // + other counts if needed
    }

    pub fn scan_buffer_pool_available(&self) -> usize {
        self.scan_buffer_pool.available()
    }

    pub fn flush_memtable_to_disk(&self, _id: u64) -> Result<(), OmniError> {
        self.compact_sstables()
    }

    pub fn append_to_heap(&self, data: &[u8]) -> Result<u64, OmniError> {
        // Acquire the exclusive transition guard so any in-flight `commit_batch`
        // writers finish their WAL+group-commit cycle before a direct heap sync
        // failure can fence and poison group commit.
        let _topology_guard = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _guard = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("heap write mutex".into()))?;
        self.ensure_writes_not_fenced()?;
        let heap = self
            .heap_file
            .lock()
            .map_err(|_| OmniError::LockPoisoned("heap_file".into()))?;
        let offset = self.heap_offset.load(Ordering::SeqCst);
        let next_offset = offset.checked_add(data.len() as u64).ok_or_else(|| {
            OmniError::IoError(
                "heap byte offset space exhausted: cannot append without u64 overflow".into(),
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            heap.write_all_at(data, offset)?;
        }
        #[cfg(windows)]
        {
            let mut remaining = data;
            let mut pos = offset;
            while !remaining.is_empty() {
                let n = heap.seek_write(remaining, pos)?;
                if n == 0 {
                    return Err(OmniError::IoError("heap pwrite: zero-length write".into()));
                }
                remaining = &remaining[n..];
                pos += n as u64;
            }
        }
        let sync_res = crate::failpoints::maybe_fail("heap::sync_data")
            .map_err(|e| OmniError::IoError(format!("heap failure point: {e}")))
            .and_then(|()| {
                heap.sync_data()
                    .map_err(|e| OmniError::IoError(format!("heap fsync failed: {e}")))
            });
        if let Err(err) = sync_res {
            let reason =
                format!("heap append fsync failed ({err}); writes halted until database reopen");
            self.fence_and_poison_group_commit(reason, Some(err.clone()));
            return Err(err);
        }
        self.heap_offset.store(next_offset, Ordering::SeqCst);
        Ok(offset)
    }

    pub fn try_insert_replica_record(
        &self,
        key: Vec<u8>,
        seq: u64,
        offset: u64,
        length: u64,
        crc: u32,
        expiry: u64,
    ) -> Result<(), OmniError> {
        let _topology_guard = self
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _guard = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("replica write mutex".into()))?;
        self.ensure_writes_not_fenced()?;
        validate_key_len(&key)?;
        if seq == u64::MAX {
            return Err(OmniError::IoError(
                "MVCC sequence space exhausted: replica record seq cannot be u64::MAX".into(),
            ));
        }
        let shard = shard_idx(&key);
        let memtable = self.roots.load().memtable.clone();
        // An odd revision spans the interval when a backfill can change a pinned read.
        let backfill = seq < self.global_seq.load(Ordering::SeqCst);
        if backfill {
            self.history_revision.fetch_add(1, Ordering::AcqRel);
            #[cfg(test)]
            if let Some(hook) = self.before_backfill_insert.get() {
                hook();
            }
        }
        memtable[shard].insert((key, Reverse(seq)), (offset, length, crc, expiry));
        #[cfg(test)]
        if let Some(hook) = self.after_replica_insert.get() {
            hook();
        }
        self.global_seq.fetch_max(seq + 1, Ordering::SeqCst);
        if backfill {
            self.mark_history_changed(1);
        }
        Ok(())
    }

    pub fn insert_replica_record(
        &self,
        key: Vec<u8>,
        seq: u64,
        offset: u64,
        length: u64,
        crc: u32,
        expiry: u64,
    ) {
        if let Err(err) = self.try_insert_replica_record(key, seq, offset, length, crc, expiry) {
            tracing::warn!(
                seq,
                error = %err,
                "dropping rejected replica memtable insert"
            );
        }
    }

    pub fn sync_all(&self) -> Result<(), OmniError> {
        // Acquire the exclusive transition guard so active batch writers reach
        // a definitive outcome before a standalone sync failure can poison
        // group commit and fence future writes.
        let topology_guard = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        self.sync_all_locked(&topology_guard)
    }

    pub(crate) fn sync_all_locked(
        &self,
        _exclusive_transition_guard: &std::sync::RwLockWriteGuard<'_, ()>,
    ) -> Result<(), OmniError> {
        let _guard = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("sync write mutex".into()))?;
        self.ensure_writes_not_fenced()?;
        let heap = self
            .heap_file
            .lock()
            .map_err(|_| OmniError::LockPoisoned("heap_file".into()))?;
        let sync_res = crate::failpoints::maybe_fail("heap::sync_all")
            .map_err(|e| OmniError::IoError(format!("heap failure point: {e}")))
            .and_then(|()| {
                heap.sync_all()
                    .map_err(|e| OmniError::IoError(format!("heap sync_all failed: {e}")))
            })
            .and_then(|()| {
                let mut wal = self
                    .wal
                    .lock()
                    .map_err(|_| OmniError::LockPoisoned("wal".into()))?;
                wal.sync_all()
            });
        if let Err(err) = sync_res {
            let reason =
                format!("storage sync_all failed ({err}); writes halted until database reopen");
            self.fence_and_poison_group_commit(reason, Some(err.clone()));
            return Err(err);
        }
        Ok(())
    }

    /// Check the key length and reserved ranges enforced by client commits.
    pub fn validate_client_key_bytes(key: &[u8]) -> Result<(), OmniError> {
        validate_key_len(key)?;
        if key == b"__COMMIT_MARKER__"
            || key.starts_with(b"__sys__/raft/")
            || key.starts_with(b"__2PC_")
        {
            return Err(OmniError::IoError(
                "reserved consensus/transaction system key".into(),
            ));
        }
        Ok(())
    }

    /// Commits a batch of write operations atomically.
    ///
    /// Uses a 3-phase pipelined write (inspired by RocksDB):
    ///   Phase 1: Compression + CRC computation (no lock, fully parallel)
    ///   Phase 2: Sequence, heap-offset, and in-flight key reservation (brief `write_mutex`)
    ///   Phase 3: Heap I/O + WAL append + group-commit fsync, followed by serialized
    ///            memtable publication under `write_mutex` so flushes cannot drop the target memtable
    ///
    /// This allows multiple concurrent batches to overlap CPU compression and
    /// disk I/O while keeping sequence reservation and memtable swaps atomic.
    pub fn commit_batch(&self, tx: &WriteBatch) -> Result<u64, OmniError> {
        self.commit_batch_inner(tx, &mut CommitTrace::default())
    }

    /// Applies a nonempty batch only at the Raft position immediately after
    /// `after`. Save the leader's applied index before the first attempt and
    /// reuse it unchanged on retries within the same cluster history.
    /// A conflict cannot tell which write consumed the position.
    ///
    /// Upgrade every voter and learner to a reader supporting `OMNI_AT_V1`
    /// before enabling this API. Older nodes skip guarded entries.
    #[cfg(feature = "raft-guarded-writes")]
    pub fn commit_batch_after_raft_index(
        &self,
        tx: &WriteBatch,
        after: u64,
    ) -> Result<crate::raft_gateway::GuardedWrite, OmniError> {
        self.validate_conditional_batch(tx)?;
        if tx.is_empty() {
            return Err(OmniError::IoError(
                "guarded write requires a nonempty batch".into(),
            ));
        }
        let bytes = tx
            .writes()
            .iter()
            .map(|(k, v, _)| k.len() + v.len())
            .chain(tx.deletes().iter().map(Vec::len))
            .fold(0usize, usize::saturating_add);
        if bytes > MAX_VALUE_SIZE {
            return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
        }
        let gateway = self
            .cluster_gateway
            .get()
            .ok_or_else(|| OmniError::IoError("guarded write requires a Raft cluster".into()))?;
        gateway.commit_after_index(tx, after, self)
    }

    /// Measure local phases on the calling thread, including partial progress on error.
    /// Followers and leaders reusing a prior sync leave both sync times empty. Cluster
    /// gateway calls do not report the apply thread's phases or sync group.
    #[cfg(feature = "commit-timing")]
    pub fn commit_batch_timed(&self, tx: &WriteBatch) -> (Result<u64, OmniError>, CommitTimings) {
        let (result, phases, _) = self.commit_batch_timed_with_group(tx);
        (result, phases)
    }

    /// Also return the local group identity when the caller successfully joined
    /// a group. A leader can still report a group if its sync fails.
    #[cfg(feature = "commit-timing")]
    pub fn commit_batch_timed_with_group(
        &self,
        tx: &WriteBatch,
    ) -> (Result<u64, OmniError>, CommitTimings, Option<CommitGroup>) {
        let mut trace = CommitTrace::default();
        let result = self.commit_batch_inner(tx, &mut trace);
        (result, trace.phases, trace.group)
    }

    /// Capture local commit windows relative to a shared origin taken before
    /// starting the writers. Always check the result before acknowledging a write.
    #[cfg(feature = "commit-timing")]
    pub fn commit_batch_with_timeline(
        &self,
        tx: &WriteBatch,
        origin: std::time::Instant,
    ) -> (Result<u64, OmniError>, Option<CommitGroup>, CommitTimeline) {
        let mut trace = CommitTrace {
            origin: Some(origin),
            ..CommitTrace::default()
        };
        let result = self.commit_batch_inner(tx, &mut trace);
        let offset = |t| offset_ns(origin, t);
        let timeline = CommitTimeline {
            windows: trace.windows,
            events: GroupEvents {
                queued_for: trace.events.queued.map(|(epoch, _)| epoch),
                queued_ns: trace.events.queued.map(|(_, t)| offset(t)),
                opened_ns: trace.events.opened.map(offset),
                closed_ns: trace.events.closed.map(offset),
                wal_end: trace.wal_end,
                durable_end: trace.durable_end,
            },
        };
        (result, trace.group, timeline)
    }

    fn commit_batch_inner(
        &self,
        tx: &WriteBatch,
        times: &mut CommitTrace,
    ) -> Result<u64, OmniError> {
        let started = std::time::Instant::now();
        let result = self.commit_client_batch(tx, times);
        let outcome = match &result {
            Ok(_) => "ok",
            Err(OmniError::WriteStall) => "stall",
            Err(_) => "error",
        };
        let elapsed = started.elapsed();
        metrics_prometheus::COMMIT_BATCH_SECONDS
            .with_label_values(&[outcome])
            .observe(elapsed.as_secs_f64());
        result
    }

    fn commit_client_batch(
        &self,
        tx: &WriteBatch,
        times: &mut CommitTrace,
    ) -> Result<u64, OmniError> {
        self.ensure_writes_not_fenced()?;
        if tx.op_count() > MAX_BATCH_SIZE {
            return Err(OmniError::BatchTooLarge(MAX_BATCH_SIZE));
        }
        for (key, value, _) in &tx.buffered_writes {
            Self::validate_client_key_bytes(key)?;
            if value.len() > MAX_VALUE_SIZE {
                return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
            }
            if let Ok(key_str) = std::str::from_utf8(key)
                && let Some(conflict) = self.ssi_history.check_prepared_write_conflict(key_str)
            {
                return Err(OmniError::IoError(conflict));
            }
        }
        for key in &tx.buffered_deletes {
            Self::validate_client_key_bytes(key)?;
            if let Ok(key_str) = std::str::from_utf8(key)
                && let Some(conflict) = self.ssi_history.check_prepared_write_conflict(key_str)
            {
                return Err(OmniError::IoError(conflict));
            }
        }
        // Clustered: client writes must be consensus-replicated before
        // they are acknowledged. The gateway proposes this batch as one
        // raft entry; raft's state machine (not this call) applies it
        // locally on every node, including this one. The returned number
        // is the raft log index the write was applied at — on followers
        // too, since only the leader accepts client writes.
        if let Some(gateway) = self.cluster_gateway.get() {
            return gateway.commit_batch_checked(tx, &self.ssi_history);
        }
        self.commit_batch_local_inner(tx, times)
    }

    /// Captures a linearizable, pinned read snapshot after briefly quiescing
    /// in-flight local writers so every write with `seq <= snapshot` is already
    /// visible in the memtable, every subsequent write will receive
    /// `seq > snapshot`, and compaction/GC will preserve versions and
    /// tombstones above `snapshot` until the guard is dropped.
    pub(crate) fn consistent_snapshot_guard(self: &Arc<Self>) -> Result<SnapshotGuard, OmniError> {
        self.ensure_cluster_linearizable()?;
        self.local_snapshot_guard()
    }

    /// Returns `Ok(true)` if any record (put or tombstone) in `[range_start, range_end)`
    /// has a sequence number `> after_seq` across memtables and persisted tables,
    /// or `Err` if reading/decoding a persisted SSTable fails.
    fn has_key_in_range_after_seq(
        &self,
        range_start: &str,
        range_end: &str,
        after_seq: u64,
    ) -> Result<bool, OmniError> {
        if self.latest_committed_seq() <= after_seq {
            return Ok(false);
        }
        let start_bytes = range_start.as_bytes().to_vec();
        let end_bytes = range_end.as_bytes().to_vec();
        if start_bytes >= end_bytes {
            return Ok(false);
        }
        let roots = self.roots.load();
        let mem_range_start = (start_bytes.clone(), Reverse(u64::MAX));
        let mem_range_end = (end_bytes.clone(), Reverse(u64::MAX));

        for shard in roots.memtable.iter() {
            for entry in shard.range(mem_range_start.clone()..mem_range_end.clone()) {
                if entry.key().1.0 > after_seq {
                    return Ok(true);
                }
            }
        }
        for frozen in roots.frozen_memtables.iter() {
            for shard in frozen.iter() {
                for entry in shard.range(mem_range_start.clone()..mem_range_end.clone()) {
                    if entry.key().1.0 > after_seq {
                        return Ok(true);
                    }
                }
            }
        }
        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);
        let scan_table = |mmap: &Arc<Mmap>, allow_legacy: bool| -> Result<bool, OmniError> {
            let reader = SSTableReader::from_mmap(mmap.clone());
            let mut iter = reader.try_iter_from(&start_bytes, allow_legacy)?;
            while let Some(rec) = iter.try_next()? {
                if rec.key >= end_bytes {
                    break;
                }
                if rec.key >= start_bytes && rec.is_valid() && rec.seq > after_seq {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        for (mmap, _, _) in &**roots.sstables {
            if scan_table(mmap, false)? {
                return Ok(true);
            }
        }
        for (mmap, _, _) in &**roots.l1_sstables {
            if scan_table(mmap, false)? {
                return Ok(true);
            }
        }
        scan_table(&roots.base_mmap, allow_legacy_base)
    }

    /// Returns `true` if any key in `keys` has a record (put or tombstone)
    /// with a sequence number `> after_seq`.
    fn has_any_key_after_seq(&self, keys: &[String], after_seq: u64) -> bool {
        if keys.is_empty() || self.latest_committed_seq() <= after_seq {
            return false;
        }
        keys.iter()
            .any(|key| self.get_seq_for_key(key, u64::MAX) > after_seq)
    }

    fn validate_conditional_batch(&self, tx: &WriteBatch) -> Result<(), OmniError> {
        self.ensure_writes_not_fenced()?;
        if tx.op_count() > MAX_BATCH_SIZE {
            return Err(OmniError::BatchTooLarge(MAX_BATCH_SIZE));
        }
        for (key, value, _) in &tx.buffered_writes {
            Self::validate_client_key_bytes(key)?;
            if value.len() > MAX_VALUE_SIZE {
                return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
            }
            if let Ok(key_str) = std::str::from_utf8(key)
                && let Some(conflict) = self.ssi_history.check_prepared_write_conflict(key_str)
            {
                return Err(OmniError::IoError(conflict));
            }
        }
        for key in &tx.buffered_deletes {
            Self::validate_client_key_bytes(key)?;
            if let Ok(key_str) = std::str::from_utf8(key)
                && let Some(conflict) = self.ssi_history.check_prepared_write_conflict(key_str)
            {
                return Err(OmniError::IoError(conflict));
            }
        }
        Ok(())
    }

    /// Atomically verifies that no write (put or tombstone) landed on any key
    /// in `watched_keys` after `read_seq`, and commits `tx` under that same
    /// exclusion barrier. Used by multi-batch online document migrations so
    /// intermediate chunks never clobber concurrent document updates or
    /// resurrect concurrent deletes.
    pub(crate) fn commit_batch_if_keys_unchanged(
        &self,
        tx: WriteBatch,
        watched_keys: &[String],
        read_seq: u64,
    ) -> Result<Result<u64, ()>, OmniError> {
        const KEYS_CHANGED_SENTINEL: &str = "__OMNIKV_KEYS_CHANGED__";
        self.validate_conditional_batch(&tx)?;
        if let Some(gateway) = self.cluster_gateway.get() {
            let write_keys: Vec<String> = tx
                .buffered_writes
                .iter()
                .map(|(k, _, _)| key_to_string(k))
                .chain(tx.buffered_deletes.iter().map(|k| key_to_string(k)))
                .collect();
            let ssi = crate::transaction::SsiCommitRecord {
                txn_id: 0,
                write_keys,
                read_keys: watched_keys.to_vec(),
                read_ranges: Vec::new(),
            };
            let outcome = gateway.commit_ssi_blocking(ssi, move || {
                {
                    let _quiesce = self
                        .transition_guard
                        .write()
                        .map_err(|_| "transition_guard poisoned".to_string())?;
                    if self.has_any_key_after_seq(watched_keys, read_seq) {
                        return Err(KEYS_CHANGED_SENTINEL.to_string());
                    }
                }
                if let Some(conflict) = self.ssi_history.check_batch_prepared_conflicts(&tx) {
                    return Err(conflict);
                }
                Ok(tx)
            });
            return match outcome {
                Ok(seq) => Ok(Ok(seq)),
                Err(msg) if msg == KEYS_CHANGED_SENTINEL => Ok(Err(())),
                Err(msg) => Err(OmniError::IoError(msg)),
            };
        }

        let _exclusive = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        self.ensure_writes_not_fenced()?;
        if self.has_any_key_after_seq(watched_keys, read_seq) {
            return Ok(Err(()));
        }
        if tx.is_empty() {
            return Ok(Ok(read_seq));
        }
        let seq = self.commit_batch_local_locked(&tx)?;
        Ok(Ok(seq))
    }

    /// Atomically verifies that no write (put or tombstone) landed in
    /// `[range_start, range_end)` after `read_seq`, and commits `tx` under
    /// that same exclusion barrier.
    ///
    /// Returns `Ok(Ok(commit_seq))` when committed, `Ok(Err(()))` when a
    /// concurrent write modified `[range_start, range_end)` after `read_seq`
    /// (signaling the caller to run another catch-up pass), or `Err(e)` on I/O
    /// or validation error.
    pub(crate) fn commit_batch_if_range_unchanged(
        &self,
        tx: WriteBatch,
        range_start: &str,
        range_end: &str,
        read_seq: u64,
    ) -> Result<Result<u64, ()>, OmniError> {
        const RANGE_CHANGED_SENTINEL: &str = "__OMNIKV_RANGE_CHANGED__";
        self.validate_conditional_batch(&tx)?;
        if let Some(gateway) = self.cluster_gateway.get() {
            let write_keys: Vec<String> = tx
                .buffered_writes
                .iter()
                .map(|(k, _, _)| key_to_string(k))
                .chain(tx.buffered_deletes.iter().map(|k| key_to_string(k)))
                .collect();
            let ssi = crate::transaction::SsiCommitRecord {
                txn_id: 0,
                write_keys,
                read_keys: Vec::new(),
                read_ranges: vec![(range_start.to_string(), range_end.to_string())],
            };
            let outcome = gateway.commit_ssi_blocking(ssi, move || {
                {
                    let _quiesce = self
                        .transition_guard
                        .write()
                        .map_err(|_| "transition_guard poisoned".to_string())?;
                    if self
                        .has_key_in_range_after_seq(range_start, range_end, read_seq)
                        .map_err(|e| e.to_string())?
                    {
                        return Err(RANGE_CHANGED_SENTINEL.to_string());
                    }
                }
                if let Some(conflict) = self.ssi_history.check_batch_prepared_conflicts(&tx) {
                    return Err(conflict);
                }
                Ok(tx)
            });
            return match outcome {
                Ok(seq) => Ok(Ok(seq)),
                Err(msg) if msg == RANGE_CHANGED_SENTINEL => Ok(Err(())),
                Err(msg) => Err(OmniError::IoError(msg)),
            };
        }

        let _exclusive = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        self.ensure_writes_not_fenced()?;
        if self.has_key_in_range_after_seq(range_start, range_end, read_seq)? {
            return Ok(Err(()));
        }
        if tx.is_empty() {
            return Ok(Ok(read_seq));
        }
        let seq = self.commit_batch_local_locked(&tx)?;
        Ok(Ok(seq))
    }

    /// Commits engine-internal 2PC metadata, bypassing client key validation.
    pub(crate) fn commit_2pc_batch(&self, tx: &WriteBatch) -> Result<u64, OmniError> {
        self.ensure_writes_not_fenced()?;
        if let Some(gateway) = self.cluster_gateway.get() {
            crate::dist_txn::validate_2pc_decision_writes(self, None, tx)?;
            return gateway.commit_2pc_batch(tx);
        }
        let lock = self.sql_table_lock("\x002PC_LOCAL_COMMIT")?;
        let _guard = lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("2PC local commit".into()))?;
        let _topology_guard = self
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        crate::dist_txn::validate_2pc_decision_writes(self, None, tx)?;
        let seq = self.commit_batch_local_locked(tx)?;
        self.sync_prepared_2pc_from_batch(tx)?;
        Ok(seq)
    }

    pub(crate) fn ensure_cluster_linearizable(&self) -> Result<(), OmniError> {
        if let Some(gateway) = self.cluster_gateway.get() {
            gateway.probe_blocking().map_err(OmniError::IoError)?;
        }
        Ok(())
    }

    pub(crate) fn snapshot_install_epoch(&self) -> u64 {
        self.snapshot_install_epoch.load(Ordering::SeqCst)
    }

    pub(crate) fn check_2pc_prepare_conflicts(
        &self,
        read_seq: u64,
        write_keys: &[String],
    ) -> Option<String> {
        let committed = self.ssi_history.lock_committed();
        self.check_2pc_prepare_conflicts_locked(&committed, read_seq, write_keys)
    }

    fn check_2pc_prepare_conflicts_locked(
        &self,
        committed: &[crate::transaction::CommittedTxn],
        read_seq: u64,
        write_keys: &[String],
    ) -> Option<String> {
        let read_seq_floor = self.roots.load().read_seq_floor;
        if read_seq < read_seq_floor {
            return Some(format!(
                "STALE SNAPSHOT: 2PC prepare read_seq {read_seq} is below storage read_seq_floor {read_seq_floor}"
            ));
        }
        self.ssi_history
            .check_write_conflicts_locked(committed, read_seq, write_keys)
            .or_else(|| {
                write_keys.iter().find_map(|key| {
                    let latest_seq = self.get_seq_for_key(key, u64::MAX);
                    (latest_seq > read_seq).then(|| {
                        format!(
                            "SSI CONFLICT (WW): key '{}' written at seq {}",
                            key, latest_seq
                        )
                    })
                })
            })
    }

    /// Commits a 2PC `PREPARED` batch (and, in clustered mode, its validated
    /// `unvalidated: false` transition under the same consensus flight lock)
    /// while atomically re-validating `read_seq` against `read_seq_floor`,
    /// `snapshot_install_epoch`, SSI history, and current key sequences under
    /// the same ordering guards as commits and snapshot installs.
    pub(crate) fn commit_2pc_prepare_checked<F>(
        &self,
        tx: &WriteBatch,
        read_seq: u64,
        write_keys: &[String],
        build_validated: F,
    ) -> Result<u64, crate::dist_txn::PrepareCommitError>
    where
        F: FnOnce(u64) -> Result<WriteBatch, OmniError>,
    {
        use crate::dist_txn::PrepareCommitError;
        self.ensure_writes_not_fenced()
            .map_err(PrepareCommitError::PreProposal)?;
        if let Some(gateway) = self.cluster_gateway.get() {
            return gateway.commit_2pc_prepare_checked(
                self,
                tx,
                read_seq,
                write_keys,
                build_validated,
            );
        }
        let lock = self
            .sql_table_lock("\x002PC_LOCAL_COMMIT")
            .map_err(PrepareCommitError::PreProposal)?;
        let _guard = lock.lock().map_err(|_| {
            PrepareCommitError::PreProposal(OmniError::LockPoisoned("2PC local commit".into()))
        })?;
        let _topology_guard = self.transition_guard.read().map_err(|_| {
            PrepareCommitError::PreProposal(OmniError::LockPoisoned("transition_guard".into()))
        })?;
        crate::dist_txn::validate_2pc_decision_writes(self, None, tx)
            .map_err(PrepareCommitError::PreProposal)?;
        let committed_guard = self.ssi_history.lock_committed();
        if let Some(conflict) =
            self.check_2pc_prepare_conflicts_locked(&committed_guard, read_seq, write_keys)
        {
            return Err(PrepareCommitError::PreProposal(OmniError::IoError(
                conflict,
            )));
        }
        let seq = self
            .commit_batch_local_locked_skip_prepared(tx)
            .map_err(PrepareCommitError::PostProposal)?;
        self.sync_prepared_2pc_from_batch(tx)
            .map_err(PrepareCommitError::PostProposal)?;
        drop(committed_guard);
        if let Ok(validated_batch) = build_validated(seq) {
            let _ = crate::dist_txn::validate_2pc_decision_writes(self, None, &validated_batch)
                .and_then(|()| self.commit_batch_local_locked_skip_prepared(&validated_batch))
                .and_then(|_| self.sync_prepared_2pc_from_batch(&validated_batch));
        }
        Ok(seq)
    }

    pub(crate) fn commit_2pc_batch_with_ssi(
        &self,
        tx: &WriteBatch,
        node_id: u64,
        global_txn_id: crate::dist_txn::GlobalTxnId,
        ssi: crate::transaction::SsiCommitRecord,
    ) -> Result<u64, OmniError> {
        self.ensure_writes_not_fenced()?;
        if let Some(gateway) = self.cluster_gateway.get() {
            crate::dist_txn::validate_2pc_decision_writes(self, None, tx)?;
            return gateway.commit_2pc_batch_with_ssi(tx, ssi);
        }
        let lock = self.sql_table_lock("\x002PC_LOCAL_COMMIT")?;
        let _guard = lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("2PC local commit".into()))?;
        // Acquire transition_guard BEFORE committed_txns to preserve the
        // engine's global lock order (matching TransactionManager::commit),
        // and hold committed_txns across both batch publication and history
        // insertion so no concurrent SSI transaction can validate against the
        // published data before this commit's SSI record is visible.
        let _topology_guard = self
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        crate::dist_txn::validate_2pc_decision_writes(self, None, tx)?;
        let mut committed_guard = self.ssi_history.lock_committed();
        let commit_seq = self.commit_batch_local_locked_skip_prepared(tx)?;
        self.sync_prepared_2pc_from_batch(tx)?;
        self.ssi_history.record_2pc_committed_locked(
            &mut committed_guard,
            ssi.txn_id,
            node_id,
            global_txn_id,
            commit_seq,
            &ssi,
        );
        drop(committed_guard);
        self.ssi_history.prune(self.min_active_snapshot());
        Ok(commit_seq)
    }

    /// Fences any in-flight consensus proposals and local sequence reservations
    /// so a newly registered 2PC prepared-key reservation cannot race past a
    /// concurrent writer.
    pub(crate) fn fence_write_reservation(&self) -> Result<(), OmniError> {
        if let Some(gateway) = self.cluster_gateway.get() {
            gateway.fence_blocking();
        }
        let _guard = self
            .write_mutex
            .lock()
            .map_err(|_| OmniError::LockPoisoned("commit_seq".into()))?;
        Ok(())
    }

    pub(crate) fn sync_prepared_2pc_reservations(&self) -> Result<(), OmniError> {
        crate::dist_txn::sync_all_prepared_reservations(self)
    }

    pub(crate) fn sync_prepared_2pc_from_batch(&self, batch: &WriteBatch) -> Result<(), OmniError> {
        crate::dist_txn::sync_prepared_reservations_from_batch(self, batch)
    }

    /// The single-node commit path, also used by the raft state machine
    /// itself when it applies entries: raft's own bookkeeping must
    /// never route back through the cluster gateway.
    pub(crate) fn commit_batch_local(&self, tx: &WriteBatch) -> Result<u64, OmniError> {
        self.commit_batch_local_inner(tx, &mut CommitTrace::default())
    }

    fn commit_batch_local_inner(
        &self,
        tx: &WriteBatch,
        times: &mut CommitTrace,
    ) -> Result<u64, OmniError> {
        // Acquire shared topology lock — blocks only during an exclusive
        // snapshot install or a build_snapshot's capture window. Thousands
        // of concurrent writers can hold this simultaneously.
        let _topology_guard = self
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        self.commit_batch_local_locked_inner(tx, false, true, None, times)
    }

    /// The commit body for a caller that ALREADY holds the transition guard's
    /// read lock. The raft apply path uses this so it can keep that ONE lock
    /// across both the data commit AND the SSI history record that describes
    /// it: a snapshot built concurrently must never capture the data with its
    /// record missing (or the reverse), and pairing them under the shared lock
    /// is what matches build_snapshot's exclusive capture window.
    pub(crate) fn commit_batch_local_locked(&self, tx: &WriteBatch) -> Result<u64, OmniError> {
        self.commit_batch_local_locked_inner(tx, false, true, None, &mut CommitTrace::default())
    }

    pub(crate) fn commit_ssi_batch_local_locked(
        &self,
        tx: &WriteBatch,
        txn: &crate::transaction::Transaction,
    ) -> Result<u64, OmniError> {
        self.commit_batch_local_locked_inner(
            tx,
            false,
            false,
            Some(txn),
            &mut CommitTrace::default(),
        )
    }

    pub(crate) fn commit_batch_local_locked_skip_prepared(
        &self,
        tx: &WriteBatch,
    ) -> Result<u64, OmniError> {
        self.commit_batch_local_locked_inner(tx, true, false, None, &mut CommitTrace::default())
    }

    fn commit_batch_local_locked_inner(
        &self,
        tx: &WriteBatch,
        skip_prepared_check: bool,
        record_as_plain: bool,
        ssi_recheck: Option<&crate::transaction::Transaction>,
        times: &mut CommitTrace,
    ) -> Result<u64, OmniError> {
        self.ensure_writes_not_fenced()?;
        // Validate batch size, every key, and every value at the shared commit
        // boundary before any write stall, sequence reservation, heap write, or
        // WAL append so manually constructed `WriteBatch` instances and internal
        // callers cannot persist keys exceeding `u16::MAX`, values exceeding
        // `MAX_VALUE_SIZE`, or WAL record counts exceeding `MAX_WAL_BATCH_RECORDS`.
        if tx.op_count() >= wal::MAX_WAL_BATCH_RECORDS {
            return Err(OmniError::BatchTooLarge(MAX_BATCH_SIZE));
        }
        let mut logical_bytes = 0u64;
        for (key, value, _) in &tx.buffered_writes {
            validate_key_len(key)?;
            if value.len() > MAX_VALUE_SIZE {
                return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
            }
            logical_bytes += key.len() as u64 + value.len() as u64;
        }
        for key in &tx.buffered_deletes {
            validate_key_len(key)?;
            logical_bytes += key.len() as u64;
        }
        let start_time = std::time::Instant::now();

        // Write Backpressure: If L0 SSTables exceed threshold, wait for compaction
        // to catch up before rejecting the write. This avoids spurious failures
        // under bursty write loads where compaction just needs a moment.
        let compaction_policy = self.compaction_policy()?;
        let l0_sstables = self.sstable_count();
        metrics_prometheus::record_compaction_backlog(self.compaction_backlog_sstables());
        if l0_sstables >= compaction_policy.l0_write_stall_threshold {
            let _wait = metrics_prometheus::WRITE_STALL_WAIT_SECONDS.start_timer();
            // Cap the stall wait budget so an extreme policy cannot overflow
            // `Instant` or block indefinitely while holding `transition_guard`.
            const MAX_WRITE_STALL_WAIT: std::time::Duration = std::time::Duration::from_secs(3600);
            let total_wait = std::time::Duration::from_millis(
                compaction_policy
                    .write_stall_wait_ms
                    .saturating_mul(compaction_policy.write_stall_wait_attempts as u64),
            )
            .min(MAX_WRITE_STALL_WAIT);
            let deadline = std::time::Instant::now().checked_add(total_wait);
            let mut stalled = true;
            let (ref stall_lock, ref cv) = self.compaction_cv;
            let mut guard = stall_lock.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Err(err) = self.ensure_writes_not_fenced() {
                    drop(guard);
                    return Err(err);
                }
                if self.sstable_count() < compaction_policy.l0_write_stall_threshold {
                    stalled = false;
                    break;
                }
                let Some(limit) = deadline else {
                    break;
                };
                let remaining = limit.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let (returned, _timeout) = cv
                    .wait_timeout(guard, remaining)
                    .unwrap_or_else(|e| e.into_inner());
                guard = returned;
            }
            drop(guard);
            if stalled {
                metrics_prometheus::record_write_stall();
                return Err(OmniError::WriteStall);
            }
        }

        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        // PHASE 1: CPU-intensive work â€” NO LOCK (fully parallelizable)
        // Compression + CRC computation for all values in the batch.
        // Multiple threads can execute this phase simultaneously.
        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        let mut prepped_writes = Vec::with_capacity(tx.buffered_writes.len());
        for (key, value, expiry) in &tx.buffered_writes {
            let payload_bytes = value.as_bytes();
            let (final_bytes, length) = if payload_bytes.len() < 64 {
                (
                    payload_bytes.to_vec(),
                    (payload_bytes.len() as u64) | UNCOMPRESSED_FLAG,
                )
            } else {
                let comp = lz4_flex::compress_prepend_size(payload_bytes);
                let len = comp.len() as u64;
                (comp, len)
            };

            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&final_bytes);
            let payload_crc32 = hasher.finalize();

            prepped_writes.push((key.clone(), final_bytes, length, payload_crc32, *expiry));
        }

        // Calculate total byte size needed in the heap for offset reservation
        let total_heap_bytes: u64 = prepped_writes
            .iter()
            .try_fold(0u64, |acc, (_, _, length, _, _)| {
                acc.checked_add(length & !UNCOMPRESSED_FLAG)
            })
            .ok_or_else(|| OmniError::IoError("batch heap byte size overflowed u64".into()))?;
        let num_records = (prepped_writes.len() as u64)
            .checked_add(tx.buffered_deletes.len() as u64)
            .ok_or_else(|| OmniError::IoError("batch record count overflowed u64".into()))?;

        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        // PHASE 2: Sequence, heap-offset & in-flight key reservation — WRITE_MUTEX
        // Assigns monotonic sequences, registers keys in `in_flight_write_keys`,
        // reserves contiguous heap bytes, and registers a rollback-safe pending
        // SSI plain-batch guard.
        // No disk I/O happens here.
        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        let (base_seq, reserved_offset, in_flight_guard, plain_write_guard) = {
            let _guard = time_phase!(times.reserve_lock, self.write_mutex.lock())
                .map_err(|_| OmniError::LockPoisoned("commit_seq".into()))?;
            #[cfg(feature = "commit-timing")]
            let _reserve = times.timer(|w| &mut w.reserve);
            self.ensure_writes_not_fenced()?;
            if let Some(ssi_txn) = ssi_recheck {
                if let Some(conflict) = self.ssi_history.check_prepared_txn_conflicts(ssi_txn) {
                    return Err(OmniError::IoError(conflict));
                }
                if let Some(conflict) = self.ssi_history.check_plain_write_conflicts(ssi_txn) {
                    return Err(OmniError::IoError(conflict));
                }
            } else if !skip_prepared_check
                && let Some(conflict) = self.ssi_history.check_batch_prepared_conflicts(tx)
            {
                return Err(OmniError::IoError(conflict));
            }
            let alloc = self.allocate_seq_range(num_records)?;
            let seq = alloc.base_seq;
            let commit_marker_seq = alloc.commit_marker_seq;
            let mut in_flight_entries =
                Vec::with_capacity(prepped_writes.len() + tx.buffered_deletes.len());
            let mut reserved_seq = seq;
            for (key, _, _, _, _) in &prepped_writes {
                in_flight_entries.push((key.clone(), reserved_seq));
                reserved_seq += 1;
            }
            for key in &tx.buffered_deletes {
                in_flight_entries.push((key.clone(), reserved_seq));
                reserved_seq += 1;
            }
            let mut stamped_any = false;
            if skip_prepared_check {
                for ((key, value, _), prepped) in
                    tx.buffered_writes.iter().zip(prepped_writes.iter_mut())
                {
                    if let Some(stamped) =
                        crate::dist_txn::stamp_2pc_commit_seq(key, value, commit_marker_seq)
                    {
                        let payload_bytes = stamped.as_bytes();
                        if payload_bytes.len() > MAX_VALUE_SIZE {
                            return Err(OmniError::ValueTooLarge(MAX_VALUE_SIZE));
                        }
                        let (final_bytes, length) = if payload_bytes.len() < 64 {
                            (
                                payload_bytes.to_vec(),
                                (payload_bytes.len() as u64) | UNCOMPRESSED_FLAG,
                            )
                        } else {
                            let comp = lz4_flex::compress_prepend_size(payload_bytes);
                            let len = comp.len() as u64;
                            (comp, len)
                        };
                        let mut hasher = crc32fast::Hasher::new();
                        hasher.update(&final_bytes);
                        prepped.1 = final_bytes;
                        prepped.2 = length;
                        prepped.3 = hasher.finalize();
                        stamped_any = true;
                    }
                }
            }
            let effective_heap_bytes = if stamped_any {
                prepped_writes
                    .iter()
                    .try_fold(0u64, |acc, (_, _, length, _, _)| {
                        acc.checked_add(length & !UNCOMPRESSED_FLAG)
                    })
                    .ok_or_else(|| {
                        OmniError::IoError("stamped batch heap byte size overflowed u64".into())
                    })?
            } else {
                total_heap_bytes
            };
            let offset = self.reserve_heap_offset(effective_heap_bytes)?;
            let in_flight_guard = self.register_in_flight_write(in_flight_entries)?;
            let plain_write_guard = if record_as_plain {
                self.ssi_history.begin_plain_batch(tx, commit_marker_seq)
            } else {
                None
            };
            (seq, offset, in_flight_guard, plain_write_guard)
        };
        // write_mutex is RELEASED here â€” other batches can now reserve their sequences

        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        // PHASE 3: Positional heap I/O + WAL + group-commit fsync + memtable publish
        // Concurrent batches overlap heap/WAL I/O, coalesce fsyncs via
        // `group_commit`, then briefly reacquire `write_mutex` for memtable
        // publication so concurrent flushes cannot discard the target memtable.
        // â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•â•
        let mut wal_records =
            Vec::with_capacity(prepped_writes.len() + tx.buffered_deletes.len() + 1);
        let mut current_seq = base_seq;
        let mut current_offset = reserved_offset;

        for (key, final_bytes, length, payload_crc32, expiry) in prepped_writes {
            wal_records.push((
                OmniRecord::new(
                    current_seq,
                    key,
                    current_offset,
                    length,
                    payload_crc32,
                    expiry,
                ),
                Some(final_bytes),
            ));
            current_offset += length & !UNCOMPRESSED_FLAG;
            current_seq += 1;
        }

        for key in &tx.buffered_deletes {
            wal_records.push((OmniRecord::new(current_seq, key.clone(), 0, 0, 0, 0), None));
            current_seq += 1;
        }

        let commit_marker = OmniRecord::new(
            current_seq,
            string_to_key("__COMMIT_MARKER__"),
            wal_records.len() as u64,
            0,
            0,
            0,
        );
        wal_records.push((commit_marker, None));

        // Heap write using POSITIONAL I/O at reserved offsets.
        // Each batch writes at its reserved offset via pwrite/seek_write,
        // so concurrent batches write to non-overlapping regions without
        // needing the heap_file Mutex for correctness.
        // The Mutex is still held to serialize fsync calls.
        {
            let heap_writer = time_io!(times.heap_write_lock, self.heap_file.lock())
                .map_err(|_| OmniError::LockPoisoned("heap lock".into()))?;
            self.ensure_writes_not_fenced()?;

            #[cfg(feature = "commit-timing")]
            let _write = times.timer(|w| &mut w.heap_write);
            let mut write_offset = reserved_offset;
            for (_, payload) in &wal_records {
                if let Some(bytes) = payload {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::FileExt as _;
                        heap_writer
                            .write_all_at(bytes, write_offset)
                            .map_err(|e| OmniError::IoError(format!("heap pwrite: {}", e)))?;
                    }
                    #[cfg(windows)]
                    {
                        let mut remaining = &bytes[..];
                        let mut pos = write_offset;
                        while !remaining.is_empty() {
                            let n = heap_writer
                                .seek_write(remaining, pos)
                                .map_err(|e| OmniError::IoError(format!("heap pwrite: {}", e)))?;
                            if n == 0 {
                                return Err(OmniError::IoError(
                                    "heap pwrite: zero-length write".into(),
                                ));
                            }
                            remaining = &remaining[n..];
                            pos += n as u64;
                        }
                    }
                    write_offset += bytes.len() as u64;
                }
            }
            // No sync here — group commit leader syncs below
        }

        // WAL write — append without fsync (group commit syncs below)
        {
            let mut wal = time_io!(times.wal_append_lock, self.wal.lock())
                .map_err(|_| OmniError::LockPoisoned("wal lock".into()))?;
            self.ensure_writes_not_fenced()?;
            if self.group_commit.is_poisoned() {
                return Err(OmniError::IoError(
                    "group commit engine poisoned by an earlier fsync failure".into(),
                ));
            }
            if let Err(err) = time_io!(times.wal_append, wal.append_batch_nosync(&wal_records)) {
                if wal.is_fenced() {
                    let reason = format!(
                        "WAL partial-append rollback failed ({err}); writes halted until database reopen"
                    );
                    self.fence_and_poison_group_commit(reason, None);
                }
                return Err(err);
            }
            #[cfg(feature = "commit-timing")]
            {
                times.wal_end = Some(wal.append_end());
            }
        }

        // ── GROUP COMMIT: batch heap + WAL fsyncs ──
        let sync_outcome = {
            let guard = time_phase!(
                times.group_join,
                self.group_commit.join_group_inner(
                    #[cfg(feature = "commit-timing")]
                    times.origin.map(|_| &mut times.events),
                )
            )?;
            #[cfg(feature = "commit-timing")]
            {
                times.group = Some(CommitGroup {
                    epoch: guard.epoch(),
                    leader: guard.is_leader,
                });
            }
            if guard.is_leader {
                let result = self.sync_group_commit_files(times);
                // Followers are released with this outcome.
                guard.mark_synced_inner(
                    result.clone(),
                    #[cfg(feature = "commit-timing")]
                    times.origin.map(|_| &mut times.events),
                );
                result
            } else {
                Ok(())
            }
        };
        sync_outcome?;

        // Memtable insertion must serialize with `compact_sstables_locked`'s
        // memtable swap under `write_mutex` so a concurrent flush cannot rotate
        // and discard a memtable while this committed batch is still inserting.
        {
            let _publish_guard = time_phase!(times.publish_lock, self.write_mutex.lock())
                .map_err(|_| OmniError::LockPoisoned("commit_publish".into()))?;
            #[cfg(feature = "commit-timing")]
            let _publish = times.timer(|w| &mut w.publish);
            let memtable = self.roots.load().memtable.clone();
            for (rec, _) in &wal_records {
                if rec.key.as_slice() != b"__COMMIT_MARKER__" {
                    let shard = shard_idx(&rec.key);
                    memtable[shard].insert(
                        (rec.key.clone(), Reverse(rec.seq)),
                        (rec.offset, rec.length, rec.payload_crc32, rec.expiry),
                    );
                }
            }
            // Promote pending plain-write SSI history atomically with memtable
            // publication; any earlier I/O failure drops the guard and rolls
            // back only this batch's pending entry.
            if let Some(guard) = plain_write_guard {
                guard.commit();
            }
            // Remove per-key in-flight registrations only after every record is
            // visible in the active memtable while still holding `write_mutex`.
            drop(in_flight_guard);
        }

        // Metrics
        if let Ok(mut lock) = self.metrics.commit_latencies.lock() {
            let _ = lock.record(start_time.elapsed().as_micros() as u64);
        }

        metrics_prometheus::WRITE_LATENCY.observe(start_time.elapsed().as_secs_f64());
        metrics_prometheus::MEMTABLE_SIZE.set(self.memtable_size() as i64);
        metrics_prometheus::SSTABLE_COUNT
            .set((self.sstable_count() + self.l1_sstable_count()) as i64);
        metrics_prometheus::COMMIT_RATE.inc();
        metrics_prometheus::COMMITTED_LOGICAL_BYTES_TOTAL.inc_by(logical_bytes);

        Ok(current_seq)
    }

    /// Check coverage or sync the heap and WAL under both file locks.
    #[cfg_attr(
        not(feature = "commit-timing"),
        expect(
            clippy::needless_pass_by_ref_mut,
            reason = "only timed builds fill the per-call sample"
        )
    )]
    fn sync_group_commit_files(&self, times: &mut CommitTrace) -> Result<(), OmniError> {
        let heap = match time_io!(times.sync_heap_lock, self.heap_file.lock()) {
            Ok(guard) => guard,
            Err(_) => {
                self.trip_write_fence(
                    "group commit heap_file lock poisoned; writes halted until database reopen"
                        .into(),
                );
                return Err(OmniError::LockPoisoned("heap_file lock".into()));
            }
        };
        let mut wal = match time_io!(times.sync_wal_lock, self.wal.lock()) {
            Ok(guard) => guard,
            Err(_) => {
                self.trip_write_fence(
                    "group commit wal lock poisoned; writes halted until database reopen".into(),
                );
                return Err(OmniError::LockPoisoned("wal lock".into()));
            }
        };

        // All members appended before election. The transition guard pins both
        // files, so a fully synced WAL covers every member's earlier heap write.
        let synced = time_io!(times.sync_coverage, {
            let end = wal.synced_end();
            if end.is_some() {
                self.ensure_writes_not_fenced()?;
            }
            end
        });
        if synced.is_some() {
            #[cfg(feature = "commit-timing")]
            {
                times.durable_end = synced;
            }
            return Ok(());
        }

        let result = crate::failpoints::maybe_fail("heap::sync_data")
            .map_err(|e| OmniError::IoError(format!("heap failure point: {e}")))
            .and_then(|()| {
                time_phase!(times.heap_sync, heap.sync_data())
                    .and_then(|()| crate::failpoints::maybe_fail("heap::after_sync_data"))
                    .map_err(|e| OmniError::IoError(format!("group commit heap fsync failed: {e}")))
            })
            .and_then(|()| {
                time_phase!(times.wal_sync, wal.sync())
                    .map_err(|e| OmniError::IoError(format!("group commit wal fsync failed: {e}")))
            });

        #[cfg(feature = "commit-timing")]
        if result.is_ok() {
            times.durable_end = wal.synced_end();
        }
        result.map_err(|e| {
            // Order is critical:
            // 1. Roll back undurable WAL bytes while group-commit followers are
            //    still blocked holding their `InFlightWriteGuard`s.
            // 2. Trip the engine-wide write fence (`Release`) BEFORE poisoning
            //    `group_commit`, so any woken writer that drops its
            //    `InFlightWriteGuard` guarantees concurrent `compact_l1_to_l2`
            //    observes `write_fenced == true` (`Acquire`) and aborts rather
            //    than dropping a tombstone above an unrolled-back WAL batch.
            let (reason, error) = match wal.discard_undurable() {
                Ok(()) => (
                    format!("group commit fsync failed ({e}); writes halted until database reopen"),
                    e,
                ),
                Err(te) => {
                    let msg = format!(
                        "WAL rollback after fsync failure ({e}) failed ({te}); group commit outcome unknown; writes halted until database reopen"
                    );
                    tracing::warn!("{msg}");
                    (msg.clone(), OmniError::IoError(msg))
                }
            };
            self.fence_and_poison_group_commit(reason, Some(error.clone()));
            error
        })
    }

    fn read_from_heap_with_reader(
        &self,
        heap_reader: &File,
        heap_generation: u64,
        offset: u64,
        length_with_flag: u64,
        expected_crc32: u32,
    ) -> Result<String, OmniError> {
        let mut buf = Vec::new();
        self.read_from_heap_with_reader_into(
            heap_reader,
            heap_generation,
            offset,
            length_with_flag,
            expected_crc32,
            &mut buf,
        )
    }

    fn read_from_heap_with_reader_into(
        &self,
        heap_reader: &File,
        heap_generation: u64,
        offset: u64,
        length_with_flag: u64,
        expected_crc32: u32,
        buf: &mut Vec<u8>,
    ) -> Result<String, OmniError> {
        let is_uncompressed = (length_with_flag & UNCOMPRESSED_FLAG) != 0;
        let length = length_with_flag & !UNCOMPRESSED_FLAG;

        // Empty-string values occupy 0 heap bytes, so their `offset` can equal
        // the next non-empty value's offset. Validate CRC directly without
        // touching disk or colliding with neighboring entries in `block_cache`.
        if is_uncompressed && length == 0 {
            if crc32fast::hash(b"") != expected_crc32 {
                return Err(OmniError::IoError("Payload CRC32 mismatch!".into()));
            }
            return Ok(String::new());
        }

        let max_len = if is_uncompressed {
            MAX_VALUE_SIZE as u64
        } else {
            MAX_ENCODED_VALUE_SIZE
        };
        if length > max_len {
            return Err(OmniError::IoError(format!(
                "corrupt heap record length {length} exceeds maximum {max_len}"
            )));
        }
        if !is_uncompressed && length < 4 {
            return Err(OmniError::IoError(
                "corrupt heap record: missing LZ4 size prefix".into(),
            ));
        }

        let cache_key: BlockCacheKey = (heap_generation, offset, length_with_flag, expected_crc32);
        if let Some(cached) = self.block_cache.get(&cache_key) {
            return Ok(cached);
        }

        buf.clear();
        if buf.capacity() > MAX_ENCODED_VALUE_SIZE as usize / 2 {
            buf.reserve_exact(length as usize);
        }
        buf.resize(length as usize, 0);

        #[cfg(unix)]
        {
            heap_reader.read_exact_at(buf.as_mut_slice(), offset)?;
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            // seek_read can return fewer bytes than requested (short read).
            // Loop until the entire buffer is filled.
            let mut total_read = 0usize;
            while total_read < buf.len() {
                let read_pos = offset
                    .checked_add(total_read as u64)
                    .ok_or_else(|| OmniError::IoError("heap seek_read: offset overflow".into()))?;
                let n = heap_reader
                    .seek_read(&mut buf[total_read..], read_pos)
                    .map_err(|e| OmniError::IoError(format!("heap seek_read: {}", e)))?;
                if n == 0 {
                    return Err(OmniError::IoError("heap seek_read: unexpected EOF".into()));
                }
                total_read += n;
            }
        }

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(buf.as_slice());
        if hasher.finalize() != expected_crc32 {
            return Err(OmniError::IoError("Payload CRC32 mismatch!".into()));
        }

        let result = if is_uncompressed {
            Ok(bounded_utf8(buf))
        } else {
            let declared = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
            if declared > MAX_VALUE_SIZE {
                return Err(OmniError::IoError(format!(
                    "corrupt heap record: decoded length {declared} exceeds maximum {MAX_VALUE_SIZE}"
                )));
            }
            let mut decompressed = vec![0; declared];
            let written = lz4_flex::decompress_into(&buf[4..], &mut decompressed)
                .map_err(|e| OmniError::IoError(format!("LZ4 Error: {:?}", e)))?;
            Ok(bounded_utf8(&decompressed[..written]))
        };

        if let Ok(ref val) = result
            && val.len() <= MAX_VALUE_SIZE
        {
            self.block_cache.insert(cache_key, val.clone());
        }

        result
    }

    /// Finds a value by its key, up to the specified read sequence number (MVCC).
    /// Returns `Ok(None)` if the key does not exist or has been deleted.
    /// Internal bypass for Raft: Gets the absolute latest version of a key, ignoring MVCC snapshots.
    pub fn find_latest_internal(&self, target_key: &str) -> Result<Option<String>, OmniError> {
        self.find(target_key, u64::MAX)
    }

    /// Internal bypass for Raft Snapshots: Iterates over the entire keyspace at the absolute latest sequence.
    pub(crate) fn scan_all_latest_internal(&self) -> Result<ScanIterator<'_>, OmniError> {
        self.scan_iter_bounds(Vec::new(), ScanEnd::Unbounded, u64::MAX)
    }

    /// Pin the local committed sequence for one lookup. This does not contact Raft.
    pub fn find_local(self: &Arc<Self>, key: &str) -> Result<Option<String>, OmniError> {
        let snapshot = self.local_snapshot_guard()?;
        self.find(key, snapshot.sequence())
    }

    pub fn find(&self, target_key: &str, read_seq: u64) -> Result<Option<String>, OmniError> {
        Ok(self
            .find_version(target_key, read_seq)?
            .map(|(_, value)| value))
    }

    pub(crate) fn find_version(
        &self,
        target_key: &str,
        read_seq: u64,
    ) -> Result<Option<(u64, String)>, OmniError> {
        Ok(self
            .find_version_with_expiry(target_key, read_seq)?
            .map(|(seq, value, _)| (seq, value)))
    }

    pub(crate) fn sample_row_existed(
        &self,
        roots: &StorageRoots,
        key: &str,
        seq: u64,
    ) -> Result<bool, OmniError> {
        Ok(self
            .version_pointer(roots, key, seq)?
            .is_some_and(|(_, (_, length, _, expiry))| length != 0 && expiry == 0))
    }

    /// Includes retained tombstones and expired values without reading the heap.
    pub(crate) fn has_retained_version(&self, key: &str, read_seq: u64) -> Result<bool, OmniError> {
        Ok(self
            .version_pointer(&self.roots.load(), key, read_seq)?
            .is_some())
    }

    fn version_pointer(
        &self,
        roots: &StorageRoots,
        target_key: &str,
        read_seq: u64,
    ) -> Result<Option<(u64, ValuePointer)>, OmniError> {
        let target_key = string_to_key(target_key);
        let shard = shard_idx(&target_key);
        if read_seq < roots.read_seq_floor {
            return Err(OmniError::StaleSnapshot {
                read_seq,
                floor: roots.read_seq_floor,
            });
        }

        let key_hash = bloom_key_hash(&target_key);

        // Pick the highest sequence <= read_seq across every level of this
        // single atomic `StorageRoots` snapshot. Concurrent writers release
        // `write_mutex` before memtable insertion, so an older seq can land in
        // a newer memtable or L0 SSTable after a higher seq was already rotated.
        let mut best: Option<(u64, ValuePointer)> = None;
        let consider = |best: &mut Option<(u64, ValuePointer)>, seq: u64, ptr: ValuePointer| {
            if best.is_none_or(|(best_seq, _)| seq > best_seq) {
                *best = Some((seq, ptr));
            }
        };

        // SkipMap orders entries for a key by `Reverse(seq)` ascending (newest
        // first), so an inclusive lower bound at `Reverse(read_seq)` lands
        // directly on the highest version `<= read_seq`.
        let memtable_start = Reverse(read_seq);
        for entry in roots.memtable[shard].range((target_key.clone(), memtable_start)..) {
            if entry.key().0 != target_key {
                break;
            }
            let seq = entry.key().1.0;
            if seq <= read_seq {
                consider(&mut best, seq, *entry.value());
                break;
            }
        }

        if best.is_none_or(|(seq, _)| seq < read_seq) {
            for frozen in roots.frozen_memtables.iter().rev() {
                for entry in frozen[shard].range((target_key.clone(), memtable_start)..) {
                    if entry.key().0 != target_key {
                        break;
                    }
                    let seq = entry.key().1.0;
                    if seq <= read_seq {
                        consider(&mut best, seq, *entry.value());
                        break;
                    }
                }
            }
        }

        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);

        if best.is_none_or(|(seq, _)| seq < read_seq) {
            for (mmap, bloom, _) in roots.sstables.iter().rev() {
                if bloom.might_contain(key_hash) {
                    let reader = SSTableReader::from_mmap(mmap.clone());
                    if let Some((seq, ptr)) = reader.find_with_seq(&target_key, read_seq, false)? {
                        consider(&mut best, seq, ptr);
                    }
                }
            }
        }

        if best.is_none_or(|(seq, _)| seq < read_seq) {
            for (mmap, bloom, _) in roots.l1_sstables.iter().rev() {
                if bloom.might_contain(key_hash) {
                    let reader = SSTableReader::from_mmap(mmap.clone());
                    if let Some((seq, ptr)) = reader.find_with_seq(&target_key, read_seq, false)? {
                        consider(&mut best, seq, ptr);
                    }
                }
            }
        }

        if best.is_none_or(|(seq, _)| seq < read_seq) && roots.base_bloom.might_contain(key_hash) {
            let reader = SSTableReader::from_mmap(roots.base_mmap.clone());
            if let Some((seq, ptr)) =
                reader.find_with_seq(&target_key, read_seq, allow_legacy_base)?
            {
                consider(&mut best, seq, ptr);
            }
        }

        Ok(best)
    }

    pub(crate) fn find_version_with_expiry(
        &self,
        target_key: &str,
        read_seq: u64,
    ) -> Result<Option<(u64, String, u64)>, OmniError> {
        let start_time = std::time::Instant::now();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let roots = self.roots.load();
        if let Some((seq, (offset, length, crc, expiry))) =
            self.version_pointer(&roots, target_key, read_seq)?
        {
            if length == 0 {
                return Ok(None);
            }
            if expiry > 0 && expiry <= now {
                return Ok(None);
            }
            let val = self.read_from_heap_with_reader(
                &roots.heap_reader,
                roots.heap_generation,
                offset,
                length,
                crc,
            )?;
            if let Ok(mut lock) = self.metrics.read_latencies.lock() {
                let _ = lock.record(start_time.elapsed().as_micros() as u64);
            }
            metrics_prometheus::READ_LATENCY.observe(start_time.elapsed().as_secs_f64());
            return Ok(Some((seq, val, expiry)));
        }

        metrics_prometheus::READ_LATENCY.observe(start_time.elapsed().as_secs_f64());
        Ok(None)
    }

    /// Returns an iterator over all key-value pairs within the given lexical range,
    /// up to the specified read sequence number (MVCC).
    ///
    /// Uses a merge-sort approach: collects candidate records from all levels
    /// (memtable, frozen memtables, L0, L1, base), deduplicates by key keeping
    /// only the newest version visible at `read_seq`, then lazily reads values
    /// from the heap only when consumed.
    ///
    /// This compatibility iterator cannot report lazy heap errors: `next`
    /// returns `None` on a read failure. Use `scan` for an all-or-error result.
    pub fn scan_iter(
        &self,
        start_key: &str,
        end_key: &str,
        read_seq: u64,
    ) -> Result<impl Iterator<Item = (String, String)> + '_, OmniError> {
        self.scan_iter_inner(start_key, end_key, read_seq)
    }

    pub(crate) fn scan_iter_inner(
        &self,
        start_key: &str,
        end_key: &str,
        read_seq: u64,
    ) -> Result<ScanIterator<'_>, OmniError> {
        let start_key = string_to_key(start_key);
        let end_key = string_to_key(end_key);
        self.scan_iter_bounds(start_key, ScanEnd::Inclusive(&end_key), read_seq)
    }

    fn scan_iter_bounds(
        &self,
        start_key: Vec<u8>,
        end_bound: ScanEnd<'_>,
        read_seq: u64,
    ) -> Result<ScanIterator<'_>, OmniError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        // Phase 1: Collect candidate records from one consistent root snapshot.
        let roots = self.roots.load();
        if read_seq < roots.read_seq_floor {
            return Err(OmniError::StaleSnapshot {
                read_seq,
                floor: roots.read_seq_floor,
            });
        }
        let mut candidates: Vec<ScanCandidate> = Vec::new();

        // Memtable (highest priority — newest data)
        let active_mem = roots.memtable.clone();
        for shard in active_mem.iter() {
            let memtable_start = Reverse(read_seq.saturating_add(1));
            for entry in shard.range((start_key.clone(), memtable_start)..) {
                let key = entry.key().0.clone();
                if end_bound.is_past(&key) {
                    break;
                }
                let seq = entry.key().1.0;
                if seq <= read_seq {
                    candidates.push(ScanCandidate {
                        key,
                        seq,
                        offset: entry.value().0,
                        length: entry.value().1,
                        crc: entry.value().2,
                        expiry: entry.value().3,
                    });
                }
            }
        }

        // Frozen memtables (second priority)
        let frozen = roots.frozen_memtables.clone();
        for f_mem in frozen.iter().rev() {
            for shard in f_mem.iter() {
                let frozen_start = Reverse(read_seq.saturating_add(1));
                for entry in shard.range((start_key.clone(), frozen_start)..) {
                    let key = entry.key().0.clone();
                    if end_bound.is_past(&key) {
                        break;
                    }
                    let seq = entry.key().1.0;
                    if seq <= read_seq {
                        candidates.push(ScanCandidate {
                            key,
                            seq,
                            offset: entry.value().0,
                            length: entry.value().1,
                            crc: entry.value().2,
                            expiry: entry.value().3,
                        });
                    }
                }
            }
        }

        // L0 SSTables (newest first)
        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);
        let sstables = roots.sstables.clone();
        for (mmap, _, _) in sstables.iter().rev() {
            let reader = SSTableReader::from_mmap(mmap.clone());
            // Sparse-index seeks may rewind before start_key; enforce both
            // bounds before collecting any persisted candidate.
            let mut iter = reader.try_iter_from(&start_key, false)?;
            while let Some(rec) = iter.try_next()? {
                if end_bound.is_past(&rec.key) {
                    break;
                }
                if rec.key >= start_key && rec.is_valid() && rec.seq <= read_seq {
                    candidates.push(ScanCandidate {
                        key: rec.key,
                        seq: rec.seq,
                        offset: rec.offset,
                        length: rec.length,
                        crc: rec.payload_crc32,
                        expiry: rec.expiry,
                    });
                }
            }
        }

        // L1 SSTables
        let l1_sstables = roots.l1_sstables.clone();
        for (mmap, _, _) in &**l1_sstables {
            let reader = SSTableReader::from_mmap(mmap.clone());
            let mut iter = reader.try_iter_from(&start_key, false)?;
            while let Some(rec) = iter.try_next()? {
                if end_bound.is_past(&rec.key) {
                    break;
                }
                if rec.key >= start_key && rec.is_valid() && rec.seq <= read_seq {
                    candidates.push(ScanCandidate {
                        key: rec.key,
                        seq: rec.seq,
                        offset: rec.offset,
                        length: rec.length,
                        crc: rec.payload_crc32,
                        expiry: rec.expiry,
                    });
                }
            }
        }

        // Base file (oldest data, lowest priority)
        let base_mmap = roots.base_mmap.clone();
        let reader = SSTableReader::from_mmap(base_mmap);
        let mut base_iter = reader.try_iter_from(&start_key, allow_legacy_base)?;
        while let Some(rec) = base_iter.try_next()? {
            if end_bound.is_past(&rec.key) {
                break;
            }
            if rec.key >= start_key && rec.is_valid() && rec.seq <= read_seq {
                candidates.push(ScanCandidate {
                    key: rec.key,
                    seq: rec.seq,
                    offset: rec.offset,
                    length: rec.length,
                    crc: rec.payload_crc32,
                    expiry: rec.expiry,
                });
            }
        }

        // Phase 2: Sort by (key ASC, seq DESC) â€” this groups duplicates together
        // with the newest version first, enabling O(N) deduplication in one pass.
        candidates.sort_unstable_by(|a, b| a.key.cmp(&b.key).then(b.seq.cmp(&a.seq)));

        // Phase 3: Deduplicate â€” keep only the first (newest) entry per key.
        candidates.dedup_by(|a, b| a.key == b.key);

        // Phase 4: Lazy heap I/O — retain the heap reader and generation from
        // the exact StorageRoots snapshot that produced these offsets.
        Ok(ScanIterator {
            db: self,
            heap_reader: roots.heap_reader.clone(),
            heap_generation: roots.heap_generation,
            candidates: candidates.into_iter(),
            now,
            read_buffer: self.scan_buffer_pool.acquire(),
        })
    }

    /// Returns the sequence number of the latest version of a key visible at `read_seq`.
    /// Used for Optimistic Concurrency Control (OCC) conflict detection.
    pub fn get_seq_for_key(&self, target_key: &str, read_seq: u64) -> u64 {
        let target_key = target_key.as_bytes().to_vec();
        let shard = shard_idx(&target_key);
        let roots = self.roots.load();
        let key_hash = bloom_key_hash(&target_key);

        let mut best_seq = 0u64;
        let memtable_start = Reverse(read_seq);

        // 1. Active memtable
        for entry in roots.memtable[shard].range((target_key.clone(), memtable_start)..) {
            if entry.key().0 != target_key {
                break;
            }
            let seq = entry.key().1.0;
            if seq <= read_seq {
                best_seq = best_seq.max(seq);
                break;
            }
        }

        // 2. Frozen memtables
        if best_seq < read_seq {
            for frozen in roots.frozen_memtables.iter().rev() {
                for entry in frozen[shard].range((target_key.clone(), memtable_start)..) {
                    if entry.key().0 != target_key {
                        break;
                    }
                    let seq = entry.key().1.0;
                    if seq <= read_seq {
                        best_seq = best_seq.max(seq);
                        break;
                    }
                }
            }
        }

        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);

        // 3. L0 SSTables
        if best_seq < read_seq {
            for (mmap, bloom, _) in roots.sstables.iter().rev() {
                if bloom.might_contain(key_hash) {
                    let reader = SSTableReader::from_mmap(mmap.clone());
                    match reader.find_with_seq(&target_key, read_seq, false) {
                        Ok(Some((seq, _))) => best_seq = best_seq.max(seq),
                        Ok(None) => {}
                        Err(err) => {
                            tracing::error!(
                                "corrupt L0 SSTable encountered during get_seq_for_key ({err}); failing closed"
                            );
                            return u64::MAX;
                        }
                    }
                }
            }
        }

        // 4. L1 SSTables
        if best_seq < read_seq {
            for (mmap, bloom, _) in roots.l1_sstables.iter().rev() {
                if bloom.might_contain(key_hash) {
                    let reader = SSTableReader::from_mmap(mmap.clone());
                    match reader.find_with_seq(&target_key, read_seq, false) {
                        Ok(Some((seq, _))) => best_seq = best_seq.max(seq),
                        Ok(None) => {}
                        Err(err) => {
                            tracing::error!(
                                "corrupt L1 SSTable encountered during get_seq_for_key ({err}); failing closed"
                            );
                            return u64::MAX;
                        }
                    }
                }
            }
        }

        // 5. Base file
        if best_seq < read_seq && roots.base_bloom.might_contain(key_hash) {
            let reader = SSTableReader::from_mmap(roots.base_mmap.clone());
            match reader.find_with_seq(&target_key, read_seq, allow_legacy_base) {
                Ok(Some((seq, _))) => best_seq = best_seq.max(seq),
                Ok(None) => {}
                Err(err) => {
                    tracing::error!(
                        "corrupt base SSTable encountered during get_seq_for_key ({err}); failing closed"
                    );
                    return u64::MAX;
                }
            }
        }

        best_seq
    }

    fn notify_compaction_waiters(&self) {
        let (ref stall_lock, ref cv) = self.compaction_cv;
        let _guard = stall_lock.lock().unwrap_or_else(|e| e.into_inner());
        cv.notify_all();
    }

    /// Flushes the active memtable to disk as an L0 SSTable.
    pub fn compact_sstables(&self) -> Result<(), OmniError> {
        self.ensure_writes_not_fenced()?;
        {
            let _topology_guard = self
                .transition_guard
                .read()
                .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
            self.compact_sstables_locked()?;
        }
        // Only rotate (truncate) the WAL AFTER the flushed SSTable and manifest
        // are durably published, and only when no concurrent writers or
        // unflushed memtable entries exist. Otherwise keep the WAL intact so
        // concurrent writes are never lost on crash.
        if let Ok(_exclusive) = self.transition_guard.try_write()
            && let Ok(_write_guard) = self.maintenance_lock("memtable_to_l0", "rotate")
            && !self.is_write_fenced()
        {
            let roots = self.roots.load();
            let active_empty = roots.memtable.iter().all(|shard| shard.is_empty());
            let frozen_empty = roots.frozen_memtables.is_empty();
            if active_empty && frozen_empty {
                let mut wal = self
                    .wal
                    .lock()
                    .map_err(|_| OmniError::LockPoisoned("wal lock".into()))?;
                if !wal.is_empty()
                    && let Err(err) = wal.rotate_segment()
                {
                    if wal.is_fenced() {
                        let reason = format!(
                            "WAL rotation failed after truncation ({err}); writes halted until database reopen"
                        );
                        self.fence_and_poison_group_commit(reason, None);
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Restores a frozen memtable back into the active memtable when an L0
    /// flush fails before manifest rename (while the engine is not fenced) so
    /// subsequent flushes and backups never leave those records orphaned.
    fn restore_frozen_memtable(&self, frozen_arc: &SharedMemtable) {
        let Ok(_guard) = self.maintenance_lock("memtable_to_l0", "rollback") else {
            return;
        };
        if self.is_write_fenced() {
            return;
        }
        let cur = self.roots.load();
        for (shard_i, shard) in frozen_arc.iter().enumerate() {
            for entry in shard.iter() {
                cur.memtable[shard_i].insert(entry.key().clone(), *entry.value());
            }
        }
        let mut frozen = cur.frozen_memtables.as_ref().clone();
        if let Some(pos) = frozen
            .iter()
            .position(|entry| Arc::ptr_eq(entry, frozen_arc))
        {
            frozen.remove(pos);
            self.update_roots(|r| StorageRoots {
                frozen_memtables: Arc::new(frozen),
                ..r.clone()
            });
        }
    }

    /// Compacts the active memtable while the caller already holds the
    /// transition barrier. Backup creation uses this form while holding the
    /// barrier exclusively; reacquiring the read side there would deadlock.
    pub(crate) fn compact_sstables_locked(&self) -> Result<(), OmniError> {
        self.ensure_writes_not_fenced()?;
        let started_at = std::time::Instant::now();
        let mut stats = CompactionStats::default();
        let frozen_arc = {
            let _guard = self.maintenance_lock("memtable_to_l0", "compact")?;
            self.ensure_writes_not_fenced()?;
            let new_empty: SharedMemtable = Arc::new(std::array::from_fn(|_| SkipMap::new()));
            // Atomically: swap memtable to empty and add old one to frozen list.
            // Do NOT truncate the WAL here: the frozen memtable is not durable
            // until the L0 SSTable and updated manifest are fsynced below.
            let current = self.roots.load();
            let old = current.memtable.clone();
            let mut new_frozen = current.frozen_memtables.as_ref().clone();
            new_frozen.push(old.clone());
            self.roots.store(Arc::new(StorageRoots {
                memtable: new_empty,
                frozen_memtables: Arc::new(new_frozen),
                base_mmap: current.base_mmap.clone(),
                base_bloom: current.base_bloom.clone(),
                sstables: current.sstables.clone(),
                l1_sstables: current.l1_sstables.clone(),
                manifest: current.manifest.clone(),
                heap_reader: current.heap_reader.clone(),
                heap_generation: current.heap_generation,
                read_seq_floor: current.read_seq_floor,
            }));
            old
        };

        let flush_res: Result<(), OmniError> = (|| {
            let mut records = Vec::new();

            for shard in frozen_arc.iter() {
                for entry in shard.iter() {
                    let key = entry.key().0.clone();
                    let seq = entry.key().1.0;
                    let val = entry.value();
                    if val.1 == 0 {
                        stats.tombstones += 1;
                    }
                    stats.referenced_bytes += val.1 & !UNCOMPRESSED_FLAG;
                    records.push(OmniRecord::new(seq, key, val.0, val.1, val.2, val.3));
                }
            }

            if records.is_empty() {
                self.remove_frozen_memtable(&frozen_arc)?;
                stats.record(
                    "memtable_to_l0",
                    started_at,
                    self.compaction_backlog_sstables(),
                );
                return Ok(());
            }
            // Sort by `(key ASC, seq ASC)` across shards to match L1/L2/GC SSTable
            // ordering so the latest version or tombstone for a multi-block key
            // always resides in the final block consistently across every level.
            records.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.seq.cmp(&b.seq)));

            let mut bloom = BloomFilter::new(records.len().max(100));
            for rec in &records {
                bloom.add(bloom_key_hash(&rec.key));
            }

            let (sst_path, file) = self.create_unique_output(|token| {
                format!(
                    "{}_l0_0_{}_{}.sst",
                    self.manifest_path,
                    std::time::UNIX_EPOCH
                        .elapsed()
                        .unwrap_or_default()
                        .as_millis(),
                    token
                )
            })?;
            let bloom_path = bloom_path_for_base(&sst_path);
            let mut output_guard =
                CompactionOutputGuard::new(vec![sst_path.clone(), bloom_path.clone()]);

            let mut writer = SSTableWriter::new(&file);
            for rec in &records {
                writer.append(rec)?;
            }
            writer.finish()?;

            file.sync_all()?;
            sync_parent_dir(Path::new(&sst_path))?;

            // SAFETY: The new L0 SSTable is fully written, flushed, and fsynced
            // before this read-only mapping is created. After publication, OmniKV
            // treats the table as immutable and replaces it only by root swap.
            let mmap = unsafe { MmapOptions::new().map(&file)? };
            let summary = SSTableReader::validate_table_layout(&mmap, false)?;
            bloom.bind_to_table(summary.table_len, summary.table_sha256);
            stats.table_bytes = summary.table_len;
            stats.bloom_bytes = bloom.save_with_size(&bloom_path)?;

            let _publish_guard = self.maintenance_lock("memtable_to_l0", "compact_publish")?;
            self.ensure_writes_not_fenced()?;

            let mut manifest = self.roots.load().manifest.clone().as_ref().clone();
            manifest.sstables.push(sst_path.clone());
            manifest.max_seq = manifest
                .max_seq
                .max(self.global_seq.load(Ordering::SeqCst).saturating_sub(1));
            self.publish_manifest_or_fence(&manifest, Some(&mut output_guard))?;

            // CRITICAL: Publish manifest + sstables + frozen removal in a SINGLE
            // atomic swap under `write_mutex`.
            let cur_roots = self.roots.load();
            let mut sstables = cur_roots.sstables.clone().as_ref().clone();
            sstables.push((Arc::new(mmap), Arc::new(bloom), sst_path));
            let mut frozen = cur_roots.frozen_memtables.clone().as_ref().clone();
            if let Some(pos) = frozen
                .iter()
                .position(|entry| Arc::ptr_eq(entry, &frozen_arc))
            {
                frozen.remove(pos);
            }
            self.update_roots(|r| StorageRoots {
                manifest: Arc::new(manifest),
                sstables: Arc::new(sstables),
                frozen_memtables: Arc::new(frozen),
                ..r.clone()
            });
            output_guard.disarm();
            drop(_publish_guard);

            stats.record(
                "memtable_to_l0",
                started_at,
                self.compaction_backlog_sstables(),
            );

            Ok(())
        })();

        if let Err(err) = flush_res {
            if !self.is_write_fenced() {
                self.restore_frozen_memtable(&frozen_arc);
            }
            return Err(err);
        }
        Ok(())
    }

    pub(crate) fn drain_obsolete_files(&self) {
        let mut state = self
            .cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.collect_pending(None);
        state
            .scheduled
            .drain(&self.manifest_path, &self.wal_path, CleanupMode::Final);
    }

    fn enqueue_retired_files(
        &self,
        tables: impl IntoIterator<Item = String>,
        heap: Option<String>,
        context: &'static str,
    ) {
        let paths = tables
            .into_iter()
            .flat_map(|path| {
                let bloom = bloom_path_for_base(&path);
                [path, bloom]
            })
            .chain(heap)
            .collect();
        let mut state = self
            .cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.scheduled.pending.push_back(RetiredFiles {
            delete_retries: 0,
            deadline: std::time::Instant::now() + CLEANUP_DELAY,
            paths,
            context,
        });
    }

    // Enqueue under the merge locks so snapshot promotion can cancel old paths.
    // Release those locks before starting the worker or waiting for a retry.
    fn start_cleanup(&self) {
        self.start_cleanup_with(|| self.spawn_cleanup_worker(), std::thread::sleep);
    }

    fn start_cleanup_with(
        &self,
        mut spawn: impl FnMut() -> std::io::Result<()>,
        mut wait: impl FnMut(std::time::Duration),
    ) {
        let lock = || {
            self.cleanup
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let mut state = lock();
        if state.worker_running || state.scheduled.pending.is_empty() {
            return;
        }
        let mut work = std::mem::take(&mut state.scheduled);
        let mut delays = WORKER_RETRY_MILLIS.into_iter();
        loop {
            let Err(error) = spawn() else {
                state.worker_running = true;
                state.collect_pending(Some(work));
                return;
            };
            let Some(delay) = delays.next() else {
                tracing::warn!(%error, "cleanup worker unavailable, making final inline attempt");
                work.drain(&self.manifest_path, &self.wal_path, CleanupMode::Final);
                return;
            };
            tracing::warn!(%error, "cleanup worker unavailable, trying inline cleanup");
            work.drain(
                &self.manifest_path,
                &self.wal_path,
                CleanupMode::WorkerUnavailable,
            );
            if work.pending.is_empty() {
                return;
            }
            // A sleeping caller owns only its original batches. A worker or
            // snapshot promotion can take them while the queue is unlocked.
            let owner = std::thread::current().id();
            state.sleeping.insert(owner, work);
            drop(state);
            wait(std::time::Duration::from_millis(delay));
            state = lock();
            let Some(remaining) = state.sleeping.remove(&owner) else {
                return;
            };
            work = remaining;
        }
    }

    fn spawn_cleanup_worker(&self) -> std::io::Result<()> {
        crate::failpoints::maybe_fail("cleanup::spawn")?;
        let cleanup = Arc::downgrade(&self.cleanup);
        let manifest = self.manifest_path.clone();
        let wal = self.wal_path.clone();
        std::thread::Builder::new()
            .name("omni-cleanup".into())
            .spawn(move || {
                while let Some(cleanup) = cleanup.upgrade() {
                    let mut state = cleanup
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state
                        .scheduled
                        .drain(&manifest, &wal, CleanupMode::Scheduled);
                    let Some(deadline) =
                        state.scheduled.pending.front().map(|batch| batch.deadline)
                    else {
                        state.worker_running = false;
                        return;
                    };
                    drop(state);
                    std::thread::sleep(
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                }
            })?;
        Ok(())
    }

    pub(crate) fn lock_table_merges(
        &self,
    ) -> Result<(MutexGuard<'_, ()>, MutexGuard<'_, ()>), OmniError> {
        let base = self.lock_base_merge()?;
        Ok((base, self.lock_l0_merge()?))
    }

    fn lock_base_merge(&self) -> Result<MutexGuard<'_, ()>, OmniError> {
        self.base_merge
            .lock()
            .map_err(|_| OmniError::LockPoisoned("base_merge".into()))
    }

    fn lock_l0_merge(&self) -> Result<MutexGuard<'_, ()>, OmniError> {
        self.l0_merge
            .lock()
            .map_err(|_| OmniError::LockPoisoned("l0_merge".into()))
    }

    /// Merge a fixed L0 prefix while allowing new writes, snapshots and flushes.
    pub fn compact_l0_to_l1(&self) -> Result<(), OmniError> {
        if let Some(merge) = self.prepare_l0_merge()? {
            self.publish_l0_merge(merge)?;
        }
        Ok(())
    }

    fn prepare_l0_merge(&self) -> Result<Option<PendingL0Merge<'_>>, OmniError> {
        let started_at = std::time::Instant::now();
        let merge_guard = self.lock_l0_merge()?;
        let (sstables, heap_generation, retention_floor) = {
            let _write = self.maintenance_lock("l0_to_l1", "compact_l0")?;
            if self.transition_guard.is_poisoned() {
                return Err(OmniError::LockPoisoned("transition_guard".into()));
            }
            self.ensure_writes_not_fenced()?;
            let roots = self.roots.load();
            if roots.sstables.is_empty() {
                return Ok(None);
            }
            let floor = self.merge_retention_floor()?;
            (roots.sstables.clone(), roots.heap_generation, floor)
        };
        let mut stats = CompactionStats::default();
        let mut merged: BTreeMap<Vec<u8>, VersionedValuePointers> = BTreeMap::new();

        for (mmap, _, _) in &**sstables {
            let reader = SSTableReader::from_mmap(mmap.clone());
            let records = reader.try_iter_all(false)?;
            for rec in records {
                let rec = rec?;
                if rec.length == 0 {
                    stats.tombstones += 1;
                }
                insert_record_version(&mut merged, &rec);
            }
        }

        let mut records = Vec::new();
        for (key, mut versions) in merged {
            retain_versions_needed_by_floor(&mut versions, Some(retention_floor));
            for (seq, (offset, length, crc, expiry)) in versions {
                stats.referenced_bytes += length & !UNCOMPRESSED_FLAG;
                records.push(OmniRecord::new(
                    seq,
                    key.clone(),
                    offset,
                    length,
                    crc,
                    expiry,
                ));
            }
        }

        let output = if records.is_empty() {
            None
        } else {
            Some(self.build_merge_output("l1", &records, &mut stats)?)
        };
        Ok(Some(PendingL0Merge {
            inputs: sstables,
            heap_generation,
            retention_floor,
            output,
            stats,
            started_at,
            _merge: merge_guard,
        }))
    }

    fn merge_retention_floor(&self) -> Result<u64, OmniError> {
        let seq = self.latest_committed_seq();
        Ok(self.compaction_retention_floor()?.unwrap_or(seq).min(seq))
    }

    fn build_merge_output(
        &self,
        level: &str,
        records: &[OmniRecord],
        stats: &mut CompactionStats,
    ) -> Result<(SstableHandle, CompactionOutputGuard), OmniError> {
        debug_assert!(
            records
                .windows(2)
                .all(|w| (&w[0].key, w[0].seq) < (&w[1].key, w[1].seq))
        );

        let mut bloom = BloomFilter::new(records.len().max(100));
        for rec in records {
            bloom.add(bloom_key_hash(&rec.key));
        }

        let (sst_path, file) = self.create_unique_output(|token| {
            format!(
                "{}_{level}_{}_{}.sst",
                self.manifest_path,
                std::time::UNIX_EPOCH
                    .elapsed()
                    .unwrap_or_default()
                    .as_millis(),
                token
            )
        })?;
        let bloom_path = bloom_path_for_base(&sst_path);
        let output_guard = CompactionOutputGuard::new(vec![sst_path.clone(), bloom_path.clone()]);
        let mut writer = SSTableWriter::new(&file);
        for rec in records {
            writer.append(rec)?;
        }
        writer.finish()?;
        file.sync_all()?;
        sync_parent_dir(Path::new(&sst_path))?;

        // SAFETY: The new SSTable is fully materialized and synced before
        // mapping. Compaction installs the mapping via an atomic root swap and
        // does not mutate the file afterward.
        let mmap = unsafe { MmapOptions::new().map(&file)? };
        let summary = SSTableReader::validate_table_layout(&mmap, false)?;
        bloom.bind_to_table(summary.table_len, summary.table_sha256);
        stats.table_bytes = summary.table_len;
        stats.bloom_bytes = bloom.save_with_size(&bloom_path)?;

        Ok(((Arc::new(mmap), Arc::new(bloom), sst_path), output_guard))
    }

    fn publish_l0_merge(&self, mut merge: PendingL0Merge<'_>) -> Result<(), OmniError> {
        {
            let _write = self.maintenance_lock("l0_to_l1", "compact_l0_publish")?;
            if self.transition_guard.is_poisoned() {
                return Err(OmniError::LockPoisoned("transition_guard".into()));
            }
            self.ensure_writes_not_fenced()?;
            // An explicit sequence reset can admit an older snapshot during the build.
            if self.merge_retention_floor()? < merge.retention_floor {
                return Err(OmniError::IoError(
                    "L0 merge retention floor moved backwards before publication".into(),
                ));
            }
            let current = self.roots.load();
            let count = merge.inputs.len();
            // Flushes append to L0. Only the captured prefix may be retired.
            if current.heap_generation != merge.heap_generation
                || !matches_table_prefix(
                    &merge.inputs,
                    &current.sstables,
                    &current.manifest.sstables,
                )
            {
                return Err(OmniError::IoError(
                    "L0 merge inputs changed before publication".into(),
                ));
            }
            let mut manifest = current.manifest.as_ref().clone();
            manifest.sstables.drain(..count);
            let remaining = Arc::new(current.sstables[count..].to_vec());
            let mut l1 = current.l1_sstables.as_ref().clone();
            if let Some((table, _)) = &merge.output {
                manifest.l1_sstables.push(table.2.clone());
                l1.push(table.clone());
                manifest.max_seq = manifest.max_seq.max(self.latest_committed_seq());
            }
            let guard = merge.output.as_mut().map(|(_, guard)| guard);
            self.publish_manifest_or_fence(&manifest, guard)?;
            if let Some((_, guard)) = &mut merge.output {
                guard.disarm();
            }
            self.update_roots(|r| StorageRoots {
                manifest: Arc::new(manifest),
                sstables: remaining,
                l1_sstables: Arc::new(l1),
                ..r.clone()
            });
        }
        self.notify_compaction_waiters();
        self.enqueue_retired_files(
            merge.inputs.iter().map(|table| table.2.clone()),
            None,
            "l0_to_l1_cleanup",
        );
        merge.stats.record(
            "l0_to_l1",
            merge.started_at,
            self.compaction_backlog_sstables(),
        );
        drop(merge);
        self.start_cleanup();
        Ok(())
    }

    pub fn compact_l1_to_l2(&self) -> Result<(), OmniError> {
        if let Some(merge) = self.prepare_base_merge()? {
            self.publish_base_merge(merge)?;
        }
        Ok(())
    }

    fn prepare_base_merge(&self) -> Result<Option<PendingBaseMerge<'_>>, OmniError> {
        let started_at = std::time::Instant::now();
        let merge_guard = self.lock_base_merge()?;
        let (roots, retention_floor, preserve_deletion_markers, in_flight) = {
            let _write = self.maintenance_lock("l1_to_base", "compact_l1_l2")?;
            if self.transition_guard.is_poisoned() {
                return Err(OmniError::LockPoisoned("transition_guard".into()));
            }
            self.ensure_writes_not_fenced()?;
            let roots = self.roots.load_full();
            if roots.l1_sstables.is_empty() {
                return Ok(None);
            }
            let pins = self.compaction_retention_floor()?;
            let seq = self.latest_committed_seq();
            // A later reservation is newer than these inputs unless a replica
            // backfills history or the sequence counter is reset.
            self.base_history_changed.store(false, Ordering::Relaxed);
            (
                roots,
                pins.unwrap_or(seq).min(seq),
                pins.is_some(),
                self.in_flight_min_seqs()?,
            )
        };
        let mut stats = CompactionStats::default();
        let now = std::time::UNIX_EPOCH
            .elapsed()
            .unwrap_or_default()
            .as_secs();
        let mut merged: BTreeMap<Vec<u8>, VersionedValuePointers> = BTreeMap::new();

        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&roots.manifest, &self.manifest_path);
        let reader = SSTableReader::from_mmap(roots.base_mmap.clone());
        let iter = reader.try_iter_all(allow_legacy_base)?;
        for rec in iter {
            let rec = rec?;
            if rec.length == 0 {
                stats.tombstones += 1;
            }
            insert_record_version(&mut merged, &rec);
        }

        for (mmap, _, _) in roots.l1_sstables.iter() {
            let reader = SSTableReader::from_mmap(mmap.clone());
            let iter = reader.try_iter_all(false)?;
            for rec in iter {
                let rec = rec?;
                if rec.length == 0 {
                    stats.tombstones += 1;
                }
                insert_record_version(&mut merged, &rec);
            }
        }

        let has_droppable_markers = !preserve_deletion_markers
            && merged.values().any(|versions| {
                versions
                    .values()
                    .any(|&(_, length, _, expiry)| length == 0 || (expiry > 0 && expiry <= now))
            });
        let l0_min_seqs = if has_droppable_markers && !roots.sstables.is_empty() {
            Self::collect_l0_min_seqs(&roots.sstables)?
        } else {
            HashMap::new()
        };

        let mut records = Vec::new();
        for (key, mut versions) in merged {
            let future = versions
                .keys()
                .next_back()
                .is_some_and(|seq| *seq > retention_floor);
            retain_versions_needed_by_floor(&mut versions, Some(retention_floor));
            for (seq, (offset, length, crc, expiry)) in versions {
                let expired = expiry > 0 && expiry <= now;
                if (length == 0 || expired)
                    && !preserve_deletion_markers
                    && !future
                    && !Self::has_older_version_above_l1(
                        &roots,
                        &in_flight,
                        &l0_min_seqs,
                        &key,
                        seq,
                    )
                {
                    if expired {
                        stats.expired_records_dropped += 1;
                    }
                    continue;
                }
                stats.referenced_bytes += length & !UNCOMPRESSED_FLAG;
                records.push(OmniRecord::new(
                    seq,
                    key.clone(),
                    offset,
                    length,
                    crc,
                    expiry,
                ));
            }
        }

        let (output, cleanup) = self.build_merge_output("base", &records, &mut stats)?;
        Ok(Some(PendingBaseMerge {
            inputs: roots.l1_sstables.clone(),
            base: roots.base_mmap.clone(),
            base_path: roots.manifest.base_path.clone(),
            heap_generation: roots.heap_generation,
            retention_floor,
            output,
            cleanup,
            stats,
            started_at,
            _merge: merge_guard,
        }))
    }

    fn publish_base_merge(&self, mut merge: PendingBaseMerge<'_>) -> Result<(), OmniError> {
        {
            let _write = self.maintenance_lock("l1_to_base", "compact_base_publish")?;
            if self.transition_guard.is_poisoned() {
                return Err(OmniError::LockPoisoned("transition_guard".into()));
            }
            self.ensure_writes_not_fenced()?;
            let current = self.roots.load();
            if self.base_history_changed.load(Ordering::Relaxed)
                || self.merge_retention_floor()? < merge.retention_floor
                || current.heap_generation != merge.heap_generation
                || !Arc::ptr_eq(&current.base_mmap, &merge.base)
                || current.manifest.base_path != merge.base_path
                || !matches_table_prefix(
                    &merge.inputs,
                    &current.l1_sstables,
                    &current.manifest.l1_sstables,
                )
            {
                return Err(OmniError::IoError(
                    "base merge inputs changed before publication".into(),
                ));
            }
            let count = merge.inputs.len();
            let mut manifest = current.manifest.as_ref().clone();
            manifest.base_path = merge.output.2.clone();
            manifest.l1_sstables.drain(..count);
            let remaining = Arc::new(current.l1_sstables[count..].to_vec());
            self.publish_manifest_or_fence(&manifest, Some(&mut merge.cleanup))?;
            merge.cleanup.disarm();
            self.update_roots(|r| StorageRoots {
                base_mmap: merge.output.0.clone(),
                base_bloom: merge.output.1.clone(),
                l1_sstables: remaining,
                manifest: Arc::new(manifest),
                ..r.clone()
            });
        }
        self.enqueue_retired_files(
            std::iter::once(merge.base_path.clone())
                .chain(merge.inputs.iter().map(|table| table.2.clone())),
            None,
            "l1_to_base_cleanup",
        );
        merge.stats.record(
            "l1_to_base",
            merge.started_at,
            self.compaction_backlog_sstables(),
        );
        drop(merge);
        self.start_cleanup();
        Ok(())
    }

    /// Runs the garbage collection process on the heap file, compacting it
    /// and freeing space taken up by obsolete values.
    pub fn run_garbage_collection(&self) -> Result<(), OmniError> {
        let started_at = std::time::Instant::now();
        let mut stats = CompactionStats::default();
        // Both merge outputs contain offsets into the heap being replaced.
        let topology_guard = self
            .transition_guard
            .write()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let merge_guards = self.lock_table_merges()?;
        let write_guard = self.maintenance_lock("heap_gc", "GC write mutex")?;
        self.ensure_writes_not_fenced()?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let retention_floor = self.compaction_retention_floor()?;
        let preserve_deletion_markers = retention_floor.is_some();
        let mut merged: BTreeMap<Vec<u8>, VersionedValuePointers> = BTreeMap::new();

        let mut add_to_merged =
            |key: Vec<u8>, seq: u64, offset: u64, length: u64, crc: u32, expiry: u64| {
                let versions = merged.entry(key).or_default();
                versions.insert(seq, (offset, length, crc, expiry));
            };

        let cur_roots = self.roots.load();
        let allow_legacy_base =
            Self::manifest_allows_legacy_zero_base(&cur_roots.manifest, &self.manifest_path);
        let reader = SSTableReader::from_mmap(cur_roots.base_mmap.clone());
        for rec in reader.try_iter_all(allow_legacy_base)? {
            let rec = rec?;
            add_to_merged(
                rec.key,
                rec.seq,
                rec.offset,
                rec.length,
                rec.payload_crc32,
                rec.expiry,
            );
        }

        for (mmap, _, _) in &**cur_roots.sstables {
            let reader = SSTableReader::from_mmap(mmap.clone());
            for rec in reader.try_iter_all(false)? {
                let rec = rec?;
                add_to_merged(
                    rec.key,
                    rec.seq,
                    rec.offset,
                    rec.length,
                    rec.payload_crc32,
                    rec.expiry,
                );
            }
        }

        for (mmap, _, _) in &**cur_roots.l1_sstables {
            let reader = SSTableReader::from_mmap(mmap.clone());
            for rec in reader.try_iter_all(false)? {
                let rec = rec?;
                add_to_merged(
                    rec.key,
                    rec.seq,
                    rec.offset,
                    rec.length,
                    rec.payload_crc32,
                    rec.expiry,
                );
            }
        }

        for frozen in cur_roots.frozen_memtables.iter() {
            for shard in frozen.iter() {
                for entry in shard.iter() {
                    let key = entry.key().0.clone();
                    let seq = entry.key().1.0;
                    add_to_merged(
                        key,
                        seq,
                        entry.value().0,
                        entry.value().1,
                        entry.value().2,
                        entry.value().3,
                    );
                }
            }
        }

        for shard in cur_roots.memtable.iter() {
            for entry in shard.iter() {
                let key = entry.key().0.clone();
                let seq = entry.key().1.0;
                add_to_merged(
                    key,
                    seq,
                    entry.value().0,
                    entry.value().1,
                    entry.value().2,
                    entry.value().3,
                );
            }
        }

        let (new_heap_path, new_heap_file) = self.create_unique_output(|token| {
            format!(
                "{}_heap_compacted_{}_{}.bin",
                self.manifest_path,
                std::time::UNIX_EPOCH
                    .elapsed()
                    .unwrap_or_default()
                    .as_millis(),
                token
            )
        })?;
        let (new_base_path, new_base_file) = match self.create_unique_output(|token| {
            format!(
                "{}_database_compacted_{}_{}.bin",
                self.manifest_path,
                std::time::UNIX_EPOCH
                    .elapsed()
                    .unwrap_or_default()
                    .as_millis(),
                token
            )
        }) {
            Ok(output) => output,
            Err(err) => {
                let _ = std::fs::remove_file(&new_heap_path);
                return Err(err);
            }
        };
        let mut output_guard = CompactionOutputGuard::new(vec![
            new_heap_path.clone(),
            new_base_path.clone(),
            bloom_path_for_base(&new_base_path),
        ]);

        let mut new_heap_writer = BufWriter::new(&new_heap_file);
        let mut base_sst_writer = SSTableWriter::new(&new_base_file);

        let mut old_heap_file = File::open(&cur_roots.manifest.heap_path)?;
        let old_heap_len = old_heap_file.metadata()?.len();
        let mut final_bytes = Vec::new();
        let mut bloom = BloomFilter::new(merged.len().max(100));
        let mut current_offset = 0;

        for (k, versions) in merged {
            let mut versions = versions;
            retain_versions_needed_by_floor(&mut versions, retention_floor);
            for (seq, (old_offset, length, crc, expiry)) in versions {
                if length == 0 {
                    stats.tombstones += 1;
                    if preserve_deletion_markers {
                        bloom.add(bloom_key_hash(&k));

                        let rec = OmniRecord::new(seq, k.clone(), 0, 0, crc, expiry);
                        base_sst_writer.append(&rec)?;
                    }
                    continue;
                }
                if expiry > 0 && expiry <= now && !preserve_deletion_markers {
                    stats.expired_records_dropped += 1;
                    continue;
                }

                let is_uncompressed = (length & UNCOMPRESSED_FLAG) != 0;
                let raw_len = length & !UNCOMPRESSED_FLAG;
                if is_uncompressed && raw_len == 0 {
                    if crc32fast::hash(b"") != crc {
                        return Err(OmniError::IoError("GC CRC32 mismatch!".into()));
                    }
                    bloom.add(bloom_key_hash(&k));

                    let rec = OmniRecord::new(seq, k.clone(), current_offset, length, crc, expiry);
                    base_sst_writer.append(&rec)?;
                    continue;
                }

                let max_len = if is_uncompressed {
                    MAX_VALUE_SIZE as u64
                } else {
                    MAX_ENCODED_VALUE_SIZE
                };
                if raw_len > max_len {
                    return Err(OmniError::IoError(format!(
                        "GC corrupt heap record length {raw_len} exceeds maximum {max_len}"
                    )));
                }
                if !is_uncompressed && raw_len < 4 {
                    return Err(OmniError::IoError(
                        "GC corrupt heap record: missing LZ4 size prefix".into(),
                    ));
                }
                if old_offset
                    .checked_add(raw_len)
                    .is_none_or(|end| end > old_heap_len)
                {
                    return Err(OmniError::IoError(format!(
                        "GC corrupt heap pointer: offset {old_offset} + len {raw_len} exceeds heap size {old_heap_len}"
                    )));
                }

                // Raw read, NO decompression!
                use std::io::Seek;
                old_heap_file.seek(std::io::SeekFrom::Start(old_offset))?;
                final_bytes.clear();
                final_bytes.resize(raw_len as usize, 0);
                old_heap_file.read_exact(&mut final_bytes)?;

                // Validate CRC and compressed LZ4 length header before copying.
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&final_bytes);
                if hasher.finalize() != crc {
                    return Err(OmniError::IoError("GC CRC32 mismatch!".into()));
                }
                if !is_uncompressed {
                    let declared = u32::from_le_bytes([
                        final_bytes[0],
                        final_bytes[1],
                        final_bytes[2],
                        final_bytes[3],
                    ]) as usize;
                    if declared > MAX_VALUE_SIZE {
                        return Err(OmniError::IoError(format!(
                            "GC corrupt heap record: decoded LZ4 length {declared} exceeds maximum {MAX_VALUE_SIZE}"
                        )));
                    }
                }
                let new_crc = crc;
                let new_length = length;
                stats.referenced_bytes += raw_len;

                new_heap_writer.write_all(&final_bytes)?;

                bloom.add(bloom_key_hash(&k));

                let rec =
                    OmniRecord::new(seq, k.clone(), current_offset, new_length, new_crc, expiry);
                base_sst_writer.append(&rec)?;
                current_offset += raw_len;
            }
        }

        new_heap_writer.flush()?;
        base_sst_writer.finish()?;
        new_heap_file.sync_all()?;
        new_base_file.sync_all()?;
        sync_parent_dir(Path::new(&new_heap_path))?;
        if Path::new(&new_base_path).parent() != Path::new(&new_heap_path).parent() {
            sync_parent_dir(Path::new(&new_base_path))?;
        }

        drop(new_heap_writer);

        // SAFETY: Garbage collection writes a brand-new compacted base file,
        // fsyncs it, maps it read-only, and then publishes it atomically. Old
        // mmap handles remain Arc-owned until all readers release them.
        let new_base_mmap = unsafe { MmapOptions::new().map(&new_base_file)? };
        let summary = SSTableReader::validate_table_layout(&new_base_mmap, false)?;
        bloom.bind_to_table(summary.table_len, summary.table_sha256);

        let new_heap_reader = OpenOptions::new().read(true).open(&new_heap_path)?;
        let old_manifest = cur_roots.manifest.as_ref().clone();
        let mut manifest_for_roots = old_manifest.clone();
        manifest_for_roots.heap_path = new_heap_path.clone();
        manifest_for_roots.base_path = new_base_path.clone();
        manifest_for_roots.sstables.clear();
        manifest_for_roots.l1_sstables.clear();
        let cur_next_seq = self.global_seq.load(Ordering::SeqCst);
        let checkpoint_seq = cur_next_seq.saturating_sub(1);
        manifest_for_roots.wal_checkpoint_seq =
            manifest_for_roots.wal_checkpoint_seq.max(checkpoint_seq);
        manifest_for_roots.max_seq = manifest_for_roots.max_seq.max(checkpoint_seq);

        // Acquire `heap_file` BEFORE persisting the replacement manifest so no
        // fallible lock acquisition remains between `publish_manifest_or_fence`
        // and `output_guard.disarm()`.
        let mut heap_lock = self
            .heap_file
            .lock()
            .map_err(|_| OmniError::LockPoisoned("heap_file".into()))?;
        stats.table_bytes = summary.table_len;
        stats.heap_bytes = current_offset;
        stats.bloom_bytes = bloom.save_with_size(&bloom_path_for_base(&new_base_path))?;
        self.publish_manifest_or_fence(&manifest_for_roots, Some(&mut output_guard))?;

        // Writers and compactions are fenced by exclusive `transition_guard` +
        // `write_mutex`, and every memtable/frozen_memtable entry has been
        // rewritten into `new_base_mmap` / `new_heap_path`. Publish brand-new
        // empty memtables so no pointer addressing the old heap generation can
        // ever be read against the replacement heap. Existing readers keep
        // reading the previous `Arc<StorageRoots>` untouched.
        let new_empty_memtable: SharedMemtable = Arc::new(std::array::from_fn(|_| SkipMap::new()));
        *heap_lock = new_heap_file;
        self.heap_offset.store(current_offset, Ordering::SeqCst);
        self.roots.store(Arc::new(StorageRoots {
            base_mmap: Arc::new(new_base_mmap),
            base_bloom: Arc::new(bloom),
            sstables: Arc::new(Vec::new()),
            l1_sstables: Arc::new(Vec::new()),
            heap_reader: Arc::new(new_heap_reader),
            heap_generation: self.next_heap_generation.fetch_add(1, Ordering::Relaxed),
            read_seq_floor: cur_roots.read_seq_floor,
            manifest: Arc::new(manifest_for_roots),
            memtable: new_empty_memtable,
            frozen_memtables: Arc::new(Vec::new()),
        }));
        output_guard.disarm();
        self.block_cache.invalidate_all();

        let wal_clear_result = match self.wal.lock() {
            Ok(wal) if wal.is_empty() => Ok(()),
            Ok(mut wal) => match wal.clear() {
                Ok(()) => Ok(()),
                Err(err) => {
                    if wal.is_fenced() {
                        let reason = format!(
                            "heap_gc WAL clear failed after truncation ({err}); writes halted until database reopen"
                        );
                        self.fence_and_poison_group_commit(reason, None);
                    }
                    Err(err)
                }
            },
            Err(_) => Err(OmniError::LockPoisoned("wal lock".into())),
        };

        stats.record("heap_gc", started_at, self.compaction_backlog_sstables());
        drop(heap_lock);
        drop(write_guard);
        self.notify_compaction_waiters();
        self.enqueue_retired_files(
            std::iter::once(old_manifest.base_path)
                .chain(old_manifest.sstables)
                .chain(old_manifest.l1_sstables),
            Some(old_manifest.heap_path),
            "heap_gc_cleanup",
        );
        drop(cur_roots);
        drop(merge_guards);
        drop(topology_guard);
        self.start_cleanup();
        wal_clear_result
    }

    /// Starts a background compaction thread that monitors memtable size
    /// and SSTable counts, triggering compaction without blocking writes.
    ///
    /// Returns a handle to the background thread for graceful shutdown.
    pub fn start_background_compaction(
        self: &Arc<Self>,
        check_interval_ms: u64,
        memtable_flush_threshold: usize,
    ) -> std::thread::JoinHandle<()> {
        let db = Arc::clone(self);
        std::thread::Builder::new()
            .name("omni-compaction".into())
            .spawn(move || {
                let mut gc_counter: u32 = 0;
                loop {
                    std::thread::sleep(std::time::Duration::from_millis(check_interval_ms));
                    if db.is_write_fenced() {
                        continue;
                    }

                    let mut did_compact = false;
                    let compaction_policy = match db.compaction_policy() {
                        Ok(policy) => policy,
                        Err(e) => {
                            eprintln!("[COMPACTION] Policy read error: {:?}", e);
                            continue;
                        }
                    };
                    metrics_prometheus::record_compaction_backlog(db.compaction_backlog_sstables());

                    // Phase 1: Flush memtable to L0 if it exceeds threshold
                    if db.memtable_size() > memtable_flush_threshold {
                        if let Err(e) = db.compact_sstables() {
                            eprintln!("[COMPACTION] Memtable flush error: {:?}", e);
                        } else {
                            did_compact = true;
                        }
                    }

                    // Phase 2: Compact L0 → L1 if too many L0 SSTables
                    if db.sstable_count() >= compaction_policy.l0_compaction_trigger {
                        if let Err(e) = db.compact_l0_to_l1() {
                            eprintln!("[COMPACTION] L0→L1 error: {:?}", e);
                        } else {
                            did_compact = true;
                        }
                    }

                    // Phase 3: Compact L1 → L2 (base) if too many L1 SSTables
                    if db.l1_sstable_count() >= compaction_policy.l1_compaction_trigger {
                        if let Err(e) = db.compact_l1_to_l2() {
                            eprintln!("[COMPACTION] L1→L2 error: {:?}", e);
                        } else {
                            did_compact = true;
                        }
                    }

                    // Phase 4: MVCC Garbage Collection — every 5th compaction cycle
                    if did_compact {
                        gc_counter += 1;
                        if gc_counter.is_multiple_of(5)
                            && let Err(e) = db.run_garbage_collection()
                        {
                            eprintln!("[GC] MVCC garbage collection error: {:?}", e);
                        }
                    }
                }
            })
            .expect("Failed to spawn compaction thread")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;
    use tempfile::TempDir;

    #[cfg(all(feature = "commit-timing", feature = "failpoints"))]
    mod power_loss;

    #[cfg(feature = "commit-timing")]
    #[test]
    fn timed_writers_report_the_same_covering_sync() {
        let samples = queued_writers(|db, batch| {
            let (result, times, group) = db.commit_batch_timed_with_group(batch);
            result.unwrap();
            (times, group.unwrap())
        });
        for (times, group) in samples {
            let CommitTimings {
                reserve_lock,
                group_join,
                heap_sync,
                wal_sync,
                publish_lock,
            } = times;
            assert!(reserve_lock.is_some());
            assert!(group_join.is_some());
            assert_eq!(heap_sync.is_some(), group.leader);
            assert_eq!(wal_sync.is_some(), group.leader);
            assert!(publish_lock.is_some());
        }
    }

    #[cfg(feature = "commit-timing")]
    #[test]
    fn queued_writers_record_registration_and_epoch_boundaries() {
        let origin = std::time::Instant::now();
        let samples = queued_writers(|db, batch| {
            let (result, group, timeline) = db.commit_batch_with_timeline(batch, origin);
            result.unwrap();
            (timeline, group.unwrap())
        });
        let leader = &samples.iter().find(|(_, group)| group.leader).unwrap().0;
        let opened = leader.events.opened_ns.unwrap();
        let closed = leader.events.closed_ns.unwrap();
        assert!(opened <= leader.windows.group_join.as_ref().unwrap().end_ns);
        assert!(leader.windows.wal_sync.as_ref().unwrap().end_ns <= closed);
        assert!(closed <= leader.windows.publish_lock.as_ref().unwrap().start_ns);
        for (timeline, group) in samples {
            let events = timeline.events;
            let windows = timeline.windows;
            let join = windows.group_join.unwrap();
            assert_eq!(events.queued_for, Some(group.epoch));
            let queued = events.queued_ns.unwrap();
            assert!(join.start_ns <= queued && queued <= opened);
            assert_eq!(events.opened_ns.is_some(), group.leader);
            assert_eq!(events.closed_ns.is_some(), group.leader);
            assert_eq!(windows.sync_heap_lock.is_some(), group.leader);
            assert_eq!(windows.sync_wal_lock.is_some(), group.leader);
            assert_eq!(windows.sync_coverage.is_some(), group.leader);
            if let Some(check) = windows.sync_coverage {
                assert!(windows.sync_wal_lock.unwrap().end_ns <= check.start_ns);
                assert!(check.end_ns <= windows.heap_sync.as_ref().unwrap().start_ns);
            }
            assert_eq!(windows.heap_sync.is_some(), group.leader);
            assert_eq!(windows.wal_sync.is_some(), group.leader);
            if !group.leader {
                assert!(closed <= join.end_ns);
            }
        }
    }

    #[cfg(feature = "commit-timing")]
    fn queued_writers<T: Send>(
        commit: impl Fn(&OmniKV, &WriteBatch) -> (T, CommitGroup) + Sync,
    ) -> [(T, CommitGroup); 3] {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        let keys = ["one", "two", "three"];
        let samples = run_queued(&db, keys, || {}, commit);
        assert_eq!(db.group_commit.stats(), (2, 0));
        assert!(samples.iter().all(|(_, group)| group.epoch == 2));
        assert_eq!(samples.iter().filter(|(_, group)| group.leader).count(), 1);
        drop(db);
        let db = open();
        for key in keys {
            assert_eq!(db.find(key, db.get_seq()).unwrap().as_deref(), Some(key));
        }
        samples
    }

    #[cfg(feature = "commit-timing")]
    fn wait_for_queued(db: &OmniKV, count: usize) {
        use std::time::{Duration, Instant};

        let deadline = Instant::now() + Duration::from_secs(30);
        while db.group_commit.stats().1 < count && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            db.group_commit.stats().1,
            count,
            "waiting for queued writers"
        );
    }

    #[cfg(feature = "commit-timing")]
    fn run_queued<T: Send>(
        db: &OmniKV,
        keys: [&str; 3],
        when_queued: impl FnOnce(),
        commit: impl Fn(&OmniKV, &WriteBatch) -> T + Sync,
    ) -> [T; 3] {
        struct EmptyEpoch<'a>(Option<crate::hardening::GroupCommitGuard<'a>>);
        impl Drop for EmptyEpoch<'_> {
            fn drop(&mut self) {
                if let Some(guard) = self.0.take() {
                    guard.mark_synced(Ok(()));
                }
            }
        }

        std::thread::scope(|scope| {
            // Hold all writers for the same covering sync.
            let gate = EmptyEpoch(Some(db.group_commit.join_group().unwrap()));
            let writers = keys.map(|key| {
                let commit = &commit;
                scope.spawn(move || {
                    let mut batch = WriteBatch::new();
                    batch.set(key, key.into()).unwrap();
                    commit(db, &batch)
                })
            });
            wait_for_queued(db, keys.len());
            when_queued();
            drop(gate);
            writers.map(|writer| writer.join().unwrap())
        })
    }

    #[cfg(all(feature = "commit-timing", feature = "failpoints"))]
    #[test]
    fn queued_writers_reuse_a_synced_prefix_until_the_next_append() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        let origin = std::time::Instant::now();
        let keys = ["one", "two", "three"];
        let mut first = CommitTrace {
            origin: Some(origin),
            ..Default::default()
        };
        let samples = run_queued(
            &db,
            keys,
            || {
                assert!(db.transition_guard.try_write().is_err());
                db.sync_group_commit_files(&mut first).unwrap();
                assert!(first.windows.heap_sync.is_some() && first.windows.wal_sync.is_some());
                for key in keys {
                    assert_eq!(db.find(key, db.get_seq()).unwrap(), None);
                }
            },
            |db, batch| {
                crate::failpoints::with_failures(&["heap::sync_data"], || {
                    let (result, group, timeline) = db.commit_batch_with_timeline(batch, origin);
                    result.unwrap();
                    (group.unwrap(), timeline)
                })
            },
        );
        let end = first.durable_end.unwrap();
        assert_eq!(db.group_commit.stats(), (2, 0));
        assert_eq!(samples.iter().filter(|(group, _)| group.leader).count(), 1);
        for (group, timeline) in samples {
            assert_eq!(group.epoch, 2);
            assert!(timeline.events.wal_end.unwrap() <= end);
            assert_eq!(timeline.events.durable_end, group.leader.then_some(end));
            assert_eq!(timeline.windows.sync_heap_lock.is_some(), group.leader);
            assert_eq!(timeline.windows.sync_wal_lock.is_some(), group.leader);
            assert_eq!(timeline.windows.sync_coverage.is_some(), group.leader);
            if let Some(check) = timeline.windows.sync_coverage {
                assert!(timeline.windows.sync_wal_lock.unwrap().end_ns <= check.start_ns);
                assert!(check.end_ns <= timeline.events.closed_ns.unwrap());
            }
            assert!(timeline.windows.heap_sync.is_none() && timeline.windows.wal_sync.is_none());
            assert!(timeline.windows.publish.is_some());
        }

        let mut next = WriteBatch::new();
        next.set("four", "four".into()).unwrap();
        let (result, _, next) = db.commit_batch_with_timeline(&next, origin);
        result.unwrap();
        assert!(next.windows.heap_sync.is_some() && next.windows.wal_sync.is_some());
        assert!(next.events.durable_end.unwrap() > end);
        drop(db);
        let db = open();
        for key in ["one", "two", "three", "four"] {
            assert_eq!(db.find(key, db.get_seq()).unwrap().as_deref(), Some(key));
        }
        db.trip_write_fence("injected fence".into());
        assert!(
            db.sync_group_commit_files(&mut CommitTrace::default())
                .is_err()
        );
    }

    #[cfg(all(feature = "commit-timing", feature = "failpoints"))]
    #[test]
    fn recover_after_sync_reuse_before_publication() {
        use std::process::Command;
        use std::time::{Duration, Instant};

        const WORKER_DIR: &str = "OMNIKV_REUSE_CRASH_DIR";
        const KEYS: [&str; 3] = ["one", "two", "three"];
        let open = |dir: &std::path::Path| {
            OmniKV::open(
                dir.join("manifest").to_str().unwrap(),
                dir.join("wal").to_str().unwrap(),
            )
            .unwrap()
        };
        if let Some(path) = std::env::var_os(WORKER_DIR) {
            let dir = std::path::Path::new(&path);
            let db = open(dir);
            let gate = db.group_commit.join_group().unwrap();
            for key in KEYS {
                let db = Arc::clone(&db);
                std::thread::spawn(move || {
                    let mut batch = WriteBatch::new();
                    batch.set(key, key.repeat(1024)).unwrap();
                    crate::failpoints::with_failures(&["heap::sync_data"], || {
                        db.commit_batch(&batch).unwrap();
                    });
                });
            }
            wait_for_queued(&db, KEYS.len());
            // Block publication until the parent kills this process.
            let _publish = db.write_mutex.lock().unwrap();
            db.sync_group_commit_files(&mut CommitTrace::default())
                .unwrap();
            gate.mark_synced(Ok(()));
            while db.group_commit.stats().0 < 2 {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(!db.group_commit.is_poisoned());
            for key in KEYS {
                assert_eq!(db.find(key, db.get_seq()).unwrap(), None);
            }
            std::fs::write(dir.join("ready"), []).unwrap();
            std::thread::sleep(Duration::from_secs(60));
            panic!("parent did not terminate the worker");
        }

        let dir = TempDir::new().unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::core::tests::recover_after_sync_reuse_before_publication",
            ])
            .env(WORKER_DIR, dir.path())
            .spawn()
            .unwrap();
        let ready = dir.path().join("ready");
        let deadline = Instant::now() + Duration::from_secs(45);
        while !ready.exists() && Instant::now() < deadline {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("worker exited before sync reuse: {status}");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let reached = ready.exists();
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        assert!(reached, "timed out before sync reuse");
        let db = open(dir.path());
        for key in KEYS {
            assert_eq!(db.find(key, db.get_seq()).unwrap(), Some(key.repeat(1024)));
        }
    }

    #[cfg(all(feature = "commit-timing", feature = "failpoints"))]
    #[test]
    fn failed_sync_preserves_only_the_already_durable_batches_in_a_group() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        let keys = ["one", "two", "three"];
        let commit = |db: &OmniKV, batch: &WriteBatch| {
            crate::failpoints::with_failures(&["wal::after_sync_data"], || {
                let error = db.commit_batch(batch).unwrap_err().to_string();
                assert!(error.contains("wal::after_sync_data"), "{error}");
            });
        };
        std::thread::scope(|scope| {
            run_queued(
                &db,
                keys,
                || {
                    db.sync_group_commit_files(&mut CommitTrace::default())
                        .unwrap();
                    scope.spawn(|| {
                        let mut batch = WriteBatch::new();
                        batch.set("four", "four".into()).unwrap();
                        commit(&db, &batch);
                    });
                    wait_for_queued(&db, 4);
                },
                commit,
            );
        });
        assert!(db.is_write_fenced());
        for key in ["one", "two", "three", "four"] {
            assert_eq!(db.find(key, db.get_seq()).unwrap(), None);
        }
        drop(db);
        let db = open();
        for key in keys {
            assert_eq!(db.find(key, db.get_seq()).unwrap().as_deref(), Some(key));
        }
        assert_eq!(db.find("four", db.get_seq()).unwrap(), None);
    }

    #[cfg(all(feature = "commit-timing", feature = "failpoints"))]
    #[test]
    fn failed_group_sync_fences_all_queued_writers_and_recovers() {
        const CASES: &[&[&str]] = &[
            &["heap::sync_data"],
            &["wal::sync"],
            &["heap::sync_data", "wal::truncate_open"],
            &["wal::sync", "wal::truncate_open"],
            &["heap::sync_data", "wal::truncate_sync"],
            &["wal::sync", "wal::truncate_sync"],
            &["heap::after_sync_data"],
            &["wal::after_sync_data"],
            &["heap::after_sync_data", "wal::truncate_open"],
            &["wal::after_sync_data", "wal::truncate_open"],
            &["heap::after_sync_data", "wal::truncate_sync"],
            &["wal::after_sync_data", "wal::truncate_sync"],
        ];
        for &points in CASES {
            let point = points[0];
            let rollback = points.get(1).copied();
            let dir = TempDir::new().unwrap();
            let manifest = dir.path().join("manifest");
            let wal = dir.path().join("wal");
            let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
            let db = open();
            let mut seed = WriteBatch::new();
            seed.set("one", "durable".into()).unwrap();
            db.commit_batch(&seed).unwrap();
            let wal_len = || std::fs::metadata(&wal).unwrap().len();
            let durable_len = wal_len();

            let origin = std::time::Instant::now();
            let samples = run_queued(
                &db,
                ["one", "two", "three"],
                || {},
                |db, batch| {
                    let (result, group, timeline) =
                        crate::failpoints::with_failures(points, || {
                            db.commit_batch_with_timeline(batch, origin)
                        });
                    let error = result.unwrap_err().to_string();
                    assert!(db.is_write_fenced());
                    for fault in points {
                        assert!(error.contains(fault), "{points:?}: {error}");
                    }
                    assert_eq!(error.contains("commit outcome unknown"), rollback.is_some());
                    (group, timeline, error)
                },
            );
            assert!(samples.iter().all(|(_, _, error)| *error == samples[0].2));
            assert_eq!(db.group_commit.stats(), (3, 0));
            assert!(db.group_commit.is_poisoned());
            assert_eq!(db.wal.lock().unwrap().is_fenced(), rollback.is_some());
            assert!(db.in_flight_write_keys.lock().unwrap().is_empty());
            assert_eq!(
                samples.iter().filter(|(group, ..)| group.is_some()).count(),
                1
            );
            for (group, timeline, _) in samples {
                let events = timeline.events;
                let windows = timeline.windows;
                let join = windows.group_join.unwrap();
                assert_eq!(events.queued_for, Some(3));
                assert!(events.wal_end.is_some() && events.durable_end.is_none());
                let queued = events.queued_ns.unwrap();
                assert!(join.start_ns <= queued && queued <= join.end_ns);
                let heap_lock = windows.heap_write_lock.unwrap();
                let heap_write = windows.heap_write.unwrap();
                assert!(heap_lock.end_ns <= heap_write.start_ns);
                assert!(heap_write.end_ns <= windows.wal_append_lock.unwrap().start_ns);
                assert!(windows.wal_append.unwrap().end_ns <= join.start_ns);
                assert!(windows.publish_lock.is_none() && windows.publish.is_none());
                let leader = group.is_some();
                assert_eq!(events.opened_ns.is_some(), leader);
                assert_eq!(events.closed_ns.is_some(), leader);
                assert_eq!(windows.sync_heap_lock.is_some(), leader);
                assert_eq!(windows.sync_wal_lock.is_some(), leader);
                assert_eq!(
                    windows.heap_sync.is_some(),
                    leader && point != "heap::sync_data"
                );
                assert_eq!(
                    windows.wal_sync.is_some(),
                    leader && point.starts_with("wal::")
                );
                if let Some(group) = group {
                    assert!(group.leader);
                    assert_eq!(group.epoch, 3);
                    assert!(queued <= events.opened_ns.unwrap());
                    assert!(join.end_ns <= events.closed_ns.unwrap());
                }
            }

            // An orderly reopen sees flushed bytes if rollback failed before set_len.
            let retained = rollback == Some("wal::truncate_open");
            if retained {
                assert!(wal_len() > durable_len);
            } else {
                assert_eq!(wal_len(), durable_len);
            }
            let check = |db: &OmniKV, replayed: bool, later: Option<&str>| {
                let seq = db.get_seq();
                let one = if replayed { "one" } else { "durable" };
                assert_eq!(db.find("one", seq).unwrap().as_deref(), Some(one));
                for key in ["two", "three"] {
                    assert_eq!(
                        db.find(key, seq).unwrap().as_deref(),
                        replayed.then_some(key)
                    );
                }
                assert_eq!(db.find("later", seq).unwrap().as_deref(), later);
            };
            let mut later = WriteBatch::new();
            later.set("later", "ok".into()).unwrap();
            let seq = db.get_seq();
            let fenced = db.commit_batch(&later).unwrap_err().to_string();
            if let Some(fault) = rollback {
                assert!(fenced.contains(fault), "{fenced}");
            }
            assert_eq!(db.get_seq(), seq);
            check(&db, false, None);
            drop(db);
            let db = open();
            check(&db, retained, None);
            db.commit_batch(&later).unwrap();
            drop(db);
            let db = open();
            check(&db, retained, Some("ok"));
        }
    }

    #[test]
    fn prefix_cursor_keeps_its_heap_and_exact_resume_key() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..300 {
            let key = format!("p{i:03}");
            batch.set(&key, key.clone()).unwrap();
        }
        batch.set("p127\0", "nul".into()).unwrap();
        batch.set("p127\u{10ffff}", "last".into()).unwrap();
        batch.set("q", "excluded".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
        let seq = db.snapshot();
        let expected = db.scan_prefix("p", seq).unwrap();
        let mut cursor = db.prefix_cursor("p", seq).unwrap();
        db.unregister_snapshot(seq);
        let mut batch = WriteBatch::new();
        batch.delete("p250").unwrap();
        db.commit_batch(&batch).unwrap();
        db.run_garbage_collection().unwrap();
        for _ in 0..2 {
            let mut actual = Vec::new();
            while let Some(entry) = cursor.try_next(&db).unwrap() {
                actual.push(entry);
            }
            assert_eq!(actual, expected);
            cursor.reset();
        }
    }

    #[test]
    fn scan_decode_budget_covers_maximum_compressed_and_lossy_values() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let roots = db.roots.load();
        let mut scratch = Vec::with_capacity(MAX_ENCODED_VALUE_SIZE as usize);
        let budget = usize::from(crate::config::SCAN_DECODE_MIB) * 1024 * 1024;
        for byte in [b'x', 0xff] {
            let payload = lz4_flex::compress_prepend_size(&vec![byte; MAX_VALUE_SIZE]);
            let offset = db.append_to_heap(&payload).unwrap();
            let crc = crc32fast::hash(&payload);
            let len = payload.len() as u64;
            let value = db
                .read_from_heap_with_reader_into(
                    &roots.heap_reader,
                    roots.heap_generation,
                    offset,
                    len,
                    crc,
                    &mut scratch,
                )
                .unwrap();
            let cached = db
                .block_cache
                .get(&(roots.heap_generation, offset, len, crc));
            assert_eq!(cached.is_some(), byte == b'x');
            let expected = if byte == b'x' {
                'x'
            } else {
                char::REPLACEMENT_CHARACTER
            };
            assert_eq!(value.len(), MAX_VALUE_SIZE * expected.len_utf8());
            assert!(value.chars().all(|c| c == expected));
            let live = scratch.capacity() + value.capacity();
            assert!(
                live + MAX_VALUE_SIZE <= budget,
                "decoder and string overlap"
            );
            assert!(
                live + cached.as_ref().map_or(0, String::capacity) <= budget,
                "cache copy"
            );
        }
        let mixed = b"abc\xff\xe2\x82\xac\xf0\x9f";
        assert_eq!(bounded_utf8(mixed), String::from_utf8_lossy(mixed));
    }

    #[test]
    fn scan_merge_admission_precedes_reading_and_tracks_sources() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let mut batch = WriteBatch::new();
        batch.set("a", "value".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        let required = || {
            let mut needed = 0;
            let admitted = db
                .try_visit_local_rows(
                    "a",
                    None,
                    1,
                    None,
                    |bytes| {
                        needed = bytes;
                        false
                    },
                    |_, _| panic!("rejected scan visited a row"),
                )
                .unwrap();
            assert!(!admitted);
            needed
        };
        let before = required();
        assert!(before >= (NUM_SHARDS + 1) * 2 * MAX_KEY_SIZE);
        db.compact_sstables().unwrap();
        assert!(required() > before);
        assert_eq!(db.scan_buffer_pool_available(), 0);
        let mut more = true;
        assert!(
            db.try_visit_local_rows(
                "a",
                None,
                1,
                Some(&mut more),
                |_| true,
                |k, v| {
                    assert_eq!((k.as_str(), v.as_str()), ("a", "value"));
                    true
                }
            )
            .unwrap()
        );
        assert!(!more);
    }

    #[test]
    fn scan_buffer_pool_discards_oversized_scratch() {
        let pool = Arc::new(ScanBufferPool::default());
        let mut buffer = pool.acquire();
        buffer.as_mut_vec().resize(SCAN_BUFFER_MAX_RETAINED + 1, 0);
        drop(buffer);
        assert_eq!(pool.available(), 0);
        drop(pool.acquire());
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn scan_reports_heap_errors_and_returns_its_pooled_buffer() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");
        let mut batch = WriteBatch::new();
        batch
            .set("a_valid", "value".into())
            .expect("stage valid value");
        db.commit_batch(&batch).expect("commit valid value");
        db.insert_replica_record(
            b"z_unreadable".to_vec(),
            db.get_seq() + 1,
            u64::MAX / 2,
            1,
            0,
            0,
        );
        let seq = db.get_seq();

        // Existing lazy callers retain their (String, String) item type and
        // legacy stop-on-error behavior. Only strict collection reports it.
        let legacy: Vec<(String, String)> = db
            .scan_iter("a", "z\x7F", seq)
            .expect("create legacy scan")
            .collect();
        assert_eq!(legacy, [("a_valid".into(), "value".into())]);
        assert_eq!(db.scan_buffer_pool_available(), 1);

        assert!(matches!(
            db.scan("a", "z\x7F", seq),
            Err(OmniError::IoError(_))
        ));
        assert_eq!(
            db.scan_buffer_pool_available(),
            1,
            "a failed scan must return its one reusable heap buffer"
        );
    }

    fn flush_value(db: &OmniKV, key: &str, value: &str) {
        let mut batch = WriteBatch::new();
        batch.set(key, value.to_owned()).unwrap();
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
    }

    #[test]
    fn base_merge_preserves_new_l1_l0_snapshots_and_unflushed_delete() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        flush_value(&db, "key", "original");
        db.compact_l0_to_l1().unwrap();
        db.compact_l1_to_l2().unwrap();
        let original = db.snapshot();
        flush_value(&db, "key", "second");
        db.compact_l0_to_l1().unwrap();
        let pending = db.prepare_base_merge().unwrap().unwrap();
        assert!(db.base_merge.try_lock().is_err());
        assert!(db.transition_guard.try_write().is_ok());
        assert!(db.write_mutex.try_lock().is_ok());
        assert!(db.l0_merge.try_lock().is_ok());
        let (second, third) = std::thread::scope(|s| {
            s.spawn(|| {
                let second = db.snapshot();
                flush_value(&db, "key", "third");
                flush_value(&db, "later_l1", "one");
                db.compact_l0_to_l1().unwrap();
                let third = db.snapshot();
                flush_value(&db, "later_l0", "zero");
                let mut batch = WriteBatch::new();
                batch.delete("key").unwrap();
                db.commit_batch(&batch).unwrap();
                (second, third)
            })
            .join()
            .unwrap()
        });
        let latest = db.load_roots().manifest.clone();
        db.publish_base_merge(pending).unwrap();
        let live = db.load_roots().manifest.clone();
        assert_ne!(live.base_path, latest.base_path);
        assert_eq!(live.l1_sstables, latest.l1_sstables[1..]);
        assert_eq!(live.sstables, latest.sstables);
        assert_eq!(live.max_seq, latest.max_seq);
        for (seq, value) in [(original, "original"), (second, "second"), (third, "third")] {
            assert_eq!(db.find("key", seq).unwrap().as_deref(), Some(value));
            assert_eq!(
                db.scan_prefix("key", seq).unwrap(),
                vec![("key".into(), value.into())]
            );
            db.unregister_snapshot(seq);
        }
        let check = |db: &OmniKV| {
            let seq = db.get_seq();
            assert_eq!(db.find("key", seq).unwrap(), None);
            assert_eq!(db.find("later_l1", seq).unwrap().as_deref(), Some("one"));
            assert_eq!(db.find("later_l0", seq).unwrap().as_deref(), Some("zero"));
        };
        check(&db);
        drop(db);
        let db = open();
        check(&db);
        db.compact_sstables().unwrap();
        db.compact_l0_to_l1().unwrap();
        db.compact_l1_to_l2().unwrap();
        check(&db);
    }

    #[test]
    fn base_merge_rejects_a_late_older_put_even_after_it_moves_into_l1() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        flush_value(&db, "seed", "value");
        let mut batch = WriteBatch::new();
        batch.delete("deleted").unwrap();
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
        db.compact_l0_to_l1().unwrap();
        let pending = db.prepare_base_merge().unwrap().unwrap();
        let output = pending.output.2.clone();
        let offset = db.append_to_heap(b"old").unwrap();
        db.try_insert_replica_record(
            b"deleted".to_vec(),
            1,
            offset,
            UNCOMPRESSED_FLAG | 3,
            crc32fast::hash(b"old"),
            0,
        )
        .unwrap();
        db.compact_sstables().unwrap();
        db.compact_l0_to_l1().unwrap();
        let before = std::fs::read(&manifest).unwrap();
        assert!(db.publish_base_merge(pending).is_err());
        assert_eq!(std::fs::read(&manifest).unwrap(), before);
        assert!(!Path::new(&output).exists());
        assert!(!Path::new(&bloom_path_for_base(&output)).exists());
        assert_eq!(db.l1_sstable_count(), 2);
        assert_eq!(db.find("deleted", db.get_seq()).unwrap(), None);
        db.compact_l1_to_l2().unwrap();
        drop(db);
        let db = open();
        assert_eq!(db.find("deleted", db.get_seq()).unwrap(), None);
        assert_eq!(
            db.find("seed", db.get_seq()).unwrap().as_deref(),
            Some("value")
        );
    }

    #[test]
    fn base_merge_discards_stale_fenced_and_rewound_outputs() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        flush_value(&db, "key", "before");
        db.compact_l0_to_l1().unwrap();
        db.compact_l1_to_l2().unwrap();
        let earlier = db.get_seq();
        flush_value(&db, "key", "after");
        db.compact_l0_to_l1().unwrap();
        let original = std::fs::read(&manifest).unwrap();
        let reject = |merge: PendingBaseMerge<'_>| {
            let path = merge.output.2.clone();
            assert!(Path::new(&path).exists());
            assert!(db.publish_base_merge(merge).is_err());
            assert!(!Path::new(&path).exists());
            assert!(!Path::new(&bloom_path_for_base(&path)).exists());
            assert_eq!(std::fs::read(&manifest).unwrap(), original);
        };
        let mut pending = db.prepare_base_merge().unwrap().unwrap();
        pending.heap_generation = pending.heap_generation.wrapping_add(1);
        reject(pending);
        let mut pending = db.prepare_base_merge().unwrap().unwrap();
        pending.base_path.push_str(".changed");
        reject(pending);
        let mut pending = db.prepare_base_merge().unwrap().unwrap();
        Arc::make_mut(&mut pending.inputs)[0].2.push_str(".changed");
        reject(pending);
        let pending = db.prepare_base_merge().unwrap().unwrap();
        let latest = db.get_seq();
        db.set_global_seq(earlier);
        let pinned = db.snapshot();
        db.set_global_seq(latest);
        assert_eq!(db.find("key", pinned).unwrap().as_deref(), Some("before"));
        reject(pending);
        assert_eq!(db.find("key", pinned).unwrap().as_deref(), Some("before"));
        db.unregister_snapshot(pinned);
        let pending = db.prepare_base_merge().unwrap().unwrap();
        db.trip_write_fence("test fence".into());
        reject(pending);
    }

    #[test]
    fn l0_merge_preserves_concurrent_flushes_base_swap_snapshots_and_wal() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        flush_value(&db, "base", "untouched");
        db.compact_l0_to_l1().unwrap();
        flush_value(&db, "key", "old");
        let old = db.snapshot();
        flush_value(&db, "key", "middle");

        let pending = db.prepare_l0_merge().unwrap().unwrap();
        assert!(db.l0_merge.try_lock().is_err());
        assert!(db.write_mutex.try_lock().is_ok());
        assert!(db.transition_guard.try_write().is_ok());
        let (during, newer) = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let during = db.snapshot();
                    db.compact_l1_to_l2().unwrap();
                    flush_value(&db, "key", "new");
                    flush_value(&db, "other", "saved");
                    let newer = db.snapshot();
                    let mut batch = WriteBatch::new();
                    batch.delete("key").unwrap();
                    db.commit_batch(&batch).unwrap();
                    (during, newer)
                })
                .join()
                .unwrap()
        });
        db.publish_l0_merge(pending).unwrap();
        assert_eq!((db.sstable_count(), db.l1_sstable_count()), (2, 1));
        for (seq, value) in [(old, "old"), (during, "middle"), (newer, "new")] {
            assert_eq!(db.find("key", seq).unwrap().as_deref(), Some(value));
            assert_eq!(
                db.scan_prefix("key", seq).unwrap(),
                vec![("key".to_owned(), value.to_owned())]
            );
            db.unregister_snapshot(seq);
        }
        let check = |db: &OmniKV| {
            let seq = db.get_seq();
            assert_eq!(db.find("key", seq).unwrap(), None);
            assert_eq!(db.find("base", seq).unwrap().as_deref(), Some("untouched"));
            assert_eq!(db.find("other", seq).unwrap().as_deref(), Some("saved"));
        };
        check(&db);
        drop(db);
        let db = open();
        check(&db);
        db.compact_sstables().unwrap();
        db.compact_l0_to_l1().unwrap();
        db.compact_l1_to_l2().unwrap();
        check(&db);
    }

    #[test]
    fn l0_merge_retries_with_an_older_snapshot_after_sequence_reset() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        flush_value(&db, "key", "old");
        let earlier = db.get_seq();
        flush_value(&db, "key", "new");
        let latest = db.get_seq();
        let pending = db.prepare_l0_merge().unwrap().unwrap();
        db.set_global_seq(earlier);
        let snapshot = db.snapshot();
        db.set_global_seq(latest);
        assert!(db.publish_l0_merge(pending).is_err());
        assert_eq!((db.sstable_count(), db.l1_sstable_count()), (2, 0));
        db.compact_l0_to_l1().unwrap();
        assert_eq!(db.find("key", snapshot).unwrap().as_deref(), Some("old"));
        assert_eq!(db.find("key", latest).unwrap().as_deref(), Some("new"));
        db.unregister_snapshot(snapshot);
    }

    #[test]
    fn l0_merge_rejects_stale_or_fenced_publication_and_discards_output() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        flush_value(&db, "key", "saved");
        let original = std::fs::read(&manifest).unwrap();
        let check_rejected = |pending: PendingL0Merge<'_>| {
            let ((_, _, path), _) = pending.output.as_ref().unwrap();
            let path = path.clone();
            let bloom = bloom_path_for_base(&path);
            assert!(Path::new(&path).exists() && Path::new(&bloom).exists());
            assert!(db.publish_l0_merge(pending).is_err());
            assert!(!Path::new(&path).exists() && !Path::new(&bloom).exists());
            assert_eq!(std::fs::read(&manifest).unwrap(), original);
            assert_eq!((db.sstable_count(), db.l1_sstable_count()), (1, 0));
        };
        let mut pending = db.prepare_l0_merge().unwrap().unwrap();
        pending.heap_generation = pending.heap_generation.wrapping_add(1);
        check_rejected(pending);
        let mut pending = db.prepare_l0_merge().unwrap().unwrap();
        Arc::make_mut(&mut pending.inputs)[0].2.push_str(".changed");
        check_rejected(pending);
        let pending = db.prepare_l0_merge().unwrap().unwrap();
        db.trip_write_fence("test fence".into());
        check_rejected(pending);
        drop(db);
        let db = open();
        db.compact_l0_to_l1().unwrap();
        assert_eq!(
            db.find("key", db.get_seq()).unwrap().as_deref(),
            Some("saved")
        );
    }

    #[test]
    fn scan_preserves_snapshot_range_ttl_and_tombstone_selection() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");
        let insert_value = |key: &str, seq, value: &str| {
            let offset = db
                .append_to_heap(value.as_bytes())
                .expect("append test value");
            db.insert_replica_record(
                key.as_bytes().to_vec(),
                seq,
                offset,
                UNCOMPRESSED_FLAG | value.len() as u64,
                crc32fast::hash(value.as_bytes()),
                0,
            );
        };
        for key in ["b", "c", "d", "e", "f"] {
            insert_value(key, 10, "old");
        }
        let unreadable = u64::MAX / 2;
        db.insert_replica_record(b"b".to_vec(), 20, unreadable, 1, 0, 0);
        insert_value("b", 30, "new");
        db.insert_replica_record(b"c".to_vec(), 30, unreadable, 0, 0, 0);
        db.insert_replica_record(b"d".to_vec(), 30, unreadable, 1, 0, 1);
        db.insert_replica_record(b"e".to_vec(), 40, unreadable, 1, 0, 0);
        for key in [b"a", b"z"] {
            db.insert_replica_record(key.to_vec(), 30, unreadable, 1, 0, 0);
        }

        let current: Vec<(String, String)> = vec![
            ("b".into(), "new".into()),
            ("e".into(), "old".into()),
            ("f".into(), "old".into()),
        ];
        assert_eq!(
            db.scan("b", "f", 30).expect("scan current visible values"),
            current
        );
        assert_eq!(
            db.scan_iter("b", "f", 30)
                .expect("create legacy scan")
                .collect::<Vec<_>>(),
            current
        );
        let historical: Vec<(String, String)> = ["b", "c", "d", "e", "f"]
            .into_iter()
            .map(|key| (key.to_string(), "old".into()))
            .collect();
        assert_eq!(
            db.scan("b", "f", 10).expect("scan historical values"),
            historical
        );
        assert_eq!(
            db.scan("g", "y", 30).expect("scan empty range"),
            Vec::<(String, String)>::new()
        );
        assert_eq!(db.scan_buffer_pool_available(), 1);
    }

    #[derive(Clone, Copy)]
    enum ScanTestTier {
        L0,
        L1,
        Base,
    }

    fn check_persisted_scan_bounds(tier: ScanTestTier, unreadable_prefix: bool) {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");
        let insert_value = |key: &str, seq, value: &str| {
            let offset = db
                .append_to_heap(value.as_bytes())
                .expect("append test value");
            db.insert_replica_record(
                key.as_bytes().to_vec(),
                seq,
                offset,
                UNCOMPRESSED_FLAG | value.len() as u64,
                crc32fast::hash(value.as_bytes()),
                0,
            );
        };
        let unreadable = u64::MAX / 2;
        if unreadable_prefix {
            db.insert_replica_record(b"a".to_vec(), 10, unreadable, 1, 0, 0);
        } else {
            insert_value("a", 10, "outside");
        }
        for key in ["b", "c", "d", "e", "f"] {
            insert_value(key, 10, "old");
        }
        let snapshot = db.snapshot();
        assert_eq!(snapshot, 10);
        db.insert_replica_record(b"b".to_vec(), 20, unreadable, 1, 0, 0);
        insert_value("b", 30, "new");
        db.insert_replica_record(b"c".to_vec(), 30, unreadable, 0, 0, 0);
        db.insert_replica_record(b"d".to_vec(), 30, unreadable, 1, 0, 1);
        db.insert_replica_record(b"e".to_vec(), 40, unreadable, 1, 0, 0);
        db.insert_replica_record(b"z".to_vec(), 30, unreadable, 1, 0, 0);

        // Use real compaction outputs, with the snapshot pin retaining history
        // and deletion markers through L1 and base compaction.
        db.compact_sstables().expect("flush test values into L0");
        if matches!(tier, ScanTestTier::L1 | ScanTestTier::Base) {
            db.compact_l0_to_l1().expect("compact test values into L1");
        }
        if matches!(tier, ScanTestTier::Base) {
            db.compact_l1_to_l2()
                .expect("compact test values into base");
        }
        assert_eq!(db.memtable_size(), 0);
        let roots = db.roots.load();
        assert!(roots.frozen_memtables.is_empty());
        assert_eq!(
            roots.sstables.len(),
            usize::from(matches!(tier, ScanTestTier::L0))
        );
        assert_eq!(
            roots.l1_sstables.len(),
            usize::from(matches!(tier, ScanTestTier::L1))
        );
        let mmap = match tier {
            ScanTestTier::L0 => roots.sstables[0].0.clone(),
            ScanTestTier::L1 => roots.l1_sstables[0].0.clone(),
            ScanTestTier::Base => roots.base_mmap.clone(),
        };
        let reader = SSTableReader::from_mmap(mmap);
        assert_eq!(
            reader
                .iter_from(b"b")
                .next()
                .expect("persisted prefix record")
                .key,
            b"a",
            "the sparse-index seek must start before the requested bound"
        );

        let current: Vec<(String, String)> = vec![
            ("b".into(), "new".into()),
            ("e".into(), "old".into()),
            ("f".into(), "old".into()),
        ];
        assert_eq!(
            db.scan("b", "f", 30)
                .expect("scan persisted visible values"),
            current
        );
        let legacy: Vec<(String, String)> = db
            .scan_iter("b", "f", 30)
            .expect("create persisted legacy scan")
            .collect();
        assert_eq!(legacy, current);
        let historical: Vec<(String, String)> = ["b", "c", "d", "e", "f"]
            .into_iter()
            .map(|key| (key.to_string(), "old".into()))
            .collect();
        assert_eq!(
            db.scan("b", "f", snapshot)
                .expect("scan persisted historical values"),
            historical
        );
        assert_eq!(
            db.scan("b", "b", 30)
                .expect("scan inclusive start endpoint"),
            [("b".into(), "new".into())]
        );
        assert_eq!(
            db.scan("f", "f", 30).expect("scan inclusive end endpoint"),
            [("f".into(), "old".into())]
        );
        for (start, end) in [("g", "y"), ("g", "g"), ("f", "b"), ("c", "c")] {
            assert!(
                db.scan(start, end, 30)
                    .expect("scan empty persisted range")
                    .is_empty(),
                "{start}..={end}"
            );
            assert!(
                db.scan_iter(start, end, 30)
                    .expect("create empty persisted scan")
                    .next()
                    .is_none()
            );
        }

        // Filtering an unrelated unreadable prefix must not mask errors when
        // that payload (or another unreadable version) is inside the range.
        assert!(matches!(db.scan("b", "f", 20), Err(OmniError::IoError(_))));
        if unreadable_prefix {
            assert!(matches!(db.scan("a", "f", 30), Err(OmniError::IoError(_))));
        }
        assert_eq!(db.scan_buffer_pool_available(), 1);
        db.unregister_snapshot(snapshot);
    }

    #[test]
    fn scan_persisted_l0_respects_start_bound() {
        check_persisted_scan_bounds(ScanTestTier::L0, false);
    }

    #[test]
    fn scan_persisted_l1_respects_start_bound() {
        check_persisted_scan_bounds(ScanTestTier::L1, false);
    }

    #[test]
    fn scan_persisted_base_respects_start_bound() {
        check_persisted_scan_bounds(ScanTestTier::Base, false);
    }

    #[test]
    fn scan_persisted_l0_skips_unreadable_prefix() {
        check_persisted_scan_bounds(ScanTestTier::L0, true);
    }

    #[test]
    fn scan_persisted_l1_skips_unreadable_prefix() {
        check_persisted_scan_bounds(ScanTestTier::L1, true);
    }

    #[test]
    fn scan_persisted_base_skips_unreadable_prefix() {
        check_persisted_scan_bounds(ScanTestTier::Base, true);
    }

    #[test]
    fn cleanup_rechecks_all_live_files_and_removes_only_retired_paths() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        flush_value(&db, "a", "one");
        db.compact_l0_to_l1().unwrap();
        flush_value(&db, "b", "two");
        let live = db.load_roots().manifest.clone();
        let obsolete = dir.path().join("retired.sst");
        let sidecar = obsolete.with_extension("bloom");
        for path in [&obsolete, &sidecar] {
            std::fs::write(path, b"retired").unwrap();
        }
        let tables = [
            live.base_path.clone(),
            live.sstables[0].clone(),
            live.l1_sstables[0].clone(),
        ];
        db.enqueue_retired_files(
            tables
                .iter()
                .cloned()
                .chain([obsolete.to_str().unwrap().into()]),
            Some(live.heap_path.clone()),
            "heap_gc_cleanup",
        );
        db.drain_obsolete_files();
        assert!(!obsolete.exists() && !sidecar.exists());
        for table in tables {
            assert!(Path::new(&table).exists());
            assert!(Path::new(&bloom_path_for_base(&table)).exists());
        }
        assert!(Path::new(&live.heap_path).exists());
        drop(db);
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        assert_eq!(db.find("a", db.get_seq()).unwrap().as_deref(), Some("one"));
        assert_eq!(db.find("b", db.get_seq()).unwrap().as_deref(), Some("two"));
    }

    #[test]
    fn cleanup_finishes_before_reopen_can_reuse_a_retired_path() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        flush_value(&db, "key", "saved");
        let old = db.load_roots().manifest.clone();
        db.run_garbage_collection().unwrap();
        let queue = db.cleanup.clone();
        drop(db);
        assert!(queue.lock().unwrap().scheduled.pending.is_empty());
        let db = open();
        assert!(!Path::new(&old.heap_path).exists());
        assert!(!Path::new(&old.base_path).exists());
        assert!(!Path::new(&old.sstables[0]).exists());
        std::fs::write(&old.base_path, b"reused").unwrap();
        queue
            .lock()
            .unwrap()
            .scheduled
            .drain(&db.manifest_path, &db.wal_path, CleanupMode::Final);
        assert_eq!(std::fs::read(&old.base_path).unwrap(), b"reused");
        assert_eq!(
            db.find("key", db.get_seq()).unwrap().as_deref(),
            Some("saved")
        );
    }

    fn check_cleanup_during_last_backoff(snapshot: bool) {
        use std::time::Duration;
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let first = dir.path().join("first.sst");
        let second = dir.path().join("second.sst");
        let retire = |path: &Path| {
            std::fs::create_dir(path).unwrap();
            db.enqueue_retired_files(
                [path.to_str().unwrap().to_owned()],
                None,
                "l0_to_l1_cleanup",
            );
        };
        let unavailable = || Err(io::Error::other("worker unavailable"));
        retire(&first);
        let mut attempts = 0;
        db.start_cleanup_with(
            || {
                attempts += 1;
                unavailable()
            },
            |delay| {
                if delay != Duration::from_millis(200) {
                    return;
                }
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        std::fs::remove_dir(&first).unwrap();
                        std::fs::write(&first, b"old").unwrap();
                        if snapshot {
                            db.drain_obsolete_files();
                            assert!(!first.try_exists().unwrap());
                            std::fs::write(&first, b"replacement").unwrap();
                        }
                        retire(&second);
                        let mut waits = Vec::new();
                        db.start_cleanup_with(unavailable, |delay| {
                            waits.push(delay.as_millis());
                            if delay == Duration::from_millis(200) {
                                std::fs::remove_dir(&second).unwrap();
                                std::fs::write(&second, b"retired").unwrap();
                            }
                        });
                        assert_eq!(waits, [10, 50, 200]);
                        assert!(!second.try_exists().unwrap());
                    });
                });
            },
        );
        if snapshot {
            assert_eq!(attempts, 3);
            assert_eq!(std::fs::read(first).unwrap(), b"replacement");
        } else {
            assert_eq!(attempts, 4);
            assert!(!first.try_exists().unwrap());
        }
    }

    #[test]
    fn cleanup_concurrent_retirement_gets_its_own_retry_budget() {
        check_cleanup_during_last_backoff(false);
    }

    #[test]
    fn cleanup_snapshot_cancels_sleeping_retries_before_new_retirement() {
        check_cleanup_during_last_backoff(true);
    }

    #[test]
    fn cleanup_recovered_worker_takes_sleeping_batches_in_deadline_order() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let first = dir.path().join("first.sst");
        let later = dir.path().join("later.sst");
        std::fs::create_dir(&first).unwrap();
        std::fs::write(&later, b"later").unwrap();
        db.enqueue_retired_files([first.to_str().unwrap().into()], None, "l0_to_l1_cleanup");
        let mut attempts = 0;
        db.start_cleanup_with(
            || {
                attempts += 1;
                Err(io::Error::other("worker unavailable"))
            },
            |_| {
                std::fs::remove_dir(&first).unwrap();
                std::fs::write(&first, b"first").unwrap();
                db.enqueue_retired_files(
                    [later.to_str().unwrap().into()],
                    None,
                    "l1_to_base_cleanup",
                );
                db.start_cleanup_with(|| Ok(()), |_| panic!("unexpected retry"));
            },
        );
        assert_eq!(attempts, 1);
        {
            let state = db.cleanup.lock().unwrap();
            assert!(state.worker_running);
            assert!(state.sleeping.is_empty());
            let batches = &state.scheduled.pending;
            assert_eq!(batches.len(), 2);
            assert_eq!(batches[0].paths[0], first.to_str().unwrap());
            assert_eq!(batches[1].paths[0], later.to_str().unwrap());
            assert!(batches[0].deadline < batches[1].deadline);
        }
        db.drain_obsolete_files();
        assert!(!first.try_exists().unwrap());
        assert!(!later.try_exists().unwrap());
    }

    #[test]
    fn cleanup_retries_unreadable_manifest_and_rechecks_live_paths() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let live = db.load_roots().manifest.clone();
        let obsolete = dir.path().join("obsolete.sst");
        std::fs::write(&obsolete, b"retired").unwrap();
        let mut queue = CleanupQueue::default();
        for path in [
            obsolete.to_str().unwrap().to_owned(),
            live.base_path.clone(),
        ] {
            queue.pending.push_back(RetiredFiles {
                delete_retries: 0,
                deadline: std::time::Instant::now(),
                paths: vec![path],
                context: "l1_to_base_cleanup",
            });
        }
        std::fs::write(&manifest, b"invalid").unwrap();
        for seconds in [1, 2, 4, 5, 5] {
            let now = std::time::Instant::now();
            queue.pending.front_mut().unwrap().deadline = now;
            queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
            assert_eq!(queue.pending.len(), 2);
            assert_eq!(queue.retry_delay, std::time::Duration::from_secs(seconds));
            assert!(queue.pending[0].deadline >= now + queue.retry_delay);
        }
        assert!(obsolete.exists());
        assert!(Path::new(&live.base_path).exists());
        live.save(&db.manifest_path).unwrap();
        queue.pending.front_mut().unwrap().deadline = std::time::Instant::now();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert!(queue.pending.is_empty());
        assert!(!obsolete.exists());
        assert!(Path::new(&live.base_path).exists());
        assert!(queue.retry_delay.is_zero());
    }

    #[test]
    fn cleanup_retries_only_failed_deletes_and_rechecks_the_manifest() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let retired = dir.path().join("retired.sst");
        let reused = dir.path().join("reused.sst");
        let deleted = dir.path().join("deleted.sst");
        let missing = dir.path().join("missing.sst");
        // Directories make remove_file fail even when running as root.
        std::fs::create_dir(&retired).unwrap();
        std::fs::create_dir(&reused).unwrap();
        std::fs::write(&deleted, b"obsolete").unwrap();
        let mut queue = CleanupQueue::default();
        queue.pending.push_back(RetiredFiles {
            delete_retries: 0,
            deadline: std::time::Instant::now(),
            paths: [&retired, &reused, &deleted, &missing]
                .map(|p| p.to_str().unwrap().to_string())
                .into(),
            context: "l1_to_base_cleanup",
        });
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert!(!deleted.exists());
        assert_eq!(queue.pending.len(), 1);
        assert_eq!(
            queue.pending[0].paths,
            [retired.to_str().unwrap(), reused.to_str().unwrap()]
        );

        for path in [&retired, &reused] {
            std::fs::remove_dir(path).unwrap();
            std::fs::write(path, b"table").unwrap();
        }
        let mut live = db.load_roots().manifest.as_ref().clone();
        live.sstables.push(reused.to_str().unwrap().to_owned());
        live.save(&db.manifest_path).unwrap();
        queue.pending[0].deadline = std::time::Instant::now();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert!(queue.pending.is_empty());
        assert!(!retired.exists());
        assert_eq!(std::fs::read(reused).unwrap(), b"table");
    }

    #[test]
    fn cleanup_bounds_delete_retries_and_cancels_them_on_final_drain() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let blocked = dir.path().join("blocked.sst");
        std::fs::create_dir(&blocked).unwrap();
        let batch = || RetiredFiles {
            delete_retries: 0,
            deadline: std::time::Instant::now(),
            paths: vec![blocked.to_str().unwrap().into()],
            context: "heap_gc_cleanup",
        };
        let mut queue = CleanupQueue::default();
        queue.pending.push_back(batch());
        queue.pending.push_back(RetiredFiles {
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(60),
            ..batch()
        });
        for seconds in [1, 2, 4, 5, 5] {
            let now = std::time::Instant::now();
            queue.pending[0].deadline = now;
            queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
            assert_eq!(queue.pending.len(), 2);
            assert!(queue.pending[0].deadline >= now + std::time::Duration::from_secs(seconds));
            assert!(queue.pending[0].deadline < queue.pending[1].deadline);
            assert_eq!(queue.pending[1].delete_retries, 0);
        }
        queue.pending[0].deadline = std::time::Instant::now();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert_eq!(queue.pending.len(), 1);
        queue.drain(
            &db.manifest_path,
            &db.wal_path,
            CleanupMode::WorkerUnavailable,
        );
        assert_eq!(queue.pending[0].delete_retries, 1);
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Final);
        assert!(queue.pending.is_empty());
        std::fs::remove_dir(&blocked).unwrap();
        std::fs::write(&blocked, b"replacement").unwrap();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert_eq!(std::fs::read(blocked).unwrap(), b"replacement");
    }

    #[test]
    fn cleanup_cancels_unverified_retries_before_path_reuse() {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let live = db.load_roots().manifest.clone();
        let path = dir.path().join("data_base.bin");
        std::fs::write(&path, b"old").unwrap();
        let mut queue = CleanupQueue::default();
        queue.pending.push_back(RetiredFiles {
            delete_retries: 0,
            deadline: std::time::Instant::now(),
            paths: vec![path.to_str().unwrap().into()],
            context: "heap_gc_cleanup",
        });
        std::fs::remove_file(&manifest).unwrap();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Scheduled);
        assert_eq!(queue.pending.len(), 1);
        queue.drain(
            &db.manifest_path,
            &db.wal_path,
            CleanupMode::WorkerUnavailable,
        );
        assert_eq!(queue.pending.len(), 1);
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Final);
        assert!(queue.pending.is_empty());
        assert!(queue.retry_delay.is_zero());
        assert_eq!(std::fs::read(&path).unwrap(), b"old");
        live.save(&db.manifest_path).unwrap();
        std::fs::write(&path, b"replacement").unwrap();
        queue.drain(&db.manifest_path, &db.wal_path, CleanupMode::Final);
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn cleanup_obsolete_file_treats_not_found_as_benign() {
        let outcome = cleanup_obsolete_file_with(
            Path::new("already-gone.sst"),
            "unit_test_cleanup_not_found",
            |_| Err(io::Error::from(ErrorKind::NotFound)),
        );

        assert_eq!(outcome, CleanupDeleteOutcome::NotFound);
        assert!(
            !metrics_prometheus::render_metrics().contains("unit_test_cleanup_not_found"),
            "not-found cleanup should not be counted as a failure"
        );
    }

    #[test]
    fn cleanup_obsolete_file_records_delete_failures() {
        let outcome = cleanup_obsolete_file_with(
            Path::new("locked.sst"),
            "unit_test_cleanup_failure",
            |_| Err(io::Error::from(ErrorKind::PermissionDenied)),
        );

        assert_eq!(outcome, CleanupDeleteOutcome::Failed);
        let metrics = metrics_prometheus::render_metrics();
        assert!(metrics.contains("omnikv_cleanup_delete_failures_total"));
        assert!(metrics.contains("context=\"unit_test_cleanup_failure\""));
        assert!(metrics.contains("error_kind=\"PermissionDenied\""));
    }

    #[test]
    fn compaction_policy_rejects_stall_threshold_at_trigger() {
        let policy = CompactionPolicy {
            l0_compaction_trigger: 4,
            l1_compaction_trigger: 4,
            l0_write_stall_threshold: 4,
            write_stall_wait_attempts: 50,
            write_stall_wait_ms: 100,
        };

        let err = policy.validate().unwrap_err();
        assert!(
            matches!(err, OmniError::InvalidCompactionPolicy(_)),
            "expected InvalidCompactionPolicy, got {err:?}"
        );
    }

    #[test]
    fn version_retention_keeps_predecessor_for_oldest_snapshot() {
        let mut versions = VersionedValuePointers::new();
        versions.insert(1, (10, UNCOMPRESSED_FLAG | 3, 0, 0));
        versions.insert(5, (20, UNCOMPRESSED_FLAG | 3, 0, 0));
        versions.insert(8, (30, UNCOMPRESSED_FLAG | 3, 0, 0));
        versions.insert(10, (40, UNCOMPRESSED_FLAG | 3, 0, 0));

        retain_versions_needed_by_floor(&mut versions, Some(7));

        let retained: Vec<u64> = versions.keys().copied().collect();
        assert_eq!(
            retained,
            vec![5, 8, 10],
            "oldest snapshot 7 needs predecessor 5, plus versions >= 7 and latest"
        );
    }

    #[test]
    fn empty_memtable_compaction_removes_frozen_memtable() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest").to_string_lossy().to_string();
        let wal = dir.path().join("wal").to_string_lossy().to_string();
        let db = OmniKV::open(&manifest, &wal).expect("open");

        db.compact_sstables()
            .expect("empty compaction should succeed");

        assert_eq!(
            db.roots.load().frozen_memtables.len(),
            0,
            "empty compaction must not leave an unreachable frozen memtable"
        );
        assert!(
            metrics_prometheus::render_metrics().contains("omnikv_compaction_latency_seconds"),
            "empty compaction should still emit compaction metrics"
        );
    }

    const SQL_TABLE_LOCK_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    fn run_sql_table_lock_test(test: impl FnOnce() + Send + 'static) {
        use std::sync::mpsc::{self, RecvTimeoutError};

        // A regression in Drop can deadlock even a single-threaded caller.
        // Keep the entire scenario off the test thread, including teardown.
        let (done_tx, done_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            test();
            let _ = done_tx.send(());
        });
        assert_ne!(
            done_rx.recv_timeout(SQL_TABLE_LOCK_TEST_TIMEOUT),
            Err(RecvTimeoutError::Timeout),
            "SQL table-lock scenario timed out (possible deadlock)"
        );
        if let Err(panic) = worker.join() {
            std::panic::resume_unwind(panic);
        }
    }

    #[test]
    fn sql_table_lock_registry_reclaims_released_entries() {
        run_sql_table_lock_test(|| {
            let dir = TempDir::new().expect("tempdir");
            let manifest = dir.path().join("manifest").to_string_lossy().to_string();
            let wal = dir.path().join("wal").to_string_lossy().to_string();
            let db = OmniKV::open(&manifest, &wal).expect("open");

            let lock = db
                .sql_table_lock("ephemeral_table")
                .expect("create SQL table lock");
            assert!(
                db.sql_table_locks
                    .locks
                    .lock()
                    .expect("table-lock registry")
                    .contains_key("ephemeral_table")
            );

            drop(lock);

            assert!(
                !db.sql_table_locks
                    .locks
                    .lock()
                    .expect("table-lock registry")
                    .contains_key("ephemeral_table"),
                "released table locks must not leave registry entries behind"
            );
        });
    }

    #[test]
    fn sql_table_lock_registry_shares_case_insensitive_holders_and_waiters() {
        run_sql_table_lock_test(|| {
            use std::sync::{TryLockError, mpsc};

            let registry = Arc::new(SqlTableLockRegistry::default());
            let owner = registry.get("Orders").expect("owner lock");
            let owner_guard = owner.lock().expect("owner guard");
            let (waiting_tx, waiting_rx) = mpsc::channel();
            let (acquired_tx, acquired_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let waiter_registry = registry.clone();
            let waiter = std::thread::spawn(move || {
                let lock = waiter_registry.get("ORDERS").expect("waiter lock");
                assert!(matches!(
                    lock.mutex.try_lock(),
                    Err(TryLockError::WouldBlock)
                ));
                waiting_tx
                    .send(Arc::downgrade(&lock))
                    .expect("waiter ready");
                let _guard = lock.lock().expect("waiter guard");
                acquired_tx.send(()).expect("waiter acquired");
                release_rx
                    .recv_timeout(SQL_TABLE_LOCK_TEST_TIMEOUT)
                    .expect("release waiter");
            });

            let waiting_lock = waiting_rx
                .recv_timeout(SQL_TABLE_LOCK_TEST_TIMEOUT)
                .expect("waiter must reach the held lock");
            let peer = registry.get("oRdErS").expect("peer lock");
            assert!(Arc::ptr_eq(&owner, &peer));
            assert!(Weak::ptr_eq(&waiting_lock, &Arc::downgrade(&peer)));
            drop(peer);
            drop(owner_guard);
            drop(owner);

            // The original holder is gone, but the waiter's Arc must keep
            // the entry alive before and after it acquires the mutex.
            let next = registry.get("orders").expect("next lock");
            assert!(Weak::ptr_eq(&waiting_lock, &Arc::downgrade(&next)));
            acquired_rx
                .recv_timeout(SQL_TABLE_LOCK_TEST_TIMEOUT)
                .expect("waiter must acquire after owner releases");
            assert!(matches!(
                next.mutex.try_lock(),
                Err(TryLockError::WouldBlock)
            ));
            drop(next);
            release_tx.send(()).expect("release waiter");
            waiter.join().expect("waiter completed");
            assert!(registry.locks.lock().expect("registry").is_empty());
        });
    }

    #[test]
    fn sql_table_lock_registry_reclaims_high_churn_names() {
        run_sql_table_lock_test(|| {
            let registry = Arc::new(SqlTableLockRegistry::default());
            let survivor = registry.get("survivor").expect("surviving lock");
            for round in 0..64 {
                let locks: Vec<_> = (0..64)
                    .map(|index| {
                        registry
                            .get(&format!("ephemeral_{round}_{index}"))
                            .expect("churn lock")
                    })
                    .collect();
                assert_eq!(registry.locks.lock().expect("registry").len(), 65);
                drop(locks);
                assert_eq!(
                    registry.locks.lock().expect("registry").len(),
                    1,
                    "only the live survivor should remain after round {round}"
                );
            }
            drop(survivor);
            assert!(registry.locks.lock().expect("registry").is_empty());
        });
    }

    #[test]
    fn sql_table_lock_registry_last_release_preserves_replacement_serialization() {
        run_sql_table_lock_test(|| {
            use std::sync::TryLockError;

            let registry = Arc::new(SqlTableLockRegistry::default());
            let old = registry.get("orders").expect("old lock");
            let old_weak = Arc::downgrade(&old);
            let mut entries = registry.locks.lock().expect("registry");
            let teardown = std::thread::spawn(move || drop(old));

            // Force the last Arc to disappear while its destructor cannot
            // take the registry mutex. Poll the count, never upgrade here:
            // dropping an upgraded last Arc under `entries` would deadlock.
            let deadline = std::time::Instant::now() + SQL_TABLE_LOCK_TEST_TIMEOUT;
            while old_weak.strong_count() != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "last release timed out"
                );
                std::thread::yield_now();
            }
            assert!(Weak::ptr_eq(
                entries.get("orders").expect("old entry still present"),
                &old_weak
            ));

            // Model a lookup replacing that now-dead weak entry before the
            // old destructor obtains the mutex. No live lock is replaced.
            let replacement = Arc::new(SqlTableLock {
                mutex: Mutex::new(()),
                name: "orders".into(),
                registry: Arc::downgrade(&registry),
            });
            entries.insert("orders".into(), Arc::downgrade(&replacement));
            drop(entries);
            teardown.join().expect("old destructor completed");

            assert!(Weak::ptr_eq(
                registry
                    .locks
                    .lock()
                    .expect("registry")
                    .get("orders")
                    .expect("old destructor must preserve the replacement"),
                &Arc::downgrade(&replacement)
            ));
            let guard = replacement.lock().expect("replacement guard");
            let next = registry.get("ORDERS").expect("next lock");
            assert!(Arc::ptr_eq(&replacement, &next));
            assert!(matches!(
                next.mutex.try_lock(),
                Err(TryLockError::WouldBlock)
            ));
            drop(guard);
            drop(next);
            drop(replacement);
            assert!(registry.locks.lock().expect("registry").is_empty());
        });
    }

    #[test]
    fn not_leader_error_names_the_leader_for_clients() {
        // This is the one error whose details ARE client-facing: a clustered
        // write landed on a follower and the caller needs the leader's id to
        // retry. The message shape is load-bearing — protocol layers map it
        // to a redirect, and the failover test matches on it.
        let with_leader = OmniError::NotLeader { leader_id: Some(7) };
        assert_eq!(
            with_leader.to_string(),
            "not the leader; the leader is node 7"
        );
        let no_leader = OmniError::NotLeader { leader_id: None };
        assert_eq!(
            no_leader.to_string(),
            "not the leader; no leader elected yet"
        );
    }

    fn stalled_l0_db(dir: &TempDir) -> Arc<OmniKV> {
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        db.set_compaction_policy(CompactionPolicy {
            l0_compaction_trigger: 1,
            l1_compaction_trigger: 1,
            l0_write_stall_threshold: 2,
            write_stall_wait_attempts: 1,
            write_stall_wait_ms: 5000,
        })
        .unwrap();
        flush_value(&db, "first", "one");
        flush_value(&db, "second", "two");
        assert_eq!(db.sstable_count(), 2);
        db
    }

    fn wait_for_lock_state(mut ready: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while !ready() {
            assert!(std::time::Instant::now() < deadline, "lock state timed out");
            std::thread::yield_now();
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn l0_merge_wakes_stalled_writer_with_snapshot_queued() {
        let dir = TempDir::new().unwrap();
        let db = stalled_l0_db(&dir);
        let pending = db.prepare_l0_merge().unwrap().unwrap();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut batch = WriteBatch::new();
                batch.set("after", "ok".into()).unwrap();
                db.commit_batch(&batch)
            });
            wait_for_lock_state(|| db.transition_guard.try_write().is_err());
            let snapshot = scope.spawn(|| db.snapshot());
            // Linux blocks new readers once the exclusive snapshot request queues.
            wait_for_lock_state(|| db.transition_guard.try_read().is_err());
            assert!(!writer.is_finished());
            db.publish_l0_merge(pending).unwrap();
            let committed = writer.join().unwrap().unwrap();
            let seq = snapshot.join().unwrap();
            assert_eq!(seq, committed);
            assert_eq!(db.find("after", seq).unwrap().as_deref(), Some("ok"));
            db.unregister_snapshot(seq);
        });
    }

    #[test]
    fn l0_merge_can_start_while_conditional_writer_holds_transition() {
        let dir = TempDir::new().unwrap();
        let db = stalled_l0_db(&dir);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut batch = WriteBatch::new();
                batch.set("after", "ok".into()).unwrap();
                db.commit_batch_if_keys_unchanged(batch, &["after".into()], db.get_seq())
            });
            wait_for_lock_state(|| db.transition_guard.try_read().is_err());
            db.compact_l0_to_l1().unwrap();
            let seq = writer.join().unwrap().unwrap().unwrap();
            assert_eq!(db.find("after", seq).unwrap().as_deref(), Some("ok"));
        });
    }

    #[test]
    fn write_stall_wait_ignores_no_progress_wakeup_and_proceeds_when_l0_clears() {
        let dir = tempfile::tempdir().expect("temp dir");
        let db = OmniKV::open(
            dir.path()
                .join("manifest.json")
                .to_str()
                .expect("manifest path"),
            dir.path().join("wal.bin").to_str().expect("wal path"),
        )
        .expect("open db");

        // Raise threshold while seeding 2 L0 SSTables.
        db.set_compaction_policy(CompactionPolicy {
            l0_compaction_trigger: 1,
            l1_compaction_trigger: 1,
            l0_write_stall_threshold: 4,
            write_stall_wait_attempts: 1,
            write_stall_wait_ms: 500,
        })
        .expect("set seed policy");
        for i in 0..2 {
            let mut b = WriteBatch::new();
            b.set(&format!("seed_{i}"), "v".into())
                .expect("stage seed key");
            db.commit_batch(&b).expect("commit seed key");
            db.compact_sstables().expect("flush L0");
        }
        assert_eq!(db.sstable_count(), 2);

        // Stall at 2 L0 SSTables with 1 attempt of 500ms.
        db.set_compaction_policy(CompactionPolicy {
            l0_compaction_trigger: 1,
            l1_compaction_trigger: 1,
            l0_write_stall_threshold: 2,
            write_stall_wait_attempts: 1,
            write_stall_wait_ms: 500,
        })
        .expect("set stall policy");

        let started = std::time::Instant::now();
        let db_bg = db.clone();
        let writer_ready = Arc::new(std::sync::Barrier::new(2));
        let bg_ready = writer_ready.clone();
        let bg = std::thread::spawn(move || {
            bg_ready.wait();
            // Hold `stall_lock` momentarily only after the writer has raced into
            // `commit_batch`, then fire multiple no-progress wakeups before clearing L0.
            for _ in 0..3 {
                std::thread::sleep(std::time::Duration::from_millis(20));
                db_bg.notify_compaction_waiters();
            }
            // Clear L0 shortly afterwards, well within the 500ms budget.
            std::thread::sleep(std::time::Duration::from_millis(40));
            db_bg.compact_l0_to_l1().expect("compact L0 to L1");
        });

        let mut writer_batch = WriteBatch::new();
        writer_batch
            .set("after_stall", "ok".into())
            .expect("stage writer key");
        writer_ready.wait();
        db.commit_batch(&writer_batch)
            .expect("writer must wait through no-progress wakeup until compaction clears L0");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(80),
            "writer should wait until compaction clears L0 (elapsed={elapsed:?})"
        );
        bg.join().expect("background compactor joined");
        assert_eq!(
            db.find("after_stall", db.get_seq()).expect("read key"),
            Some("ok".into())
        );
    }

    #[test]
    fn open_restores_durable_2pc_prepared_key_reservations_before_participant_init() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir
            .path()
            .join("manifest.json")
            .to_str()
            .expect("manifest path")
            .to_string();
        let wal = dir
            .path()
            .join("wal.bin")
            .to_str()
            .expect("wal path")
            .to_string();

        {
            let db = OmniKV::open(&manifest, &wal).expect("open db");
            let participant = crate::dist_txn::TwoPhaseParticipant::new(2, db.clone());
            let prep = participant.prepare(
                (1, 501),
                &[crate::dist_txn::DistWrite {
                    node_id: 2,
                    key: "reserved_on_reopen".into(),
                    value: Some("prepared_v".into()),
                    ttl: 0,
                }],
            );
            assert_eq!(prep.vote, crate::dist_txn::Vote::Commit);
        }

        // Reopen without creating TwoPhaseParticipant yet: plain writes must
        // still be blocked from clobbering the durable PREPARED key.
        let reopened = OmniKV::open(&manifest, &wal).expect("reopen db");
        let mut plain = WriteBatch::new();
        plain
            .set("reserved_on_reopen", "clobber".into())
            .expect("stage plain write");
        assert!(
            reopened.commit_batch(&plain).is_err(),
            "plain write must not overwrite a durable 2PC PREPARED key after restart"
        );
    }

    #[test]
    fn scan_iterator_retains_captured_heap_generation_across_heap_gc_swap() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir
            .path()
            .join("manifest.json")
            .to_str()
            .expect("manifest path")
            .to_string();
        let wal = dir
            .path()
            .join("wal.bin")
            .to_str()
            .expect("wal path")
            .to_string();
        let db = OmniKV::open(&manifest, &wal).expect("open db");

        let mut b1 = WriteBatch::new();
        b1.set("gen/a", "old_value_a".into()).expect("stage a");
        b1.set("gen/b", "old_value_b".into()).expect("stage b");
        db.commit_batch(&b1).expect("commit gen 1");
        let snap_seq = db.get_seq();

        // Capture a lazy ScanIterator against generation 1 before GC replaces the heap.
        let mut iter = db
            .scan_iter_bounds(
                string_to_key("gen/"),
                ScanEnd::Exclusive(&string_to_key("gen0")),
                snap_seq,
            )
            .expect("start scan on gen 1");

        // Overwrite with new values and run heap GC to swap to generation 2,
        // then read gen 2 so block_cache holds offset 0 of generation 2.
        let mut b2 = WriteBatch::new();
        b2.set("gen/a", "new_value_a".into()).expect("overwrite a");
        b2.set("gen/b", "new_value_b".into()).expect("overwrite b");
        db.commit_batch(&b2).expect("commit gen 2 writes");
        db.flush_memtable_to_disk(1).expect("flush before gc");
        db.run_garbage_collection().expect("run heap gc");
        assert_eq!(
            db.find("gen/a", db.get_seq()).expect("read gen 2 a"),
            Some("new_value_a".into())
        );

        // Consuming the gen-1 ScanIterator must still return gen-1 values,
        // never cross-reading or hitting block_cache entries from gen 2.
        let mut collected = Vec::new();
        while let Some(pair) = iter.try_next().expect("read gen 1 entry") {
            collected.push(pair);
        }
        assert_eq!(
            collected,
            vec![
                ("gen/a".to_string(), "old_value_a".to_string()),
                ("gen/b".to_string(), "old_value_b".to_string()),
            ]
        );
    }

    #[test]
    fn heap_gc_without_prior_flush_does_not_publish_stale_memtable_offsets() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir
            .path()
            .join("manifest.json")
            .to_str()
            .expect("manifest path")
            .to_string();
        let wal = dir
            .path()
            .join("wal.bin")
            .to_str()
            .expect("wal path")
            .to_string();
        let db = OmniKV::open(&manifest, &wal).expect("open db");

        // Commit `z` first (heap offset 0) and then `a` without flushing.
        // GC rewrites the heap in sorted key order (`a` at offset 0, `z` later).
        let mut b1 = WriteBatch::new();
        b1.set("z", "Z".into()).expect("stage z");
        db.commit_batch(&b1).expect("commit z");

        let mut b2 = WriteBatch::new();
        b2.set("a", "A".into()).expect("stage a");
        db.commit_batch(&b2).expect("commit a");

        // Capture pre-GC WAL bytes to simulate a crash right after manifest.save()
        // and before wal.clear() completes.
        let pre_gc_wal_bytes = std::fs::read(&wal).expect("read pre-gc wal bytes");
        assert!(
            !pre_gc_wal_bytes.is_empty(),
            "pre-gc WAL must contain unflushed records"
        );

        // Capture a pre-GC lazy iterator before GC runs (still without flushing).
        let snap_seq = db.get_seq();
        let mut pre_gc_iter = db
            .scan_iter_bounds(string_to_key("a"), ScanEnd::Inclusive(b"z"), snap_seq)
            .expect("start pre-gc scan");

        db.run_garbage_collection()
            .expect("heap gc without prior flush must succeed");

        // Uncached post-GC reads must read the replacement heap via the rebuilt
        // base SSTable instead of stale memtable pointers into the old heap.
        assert_eq!(
            db.find("z", db.get_seq()).expect("read z after gc"),
            Some("Z".into())
        );
        assert_eq!(
            db.find("a", db.get_seq()).expect("read a after gc"),
            Some("A".into())
        );

        let mut pre_gc_rows = Vec::new();
        while let Some(pair) = pre_gc_iter.try_next().expect("read pre-gc iter") {
            pre_gc_rows.push(pair);
        }
        assert_eq!(
            pre_gc_rows,
            vec![
                ("a".to_string(), "A".to_string()),
                ("z".to_string(), "Z".to_string()),
            ]
        );

        // Drop DB, restore pre-GC WAL bytes (old heap offsets!), reopen, and
        // verify wal_checkpoint_seq prevents stale WAL replay from corrupting reads.
        drop(pre_gc_iter);
        drop(db);
        std::fs::write(&wal, &pre_gc_wal_bytes).expect("restore pre-gc wal bytes");
        let reopened =
            OmniKV::open(&manifest, &wal).expect("reopen after gc crash before wal clear");
        assert_eq!(
            reopened.find("z", reopened.get_seq()).expect("reopen z"),
            Some("Z".into())
        );
        assert_eq!(
            reopened.find("a", reopened.get_seq()).expect("reopen a"),
            Some("A".into())
        );
    }

    #[test]
    fn open_fails_closed_when_unfinished_snapshot_rollback_dir_exists() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest_path = dir.path().join("manifest.json");
        let wal_path = dir.path().join("wal.bin");
        let manifest_str = manifest_path.to_str().expect("manifest path").to_string();
        let wal_str = wal_path.to_str().expect("wal path").to_string();

        // Case 1: non-empty unresolved rollback dir without manifest fails closed.
        let unresolved = dir.path().join("old_snapshot_interrupted");
        std::fs::create_dir_all(&unresolved).expect("create unresolved dir");
        let backup_manifest = unresolved.join("manifest.json");
        std::fs::write(&backup_manifest, b"original-manifest").expect("write backup manifest");

        let err = OmniKV::open(&manifest_str, &wal_str)
            .err()
            .expect("open must fail closed on unfinished snapshot promotion");
        assert!(
            err.to_string().contains("unfinished snapshot promotion"),
            "unexpected error: {err}"
        );
        assert!(
            !manifest_path.exists(),
            "open must not create an empty manifest when unfinished rollback dir exists"
        );
        assert_eq!(
            std::fs::read(&backup_manifest).expect("backup must remain intact"),
            b"original-manifest"
        );

        // Case 2: even an empty rollback dir without a live manifest fails closed.
        std::fs::remove_file(&backup_manifest).expect("remove sentinel");
        assert!(
            OmniKV::open(&manifest_str, &wal_str).is_err(),
            "empty rollback dir without live manifest must fail closed"
        );
        assert!(!manifest_path.exists());

        // Removing the unresolved dir lets a genuinely fresh database open cleanly.
        std::fs::remove_dir_all(&unresolved).expect("clear unresolved dir");
        let fresh = OmniKV::open(&manifest_str, &wal_str).expect("fresh open should succeed");
        drop(fresh);

        // Case 3: `.install_complete` paired with `.rollback_failed` must fail closed even with manifest present.
        let failed_dir = dir.path().join("old_snapshot_failed");
        std::fs::create_dir_all(&failed_dir).expect("create failed dir");
        std::fs::write(failed_dir.join(".install_complete"), b"ok").expect("write complete");
        std::fs::write(failed_dir.join(".rollback_failed"), b"failed").expect("write failed");
        assert!(
            OmniKV::open(&manifest_str, &wal_str).is_err(),
            "rollback_failed marker must fail closed even when manifest exists"
        );
    }

    #[test]
    fn bounded_streaming_scans_match_full_scans_across_levels_mvcc_tombstones_and_ttl() {
        let dir = tempfile::tempdir().expect("temp dir");
        let manifest = dir
            .path()
            .join("manifest.json")
            .to_str()
            .expect("manifest path")
            .to_string();
        let wal = dir
            .path()
            .join("wal.bin")
            .to_str()
            .expect("wal path")
            .to_string();
        let db = OmniKV::open(&manifest, &wal).expect("open db");

        // Layer 1 (compacted all the way to base): initial keys k00..k19.
        let mut b1 = WriteBatch::new();
        for i in 0..20 {
            b1.set(&format!("k{i:02}"), format!("base-{i}"))
                .expect("set base");
        }
        let seq_base = db.commit_batch(&b1).expect("commit base");
        db.flush_memtable_to_disk(0).expect("flush base to l0");
        db.compact_l0_to_l1().expect("compact to l1");
        db.compact_l1_to_l2().expect("compact to base");

        // Layer 2 (L1): overwrite multiples of 3, delete k02/k05, add expired k04.
        let mut b2 = WriteBatch::new();
        for i in (0..20).step_by(3) {
            b2.set(&format!("k{i:02}"), format!("l1-{i}"))
                .expect("set l1");
        }
        b2.delete("k02").expect("del k02");
        b2.delete("k05").expect("del k05");
        b2.set_with_expiry("k04", "expired".into(), 1)
            .expect("set expired k04");
        let seq_l1 = db.commit_batch(&b2).expect("commit l1");
        db.flush_memtable_to_disk(0).expect("flush l1");
        db.compact_l0_to_l1().expect("compact l0 to l1");

        // Layer 3 (L0): multiple versions of k03 & k06, resurrect k05.
        let mut b3 = WriteBatch::new();
        b3.set("k03", "l0-a".into()).expect("set k03 a");
        b3.set("k06", "l0-a".into()).expect("set k06 a");
        b3.set("k05", "resurrected".into()).expect("resurrect k05");
        db.commit_batch(&b3).expect("commit l0 a");
        let mut b4 = WriteBatch::new();
        b4.set("k03", "l0-b".into()).expect("set k03 b");
        b4.delete("k06").expect("del k06");
        let seq_l0 = db.commit_batch(&b4).expect("commit l0 b");
        db.flush_memtable_to_disk(0).expect("flush l0");

        // Layer 4 (active memtable): overwrite k00, delete k01, add k07-mem.
        let mut b5 = WriteBatch::new();
        b5.set("k00", "mem-0".into()).expect("set k00");
        b5.delete("k01").expect("del k01");
        b5.set("k07", "mem-7".into()).expect("set k07");
        let seq_latest = db.commit_batch(&b5).expect("commit mem");

        for snap_seq in [seq_base, seq_l1, seq_l0, seq_latest] {
            let full_inc = db.scan("k00", "k19", snap_seq).expect("full scan");
            let full_exc = db.scan_prefix("k", snap_seq).expect("full prefix scan");
            for lim in [0, 1, 2, 5, 11, 50] {
                let got_inc = db
                    .scan_limit("k00", "k19", snap_seq, lim)
                    .expect("scan_limit");
                assert_eq!(got_inc, full_inc[..lim.min(full_inc.len())]);

                let got_exc = db
                    .scan_exclusive_limit("k00", Some("k15"), snap_seq, lim)
                    .expect("scan_exclusive_limit");
                let expected_exc: Vec<_> = full_exc
                    .iter()
                    .filter(|(k, _)| k.as_str() >= "k00" && k.as_str() < "k15")
                    .take(lim)
                    .cloned()
                    .collect();
                assert_eq!(got_exc, expected_exc);
            }
        }
        // Empty inverted range and stale snapshot floor checks.
        assert_eq!(
            db.scan_limit("k10", "k05", seq_latest, 5)
                .expect("inverted range")
                .len(),
            0
        );
        assert_eq!(
            db.scan_exclusive_limit("k05", Some("k05"), seq_latest, 5)
                .expect("empty exclusive range")
                .len(),
            0
        );
        db.update_roots(|r| StorageRoots {
            read_seq_floor: seq_latest.saturating_add(1),
            ..r.clone()
        });
        assert!(matches!(
            db.scan_exclusive_limit("k00", Some("k15"), seq_latest, 0),
            Err(OmniError::StaleSnapshot { .. })
        ));
        assert!(matches!(
            db.scan_limit("k00", "k19", seq_latest, 5),
            Err(OmniError::StaleSnapshot { .. })
        ));
    }

    fn base_contains_key(db: &OmniKV, key: &[u8]) -> bool {
        let roots = db.roots.load();
        let reader = SSTableReader::from_mmap(roots.base_mmap.clone());
        reader.iter_from(b"").any(|rec| rec.key.as_slice() == key)
    }

    #[test]
    fn in_flight_older_put_retains_only_matching_key_tombstone() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");

        let low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let guard = db
            .register_in_flight_write(vec![(b"raced_key".to_vec(), low_seq)])
            .expect("register in-flight write");

        let mut del = WriteBatch::new();
        del.delete("raced_key").expect("stage raced delete");
        del.delete("unrelated_key").expect("stage unrelated delete");
        let del_marker = db.commit_batch(&del).expect("commit deletes");
        assert!(del_marker > low_seq);
        db.compact_sstables().expect("flush L0");
        db.compact_l0_to_l1().expect("compact L0->L1");
        db.compact_l1_to_l2().expect("compact L1->L2");

        assert!(
            base_contains_key(&db, b"raced_key"),
            "tombstone for key with in-flight older write must be retained in L2"
        );
        assert!(
            !base_contains_key(&db, b"unrelated_key"),
            "unrelated key tombstone must not be retained by another key's in-flight write"
        );

        let offset = db
            .append_to_heap(b"resurrected_old")
            .expect("append delayed put");
        db.insert_replica_record(
            b"raced_key".to_vec(),
            low_seq,
            offset,
            UNCOMPRESSED_FLAG | b"resurrected_old".len() as u64,
            crc32fast::hash(b"resurrected_old"),
            0,
        );
        drop(guard);

        assert_eq!(
            db.find("raced_key", db.get_seq())
                .expect("find raced_key after delayed publish"),
            None,
            "newer tombstone in L2 must shadow delayed lower-seq memtable publish"
        );
        assert_eq!(
            db.get_seq_for_key("raced_key", db.get_seq()),
            del_marker - 2,
            "get_seq_for_key must pick the higher-seq L2 tombstone over the lower-seq memtable PUT"
        );
    }

    #[test]
    fn active_memtable_older_put_retains_l1_to_l2_tombstone_and_reclaims_after_merge() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let manifest_str = manifest.to_str().expect("UTF-8 manifest path").to_string();
        let wal_str = wal.to_str().expect("UTF-8 WAL path").to_string();
        let db = OmniKV::open(&manifest_str, &wal_str).expect("open");

        // 1. Reserve low_seq for delayed PUT; commit newer DELETE into L1 (NOT L2 yet)
        //    and also place a newer live PUT for `seq_check_k` in L1 to test
        //    cross-tier `get_seq_for_key` max-seq selection.
        let low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let live_low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let mut newer = WriteBatch::new();
        newer.delete("raced_key").expect("stage raced delete");
        newer
            .set("seq_check_k", "newer_in_l1".into())
            .expect("stage newer live put");
        let newer_marker = db.commit_batch(&newer).expect("commit newer batch");
        let newer_live_seq = newer_marker - 2;
        db.compact_sstables().expect("flush newer batch to L0");
        db.compact_l0_to_l1().expect("compact newer batch to L1");

        // 2. Publish delayed older PUTs SOLELY into the active memtable (no
        //    in-flight guard held!) and run `compact_l1_to_l2()`.
        let offset = db
            .append_to_heap(b"resurrected_old")
            .expect("append delayed put");
        db.insert_replica_record(
            b"raced_key".to_vec(),
            low_seq,
            offset,
            UNCOMPRESSED_FLAG | b"resurrected_old".len() as u64,
            crc32fast::hash(b"resurrected_old"),
            0,
        );
        db.insert_replica_record(
            b"seq_check_k".to_vec(),
            live_low_seq,
            offset,
            UNCOMPRESSED_FLAG | b"resurrected_old".len() as u64,
            crc32fast::hash(b"resurrected_old"),
            0,
        );
        assert_eq!(
            db.get_seq_for_key("seq_check_k", db.get_seq()),
            newer_live_seq,
            "get_seq_for_key must scan past lower-seq memtable entry to higher-seq L1 entry"
        );
        assert_eq!(
            db.find("seq_check_k", db.get_seq())
                .expect("find seq_check_k"),
            Some("newer_in_l1".into())
        );

        db.compact_l1_to_l2()
            .expect("L1->L2 while older PUT resides only in active memtable");
        assert!(
            base_contains_key(&db, b"raced_key"),
            "active memtable older PUT must retain newer tombstone in L2"
        );
        assert_eq!(
            db.find("raced_key", db.get_seq()).expect("find raced_key"),
            None
        );

        // 3. Flush active memtable (`low_seq`) to L0, reopen, verify cross-tier
        //    `get_seq_for_key`, then drain L0->L1->L2 so the tombstone reclaims.
        db.compact_sstables().expect("flush older PUT to L0");
        drop(db);

        let reopened = OmniKV::open(&manifest_str, &wal_str).expect("reopen");
        assert_eq!(
            reopened.get_seq_for_key("seq_check_k", reopened.get_seq()),
            newer_live_seq,
            "get_seq_for_key after restart must pick higher-seq L2 entry over lower-seq L0 entry"
        );
        reopened.compact_l0_to_l1().expect("drain L0->L1");
        reopened
            .compact_l1_to_l2()
            .expect("reclaim merged tombstone");
        assert_eq!(
            reopened
                .find("raced_key", reopened.get_seq())
                .expect("find raced_key after full merge"),
            None
        );
        assert!(
            !base_contains_key(&reopened, b"raced_key"),
            "tombstone must be reclaimed once older version merges into L1/L2"
        );
    }

    #[test]
    fn post_restart_recovered_l0_older_put_retains_l1_to_l2_tombstone() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let manifest_str = manifest.to_str().expect("UTF-8 manifest path").to_string();
        let wal_str = wal.to_str().expect("UTF-8 WAL path").to_string();
        let db = OmniKV::open(&manifest_str, &wal_str).expect("open");

        let low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let mut del = WriteBatch::new();
        del.delete("raced_key").expect("stage delete");
        db.commit_batch(&del).expect("commit delete");
        db.compact_sstables().expect("flush delete to L0");
        db.compact_l0_to_l1().expect("compact delete to L1");

        let offset = db
            .append_to_heap(b"resurrected_old")
            .expect("append delayed put");
        db.insert_replica_record(
            b"raced_key".to_vec(),
            low_seq,
            offset,
            UNCOMPRESSED_FLAG | b"resurrected_old".len() as u64,
            crc32fast::hash(b"resurrected_old"),
            0,
        );
        // Flush delayed PUT to L0 (memtable empty, WAL rotates!), then restart
        // with L0=[low_seq PUT] and L1=[newer DELETE] simultaneously on disk.
        db.compact_sstables().expect("flush delayed put to L0");
        drop(db);

        let reopened = OmniKV::open(&manifest_str, &wal_str).expect("reopen");
        reopened
            .compact_l1_to_l2()
            .expect("compact L1->L2 immediately after restart while L0 holds low_seq");
        assert!(
            base_contains_key(&reopened, b"raced_key"),
            "L1->L2 after restart must retain tombstone while recovered L0 still holds older PUT"
        );
        assert_eq!(
            reopened
                .find("raced_key", reopened.get_seq())
                .expect("find raced_key after post-restart L1->L2"),
            None,
            "key must not resurrect after post-restart L1->L2 compaction"
        );
    }

    #[test]
    fn frozen_memtable_and_refcounted_in_flight_keys_retain_l1_to_l2_tombstone() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");

        // 1. Verify refcount > 1 in `in_flight_write_keys`: dropping only one
        //    registration keeps protection active until the second guard drops.
        let low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let g1 = db
            .register_in_flight_write(vec![(b"ref_k".to_vec(), low_seq)])
            .expect("register first guard");
        let g2 = db
            .register_in_flight_write(vec![(b"ref_k".to_vec(), low_seq)])
            .expect("register duplicate guard");
        drop(g1);
        {
            let roots = db.roots.load();
            let in_flight = db.in_flight_min_seqs().unwrap();
            let empty_l0 = HashMap::new();
            assert!(
                OmniKV::has_older_version_above_l1(
                    &roots,
                    &in_flight,
                    &empty_l0,
                    b"ref_k",
                    low_seq + 5
                ),
                "second duplicate in-flight guard must keep key protected"
            );
        }
        drop(g2);
        {
            let roots = db.roots.load();
            let in_flight = db.in_flight_min_seqs().unwrap();
            let empty_l0 = HashMap::new();
            assert!(
                !OmniKV::has_older_version_above_l1(
                    &roots,
                    &in_flight,
                    &empty_l0,
                    b"ref_k",
                    low_seq + 5
                ),
                "key must be unprotected after final guard drops"
            );
        }

        // 2. Place an older PUT solely inside `roots.frozen_memtables` while a
        //    newer DELETE lives in L1, then run `compact_l1_to_l2()`.
        let frozen_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let mut del = WriteBatch::new();
        del.delete("frozen_k").expect("stage delete");
        let del_marker = db.commit_batch(&del).expect("commit delete");
        assert!(del_marker > frozen_seq);
        db.compact_sstables().expect("flush delete to L0");
        db.compact_l0_to_l1().expect("compact delete to L1");

        let offset = db
            .append_to_heap(b"older_in_frozen")
            .expect("append frozen payload");
        let frozen_mem: SharedMemtable = Arc::new(std::array::from_fn(|_| SkipMap::new()));
        frozen_mem[shard_idx(b"frozen_k")].insert(
            (b"frozen_k".to_vec(), Reverse(frozen_seq)),
            (
                offset,
                UNCOMPRESSED_FLAG | b"older_in_frozen".len() as u64,
                crc32fast::hash(b"older_in_frozen"),
                0,
            ),
        );
        db.update_roots(|r| {
            let mut frozen = r.frozen_memtables.as_ref().clone();
            frozen.push(frozen_mem.clone());
            StorageRoots {
                frozen_memtables: Arc::new(frozen),
                ..r.clone()
            }
        });

        db.compact_l1_to_l2()
            .expect("compact L1->L2 with older version in frozen_memtables");
        assert!(
            base_contains_key(&db, b"frozen_k"),
            "L1->L2 must retain tombstone while older version sits in frozen_memtables"
        );
        assert_eq!(
            db.find("frozen_k", db.get_seq())
                .expect("find frozen_k after L1->L2"),
            None,
            "frozen memtable older PUT must not resurrect past newer tombstone"
        );
    }

    #[test]
    fn expired_ttl_record_in_l1_is_retained_while_older_live_put_exists_above_l1() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");

        let low_seq = db.global_seq.fetch_add(2, Ordering::SeqCst);
        let guard = db
            .register_in_flight_write(vec![(b"ttl_raced".to_vec(), low_seq)])
            .expect("register in-flight");
        let mut exp = WriteBatch::new();
        exp.set_with_expiry("ttl_raced", "already_expired".into(), 1)
            .expect("stage expired overwrite");
        db.commit_batch(&exp).expect("commit expired overwrite");
        db.compact_sstables().expect("flush expired to L0");
        db.compact_l0_to_l1().expect("compact expired to L1");

        // Publish non-expiring older PUT into active memtable and drop guard.
        let offset = db.append_to_heap(b"old_live").expect("append old live");
        db.insert_replica_record(
            b"ttl_raced".to_vec(),
            low_seq,
            offset,
            UNCOMPRESSED_FLAG | b"old_live".len() as u64,
            crc32fast::hash(b"old_live"),
            0,
        );
        drop(guard);

        // L1->L2 must keep the expired marker because active memtable has older live PUT.
        db.compact_l1_to_l2().expect("compact expired L1->L2");
        assert!(
            base_contains_key(&db, b"ttl_raced"),
            "expired record in L1 must be retained while older non-expiring PUT sits in memtable"
        );
        assert_eq!(
            db.find("ttl_raced", db.get_seq())
                .expect("find ttl_raced after L1->L2"),
            None,
            "older non-expiring PUT must not resurrect past newer expired record"
        );
    }

    #[test]
    fn snapshot_and_replica_retention_boundaries_survive_l1_to_l2_compaction() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");

        let mut b1 = WriteBatch::new();
        b1.set("pin_key", "v1".into()).expect("stage v1");
        db.commit_batch(&b1).expect("commit v1");
        let snap_early = db.snapshot();

        let mut b2 = WriteBatch::new();
        b2.set("pin_key", "v2".into()).expect("stage v2");
        db.commit_batch(&b2).expect("commit v2");
        let replica_later = db.get_seq().saturating_sub(1);
        assert!(snap_early < replica_later);
        db.pin_replica_retention("replica_a", replica_later)
            .expect("pin replica");

        // Floor must equal `min(snap_early, replica_later) == snap_early`, not `.max()`.
        assert_eq!(
            db.compaction_retention_floor().expect("combined min floor"),
            Some(snap_early)
        );

        let mut b3 = WriteBatch::new();
        b3.delete("pin_key").expect("stage delete");
        db.commit_batch(&b3).expect("commit delete");
        db.compact_sstables().expect("flush L0");
        db.compact_l0_to_l1().expect("compact L0->L1");
        db.compact_l1_to_l2()
            .expect("compact L1->L2 under both pins");

        assert_eq!(
            db.find("pin_key", snap_early).expect("read v1 under snap"),
            Some("v1".into())
        );
        assert_eq!(
            db.find("pin_key", replica_later)
                .expect("read v2 under replica pin"),
            Some("v2".into())
        );
        assert_eq!(db.find("pin_key", db.get_seq()).expect("read latest"), None);

        // Release replica pin FIRST: active snapshot alone must still retain `v1`.
        db.release_replica_retention("replica_a")
            .expect("release replica");
        assert_eq!(
            db.compaction_retention_floor()
                .expect("snapshot-only floor"),
            Some(snap_early)
        );
        let mut b4 = WriteBatch::new();
        b4.set("other", "1".into()).expect("stage other");
        db.commit_batch(&b4).expect("commit other");
        db.compact_sstables().expect("flush other");
        db.compact_l0_to_l1().expect("compact other L1");
        db.compact_l1_to_l2()
            .expect("compact L1->L2 under snapshot-only pin");
        assert_eq!(
            db.find("pin_key", snap_early)
                .expect("read v1 under snapshot alone"),
            Some("v1".into())
        );

        // Re-pin replica at `replica_later`, drop snapshot: replica pin alone
        // must still retain `v2` (and now `compaction_retention_floor == Some(replica_later)`).
        db.pin_replica_retention("replica_b", replica_later)
            .expect("pin replica_b");
        db.unregister_snapshot(snap_early);
        assert_eq!(
            db.compaction_retention_floor().expect("replica-only floor"),
            Some(replica_later)
        );
        let mut b5 = WriteBatch::new();
        b5.set("other", "2".into()).expect("stage other2");
        db.commit_batch(&b5).expect("commit other2");
        db.compact_sstables().expect("flush other2");
        db.compact_l0_to_l1().expect("compact other2 L1");
        db.compact_l1_to_l2()
            .expect("compact L1->L2 under replica-only pin");
        assert_eq!(
            db.find("pin_key", replica_later)
                .expect("read v2 under replica pin alone"),
            Some("v2".into())
        );

        // Release final pin; next L1->L2 must reclaim the tombstone.
        db.release_replica_retention("replica_b")
            .expect("release replica_b");
        assert_eq!(db.compaction_retention_floor().expect("empty floor"), None);
        let mut b6 = WriteBatch::new();
        b6.set("other", "3".into()).expect("stage other3");
        db.commit_batch(&b6).expect("commit other3");
        db.compact_sstables().expect("flush other3");
        db.compact_l0_to_l1().expect("compact other3 L1");
        db.compact_l1_to_l2().expect("reclaim tombstone");
        assert!(
            !base_contains_key(&db, b"pin_key"),
            "tombstone must be reclaimed once both snapshot and replica pins are released"
        );
    }

    #[test]
    fn internal_commit_paths_reject_oversized_keys_and_empty_v2_sstable_passes_strict_scan() {
        let dir = TempDir::new().expect("tempdir");
        let manifest = dir.path().join("manifest");
        let wal = dir.path().join("wal");
        let db = OmniKV::open(
            manifest.to_str().expect("UTF-8 manifest path"),
            wal.to_str().expect("UTF-8 WAL path"),
        )
        .expect("open");

        let mut oversized_write = WriteBatch::new();
        oversized_write
            .buffered_writes
            .push((vec![b'k'; MAX_KEY_SIZE + 1], "v".into(), 0));
        let mut oversized_delete = WriteBatch::new();
        oversized_delete
            .buffered_deletes
            .push(vec![b'd'; MAX_KEY_SIZE + 1]);
        assert!(
            db.commit_batch_local(&oversized_write).is_err(),
            "internal commit_batch_local must reject direct WriteBatch key > u16::MAX"
        );
        assert!(
            db.commit_batch_local(&oversized_delete).is_err(),
            "internal commit_batch_local must reject direct WriteBatch delete key > u16::MAX"
        );
        assert!(
            db.commit_2pc_batch(&oversized_write).is_err(),
            "internal commit_2pc_batch must reject direct WriteBatch key > u16::MAX"
        );

        let mut meta_batch = WriteBatch::new();
        assert!(
            meta_batch
                .set_internal_meta(&"m".repeat(MAX_KEY_SIZE + 1), "v".into())
                .is_err(),
            "set_internal_meta must reject key > u16::MAX"
        );
        assert!(
            meta_batch
                .set_with_ttl("ttl_max", "v".into(), u64::MAX)
                .is_ok(),
            "set_with_ttl with u64::MAX must saturate instead of overflowing"
        );
        assert_eq!(meta_batch.buffered_writes[0].2, u64::MAX);

        let mut oversized_val_batch = WriteBatch::new();
        oversized_val_batch.buffered_writes.push((
            b"big_val".to_vec(),
            "a".repeat(MAX_VALUE_SIZE + 1),
            0,
        ));
        assert!(
            matches!(
                db.commit_batch(&oversized_val_batch),
                Err(OmniError::ValueTooLarge(_))
            ),
            "commit_batch must reject manually constructed WriteBatch with value > MAX_VALUE_SIZE"
        );
        assert!(
            matches!(
                db.commit_batch_local(&oversized_val_batch),
                Err(OmniError::ValueTooLarge(_))
            ),
            "commit_batch_local must reject manually constructed WriteBatch with value > MAX_VALUE_SIZE"
        );

        let mut oversized_count_batch = WriteBatch::new();
        oversized_count_batch.buffered_deletes = (0..=MAX_BATCH_SIZE)
            .map(|i| format!("k{i}").into_bytes())
            .collect();
        assert!(
            matches!(
                db.commit_batch(&oversized_count_batch),
                Err(OmniError::BatchTooLarge(_))
            ),
            "commit_batch must reject manually constructed WriteBatch exceeding MAX_BATCH_SIZE"
        );

        // `insert_replica_record` must drop keys > u16::MAX without poisoning
        // the memtable or breaking subsequent flushes.
        let seq_before = db.get_seq();
        db.insert_replica_record(
            vec![b'r'; MAX_KEY_SIZE + 1],
            seq_before + 5,
            0,
            UNCOMPRESSED_FLAG,
            0,
            0,
        );
        assert_eq!(db.get_seq(), seq_before);
        db.compact_sstables()
            .expect("flush after dropped oversized replica key must succeed");

        let empty_path = dir.path().join("empty_v2.sst");
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&empty_path)
            .expect("create empty v2 sst");
        SSTableWriter::new(&file)
            .finish()
            .expect("finish empty v2 sst");
        drop(file);

        let bytes = std::fs::read(&empty_path).expect("read empty v2 sst");
        assert_eq!(bytes.len(), 24, "empty OMNIV2** table must be 24 bytes");
        let reader = SSTableReader::new(&bytes);
        let recs: Vec<OmniRecord> = reader
            .try_iter_all(false)
            .expect("valid 24-byte empty OMNIV2** table must pass strict scan")
            .collect::<Result<Vec<_>, _>>()
            .expect("iterate empty v2 sst");
        assert_eq!(recs, Vec::<OmniRecord>::new());
    }

    #[test]
    fn bloom_filter_rejects_corrupt_metadata_and_missing_bloom_rebuild_fails_closed_on_corrupt_sstable()
     {
        let dir = TempDir::new().expect("bloom dir");

        let zero_elem_bloom = BloomFilter::new(0);
        assert!(zero_elem_bloom.num_bits >= 64);
        assert!(zero_elem_bloom.num_hashes >= 1);

        for (idx, bad_json) in [
            r#"{"bitset":[1],"num_bits":64,"num_hashes":1000000000}"#,
            r#"{"bitset":[],"num_bits":64,"num_hashes":1}"#,
            r#"{"bitset":[1],"num_bits":1000000,"num_hashes":7}"#,
            r#"{"bitset":[],"num_bits":0,"num_hashes":0}"#,
        ]
        .into_iter()
        .enumerate()
        {
            let p = dir.path().join(format!("bad_{idx}.bloom"));
            std::fs::write(&p, bad_json).expect("write bad bloom json");
            assert!(
                BloomFilter::load(p.to_str().expect("UTF-8 bloom path")).is_err(),
                "corrupt bloom JSON case {idx} must be rejected by BloomFilter::load"
            );
        }

        // Deleting `.bloom` next to a corrupt L0 SSTable must cause reopen to
        // fail closed instead of persisting a poisoned empty `.bloom`.
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let m_str = manifest.to_str().expect("UTF-8 manifest").to_string();
        let w_str = wal.to_str().expect("UTF-8 wal").to_string();
        let db = OmniKV::open(&m_str, &w_str).expect("open db");
        let mut b = WriteBatch::new();
        b.set("k1", "v1".into()).expect("stage k1");
        db.commit_batch(&b).expect("commit k1");
        db.compact_sstables().expect("flush L0");
        let l0_path = db.roots.load().manifest.sstables[0].clone();
        let l0_bloom = bloom_path_for_base(&l0_path);
        drop(db);

        std::fs::write(&l0_path, vec![0xFF; 64]).expect("corrupt L0 sstable");
        std::fs::remove_file(&l0_bloom).expect("remove L0 bloom");
        assert!(
            OmniKV::open(&m_str, &w_str).is_err(),
            "reopen must fail closed when rebuilding missing bloom from corrupt L0 SSTable"
        );
        assert!(
            !Path::new(&l0_bloom).exists(),
            "failed bloom rebuild must not write a poisoned bloom sidecar to disk"
        );
    }

    #[test]
    fn page_lookahead_skips_hidden_versions_and_uses_the_pinned_snapshot() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        let mut batch = WriteBatch::new();
        for key in ["a", "b", "c"] {
            batch.set(key, "old".into()).unwrap();
        }
        db.commit_batch(&batch).unwrap();
        db.flush_memtable_to_disk(0).unwrap();
        let mut changes = WriteBatch::new();
        changes.set("a", "latest".into()).unwrap();
        changes.delete("b").unwrap();
        changes.set_with_expiry("c", "expired".into(), 1).unwrap();
        db.commit_batch(&changes).unwrap();
        let mut next = WriteBatch::new();
        next.set("d", "later".into()).unwrap();

        let more = db
            .visit_local_page("a", None, 1, |key, value| {
                assert_eq!(key, "a");
                assert_eq!(value, "latest");
                db.commit_batch(&next).unwrap();
                true
            })
            .unwrap();
        assert!(!more);
        assert!(db.visit_local_page("a", None, 1, |_, _| true).unwrap());
        assert!(!db.visit_local_page("a", Some("c"), 1, |_, _| true).unwrap());
        assert!(!db.visit_local_page("a", None, 1, |_, _| false).unwrap());
        assert!(
            !db.visit_local_page("a", None, 0, |_, _| panic!("zero limit"))
                .unwrap()
        );
        assert!(db.oldest_active_snapshot().unwrap().is_none());
    }

    #[test]
    fn scan_stops_after_resolving_versions_across_memtable_l0_and_l1() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        let mut base = WriteBatch::new();
        base.set("a", "old".into()).unwrap();
        base.set("b", "old".into()).unwrap();
        db.commit_batch(&base).unwrap();
        db.flush_memtable_to_disk(0).unwrap();
        db.compact_l0_to_l1().unwrap();
        let pinned = db.local_snapshot_guard().unwrap();

        let mut newer = WriteBatch::new();
        newer.set("a", "updated".into()).unwrap();
        newer.set("b", "updated".into()).unwrap();
        db.commit_batch(&newer).unwrap();
        db.flush_memtable_to_disk(0).unwrap();
        let mut deletes = WriteBatch::new();
        deletes.delete("a").unwrap();
        db.commit_batch(&deletes).unwrap();
        db.try_insert_replica_record(b"c".to_vec(), db.get_seq(), u64::MAX / 2, 1, 0, 0)
            .unwrap();

        assert_eq!(
            db.scan_limit("a", "c", pinned.sequence(), 1).unwrap(),
            [("a".into(), "old".into())]
        );
        let mut seen = Vec::new();
        db.visit_local_scan("a", None, 3, |key, value| {
            seen.push((key, value));
            false
        })
        .unwrap();
        assert_eq!(seen, [("b".into(), "updated".into())]);
        assert_eq!(db.scan_local_limit("a", None, 1).unwrap(), seen);
        assert!(matches!(
            db.scan_local_limit("a", None, 2),
            Err(OmniError::IoError(_))
        ));
        drop(pinned);
        assert!(db.oldest_active_snapshot().unwrap().is_none());
    }

    #[test]
    fn bounded_scan_stops_after_proving_the_last_sstable_key() {
        let dir = TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        let mut batch = WriteBatch::new();
        for key in ["a", "b", "c"] {
            batch.set(key, key.into()).unwrap();
        }
        db.commit_batch(&batch).unwrap();
        db.flush_memtable_to_disk(0).unwrap();
        let roots = db.roots.load_full();
        let (_, bloom, path) = &roots.sstables[0];
        let mut bytes = std::fs::read(path).unwrap();
        let (_, first) = OmniRecord::decode(&bytes).unwrap();
        let (_, second) = OmniRecord::decode(&bytes[first..]).unwrap();
        bytes[first + second..first + second + 12].fill(0xff);
        let corrupt = dir.path().join("bad-third-record.sst");
        std::fs::write(&corrupt, bytes).unwrap();
        let file = File::open(&corrupt).unwrap();
        // SAFETY: This test owns the file and never modifies it after mapping.
        let mmap = Arc::new(unsafe { MmapOptions::new().map(&file) }.unwrap());
        db.update_roots(|r| StorageRoots {
            sstables: Arc::new(vec![(mmap.clone(), bloom.clone(), path.clone())]),
            ..r.clone()
        });
        for end in [None, Some("c")] {
            assert_eq!(
                db.scan_local_limit("a", end, 1).unwrap(),
                [("a".into(), "a".into())]
            );
            assert!(matches!(
                db.scan_local_limit("a", end, 2),
                Err(OmniError::IoError(_))
            ));
        }
        assert!(db.oldest_active_snapshot().unwrap().is_none());
    }

    #[test]
    fn malformed_v2_sstable_fails_closed_on_reads_and_compaction_without_stale_fallthrough() {
        let dir = TempDir::new().expect("malformed v2 dir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let m_str = manifest.to_str().expect("UTF-8 manifest").to_string();
        let w_str = wal.to_str().expect("UTF-8 wal").to_string();
        let db = OmniKV::open(&m_str, &w_str).expect("open db");

        // Commit older live values and compact them into the L2 base table.
        let mut base_batch = WriteBatch::new();
        base_batch
            .set("k_del", "stale_deleted_base".into())
            .expect("stage k_del base");
        base_batch
            .set("k_hot", "stale_old_base".into())
            .expect("stage k_hot base");
        db.commit_batch(&base_batch).expect("commit base batch");
        db.compact_sstables().expect("flush base L0");
        db.compact_l0_to_l1().expect("compact base L1");
        db.compact_l1_to_l2().expect("compact base L2");
        let base_seq = db.get_seq_for_key("k_hot", db.get_seq());
        assert!(base_seq > 0);

        // Commit a newer overwrite for `k_hot` and a newer tombstone for `k_del`
        // into an L0 table above the base table.
        let mut l0_batch = WriteBatch::new();
        l0_batch.delete("k_del").expect("stage k_del delete");
        l0_batch
            .set("k_hot", "fresh_l0_val".into())
            .expect("stage k_hot update");
        db.commit_batch(&l0_batch).expect("commit l0 batch");
        db.compact_sstables().expect("flush L0");

        // Record a baseline at or above the intact L0 records, then commit an
        // unrelated write outside `[k_hot, k_zzz)` so `has_key_in_range_after_seq`
        // cannot short-circuit on `global_seq` while the intact L0 control
        // proves no real conflict exists in `[k_hot, k_zzz)`.
        let clean_l0_seq = db.get_seq().saturating_sub(1);
        let mut outside_batch = WriteBatch::new();
        outside_batch
            .set("a_outside", "keep_range_scan_open".into())
            .expect("stage outside key");
        db.commit_batch(&outside_batch).expect("commit outside key");
        assert!(
            !db.has_key_in_range_after_seq("k_hot", "k_zzz", clean_l0_seq)
                .expect("intact L0 range check"),
            "intact L0 table must report no conflict in [k_hot, k_zzz) after clean_l0_seq"
        );

        let cur_roots = db.roots.load();
        let orig_l0_path = cur_roots.sstables[0].2.clone();
        let orig_l0_bloom = cur_roots.sstables[0].1.clone();
        let orig_l0_bytes = std::fs::read(&orig_l0_path).expect("read original L0");
        let (_, rec0_len) = OmniRecord::decode(&orig_l0_bytes).expect("decode first L0 rec");

        // Build two distinct post-load corrupted copies of the L0 table:
        // 1. Malformed v2 footer (`index_offset = 0` on non-empty table)
        // 2. Intact v2 footer/index with a corrupted record in the data block
        let mut bad_footer_bytes = orig_l0_bytes.clone();
        let blen = bad_footer_bytes.len();
        bad_footer_bytes[blen - 16..blen - 8].copy_from_slice(&0u64.to_le_bytes());

        let mut bad_record_bytes = orig_l0_bytes;
        bad_record_bytes[rec0_len..rec0_len + 12].fill(0xFF);

        for (label, corrupt_bytes) in [
            ("malformed_v2_footer", bad_footer_bytes),
            ("corrupt_v2_record", bad_record_bytes),
        ] {
            let corrupt_path = dir.path().join(format!("{label}.sst"));
            std::fs::write(&corrupt_path, &corrupt_bytes).expect("write corrupt L0");
            let file = OpenOptions::new()
                .read(true)
                .open(&corrupt_path)
                .expect("open corrupt L0");
            // SAFETY: Test-only immutable file mapped for the duration of this loop.
            let corrupt_mmap = Arc::new(unsafe { MmapOptions::new().map(&file) }.expect("mmap"));
            db.update_roots(|r| StorageRoots {
                sstables: Arc::new(vec![(
                    corrupt_mmap.clone(),
                    orig_l0_bloom.clone(),
                    orig_l0_path.clone(),
                )]),
                ..r.clone()
            });

            let seq = db.get_seq();
            for key in ["k_hot", "k_del"] {
                assert!(
                    db.find(key, seq).is_err(),
                    "{label}: db.find({key}) must fail closed instead of falling through to stale base"
                );
                assert_eq!(
                    db.get_seq_for_key(key, seq),
                    u64::MAX,
                    "{label}: get_seq_for_key({key}) must fail closed instead of returning stale base seq {base_seq}"
                );
            }
            assert!(
                db.scan("k_del", "k_hot", seq).is_err(),
                "{label}: db.scan must fail closed on corrupt L0 table"
            );
            assert!(
                db.scan_limit("k_del", "k_hot", seq, 10).is_err(),
                "{label}: db.scan_limit must fail closed on corrupt L0 table"
            );
            assert!(
                db.has_key_in_range_after_seq("k_hot", "k_zzz", clean_l0_seq)
                    .is_err(),
                "{label}: range conflict check must return storage error on corrupt L0 table"
            );
            let mut cond_batch = WriteBatch::new();
            cond_batch
                .set("k_hot", "cond_write".into())
                .expect("stage conditional write");
            assert!(
                db.commit_batch_if_range_unchanged(cond_batch, "k_hot", "k_zzz", clean_l0_seq)
                    .is_err(),
                "{label}: commit_batch_if_range_unchanged must return storage error instead of catch-up retry"
            );
            assert!(
                db.compact_l0_to_l1().is_err(),
                "{label}: compact_l0_to_l1 must fail closed on corrupt L0 table"
            );
            assert!(
                db.run_garbage_collection().is_err(),
                "{label}: GC must fail closed on corrupt L0 table"
            );
        }

        // Also prove direct defense-in-depth when an already-open DB holds:
        // (a) an L1 tombstone alongside a corrupt in-memory L0 table (so
        //     `compact_l1_to_l2()` -> `collect_l0_min_seqs` fails closed), and
        // (b) a generated base replaced in-memory with 4096 zero bytes.
        let mut l1_seed = WriteBatch::new();
        l1_seed
            .set("k_l1_trigger", "l1_val".into())
            .expect("stage l1 trigger");
        l1_seed.delete("k_l1_tomb").expect("stage l1 tombstone");
        db.update_roots(|r| StorageRoots {
            sstables: cur_roots.sstables.clone(),
            ..r.clone()
        });
        db.commit_batch(&l1_seed).expect("commit l1 trigger");
        db.compact_sstables().expect("flush l1 trigger L0");
        db.compact_l0_to_l1().expect("compact l1 trigger to L1");

        let corrupt_l0_file = OpenOptions::new()
            .read(true)
            .open(dir.path().join("corrupt_v2_record.sst"))
            .expect("reopen corrupt_v2_record.sst");
        // SAFETY: Test-only immutable file mapped for the L1->L2 check below.
        let corrupt_l0_mmap =
            Arc::new(unsafe { MmapOptions::new().map(&corrupt_l0_file) }.expect("mmap"));
        db.update_roots(|r| StorageRoots {
            sstables: Arc::new(vec![(
                corrupt_l0_mmap.clone(),
                orig_l0_bloom.clone(),
                orig_l0_path.clone(),
            )]),
            ..r.clone()
        });
        assert!(
            db.compact_l1_to_l2().is_err(),
            "L1->L2 must fail closed via collect_l0_min_seqs on corrupt in-memory L0"
        );
        db.update_roots(|r| StorageRoots {
            sstables: Arc::new(Vec::new()),
            ..r.clone()
        });

        let zero_base_path = dir.path().join("zero_4096_base.sst");
        std::fs::write(&zero_base_path, vec![0u8; 4096]).expect("write 4096 zero base");
        let zero_file = OpenOptions::new()
            .read(true)
            .open(&zero_base_path)
            .expect("open zero base");
        // SAFETY: Test-only immutable file mapped for the remainder of this test.
        let zero_mmap = Arc::new(unsafe { MmapOptions::new().map(&zero_file) }.expect("mmap"));
        db.update_roots(|r| StorageRoots {
            base_mmap: zero_mmap.clone(),
            ..r.clone()
        });
        assert!(
            db.find("k_hot", db.get_seq()).is_err(),
            "4096B zeroed generated base must fail closed on point read"
        );
        assert!(
            db.compact_l1_to_l2().is_err(),
            "4096B zeroed generated base must fail closed on L1->L2 compaction"
        );
        assert!(
            db.run_garbage_collection().is_err(),
            "4096B zeroed generated base must fail closed on GC"
        );
    }

    #[test]
    fn corrupt_zeroed_bloom_is_rebuilt_on_open_and_fenced_publish_poisons_group_commit() {
        let dir = TempDir::new().expect("bloom rebuild + fence dir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let m_str = manifest.to_str().expect("UTF-8 manifest").to_string();
        let w_str = wal.to_str().expect("UTF-8 wal").to_string();

        let db = OmniKV::open(&m_str, &w_str).expect("open db");
        let mut b = WriteBatch::new();
        b.set("bloom_key", "bloom_val".into())
            .expect("stage bloom key");
        db.commit_batch(&b).expect("commit bloom key");
        db.compact_sstables().expect("flush L0");
        let l0_bloom_path = bloom_path_for_base(&db.roots.load().manifest.sstables[0]);
        drop(db);

        // Overwrite the non-empty L0's bloom with a syntactically valid all-zero
        // bloom; reopen must detect `has_records && !has_any_bit_set()` and
        // rebuild it so point reads never silently miss persisted keys.
        BloomFilter::new(100)
            .save(&l0_bloom_path)
            .expect("write all-zero bloom");
        let reopened = OmniKV::open(&m_str, &w_str).expect("reopen with zeroed bloom");
        assert_eq!(
            reopened
                .find("bloom_key", reopened.get_seq())
                .expect("find rebuilt bloom key"),
            Some("bloom_val".into())
        );

        // Fencing via `fence_and_poison_group_commit` (used by post-rename
        // manifest sync failure) must poison group_commit and reject further writes.
        reopened.fence_and_poison_group_commit("simulated post-rename fence".into(), None);
        assert!(reopened.is_write_fenced());
        assert!(reopened.group_commit.is_poisoned());
        let mut post = WriteBatch::new();
        post.set("after_fence", "nope".into())
            .expect("stage post-fence write");
        assert!(
            reopened.commit_batch(&post).is_err(),
            "writes must fail closed after fence_and_poison_group_commit"
        );
    }

    #[test]
    fn tampered_valid_shape_bloom_sidecar_cannot_hide_tombstone_or_overwrite() {
        let dir = TempDir::new().expect("tampered bloom dir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let m_str = manifest.to_str().expect("UTF-8 manifest").to_string();
        let w_str = wal.to_str().expect("UTF-8 wal").to_string();

        let key_hash = |key: &str| bloom_key_hash(key.as_bytes());

        let db = OmniKV::open(&m_str, &w_str).expect("open db");
        let mut base_batch = WriteBatch::new();
        base_batch
            .set("k_del", "old_base_val".into())
            .expect("stage base k_del");
        base_batch
            .set("k_upd", "old_base_val".into())
            .expect("stage base k_upd");
        db.commit_batch(&base_batch).expect("commit base batch");
        db.compact_sstables().expect("flush base L0");
        db.compact_l0_to_l1().expect("compact base L1");
        db.compact_l1_to_l2().expect("compact base L2");

        // Create a donor L0 table with the EXACT same record lengths, sparse
        // index, footer, and IEEE CRC-32 residue as the target L0 table below
        // (shared Block 0 start key `"a_idx"`, three 5-byte non-indexed keys),
        // so copying its bound sidecar proves SHA-256 distinguishes tables that
        // collide under per-record-CRC32 full-table CRC32.
        let mut donor_batch = WriteBatch::new();
        donor_batch
            .set("a_idx", "same_block0".into())
            .expect("stage donor block0");
        donor_batch
            .set("k_dc1", "donor_val1".into())
            .expect("stage donor 1");
        donor_batch
            .set("k_dc2", "donor_val2".into())
            .expect("stage donor 2");
        donor_batch
            .set("k_dc3", "donor_val3".into())
            .expect("stage donor 3");
        db.commit_batch(&donor_batch).expect("commit donor");
        db.compact_sstables().expect("flush donor L0");

        let mut l0_batch = WriteBatch::new();
        l0_batch
            .set("a_idx", "same_block0".into())
            .expect("stage target block0");
        l0_batch.delete("k_del").expect("stage delete");
        l0_batch
            .set("k_upd", "new_l0_val".into())
            .expect("stage overwrite");
        l0_batch
            .set("k_oth", "other_val".into())
            .expect("stage other");
        db.commit_batch(&l0_batch).expect("commit L0 updates");
        let l0_del_seq = db.get_seq_for_key("k_del", db.get_seq());
        let l0_upd_seq = db.get_seq_for_key("k_upd", db.get_seq());
        assert!(l0_del_seq > 0 && l0_upd_seq > 0);
        db.compact_sstables().expect("flush target L0");

        let roots = db.roots.load();
        assert_eq!(roots.manifest.sstables.len(), 2);
        let donor_sst_path = roots.manifest.sstables[0].clone();
        let donor_bloom_path = bloom_path_for_base(&donor_sst_path);
        let target_sst_path = roots.manifest.sstables[1].clone();
        let target_bloom_path = bloom_path_for_base(&target_sst_path);
        let donor_bloom = BloomFilter::load(&donor_bloom_path).expect("load donor bloom");
        assert_eq!(donor_bloom.digest_version, Some(BLOOM_BINDING_VERSION));
        assert!(donor_bloom.bloom_sha256.is_some());
        let donor_bloom_bytes = std::fs::read(&donor_bloom_path).expect("read donor bloom");
        let orig_target_bloom =
            BloomFilter::load(&target_bloom_path).expect("load original bound target bloom");
        assert_eq!(
            orig_target_bloom.digest_version,
            Some(BLOOM_BINDING_VERSION)
        );
        assert!(orig_target_bloom.bloom_sha256.is_some());
        drop(db);

        let donor_sst_bytes = std::fs::read(&donor_sst_path).expect("read donor L0");
        let target_sst_bytes = std::fs::read(&target_sst_path).expect("read target L0");
        let donor_summary =
            SSTableReader::validate_table_layout(&donor_sst_bytes, false).expect("donor summary");
        let target_summary =
            SSTableReader::validate_table_layout(&target_sst_bytes, false).expect("target summary");
        let donor_layout =
            SSTableReader::parse_strict_sstable_layout(&donor_sst_bytes, false).expect("donor");
        let target_layout =
            SSTableReader::parse_strict_sstable_layout(&target_sst_bytes, false).expect("target");
        // Prove the donor and target tables have identical length, identical
        // sparse index + footer, and colliding IEEE CRC-32 — yet distinct SHA-256.
        assert_eq!(donor_sst_bytes.len(), target_sst_bytes.len());
        assert_eq!(
            &donor_sst_bytes[donor_layout.data_end..],
            &target_sst_bytes[target_layout.data_end..]
        );
        assert_eq!(
            crc32fast::hash(&donor_sst_bytes),
            crc32fast::hash(&target_sst_bytes)
        );
        assert_ne!(donor_summary.table_sha256, target_summary.table_sha256);
        assert!(orig_target_bloom.matches_table(
            target_summary.has_records,
            target_summary.table_len,
            target_summary.table_sha256,
        ));

        // 1. Bit-flip valid-JSON non-empty sidecar: clear bits for `k_del` and
        //    `k_upd` while leaving `k_oth` set (keeping stale SHA-256 fields).
        let mut bit_flipped =
            BloomFilter::load(&target_bloom_path).expect("reload target bloom for bit-flip");
        for key in ["k_del", "k_upd"] {
            for idx in bit_flipped.hashes(key_hash(key)) {
                bit_flipped.bitset[idx / 64] &= !(1u64 << (idx % 64));
            }
        }
        let bit_flipped_json = serde_json::to_vec(&bit_flipped).expect("serialize bit-flipped");

        // 2. Crafted minimal structurally valid unverified JSON with 1 bit set
        //    chosen specifically to miss both `k_del` and `k_upd`.
        let crafted_json = (0u32..64)
            .find_map(|bit| {
                let candidate = format!(
                    r#"{{"bitset":[{}],"num_bits":64,"num_hashes":1}}"#,
                    1u64 << bit
                );
                let parsed: BloomFilter = serde_json::from_str(&candidate).expect("parse crafted");
                (!parsed.might_contain(key_hash("k_del"))
                    && !parsed.might_contain(key_hash("k_upd")))
                .then_some(candidate.into_bytes())
            })
            .expect("single-bit 64-bit bloom missing k_del and k_upd");

        // 3. Legacy CRC32-style sidecar (missing `digest_version`/SHA-256 fields)
        //    carrying a stale bitset that misses both `k_del` and `k_upd`.
        let legacy_crc32_json = format!(
            r#"{{"bitset":{},"num_bits":{},"num_hashes":{},"table_len":{},"table_crc32":{},"bloom_crc32":12345}}"#,
            serde_json::to_string(&bit_flipped.bitset).expect("bitset json"),
            bit_flipped.num_bits,
            bit_flipped.num_hashes,
            target_summary.table_len,
            crc32fast::hash(&target_sst_bytes),
        )
        .into_bytes();

        // 4. Genuine v2 SHA-256 bound `.bloom` swapped from the same-length,
        //    same-index, CRC32-colliding donor SSTable (`donor_bloom_bytes`).
        let cases: [(&str, Vec<u8>); 4] = [
            ("bit_flipped_valid_json", bit_flipped_json),
            ("crafted_minimal_unverified", crafted_json),
            ("legacy_crc32_binding", legacy_crc32_json),
            ("swapped_same_len_same_index_donor_bloom", donor_bloom_bytes),
        ];

        for (label, tampered_bytes) in cases {
            std::fs::write(&target_bloom_path, &tampered_bytes)
                .expect("overwrite target bloom with tampered bytes");
            let loaded_tampered =
                BloomFilter::load(&target_bloom_path).expect("tampered bloom must parse cleanly");
            assert!(
                loaded_tampered.has_any_bit_set(),
                "{label}: tampered bloom must have at least one bit set"
            );
            assert!(
                !loaded_tampered.might_contain(key_hash("k_del"))
                    && !loaded_tampered.might_contain(key_hash("k_upd")),
                "{label}: tampered bloom must false-negative both k_del and k_upd before healing"
            );
            let reopened = OmniKV::open(&m_str, &w_str).expect("reopen after bloom tamper");
            let seq = reopened.get_seq();
            assert_eq!(
                reopened.find("k_del", seq).expect("find deleted key"),
                None,
                "{label}: tampered bloom must not skip tombstone and resurrect old_base_val"
            );
            assert_eq!(
                reopened.find("k_upd", seq).expect("find overwritten key"),
                Some("new_l0_val".into()),
                "{label}: tampered bloom must not skip L0 overwrite"
            );
            assert_eq!(
                reopened.find("k_oth", seq).expect("find other key"),
                Some("other_val".into()),
                "{label}: untouched L0 key must remain visible"
            );
            assert_eq!(
                reopened.get_seq_for_key("k_del", seq),
                l0_del_seq,
                "{label}: get_seq_for_key must observe L0 tombstone seq"
            );
            assert_eq!(
                reopened.get_seq_for_key("k_upd", seq),
                l0_upd_seq,
                "{label}: get_seq_for_key must observe L0 overwrite seq"
            );
            drop(reopened);

            let healed = BloomFilter::load(&target_bloom_path).expect("load healed bloom");
            assert!(
                healed.matches_table(
                    target_summary.has_records,
                    target_summary.table_len,
                    target_summary.table_sha256,
                ),
                "{label}: healed bloom must be bound to target SSTable via v2 SHA-256"
            );
            for key in ["a_idx", "k_del", "k_upd", "k_oth"] {
                assert!(
                    healed.might_contain(key_hash(key)),
                    "{label}: healed bloom must match '{key}'"
                );
            }
        }

        // Verify a healthy reopen reuses the healed bound sidecar cleanly.
        let clean = OmniKV::open(&m_str, &w_str).expect("clean reopen with healed bloom");
        let seq = clean.get_seq();
        assert_eq!(clean.find("k_del", seq).expect("clean k_del"), None);
        assert_eq!(
            clean.find("k_upd", seq).expect("clean k_upd"),
            Some("new_l0_val".into())
        );
    }

    fn encode_raw_v2_sstable_unchecked(records: &[OmniRecord], block_size: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut index: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut current_block_start: Option<u64> = None;

        for rec in records {
            let offset = out.len() as u64;
            if current_block_start.is_none() {
                current_block_start = Some(offset);
                index.push((rec.key.clone(), offset));
            }
            out.extend_from_slice(&rec.try_encode().expect("encode test SSTable record"));
            if let Some(block_start) = current_block_start
                && (out.len() as u64) - block_start >= block_size as u64
            {
                current_block_start = None;
            }
        }

        let index_offset = out.len() as u64;
        out.extend_from_slice(&(index.len() as u64).to_le_bytes());
        for (key, off) in &index {
            out.extend_from_slice(&(key.len() as u16).to_le_bytes());
            out.extend_from_slice(key);
            out.extend_from_slice(&off.to_le_bytes());
        }
        out.extend_from_slice(&index_offset.to_le_bytes());
        out.extend_from_slice(b"OMNIV2**");
        out
    }

    #[test]
    fn out_of_order_sstable_records_fail_writer_validation_and_recovery_even_with_matching_bloom() {
        use sha2::{Digest, Sha256};

        let dir = TempDir::new().expect("out-of-order sst dir");

        // 1. `SSTableWriter::append` allows equal keys (multiple MVCC versions)
        //    and rejects strictly decreasing keys atomically.
        let writer_path = dir.path().join("writer_order.sst");
        let writer_file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&writer_path)
            .expect("create writer sst");
        let mut writer = SSTableWriter::new(&writer_file);
        writer
            .append(&OmniRecord::new(1, b"a".to_vec(), 0, 0, 0, 0))
            .expect("append a");
        writer
            .append(&OmniRecord::new(2, b"b".to_vec(), 0, 0, 0, 0))
            .expect("append b v1");
        writer
            .append(&OmniRecord::new(3, b"b".to_vec(), 0, 0, 0, 0))
            .expect("equal key MVCC version must be allowed");
        let writer_err = writer
            .append(&OmniRecord::new(4, b"a".to_vec(), 0, 0, 0, 0))
            .expect_err("decreasing key must be rejected by SSTableWriter::append");
        assert!(writer_err.to_string().contains("non-decreasing"));
        writer.finish().expect("finish valid sorted sst");
        drop(writer_file);
        let valid_writer_bytes = std::fs::read(&writer_path).expect("read valid writer sst");
        SSTableReader::validate_table_layout(&valid_writer_bytes, false)
            .expect("table after rejected out-of-order append must remain valid");

        // 2. Externally crafted intra-block (`["a", "c", "b"]`) and cross-block
        //    (`["a", "m_..."]` | `["d", "e"]`) out-of-order SSTables fail BOTH
        //    `validate_table_layout` (used on recovery) and `try_iter_all`.
        let intra_records = vec![
            OmniRecord::new(3, b"a".to_vec(), 0, 0, 0, 0),
            OmniRecord::new(4, b"c".to_vec(), 0, 0, 0, 0),
            OmniRecord::new(5, b"b".to_vec(), 0, 0, 0, 0),
        ];
        let intra_bytes = encode_raw_v2_sstable_unchecked(&intra_records, 4096);
        let intra_layout_err = SSTableReader::validate_table_layout(&intra_bytes, false)
            .err()
            .expect("validate_table_layout must reject intra-block out-of-order SSTable");
        assert!(intra_layout_err.to_string().contains("out-of-order"));
        let intra_iter_err = SSTableReader::new(&intra_bytes)
            .try_iter_all(false)
            .expect("start checked iter")
            .collect::<Result<Vec<_>, _>>()
            .expect_err("try_iter_all must reject intra-block out-of-order SSTable");
        assert!(intra_iter_err.to_string().contains("out-of-order"));

        let big_m = format!("m_{}", "x".repeat(4200)).into_bytes();
        let cross_records = vec![
            OmniRecord::new(1, b"a".to_vec(), 0, 0, 0, 0),
            OmniRecord::new(2, big_m, 0, 0, 0, 0),
            OmniRecord::new(3, b"d".to_vec(), 0, 0, 0, 0),
            OmniRecord::new(4, b"e".to_vec(), 0, 0, 0, 0),
        ];
        let cross_bytes = encode_raw_v2_sstable_unchecked(&cross_records, 4096);
        let cross_layout_err = SSTableReader::validate_table_layout(&cross_bytes, false)
            .err()
            .expect("validate_table_layout must reject cross-block out-of-order SSTable");
        assert!(cross_layout_err.to_string().contains("out-of-order"));

        // 3. End-to-end recovery regression across L0, L1, and base:
        //    Base contains `"b" = "old_base_val"`. A malformed out-of-order
        //    table `[("a", seq+1), ("c", seq+2), ("b", seq+3 tombstone)]` is
        //    paired with a matching v2 SHA-256 Bloom filter so recovery cannot
        //    rely on Bloom rebuild. `OmniKV::open` must reject it for every
        //    tier instead of exposing `"old_base_val"`.
        for tier in ["l0", "l1", "base"] {
            let trial_dir = TempDir::new().expect("ooo recovery trial dir");
            let m_str = trial_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("utf-8 manifest")
                .to_string();
            let w_str = trial_dir
                .path()
                .join("wal.bin")
                .to_str()
                .expect("utf-8 wal")
                .to_string();

            let db = OmniKV::open(&m_str, &w_str).expect("open trial db");
            let mut base_batch = WriteBatch::new();
            base_batch
                .set("b", "old_base_val".into())
                .expect("stage old b");
            db.commit_batch(&base_batch).expect("commit old b");
            db.compact_sstables().expect("flush base L0");
            db.compact_l0_to_l1().expect("compact base L1");
            db.compact_l1_to_l2().expect("compact base L2");
            let next_seq = db.get_seq();
            drop(db);

            let bad_records = vec![
                OmniRecord::new(next_seq, b"a".to_vec(), 0, 0, 0, 0),
                OmniRecord::new(next_seq + 1, b"c".to_vec(), 0, 0, 0, 0),
                OmniRecord::new(next_seq + 2, b"b".to_vec(), 0, 0, 0, 0),
            ];
            let bad_bytes = encode_raw_v2_sstable_unchecked(&bad_records, 4096);
            let bad_sst_path = trial_dir
                .path()
                .join(format!("malformed_{tier}.sst"))
                .to_str()
                .expect("utf-8 bad sst")
                .to_string();
            std::fs::write(&bad_sst_path, &bad_bytes).expect("write bad sst");

            let bad_sha256: [u8; 32] = Sha256::digest(&bad_bytes).into();
            let mut matching_bloom = BloomFilter::new(100);
            for rec in &bad_records {
                matching_bloom.add(bloom_key_hash(&rec.key));
            }
            matching_bloom.bind_to_table(bad_bytes.len() as u64, bad_sha256);
            assert!(
                matching_bloom.matches_table(true, bad_bytes.len() as u64, bad_sha256),
                "{tier}: forged bloom must match exact table bytes"
            );
            matching_bloom
                .save(&bloom_path_for_base(&bad_sst_path))
                .expect("save matching bound bloom");

            let mut manifest = Manifest::load(&m_str).expect("load manifest");
            manifest.max_seq = next_seq + 3;
            match tier {
                "l0" => manifest.sstables.push(bad_sst_path),
                "l1" => manifest.l1_sstables.push(bad_sst_path),
                "base" => manifest.base_path = bad_sst_path,
                _ => unreachable!(),
            }
            manifest.save(&m_str).expect("save tampered manifest");

            let open_err = OmniKV::open(&m_str, &w_str)
                .err()
                .expect("OmniKV::open must reject out-of-order SSTable even with matching bloom");
            let msg = open_err.to_string();
            assert!(
                msg.contains("out-of-order"),
                "{tier}: expected out-of-order rejection, got {msg}"
            );
        }

        // 4. `BloomFilter::new` caps at `MAX_BLOOM_WORDS` without overflowing.
        let capped = BloomFilter::new(usize::MAX);
        assert_eq!(capped.bitset.len(), MAX_BLOOM_WORDS);
        assert_eq!(capped.num_bits, MAX_BLOOM_WORDS * 64);
        assert!((1..=MAX_BLOOM_HASHES).contains(&capped.num_hashes));
    }

    #[cfg(unix)]
    #[test]
    fn pending_dir_sync_marker_fails_closed_on_unreadable_parent_retry_and_clears_on_recovery() {
        use std::os::unix::fs::PermissionsExt;

        struct ModeRestoreGuard(Vec<PathBuf>);
        impl Drop for ModeRestoreGuard {
            fn drop(&mut self) {
                for p in &self.0 {
                    let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700));
                }
            }
        }

        let root = tempfile::tempdir().expect("temp root");
        let parent_dir = root.path().join("data");
        std::fs::create_dir(&parent_dir).expect("create parent");
        let restricted_parent = root.path().join("restricted");
        let precreated_db = restricted_parent.join("precreated_db");
        std::fs::create_dir_all(&precreated_db).expect("create precreated_db");

        let _restore = ModeRestoreGuard(vec![parent_dir.clone(), restricted_parent.clone()]);

        // Make `parent_dir` writable+searchable (`0o300`) so creating `new_db`
        // succeeds, while opening `parent_dir` for `fsync` returns EACCES.
        std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o300))
            .expect("chmod 0o300 parent_dir");
        if File::open(&parent_dir).is_ok() {
            // Running as root (CAP_DAC_OVERRIDE bypasses 0o300); skip DAC test.
            return;
        }

        // 1. Simulate crash after creating `data/new_db` (with `.omnikv_dir_sync_pending`
        //    written) and BEFORE syncing `data` or rolling back `new_db`.
        let new_db = parent_dir.join("new_db");
        let created =
            create_dir_all_collecting_sync_dirs(&new_db).expect("create new_db under 0o300 parent");
        assert_eq!(created.len(), 2);
        assert!(
            new_db.join(DIR_SYNC_PENDING_MARKER).exists(),
            "newly created db dir must carry .omnikv_dir_sync_pending before parent sync"
        );

        let manifest = new_db.join("manifest.json");
        let wal = new_db.join("wal.bin");
        let manifest_str = manifest.to_str().expect("utf8 manifest path");
        let wal_str = wal.to_str().expect("utf8 wal path");
        // Retry sees `new_db` already exists (`must_sync == []`), but MUST still
        // fail closed because `.omnikv_dir_sync_pending` requires `data` to sync.
        let retry_err = OmniKV::open(manifest_str, wal_str)
            .err()
            .expect("retry with unsynced 0o300 parent must fail closed");
        assert!(
            retry_err.to_string().contains("Permission denied")
                || retry_err.to_string().contains("directory fsync"),
            "unexpected retry error: {retry_err}"
        );
        assert!(
            new_db.join(DIR_SYNC_PENDING_MARKER).exists(),
            "failed retry must keep .omnikv_dir_sync_pending intact"
        );

        // 2. Once parent permissions are repaired (`0o700`), retry syncs `data`,
        //    clears `.omnikv_dir_sync_pending`, and opens cleanly.
        std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0o700 parent_dir");
        let db = OmniKV::open(manifest_str, wal_str)
            .expect("open must succeed once parent dir can be synced");
        assert!(
            !new_db.join(DIR_SYNC_PENDING_MARKER).exists(),
            ".omnikv_dir_sync_pending must be removed after durable parent sync"
        );
        drop(db);

        // 3. A pre-existing DB dir inside a `0o711` parent (no pending marker)
        //    must still open cleanly for standard hardened Linux deployments.
        std::fs::set_permissions(&restricted_parent, std::fs::Permissions::from_mode(0o711))
            .expect("chmod 0o711 restricted_parent");
        let pre_manifest = precreated_db.join("manifest.json");
        let pre_wal = precreated_db.join("wal.bin");
        let pre_db = OmniKV::open(
            pre_manifest.to_str().expect("utf8 precreated manifest"),
            pre_wal.to_str().expect("utf8 precreated wal"),
        )
        .expect("pre-existing DB inside 0o711 parent without pending marker must open");
        drop(pre_db);
    }

    #[cfg(unix)]
    #[test]
    fn rollback_created_sync_dirs_preserves_pending_marker_when_parent_cannot_be_synced() {
        use std::os::unix::fs::PermissionsExt;

        struct ModeRestoreGuard(Vec<PathBuf>);
        impl Drop for ModeRestoreGuard {
            fn drop(&mut self) {
                for p in &self.0 {
                    let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700));
                }
            }
        }

        let root = tempfile::tempdir().expect("temp root");
        let parent_dir = root.path().join("data");
        std::fs::create_dir(&parent_dir).expect("create parent");
        let _restore = ModeRestoreGuard(vec![parent_dir.clone()]);

        // 1. Clean rollback under a readable `0o700` parent syncs `parent_dir`,
        //    removes `.omnikv_dir_sync_pending`, and removes the empty directory.
        let clean_child = parent_dir.join("clean_rollback");
        let clean_created =
            create_dir_all_collecting_sync_dirs(&clean_child).expect("create clean_child");
        assert!(clean_child.join(DIR_SYNC_PENDING_MARKER).exists());
        rollback_created_sync_dirs(&clean_created);
        assert!(
            !clean_child.exists(),
            "clean rollback under syncable 0o700 parent must remove created directory"
        );

        // 2. Under an unreadable `0o300` parent, `OmniKV::open` fails parent
        //    fsync and runs `rollback_created_sync_dirs`; rollback MUST NOT
        //    strip `.omnikv_dir_sync_pending` when `parent_dir` cannot be synced.
        std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o300))
            .expect("chmod 0o300 parent_dir");
        if File::open(&parent_dir).is_ok() {
            // Running as root (CAP_DAC_OVERRIDE bypasses 0o300); skip DAC test.
            return;
        }

        let rollback_db = parent_dir.join("rollback_db");
        let manifest = rollback_db.join("manifest.json");
        let wal = rollback_db.join("wal.bin");
        let manifest_str = manifest.to_str().expect("utf8 manifest");
        let wal_str = wal.to_str().expect("utf8 wal");
        assert!(
            OmniKV::open(manifest_str, wal_str).is_err(),
            "initial open under 0o300 parent must fail closed"
        );
        assert!(
            rollback_db.join(DIR_SYNC_PENDING_MARKER).exists(),
            "rollback must preserve .omnikv_dir_sync_pending when parent cannot be fsynced"
        );

        // Retry while parent is still 0o300 must continue failing closed.
        assert!(
            OmniKV::open(manifest_str, wal_str).is_err(),
            "retry while 0o300 parent remains unsyncable must fail closed"
        );
        assert!(rollback_db.join(DIR_SYNC_PENDING_MARKER).exists());

        // 3. Nested creation `data/nested_a/nested_b`: `nested_b` can roll back
        //    against syncable `nested_a`, while `nested_a` preserves its marker
        //    against unsyncable `data`, so retrying `nested_b` still fails closed.
        let nested_a = parent_dir.join("nested_a");
        let nested_b = nested_a.join("nested_b");
        let nested_manifest = nested_b.join("manifest.json");
        let nested_wal = nested_b.join("wal.bin");
        assert!(
            OmniKV::open(
                nested_manifest.to_str().expect("utf8 nested manifest"),
                nested_wal.to_str().expect("utf8 nested wal"),
            )
            .is_err()
        );
        assert!(
            !nested_b.exists(),
            "inner dir under syncable nested_a rolls back cleanly"
        );
        assert!(
            nested_a.join(DIR_SYNC_PENDING_MARKER).exists(),
            "outer dir under unsyncable 0o300 parent must keep .omnikv_dir_sync_pending"
        );
        assert!(
            OmniKV::open(
                nested_manifest.to_str().expect("utf8 nested manifest"),
                nested_wal.to_str().expect("utf8 nested wal"),
            )
            .is_err(),
            "retry of nested dir must still fail closed due to ancestor marker"
        );

        // 3b. Even if a directory somehow lacked `.omnikv_dir_sync_pending`,
        //     `rollback_created_sync_dirs` must refuse to `rmdir` it without
        //     first durably syncing `parent_dir`.
        let markerless = parent_dir.join("markerless_rollback");
        std::fs::create_dir(&markerless).expect("create markerless dir under 0o300");
        rollback_created_sync_dirs(&[parent_dir.clone(), markerless.clone()]);
        assert!(
            markerless.exists(),
            "rollback must not rmdir an unsynced directory when parent cannot be fsynced"
        );

        // 4. Repairing `parent_dir` to `0o700` allows open to sync `parent_dir`
        //    and clear `.omnikv_dir_sync_pending`.
        std::fs::set_permissions(&parent_dir, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0o700 parent_dir");
        let db = OmniKV::open(manifest_str, wal_str)
            .expect("open must succeed once parent dir is readable/syncable");
        assert!(!rollback_db.join(DIR_SYNC_PENDING_MARKER).exists());
        drop(db);
    }

    #[test]
    fn exhausted_u64_max_snapshot_and_consistent_guard_agree_and_preserve_legacy_next_seq() {
        // Case A: Legacy fixture with a valid persisted SSTable record at `seq = u64::MAX`
        // and `read_seq_floor = u64::MAX`. Both `snapshot()` and `consistent_snapshot_guard()`
        // must agree on `u64::MAX`, and `find()` / `scan()` / conflict checks must see it.
        let dir_a = tempfile::tempdir().expect("dir_a");
        let manifest_a = dir_a.path().join("manifest.json");
        let wal_a = dir_a.path().join("wal.bin");
        let m_a = manifest_a.to_str().expect("utf8 m_a");
        let w_a = wal_a.to_str().expect("utf8 w_a");
        {
            let init = OmniKV::open(m_a, w_a).expect("init db_a");
            let val = b"val_at_u64_max";
            let off = init.append_to_heap(val).expect("append heap val");
            let crc = crc32fast::hash(val);
            let len = (val.len() as u64) | UNCOMPRESSED_FLAG;
            let l0_path = dir_a.path().join("l0_exhausted.sst");
            let l0_file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .read(true)
                .open(&l0_path)
                .expect("create l0_exhausted.sst");
            let mut writer = SSTableWriter::new(&l0_file);
            writer
                .append(&OmniRecord::new(
                    u64::MAX,
                    b"k_max".to_vec(),
                    off,
                    len,
                    crc,
                    0,
                ))
                .expect("append u64::MAX record");
            writer.finish().expect("finish l0_exhausted.sst");
            let mut manifest = Manifest::load(m_a).expect("load manifest_a");
            manifest.sstables = vec![l0_path.to_str().expect("utf8 l0").to_string()];
            manifest.max_seq = u64::MAX;
            manifest.read_seq_floor = u64::MAX;
            manifest.save(m_a).expect("save manifest_a");
        }
        let db_a = OmniKV::open(m_a, w_a).expect("reopen exhausted u64::MAX db");
        assert!(db_a.is_write_fenced());
        let snap_a = db_a.snapshot();
        let guard_a = db_a
            .consistent_snapshot_guard()
            .expect("consistent_snapshot_guard at u64::MAX");
        assert_eq!(snap_a, u64::MAX);
        assert_eq!(guard_a.sequence(), u64::MAX);
        assert_eq!(db_a.min_active_snapshot(), u64::MAX);
        assert_eq!(
            db_a.find("k_max", guard_a.sequence()).expect("find k_max"),
            Some("val_at_u64_max".to_string())
        );
        assert_eq!(
            db_a.scan("k_", "k_z", guard_a.sequence())
                .expect("scan k_max"),
            vec![("k_max".to_string(), "val_at_u64_max".to_string())]
        );
        assert!(
            db_a.has_key_in_range_after_seq("k_", "k_z", u64::MAX - 1)
                .expect("range check after u64::MAX - 1")
        );
        assert!(db_a.has_any_key_after_seq(&["k_max".to_string()], u64::MAX - 1));
        db_a.unregister_snapshot(snap_a);
        drop(guard_a);

        // Case B: Legacy pre-PR-172 fixture where `manifest.max_seq == u64::MAX`
        // (next-to-allocate) while the observed committed record is `u64::MAX - 1`.
        let dir_b = tempfile::tempdir().expect("dir_b");
        let manifest_b = dir_b.path().join("manifest.json");
        let wal_b = dir_b.path().join("wal.bin");
        let m_b = manifest_b.to_str().expect("utf8 m_b");
        let w_b = wal_b.to_str().expect("utf8 w_b");
        {
            let init = OmniKV::open(m_b, w_b).expect("init db_b");
            let val = b"val_at_u64_max_minus_1";
            let off = init.append_to_heap(val).expect("append heap val");
            let crc = crc32fast::hash(val);
            let len = (val.len() as u64) | UNCOMPRESSED_FLAG;
            let l0_path = dir_b.path().join("l0_legacy_next.sst");
            let l0_file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .read(true)
                .open(&l0_path)
                .expect("create l0_legacy_next.sst");
            let mut writer = SSTableWriter::new(&l0_file);
            writer
                .append(&OmniRecord::new(
                    u64::MAX - 1,
                    b"k_prev".to_vec(),
                    off,
                    len,
                    crc,
                    0,
                ))
                .expect("append u64::MAX - 1 record");
            writer.finish().expect("finish l0_legacy_next.sst");
            let mut manifest = Manifest::load(m_b).expect("load manifest_b");
            manifest.sstables = vec![l0_path.to_str().expect("utf8 l0").to_string()];
            manifest.max_seq = u64::MAX;
            manifest.save(m_b).expect("save manifest_b");
        }
        let db_b = OmniKV::open(m_b, w_b).expect("reopen legacy next-seq u64::MAX db");
        assert!(!db_b.is_write_fenced());
        let snap_b = db_b.snapshot();
        let guard_b = db_b
            .consistent_snapshot_guard()
            .expect("consistent_snapshot_guard at u64::MAX - 1");
        assert_eq!(snap_b, u64::MAX - 1);
        assert_eq!(guard_b.sequence(), u64::MAX - 1);
        assert_eq!(
            db_b.find("k_prev", guard_b.sequence())
                .expect("find k_prev"),
            Some("val_at_u64_max_minus_1".to_string())
        );
        assert_eq!(
            db_b.scan("k_", "k_z", guard_b.sequence())
                .expect("scan k_prev"),
            vec![("k_prev".to_string(), "val_at_u64_max_minus_1".to_string())]
        );
        db_b.unregister_snapshot(snap_b);
        drop(guard_b);
    }

    #[test]
    fn write_batch_lazy_index_handles_mixed_updates_duplicates_and_external_mutations() {
        // 1. Write-only and delete-only batches must NOT activate index maps.
        let mut wo = WriteBatch::new();
        for i in 0..100 {
            wo.set(&format!("w:{i}"), "v".into()).expect("set");
        }
        assert!(!wo.write_index.active && !wo.delete_index.active);

        let mut do_batch = WriteBatch::new();
        for i in 0..100 {
            do_batch.delete(&format!("d:{i}")).expect("delete");
        }
        assert!(!do_batch.write_index.active && !do_batch.delete_index.active);

        // 2. Large mixed UPDATE workload (5,000 deletes + 5,000 sets) stays O(1) per op.
        let mut mixed = WriteBatch::new();
        for i in 0..5_000 {
            mixed.delete(&format!("old_idx:{i}")).expect("del old idx");
            mixed
                .set(&format!("new_idx:{i}"), format!("row:{i}"))
                .expect("set new idx");
        }
        assert_eq!(mixed.op_count(), 10_000);
        // Replacing a staged delete on a full 10,000-op batch must succeed (net delta = 0).
        mixed
            .set("old_idx:42", "resurrected".into())
            .expect("replace staged delete at MAX_OPS");
        assert_eq!(mixed.op_count(), 10_000);
        assert!(
            !mixed
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == b"old_idx:42")
        );

        // 3. Duplicate writes preserve relative order while distinct keys still
        //    use O(1) swap_remove, duplicate deletes clear cleanly, and
        //    retain_writes() invalidates the index cleanly.
        let mut dup = WriteBatch::new();
        dup.set("dup", "v1".into()).expect("set dup1");
        dup.set("dup", "v2".into()).expect("set dup2");
        for i in 0..100 {
            dup.set(&format!("k:{i}"), "v".into()).expect("set k");
        }
        dup.delete("ddup").expect("del ddup1");
        dup.delete("ddup").expect("del ddup2");
        dup.set("ddup", "revived".into()).expect("revive ddup");
        assert!(
            !dup.deletes().iter().any(|k| k.as_slice() == b"ddup"),
            "all duplicate delete entries for ddup must be cleared on set"
        );
        for i in 0..100 {
            dup.delete(&format!("k:{i}")).expect("del k");
        }
        let dup_vals: Vec<&str> = dup
            .writes()
            .iter()
            .filter(|(k, _, _)| k.as_slice() == b"dup")
            .map(|(_, v, _)| v.as_str())
            .collect();
        assert_eq!(dup_vals, vec!["v1", "v2"]);

        dup.retain_writes(|k| k != b"dup");
        dup.set("ext", "ok".into()).expect("set ext");
        dup.delete("ext").expect("del ext after retain_writes");
        assert_eq!(dup.writes().len(), 1); // "ddup" remains
        assert_eq!(dup.writes()[0].0, b"ddup");
    }
}
