use crate::OmniKV;
use crate::WriteBatch;
use crate::raft_impl::SnapshotData;
use crate::raft_impl::{OmniNode, TypeConfig};
use crate::transaction::SsiCommitRecord;
use openraft::{
    AnyError, Entry, EntryPayload, LogId, OptionalSend, RaftTypeConfig, SnapshotMeta, StorageError,
    StorageIOError, StoredMembership, Vote,
    storage::{LogState, RaftLogReader, RaftSnapshotBuilder, RaftStorage, Snapshot},
};
use serde::{Deserialize, Serialize};
use std::fmt::Debug;
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub(crate) const RAFT_LOG_PREFIX: &str = "__sys__/raft/log/";
const RAFT_META_KEY: &str = "__sys__/raft/meta";
const PROTOCOL_KEY: &str = "__sys__/raft/guarded-protocol";
const LEGACY_OLD_SNAPSHOT_DIR: &str = "old_snapshot";
const OLD_SNAPSHOT_DIR_PREFIX: &str = "old_snapshot_";
const INSTALL_COMPLETE_MARKER: &str = ".install_complete";
const ROLLBACK_FAILED_MARKER: &str = ".rollback_failed";
static NEXT_SNAPSHOT_ROLLBACK_SEQ: AtomicU64 = AtomicU64::new(1);
const SNAPSHOT_V3: u32 = 3;
// V3 readers ignore unknown fields, so a protocol record requires a new version.
const SNAPSHOT_V4: u32 = 4;
// V5 and V6 require an absolute expiry on every row. V4 and V6 require a protocol record.
const SNAPSHOT_V5: u32 = 5;
const SNAPSHOT_V6: u32 = 6;
// V7 and V8 carry the v4 manifest requirement. Both use explicit expiry.
const SNAPSHOT_V7: u32 = 7;
const SNAPSHOT_V8: u32 = 8;

#[derive(Deserialize)]
struct SnapshotHeader {
    version: u32,
}

#[derive(Serialize, Deserialize, Debug)]
struct SnapshotEnvelope<Row = (String, String)> {
    version: u32,
    last_log_id: Option<LogId<u64>>,
    membership: StoredMembership<u64, OmniNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guarded_protocol: Option<GuardedProtocolRecord>,
    /// Max storage sequence represented by this snapshot.
    /// Critical: global_seq must be set >= this after install to preserve MVCC ordering.
    max_seq: u64,
    entries: Vec<Row>,
    /// Required for conflict detection after a follower installs the snapshot.
    ssi_history: Vec<SsiHistoryEntry>,
    /// SSI eviction floor carried with the snapshot history.
    ssi_eviction_floor: u64,
}

impl SnapshotEnvelope<(String, String, u64)> {
    fn encode(self) -> serde_json::Result<Vec<u8>> {
        if matches!(self.version, SNAPSHOT_V3 | SNAPSHOT_V4) {
            serde_json::to_vec(&self.map_entries(|(key, value, _)| (key, value)))
        } else {
            serde_json::to_vec(&self)
        }
    }
}

impl<Row> SnapshotEnvelope<Row> {
    fn map_entries<T>(self, convert: impl FnMut(Row) -> T) -> SnapshotEnvelope<T> {
        SnapshotEnvelope {
            version: self.version,
            last_log_id: self.last_log_id,
            membership: self.membership,
            guarded_protocol: self.guarded_protocol,
            max_seq: self.max_seq,
            entries: self.entries.into_iter().map(convert).collect(),
            ssi_history: self.ssi_history,
            ssi_eviction_floor: self.ssi_eviction_floor,
        }
    }
}

/// One committed transaction in a snapshot envelope: the SSI record plus
/// the marker it was recorded at in the sender's sequence space. The
/// marker is per-node, but the sender's markers are ≤ `max_seq` and the
/// installer bumps its own counter past `max_seq`, so the carried values
/// stay ordered correctly below everything the node writes afterwards.
#[derive(Serialize, Deserialize, Debug, Clone)]
struct SsiHistoryEntry {
    txn_id: u64,
    commit_seq: u64,
    record: crate::transaction::SsiCommitRecord,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
struct RaftStateMeta {
    vote: Option<Vote<u64>>,
    last_log_id: Option<LogId<u64>>,
    last_purged_log_id: Option<LogId<u64>>,
    last_applied: Option<LogId<u64>>,
    membership: StoredMembership<u64, OmniNode>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    protocol_log_checked: bool,
}

/// Guarded write support observed when the leader probed this membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuardedProtocolRecord {
    pub version: u16,
    pub membership_log_id: LogId<u64>,
    pub recorded_at: LogId<u64>,
}

impl GuardedProtocolRecord {
    fn valid_for(
        &self,
        config: &StoredMembership<u64, OmniNode>,
        applied: Option<LogId<u64>>,
    ) -> bool {
        self.version == 1
            && config.log_id() == &Some(self.membership_log_id)
            && config.membership().get_joint_config().len() == 1
            && config
                .membership()
                .voter_ids()
                .any(|v| v == self.recorded_at.leader_id.node_id)
            && self.membership_log_id.index < self.recorded_at.index
            && self.membership_log_id.leader_id <= self.recorded_at.leader_id
            && applied.is_some_and(|last| {
                last == self.recorded_at
                    || (last.index > self.recorded_at.index
                        && last.leader_id >= self.recorded_at.leader_id)
            })
    }
}

impl OmniKV {
    pub(crate) fn has_raft_records(&self) -> Result<bool, crate::OmniError> {
        Ok(!self
            .scan_prefix_limit("__sys__/raft/", u64::MAX, 1)?
            .is_empty())
    }

    pub(crate) fn protect_existing_raft_protocol(
        &self,
        max_log_seq: Option<u64>,
    ) -> Result<(), crate::OmniError> {
        if self.load_roots().manifest.format_version >= crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL
        {
            // A previous process may have stopped between rename and directory sync.
            return crate::storage::core::sync_parent_dir(std::path::Path::new(
                &self.manifest_path,
            ));
        }
        if self
            .find_latest_internal(PROTOCOL_KEY)?
            .is_some_and(|value| value != "null")
        {
            return self.require_raft_protocol_manifest();
        }
        let Some(max_log_seq) = max_log_seq else {
            return Ok(());
        };
        // Older writers drop the flag. A crash mid-append can leave newer log
        // chunks behind an older metadata record, even at the same Raft index.
        if let Some((seq, raw)) = self.find_version(RAFT_META_KEY, u64::MAX)?
            && seq > max_log_seq
            && serde_json::from_str::<RaftStateMeta>(&raw)
                .is_ok_and(|meta| meta.protocol_log_checked)
        {
            return Ok(());
        }
        let end = format!("{RAFT_LOG_PREFIX}{:020}", u64::MAX);
        if self.any_latest_in_range(RAFT_LOG_PREFIX, &end, |key, raw| {
            parse_canonical_raft_log_key(key).is_some() && stored_protocol_entry(raw)
        })? {
            return self.require_raft_protocol_manifest();
        }
        Ok(())
    }

    /// Return the local observation, which can lag the leader or be absent after an upgrade.
    pub fn guarded_protocol_record(
        &self,
    ) -> Result<Option<GuardedProtocolRecord>, crate::OmniError> {
        Ok(self.guarded_protocol_state()?.map(|(record, _)| record))
    }

    #[cfg(feature = "raft-guarded-writes")]
    pub(crate) fn guarded_protocol_covers(
        &self,
        membership: &StoredMembership<u64, OmniNode>,
        applied: Option<LogId<u64>>,
    ) -> Result<bool, crate::OmniError> {
        Ok(self.guarded_protocol_state()?.is_some_and(|(_, meta)| {
            &meta.membership == membership
                && meta.last_applied == applied
                && self.load_roots().manifest.format_version
                    >= crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL
        }))
    }

    fn guarded_protocol_state(
        &self,
    ) -> Result<Option<(GuardedProtocolRecord, RaftStateMeta)>, crate::OmniError> {
        use crate::OmniError::IoError;
        // Keep both reads on the same side of apply and snapshot installation.
        let _guard = self
            .transition_guard
            .write()
            .map_err(|_| crate::OmniError::LockPoisoned("transition_guard".into()))?;
        let Some(raw) = self.find_latest_internal(PROTOCOL_KEY)? else {
            return Ok(None);
        };
        let Some(record) = serde_json::from_str::<Option<GuardedProtocolRecord>>(&raw)
            .map_err(|e| IoError(format!("invalid guarded protocol record: {e}")))?
        else {
            return Ok(None);
        };
        let meta = self
            .find_latest_internal(RAFT_META_KEY)?
            .ok_or_else(|| IoError("missing Raft metadata".into()))?;
        let meta: RaftStateMeta = serde_json::from_str(&meta)
            .map_err(|e| IoError(format!("invalid Raft metadata: {e}")))?;
        if !record.valid_for(&meta.membership, meta.last_applied) {
            return Err(IoError(
                "guarded protocol record disagrees with Raft metadata".into(),
            ));
        }
        Ok(Some((record, meta)))
    }
}

#[derive(Default)]
struct PendingConfig {
    membership: Option<StoredMembership<u64, OmniNode>>,
    protocol: Option<GuardedProtocolRecord>,
}

/// OmniKV-backed Raft storage.
#[derive(Clone)]
pub struct OmniRaftStorage {
    db: Arc<OmniKV>,
    meta: Arc<Mutex<RaftStateMeta>>,
    current_snapshot: Arc<arc_swap::ArcSwapOption<Snapshot<TypeConfig>>>,
}

impl OmniRaftStorage {
    pub fn new(db: Arc<OmniKV>) -> Self {
        let meta = Self::read_meta(&db);
        Self {
            db,
            meta: Arc::new(Mutex::new(meta)),
            current_snapshot: Arc::new(arc_swap::ArcSwapOption::empty()),
        }
    }

    /// Persist ownership before the first vote without initializing membership.
    pub(crate) fn claim_raft_store(&self) -> Result<(), Box<StorageError<u64>>> {
        if self.db.has_raft_records().map_err(storage_read_err)? {
            return Ok(());
        }
        let mut batch = WriteBatch::new();
        batch
            .set("__sys__/raft/managed", "1".into())
            .map_err(storage_write_err)?;
        self.db
            .commit_batch_local(&batch)
            .map_err(storage_write_err)?;
        Ok(())
    }

    fn read_meta(db: &OmniKV) -> RaftStateMeta {
        if let Ok(Some(val)) = db.find_latest_internal(RAFT_META_KEY)
            && let Ok(meta) = serde_json::from_str(&val)
        {
            return meta;
        }
        RaftStateMeta::default()
    }

    fn encode_meta(&self, meta: &mut RaftStateMeta) -> serde_json::Result<String> {
        meta.protocol_log_checked = self.db.load_roots().manifest.format_version
            < crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL;
        serde_json::to_string(meta)
    }

    fn save_meta(&self, meta: &mut RaftStateMeta, batch: &mut WriteBatch) {
        let json = self
            .encode_meta(meta)
            .expect("RaftStateMeta serialization should not fail for supported fields");
        batch
            .set(RAFT_META_KEY, json)
            .expect("internal Raft metadata key must be valid");
    }

    // ═══════════════════════════════════════════════════════════════════════
    // Synchronous test-facing helpers
    //
    // These methods provide a simple synchronous API for integration tests
    // to exercise Raft log replication, state machine application, vote
    // persistence, and log compaction without needing the full async
    // OpenRaft runtime.
    // ═══════════════════════════════════════════════════════════════════════

    /// Append (or overwrite) a log entry at the given index.
    pub fn append_log(&self, index: u64, entry: &str) -> Result<(), crate::OmniError> {
        if stored_protocol_entry(entry) {
            self.db.require_raft_protocol_manifest()?;
        }
        let key = format!("{}{:020}", RAFT_LOG_PREFIX, index);
        let mut batch = WriteBatch::new();
        batch.set(&key, entry.to_string())?;
        self.db.commit_batch_local(&batch)?;
        Ok(())
    }

    /// Read the log entry at the given index. Returns `None` if absent.
    pub fn read_log(&self, index: u64) -> Option<String> {
        let key = format!("{}{:020}", RAFT_LOG_PREFIX, index);
        self.db.find_latest_internal(&key).ok().flatten()
    }

    /// Apply a `SET key value` command from the Raft log to the underlying
    /// storage engine (state machine).
    pub fn apply_write(&self, entry: &str) -> Result<(), crate::OmniError> {
        if entry.starts_with("SET ") {
            let parts: Vec<&str> = entry.splitn(3, ' ').collect();
            if parts.len() == 3 {
                let mut batch = WriteBatch::new();
                batch.set(parts[1], parts[2].to_string())?;
                self.db.commit_batch_local(&batch)?;
            }
        }
        Ok(())
    }

    /// Record the given index as the last applied log index.
    pub fn mark_applied(&self, index: u64) -> Result<(), crate::OmniError> {
        let mut batch = WriteBatch::new();
        let next_meta = {
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            let mut next = meta.clone();
            // For the test helper, the exact leader_id is not critical — only the index matters.
            let leader_id = next
                .last_applied
                .map(|existing| existing.leader_id)
                .unwrap_or_else(|| openraft::CommittedLeaderId::new(0, 0));
            next.last_applied = Some(LogId::new(leader_id, index));
            self.save_meta(&mut next, &mut batch);
            next
        };
        // The meta guard is dropped BEFORE the commit: commit_batch_local
        // takes the transition lock, and holding meta across it would
        // invert the lock order against build_snapshot/install_snapshot
        // (transition -> meta) and deadlock.
        self.db.commit_batch_local(&batch)?;
        *self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
        Ok(())
    }

    /// Returns the index of the last applied log entry, or 0 if none.
    pub fn last_applied_index(&self) -> u64 {
        let meta = self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant");
        meta.last_applied.map(|id| id.index).unwrap_or(0)
    }

    /// Delete log entries in the half-open range `[start, end)`.
    pub fn delete_log_range(&self, start: u64, end: u64) -> Result<(), crate::OmniError> {
        let mut batch = WriteBatch::new();
        for idx in start..end {
            let key = format!("{}{:020}", RAFT_LOG_PREFIX, idx);
            batch.delete(&key)?;
        }
        self.db.commit_batch_local(&batch)?;
        Ok(())
    }

    /// Persist a vote (as a JSON string) for crash recovery.
    pub fn save_vote(&self, vote_json: &str) -> Result<(), crate::OmniError> {
        let key = format!("{}vote", RAFT_LOG_PREFIX);
        let mut batch = WriteBatch::new();
        batch.set(&key, vote_json.to_string())?;
        self.db.commit_batch_local(&batch)?;
        Ok(())
    }

    /// Read the persisted vote JSON string.
    pub fn read_vote(&self) -> Option<String> {
        let key = format!("{}vote", RAFT_LOG_PREFIX);
        self.db.find_latest_internal(&key).ok().flatten()
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage/network traits declare async fns; the storage and network adapters are synchronous internally and async is required by the trait signatures."
)]
impl RaftLogReader<TypeConfig> for OmniRaftStorage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<u64>> {
        let mut entries = Vec::new();
        let start = match range.start_bound() {
            std::ops::Bound::Included(&s) => s,
            std::ops::Bound::Excluded(&s) => s + 1,
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(&e) => e + 1,
            std::ops::Bound::Excluded(&e) => e,
            std::ops::Bound::Unbounded => u64::MAX,
        };

        for idx in start..end {
            let key = format!("{}{:020}", RAFT_LOG_PREFIX, idx);
            match self.db.find_latest_internal(&key) {
                Ok(Some(val)) => {
                    let entry = serde_json::from_str::<Entry<TypeConfig>>(&val).map_err(|e| {
                        storage_read_err(format!("corrupt raft log at index {idx}: {e}"))
                    })?;
                    entries.push(entry);
                }
                Ok(None) => break,
                Err(e) => {
                    return Err(storage_read_err(format!(
                        "failed to read raft log at index {idx}: {e}"
                    )));
                }
            }
        }
        Ok(entries)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage/network traits declare async fns; the storage and network adapters are synchronous internally and async is required by the trait signatures."
)]
impl RaftSnapshotBuilder<TypeConfig> for OmniRaftStorage {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u64>> {
        // The history, the sequence counter, and the data entries are read as
        // ONE atomic group under the EXCLUSIVE transition lock. An apply
        // publishes a commit's DATA and its history record as a pair (the
        // apply path holds the SHARED lock across both — see flush_staged),
        // so the exclusive lock here waits for any in-flight apply to finish
        // publishing both, and blocks new applies from publishing either,
        // while these reads happen. Without that, an apply landing between
        // the reads could put data in the scanned entries but its record in
        // the history sample — or the reverse — and the snapshot would carry
        // a data/history pair that never existed together. This is the same
        // lock install_snapshot already holds for its whole rebuild, so
        // snapshot capture pays the same writer-freeze cost install already
        // does, and only when one is actually built.
        let _exclusive = self
            .db
            .transition_guard
            .write()
            .map_err(|_| StorageError::IO {
                source: StorageIOError::new(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    AnyError::error("transition_guard poisoned"),
                ),
            })?;

        // Read the committed history BEFORE the sequence counter. A record's
        // commit_seq is always ≤ the counter at the moment it was pushed, so
        // sampling history first and max_seq afterwards guarantees every
        // carried marker is ≤ max_seq — the invariant the installer relies
        // on when it bumps its own counter past max_seq to keep the carried
        // records ordered below its own future commits.
        let ssi_history: Vec<SsiHistoryEntry> = self
            .db
            .ssi_history()
            .snapshot_entries()
            .into_iter()
            .map(|(txn_id, commit_seq, record)| SsiHistoryEntry {
                txn_id,
                commit_seq,
                record,
            })
            .collect();
        let ssi_eviction_floor = self.db.ssi_history().eviction_floor();

        let mut entries = Vec::new();
        let (snap_meta, max_seq) = {
            let m = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            if m.last_applied.is_none() {
                return Err(StorageError::IO {
                    source: StorageIOError::new(
                        openraft::ErrorSubject::Store,
                        openraft::ErrorVerb::Write,
                        AnyError::error("Cannot snapshot empty state machine"),
                    ),
                });
            }
            let la = m.last_applied.ok_or_else(|| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::StateMachine,
                    openraft::ErrorVerb::Read,
                    std::io::Error::other("last_applied is None during snapshot"),
                )
            })?;
            let meta = SnapshotMeta {
                last_log_id: m.last_applied,
                last_membership: m.membership.clone(),
                snapshot_id: format!("{}-{}", la.leader_id, la.index),
            };
            (meta, self.db.get_seq())
        };

        let mut guarded_protocol = None;
        let mut has_expiry = false;
        let mut iter = self
            .db
            .scan_all_latest_internal()
            .map_err(|e| storage_read_err(format!("snapshot storage scan failed: {e}")))?;
        while let Some((k, v, expiry)) = iter
            .try_next_with_expiry()
            .map_err(|e| storage_read_err(format!("snapshot heap read failed: {e}")))?
        {
            if k == PROTOCOL_KEY {
                guarded_protocol = serde_json::from_str::<Option<GuardedProtocolRecord>>(&v)
                    .map_err(|e| {
                        storage_read_err(format!("invalid guarded protocol record: {e}"))
                    })?;
                if guarded_protocol.is_some_and(|record| {
                    !record.valid_for(&snap_meta.last_membership, snap_meta.last_log_id)
                }) {
                    return Err(storage_read_err("inconsistent guarded protocol record"));
                }
            }
            if k.starts_with("__sys__/raft/") {
                continue;
            }
            has_expiry |= expiry != 0;
            entries.push((k, v, expiry));
        }

        let embedded = self.db.load_roots().manifest.format_version
            >= crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES;
        let envelope = SnapshotEnvelope {
            version: match (embedded, has_expiry, guarded_protocol.is_some()) {
                (false, false, false) => SNAPSHOT_V3,
                (false, false, true) => SNAPSHOT_V4,
                (false, true, false) => SNAPSHOT_V5,
                (false, true, true) => SNAPSHOT_V6,
                (true, _, false) => SNAPSHOT_V7,
                (true, _, true) => SNAPSHOT_V8,
            },
            last_log_id: snap_meta.last_log_id,
            membership: snap_meta.last_membership.clone(),
            guarded_protocol,
            max_seq,
            entries,
            ssi_history,
            ssi_eviction_floor,
        };
        let serialized = envelope.encode().map_err(storage_write_err)?;
        let snapshot = Arc::new(Snapshot {
            meta: snap_meta,
            snapshot: Box::new(SnapshotData::new(serialized)),
        });
        self.current_snapshot.store(Some(Arc::clone(&snapshot)));
        drop(_exclusive);
        Ok((*snapshot).clone())
    }
}

fn storage_write_err(e: impl std::fmt::Display) -> openraft::StorageError<u64> {
    openraft::StorageError::from_io_error(
        openraft::ErrorSubject::Store,
        openraft::ErrorVerb::Write,
        std::io::Error::other(e.to_string()),
    )
}

fn protocol_entry(entry: &Entry<TypeConfig>) -> bool {
    matches!(&entry.payload, EntryPayload::Normal(data) if data.starts_with(crate::raft_command::PROTOCOL_V1))
}

fn stored_protocol_entry(raw: &str) -> bool {
    use crate::raft_command::PROTOCOL_V1;

    if raw.starts_with(PROTOCOL_V1) {
        return true;
    }
    if !raw.contains('\\') && !raw.contains(PROTOCOL_V1) {
        return false;
    }
    serde_json::from_str::<Entry<TypeConfig>>(raw).is_ok_and(|e| protocol_entry(&e))
}

fn parse_canonical_raft_log_key(key: &str) -> Option<u64> {
    let rest = key.strip_prefix(RAFT_LOG_PREFIX)?;
    if rest.len() != 20 || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse::<u64>().ok()
}

fn storage_read_err(e: impl std::fmt::Display) -> openraft::StorageError<u64> {
    openraft::StorageError::from_io_error(
        openraft::ErrorSubject::Store,
        openraft::ErrorVerb::Read,
        std::io::Error::other(e.to_string()),
    )
}

/// Returns `true` if resolving `raw_dir` (including relative paths, `..`
/// traversals, and multi-hop symlinks) steps through any child entry strictly
/// inside `canonical_data_dir`.
///
/// Snapshot promotion moves every direct child of `canonical_data_dir` (other
/// than `LOCK` and staging/rollback directories) into `old_dir`; any configured
/// manifest/WAL directory path that traverses a child inside
/// `canonical_data_dir` (e.g. `/db/alias`, relative `alias`, `sub/..`, or
/// `/outside/link -> /db/alias -> /db`) would be invalidated mid-promotion or
/// mid-rollback, whereas clean external symlinks (`/outside/link -> /db`) or
/// `.` inside `/db` remain valid.
fn depends_on_entry_inside_data_dir(
    raw_dir: &std::path::Path,
    canonical_data_dir: &std::path::Path,
) -> std::io::Result<bool> {
    use std::collections::VecDeque;
    use std::ffi::OsString;
    use std::path::{Component, PathBuf};

    enum OwnedComponent {
        Prefix(OsString),
        RootDir,
        CurDir,
        ParentDir,
        Normal(OsString),
    }

    fn to_owned_components(path: &std::path::Path) -> Vec<OwnedComponent> {
        path.components()
            .map(|c| match c {
                Component::Prefix(p) => OwnedComponent::Prefix(p.as_os_str().to_os_string()),
                Component::RootDir => OwnedComponent::RootDir,
                Component::CurDir => OwnedComponent::CurDir,
                Component::ParentDir => OwnedComponent::ParentDir,
                Component::Normal(n) => OwnedComponent::Normal(n.to_os_string()),
            })
            .collect()
    }

    let mut cur = if raw_dir.is_absolute() {
        PathBuf::new()
    } else {
        let cwd = std::env::current_dir()?;
        let canonical_cwd = std::fs::canonicalize(&cwd)?;
        if canonical_cwd != canonical_data_dir && canonical_cwd.starts_with(canonical_data_dir) {
            return Ok(true);
        }
        cwd
    };
    let mut pending: VecDeque<OwnedComponent> = to_owned_components(raw_dir).into();
    let mut symlink_hops = 0usize;

    while let Some(comp) = pending.pop_front() {
        match comp {
            OwnedComponent::Prefix(prefix) => cur.push(prefix),
            OwnedComponent::RootDir => cur.push(std::path::MAIN_SEPARATOR.to_string()),
            OwnedComponent::CurDir => {}
            OwnedComponent::ParentDir => {
                if !cur.as_os_str().is_empty()
                    && let Ok(canonical_cur) = std::fs::canonicalize(&cur)
                    && canonical_cur != canonical_data_dir
                    && canonical_cur.starts_with(canonical_data_dir)
                {
                    return Ok(true);
                }
                cur.push("..");
            }
            OwnedComponent::Normal(part) => {
                if !cur.as_os_str().is_empty()
                    && std::fs::canonicalize(&cur).ok().as_deref() == Some(canonical_data_dir)
                {
                    return Ok(true);
                }
                let next = cur.join(&part);
                let meta = std::fs::symlink_metadata(&next)?;
                if meta.file_type().is_symlink() {
                    symlink_hops += 1;
                    if symlink_hops > 40 {
                        return Err(std::io::Error::other(
                            "too many levels of symbolic links while checking snapshot path",
                        ));
                    }
                    let target = std::fs::read_link(&next)?;
                    if target.is_absolute() {
                        cur.clear();
                    }
                    for target_comp in to_owned_components(&target).into_iter().rev() {
                        pending.push_front(target_comp);
                    }
                } else {
                    cur = next;
                }
            }
        }
    }

    Ok(false)
}

/// Flush directory metadata so renames and unlinks inside `dir` survive power
/// loss.
///
/// Platform durability boundary: directory `fsync` is enforced on Unix/POSIX
/// targets. On Windows, calling `FlushFileBuffers` on a directory handle
/// requires write access that NTFS denies to standard unprivileged processes,
/// so this function is an explicit no-op on non-Unix targets; snapshot
/// directory-rename crash durability guarantees are Unix/POSIX-only.
fn sync_dir(dir: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

fn has_valid_complete_marker(dir: &std::path::Path) -> bool {
    std::fs::read(dir.join(INSTALL_COMPLETE_MARKER))
        .ok()
        .as_deref()
        .is_some_and(|b| b == b"ok" || b == b"rolled_back")
}

fn write_durable_marker(path: &std::path::Path, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| std::io::Error::other("invalid marker path"))?;
    let tmp_path = path.with_file_name(format!("{file_name}.tmp"));
    let result = (|| {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(contents)?;
        file.sync_all()?;
        drop(file);
        crate::failpoints::maybe_fail("snapshot::write_install_complete_after_create")?;
        std::fs::rename(&tmp_path, path)?;
        if let Some(parent) = path.parent()
            && let Err(err) = sync_dir(parent)
        {
            let _ = std::fs::remove_file(path);
            return Err(err);
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

fn is_empty_dir(path: &std::path::Path) -> std::io::Result<bool> {
    Ok(std::fs::read_dir(path)?.next().is_none())
}

fn retire_completed_rollback_dir(dir: &std::path::Path) -> std::io::Result<()> {
    let marker_path = dir.join(INSTALL_COMPLETE_MARKER);
    if !has_valid_complete_marker(dir) || dir.join(ROLLBACK_FAILED_MARKER).exists() {
        return Err(std::io::Error::other(
            "cannot retire rollback directory without a clean install-complete marker",
        ));
    }
    // Remove every non-marker entry first; if any deletion fails (e.g., an open
    // Windows handle), `.install_complete` stays intact so a later attempt can
    // finish retiring the directory instead of mistaking it for an unresolved rollback.
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() == INSTALL_COMPLETE_MARKER {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    // Barrier: persist backup entry removals before removing `.install_complete`
    // so a power loss cannot leave non-marker backup files without the marker.
    sync_dir(dir)?;
    std::fs::remove_file(&marker_path)?;
    std::fs::remove_dir(dir)?;
    if let Some(parent) = dir.parent() {
        let _ = sync_dir(parent);
    }
    Ok(())
}

/// Commits `batch` locally, in [`WriteBatch::MAX_OPS`]-sized chunks if
/// it exceeds the op cap. The raft storage paths are the only callers
/// that can legitimately exceed one client batch: a follower catch-up
/// appends many log entries in one call, a purge deletes one key per
/// purged index, and a snapshot install replays the whole captured
/// dataset. Committing the whole thing as ONE batch would trip
/// `BatchTooLarge` there and stall replication; the chunk boundaries are
/// invisible to the engine because every op is idempotent (same-key ops
/// re-apply in log order) and each chunk gets its own monotonically
/// increasing storage seq.
fn commit_chunked(db: &OmniKV, batch: &mut WriteBatch) -> Result<(), crate::OmniError> {
    if batch.op_count() <= WriteBatch::MAX_OPS {
        db.commit_batch_local(batch).map(|_| ())?;
        return Ok(());
    }
    // Drain in chunks: buffered_writes and buffered_deletes are each
    // <= MAX_OPS-safe in the original only if the TOTAL was; draining
    // one op at a time into a fresh capped batch preserves order.
    let mut chunk = WriteBatch::new();
    for (key, value, expiry) in std::mem::take(&mut batch.buffered_writes) {
        if chunk.op_count() >= WriteBatch::MAX_OPS {
            db.commit_batch_local(&chunk).map(|_| ())?;
            chunk.clear();
        }
        // Absolute expiry: the entry already carries it.
        chunk.set_with_expiry(&String::from_utf8_lossy(&key), value, expiry)?;
    }
    for key in std::mem::take(&mut batch.buffered_deletes) {
        if chunk.op_count() >= WriteBatch::MAX_OPS {
            db.commit_batch_local(&chunk).map(|_| ())?;
            chunk.clear();
        }
        chunk.delete(&String::from_utf8_lossy(&key))?;
    }
    if !chunk.is_empty() {
        db.commit_batch_local(&chunk).map(|_| ())?;
    }
    Ok(())
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage/network traits declare async fns; the storage and network adapters are synchronous internally and async is required by the trait signatures."
)]
impl RaftStorage<TypeConfig> for OmniRaftStorage {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let mut batch = WriteBatch::new();
        let next_meta = {
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            let mut next = meta.clone();
            next.vote = Some(*vote);
            self.save_meta(&mut next, &mut batch);
            next
        };
        self.db
            .commit_batch_local(&batch)
            .map_err(|e| StorageError::IO {
                source: StorageIOError::new(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    AnyError::error(e.to_string()),
                ),
            })?;
        *self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let meta = self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant");
        Ok(meta.vote)
    }

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<u64>> {
        let meta = self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant");
        Ok(LogState {
            last_purged_log_id: meta.last_purged_log_id,
            last_log_id: meta.last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn append_to_log<I>(&mut self, entries: I) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
    {
        let mut batch = WriteBatch::new();
        let mut last_log_id = None;
        for entry in entries {
            if protocol_entry(&entry) {
                self.db
                    .require_raft_protocol_manifest()
                    .map_err(storage_write_err)?;
            }
            let key = format!("{}{:020}", RAFT_LOG_PREFIX, entry.log_id.index);
            let val = serde_json::to_string(&entry).map_err(|e| storage_write_err(&e))?;
            batch.set(&key, val).map_err(|e| storage_write_err(&e))?;
            // A follower catch-up can append more entries in one call
            // than one batch holds; flush chunks as we go.
            if batch.op_count() >= WriteBatch::MAX_OPS {
                self.db
                    .commit_batch_local(&batch)
                    .map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            openraft::ErrorSubject::Store,
                            openraft::ErrorVerb::Write,
                            AnyError::error(e.to_string()),
                        ),
                    })?;
                batch.clear();
            }
            last_log_id = Some(entry.log_id);
        }

        let next_meta = if last_log_id.is_some() {
            // Scoped: the guard must be released before commit_chunked
            // takes the transition lock (lock order is transition -> meta).
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            let mut next = meta.clone();
            next.last_log_id = last_log_id;
            self.save_meta(&mut next, &mut batch);
            Some(next)
        } else {
            None
        };

        // Tail chunk (never larger than MAX_OPS thanks to the flushes
        // above; commit_chunked is belt-and-braces for the meta op).
        commit_chunked(&self.db, &mut batch).map_err(|e| StorageError::IO {
            source: StorageIOError::new(
                openraft::ErrorSubject::Store,
                openraft::ErrorVerb::Write,
                AnyError::error(e.to_string()),
            ),
        })?;
        if let Some(next_meta) = next_meta {
            *self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
        }
        Ok(())
    }

    async fn delete_conflict_logs_since(
        &mut self,
        log_id: LogId<u64>,
    ) -> Result<(), StorageError<u64>> {
        let first_key = format!("{}{:020}", RAFT_LOG_PREFIX, log_id.index);
        let first_exists = self
            .db
            .find_latest_internal(&first_key)
            .map_err(|e| StorageError::IO {
                source: StorageIOError::new(
                    openraft::ErrorSubject::Logs,
                    openraft::ErrorVerb::Read,
                    AnyError::error(e.to_string()),
                ),
            })?
            .is_some();
        if !first_exists {
            return Ok(());
        }

        // Resolve the new last_log_id before deleting conflict tail chunks:
        // only fall back to the purge floor when truncation starts immediately
        // after it. If an expected predecessor above the purge floor is
        // missing, unreadable, or invalid, fail closed with a storage error.
        let last_purged = {
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            meta.last_purged_log_id
        };
        let resolve_predecessor = |prev_idx: u64| -> Result<Option<LogId<u64>>, String> {
            if last_purged.is_some_and(|purged| purged.index == prev_idx) {
                return Ok(last_purged);
            }
            let prev_key = format!("{}{:020}", RAFT_LOG_PREFIX, prev_idx);
            match self.db.find_latest_internal(&prev_key) {
                Ok(Some(val)) => {
                    let entry = serde_json::from_str::<Entry<TypeConfig>>(&val).map_err(|e| {
                        format!("corrupt predecessor raft log at index {prev_idx}: {e}")
                    })?;
                    Ok(Some(entry.log_id))
                }
                Ok(None) if prev_idx == 0 && last_purged.is_none() => Ok(None),
                Ok(None) => Err(format!(
                    "missing predecessor raft log at index {prev_idx} above purge floor {:?}",
                    last_purged
                )),
                Err(e) => Err(format!(
                    "failed to read predecessor raft log at index {prev_idx}: {e}"
                )),
            }
        };
        let log_read_err = |msg: String| StorageError::IO {
            source: StorageIOError::new(
                openraft::ErrorSubject::Logs,
                openraft::ErrorVerb::Read,
                AnyError::error(msg),
            ),
        };
        let new_last_log_id = if log_id.index == 0 {
            None
        } else {
            resolve_predecessor(log_id.index - 1).map_err(log_read_err)?
        };

        let mut end_idx = log_id.index;
        loop {
            let key = format!("{}{:020}", RAFT_LOG_PREFIX, end_idx);
            let exists = self
                .db
                .find_latest_internal(&key)
                .map_err(|e| StorageError::IO {
                    source: StorageIOError::new(
                        openraft::ErrorSubject::Logs,
                        openraft::ErrorVerb::Read,
                        AnyError::error(e.to_string()),
                    ),
                })?
                .is_some();
            if exists {
                end_idx += 1;
            } else {
                break;
            }
        }

        // Delete the conflict tail HIGH-TO-LOW in bounded chunks, updating
        // `meta.last_log_id` atomically with each chunk so a crash mid-truncate
        // never leaves a hole at `log_id.index` or orphaned upper entries.
        let chunk_cap = WriteBatch::MAX_OPS.saturating_sub(1).max(1) as u64;
        let mut cursor = end_idx;
        while cursor > log_id.index {
            let chunk_start = cursor.saturating_sub(chunk_cap).max(log_id.index);
            let chunk_last_log_id = if chunk_start == log_id.index {
                new_last_log_id
            } else {
                resolve_predecessor(chunk_start - 1).map_err(log_read_err)?
            };
            let mut batch = WriteBatch::new();
            for idx in chunk_start..cursor {
                let key = format!("{}{:020}", RAFT_LOG_PREFIX, idx);
                batch.delete(&key).map_err(|e| storage_write_err(&e))?;
            }
            let next_meta = {
                let meta = self
                    .meta
                    .lock()
                    .expect("RaftStorage meta lock poisoned: fatal invariant");
                let mut next = meta.clone();
                next.last_log_id = chunk_last_log_id;
                self.save_meta(&mut next, &mut batch);
                next
            };
            self.db
                .commit_batch_local(&batch)
                .map_err(|e| StorageError::IO {
                    source: StorageIOError::new(
                        openraft::ErrorSubject::Store,
                        openraft::ErrorVerb::Write,
                        AnyError::error(e.to_string()),
                    ),
                })?;
            *self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
            cursor = chunk_start;
        }
        Ok(())
    }

    async fn purge_logs_upto(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let mut batch = WriteBatch::new();

        let (mut current_floor, mut cursor_idx) = {
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            if meta.last_purged_log_id.is_some_and(|cur| log_id <= cur) {
                return Ok(());
            }
            (
                meta.last_purged_log_id,
                meta.last_purged_log_id
                    .map_or(Some(0), |id| id.index.checked_add(1)),
            )
        };

        // Validate the final target log entry upfront whenever it exists in
        // storage so a corrupt or mismatched target LogId fails closed before
        // any intermediate chunk is deleted.
        let target_key = format!("{}{:020}", RAFT_LOG_PREFIX, log_id.index);
        if let Some(val) = self
            .db
            .find(&target_key, self.db.get_seq())
            .map_err(|e| storage_read_err(format!("read purge target log {}: {e}", log_id.index)))?
        {
            let entry = serde_json::from_str::<Entry<TypeConfig>>(&val).map_err(|e| {
                storage_read_err(format!(
                    "corrupt Raft log entry at purge target {}: {e}",
                    log_id.index
                ))
            })?;
            if entry.log_id != log_id {
                return Err(storage_read_err(format!(
                    "mismatched Raft log id at purge target {}: expected {}, found {}",
                    log_id.index, log_id, entry.log_id
                )));
            }
        }

        let chunk_cap = WriteBatch::MAX_OPS.saturating_sub(1);
        // Use u128 arithmetic so even `log_id.index == u64::MAX` forms a 20-digit
        // exclusive upper bound (`18446744073709551616`), staying strictly below
        // non-numeric sibling keys such as `__sys__/raft/log/vote`.
        let end_exclusive = Some(format!(
            "{RAFT_LOG_PREFIX}{:020}",
            u128::from(log_id.index) + 1
        ));

        loop {
            let entries = if let Some(c) = cursor_idx
                && c <= log_id.index
            {
                let start_key = format!("{RAFT_LOG_PREFIX}{c:020}");
                self.db
                    .scan_exclusive_limit(
                        &start_key,
                        end_exclusive.as_deref(),
                        self.db.get_seq(),
                        chunk_cap.saturating_add(1),
                    )
                    .map_err(storage_read_err)?
            } else {
                Vec::new()
            };

            let has_more = entries.len() > chunk_cap;
            let chunk_len = entries.len().min(chunk_cap);

            // Validate EVERY entry in this chunk (including the final partial
            // chunk) before staging any deletes or advancing the purge floor:
            // canonical 20-digit key, valid JSON Entry, exact key/index match,
            // strictly monotonic full LogId starting from `current_floor`, and
            // `entry.log_id <= log_id`.
            let mut prev_log_id = current_floor;
            let mut last_validated: Option<(u64, LogId<u64>)> = None;
            for (key, val) in entries.iter().take(chunk_len) {
                let idx = parse_canonical_raft_log_key(key).ok_or_else(|| {
                    storage_read_err(format!(
                        "non-canonical Raft log key '{key}' encountered during purge"
                    ))
                })?;
                let entry = serde_json::from_str::<Entry<TypeConfig>>(val).map_err(|e| {
                    storage_read_err(format!("corrupt Raft log entry at purge index {idx}: {e}"))
                })?;
                if entry.log_id.index != idx {
                    return Err(storage_read_err(format!(
                        "mismatched Raft log index at purge index {idx}: found {}",
                        entry.log_id.index
                    )));
                }
                if entry.log_id > log_id || prev_log_id.is_some_and(|prev| entry.log_id <= prev) {
                    return Err(storage_read_err(format!(
                        "non-monotonic Raft log id at purge index {idx}: found {}, expected strictly after {:?} and at most {}",
                        entry.log_id, prev_log_id, log_id
                    )));
                }
                prev_log_id = Some(entry.log_id);
                last_validated = Some((idx, entry.log_id));
            }

            // Chunk actual existing local log entries instead of numeric
            // indexes so purging over a sparse or empty local prefix succeeds,
            // while every populated intermediate chunk advances the durable
            // purge floor to the exact validated LogId of its final entry.
            let chunk_floor = if has_more {
                Some(last_validated.ok_or_else(|| {
                    storage_read_err("empty Raft purge chunk with remaining entries")
                })?)
            } else {
                None
            };

            for (key, _) in entries.iter().take(chunk_len) {
                batch.delete(key).map_err(|e| storage_write_err(&e))?;
            }

            let floor_log_id = chunk_floor.map_or(log_id, |(_, id)| id);
            let next_meta = {
                let meta = self
                    .meta
                    .lock()
                    .expect("RaftStorage meta lock poisoned: fatal invariant");
                let mut next = meta.clone();
                next.last_purged_log_id = Some(floor_log_id);
                if next.last_log_id.is_none_or(|last| last < floor_log_id) {
                    next.last_log_id = Some(floor_log_id);
                }
                self.save_meta(&mut next, &mut batch);
                next
            };
            self.db
                .commit_batch_local(&batch)
                .map_err(|e| StorageError::IO {
                    source: StorageIOError::new(
                        openraft::ErrorSubject::Store,
                        openraft::ErrorVerb::Write,
                        AnyError::error(e.to_string()),
                    ),
                })?;
            *self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
            current_floor = Some(floor_log_id);
            batch.clear();

            if let Some((idx, _)) = chunk_floor {
                cursor_idx = idx.checked_add(1);
                if cursor_idx.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(())
    }

    async fn last_applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, OmniNode>), StorageError<u64>> {
        let meta = self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant");
        Ok((meta.last_applied, meta.membership.clone()))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<TypeConfig>],
    ) -> Result<Vec<String>, StorageError<u64>> {
        crate::failpoints::maybe_fail("raft::before_apply").map_err(storage_write_err)?;
        if entries.iter().any(protocol_entry) {
            self.db
                .require_raft_protocol_manifest()
                .map_err(storage_write_err)?;
        }
        let mut res = Vec::with_capacity(entries.len());
        let mut batch = WriteBatch::new();
        let mut last_applied = None;
        let mut config = PendingConfig::default();
        // openraft applies entries in batches, and a follower catch-up can
        // carry more ops in ONE apply call than a WriteBatch holds, so
        // commits happen in capped chunks. The chunk boundary must never
        // fall INSIDE a Raft entry: one entry is one atomic client write,
        // and splitting it would let a reader (or a crash) see only part
        // of it. Flush only at ENTRY boundaries — before staging an entry
        // whose ops would not fit alongside what is already staged.
        //
        // This is safe because a single RaftCommand can never exceed the
        // cap on its own: the engine's WriteBatch rejects the op that
        // would exceed MAX_BATCH_SIZE before the command is ever proposed
        // (RaftCommand::from_batch carries that cap), so any one entry
        // always fits in a fresh batch and the flush keeps every commit
        // ≤ MAX_OPS without ever splitting an entry.
        let io_err = |e: crate::OmniError| StorageError::IO {
            source: StorageIOError::new(
                openraft::ErrorSubject::Store,
                openraft::ErrorVerb::Write,
                AnyError::error(e.to_string()),
            ),
        };
        // Slots in `res` for entries whose ops are staged in `batch` but
        // not yet committed, each paired with the SSI commit record the
        // command carried (None for plain writes). The placeholder
        // responses are stamped with the batch's commit marker when the
        // batch flushes, and the record — if any — is entered into this
        // node's committed history at that same marker.
        type StagedSsiSlot = (
            usize,
            Option<(SsiCommitRecord, Option<(u64, crate::dist_txn::GlobalTxnId)>)>,
        );
        let mut staged_slots: Vec<StagedSsiSlot> = Vec::new();
        let mut staged_keys: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        let mut staged_plain_keys: Vec<Vec<u8>> = Vec::new();
        // Flushes the staged batch (if non-empty) and stamps every entry
        // staged in it with the batch's COMMIT MARKER, which the proposer
        // reads back through client_write's response as the sequence its
        // write became visible at.
        //
        // The marker is captured HERE, never reconstructed from
        // db.get_seq() after the apply returns: log purges and snapshot
        // installs reserve from the same global counter and can fire
        // between this commit and any later read, which would hand back a
        // bookkeeping marker instead of the transaction's and abort a
        // later transaction spuriously. (openraft's StorageError is ~224
        // bytes; mapping it at the call sites keeps this closure cheap and
        // clippy's result_large_err quiet.)
        //
        // This is also where a replicated SSI record lands in the node's
        // own history: recording at apply (not at the COMMIT on the node
        // that ran it) means a follower promoted after a failover already
        // has every pre-failover commit in its history when it first leads.
        // Hold the shared transition lock across the entire apply call — both
        // every staged data/history flush AND the final `last_applied` /
        // `membership` metadata publication — so `build_snapshot` (which takes
        // the exclusive transition lock) can never observe committed user data
        // paired with a stale `last_applied` or missing SSI commit history.
        // Every commit inside this span uses `commit_batch_local_locked*` so
        // `transition_guard` is never re-entered while held.
        let _topology_guard = self
            .db
            .transition_guard
            .read()
            .map_err(|_| io_err(crate::OmniError::LockPoisoned("transition_guard".into())))?;

        let flush_staged = |batch: &mut WriteBatch,
                            slots: &mut Vec<StagedSsiSlot>,
                            keys: &mut std::collections::HashSet<Vec<u8>>,
                            plain_keys: &mut Vec<Vec<u8>>,
                            res: &mut Vec<String>,
                            pending_applied: &mut Option<LogId<u64>>,
                            pending: &mut PendingConfig|
         -> Result<(), crate::OmniError> {
            if batch.is_empty() && pending_applied.is_none() {
                return Ok(());
            }
            let touches_2pc = batch
                .buffered_writes
                .iter()
                .any(|(key, _, _)| key.starts_with(b"__2PC_PREPARE__/"))
                || batch
                    .buffered_deletes
                    .iter()
                    .any(|key| key.starts_with(b"__2PC_PREPARE__/"));
            // Atomically persist `last_applied` and `membership` in the SAME
            // WAL batch as every durable state-machine flush (covering any
            // preceding rejected/blank entries up to this point) so a crash or
            // later flush failure can never replay a rejected entry against
            // state committed by a later entry.
            let next_meta = if pending_applied.is_some() {
                let meta = self
                    .meta
                    .lock()
                    .expect("RaftStorage meta lock poisoned: fatal invariant");
                let mut next = meta.clone();
                if let Some(la) = *pending_applied {
                    next.last_applied = Some(la);
                }
                if pending.membership.is_some() || pending.protocol.is_some() {
                    let value = serde_json::to_string(&pending.protocol)
                        .map_err(|e| crate::OmniError::IoError(e.to_string()))?;
                    batch.set_internal_meta(PROTOCOL_KEY, value)?;
                }
                if let Some(m) = pending.membership.as_ref() {
                    next.membership = m.clone();
                }
                let json = self
                    .encode_meta(&mut next)
                    .map_err(|e| crate::OmniError::IoError(format!("serialize raft meta: {e}")))?;
                batch.set_internal_meta(RAFT_META_KEY, json)?;
                Some(next)
            } else {
                None
            };
            let history = self.db.ssi_history();
            // Hold `committed_txns` across data+meta commit, 2PC reservation
            // sync, and SSI history insertion (preserving global lock order
            // `transition_guard -> committed_txns -> write_mutex -> prepared_keys`)
            // so concurrent validators cannot observe published data or
            // released 2PC reservations before the SSI commit record is visible.
            let mut committed_guard = history.lock_committed();
            let marker = self.db.commit_batch_local_locked_skip_prepared(batch)?;
            let sync_res = if touches_2pc {
                self.db.sync_prepared_2pc_from_batch(batch)
            } else {
                Ok(())
            };
            // Entries sharing a batch committed atomically at one marker —
            // a transaction whose read_seq equals it sees all of them.
            for &(slot, ref ssi) in slots.iter() {
                res[slot] = marker.to_string();
                if let Some((record, two_phase_owner)) = ssi {
                    if let Some((node_id, global_txn_id)) = *two_phase_owner {
                        history.record_2pc_committed_locked(
                            &mut committed_guard,
                            record.txn_id,
                            node_id,
                            global_txn_id,
                            marker,
                            record,
                        );
                    } else {
                        history.record_committed_locked(
                            &mut committed_guard,
                            record.txn_id,
                            marker,
                            record,
                        );
                    }
                }
            }
            if !plain_keys.is_empty() {
                history.record_plain_keys(plain_keys, marker);
            }
            drop(committed_guard);
            if let Some(next_meta) = next_meta {
                *self
                    .meta
                    .lock()
                    .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;
            }
            // Records below the oldest in-play snapshot can never again
            // be a conflict; drop them so a node that only ever APPLIES
            // (never runs a local COMMIT) does not grow without bound.
            history.prune(self.db.min_active_snapshot());
            slots.clear();
            keys.clear();
            plain_keys.clear();
            batch.clear();
            *pending_applied = None;
            *pending = PendingConfig::default();
            sync_res?;
            Ok(())
        };

        for entry in entries {
            match &entry.payload {
                EntryPayload::Blank => res.push("".to_string()),
                EntryPayload::Normal(req) if req == crate::raft_init::REPLICATION_PROBE => {
                    res.push(String::new());
                }
                EntryPayload::Normal(req) if req.starts_with(crate::raft_command::PROTOCOL_V1) => {
                    let raw = &req[crate::raft_command::PROTOCOL_V1.len()..];
                    let meta = self
                        .meta
                        .lock()
                        .expect("RaftStorage meta lock poisoned: fatal invariant");
                    let membership = config.membership.as_ref().unwrap_or(&meta.membership);
                    let record = serde_json::from_str(raw).ok().map(|membership_log_id| {
                        GuardedProtocolRecord {
                            version: 1,
                            membership_log_id,
                            recorded_at: entry.log_id,
                        }
                    });
                    if let Some(record) =
                        record.filter(|r| r.valid_for(membership, Some(entry.log_id)))
                    {
                        config.protocol = Some(record);
                        res.push(crate::raft_command::PROTOCOL_RECORDED.to_owned());
                    } else {
                        res.push("ERR".to_owned());
                    }
                }
                EntryPayload::Normal(req) => {
                    // Structured commands (the cluster write path): one
                    // entry = one atomic batch of sets and deletes. The
                    // legacy "SET <key> <value>" text form still applies,
                    // so pre-cluster log entries and the storage tests
                    // keep their meaning.
                    let command = match crate::raft_command::RaftCommand::decode_at(
                        req,
                        entry.log_id.index,
                    ) {
                        Ok(command) => command,
                        Err(reason) => {
                            res.push(reason.to_owned());
                            last_applied = Some(entry.log_id);
                            continue;
                        }
                    };
                    if let Some(mut cmd) = command {
                        let system_key = cmd.sets.iter().any(|op| {
                            op.key == "__COMMIT_MARKER__" || op.key.starts_with("__sys__/raft/")
                        }) || cmd
                            .dels
                            .iter()
                            .any(|k| k == "__COMMIT_MARKER__" || k.starts_with("__sys__/raft/"));
                        let conflicting_2pc =
                            crate::dist_txn::conflicts_with_2pc_decision(&self.db, &batch, &cmd)
                                .map_err(io_err)?;
                        if system_key || conflicting_2pc || cmd.is_empty() {
                            res.push("ERR".to_string());
                            // A rejected entry is still DECIDED and applied —
                            // advance `last_applied` so the next durable flush
                            // covers it atomically and replay never re-evaluates
                            // it against later entries' state.
                            last_applied = Some(entry.log_id);
                            continue;
                        }
                        // Flush at the ENTRY boundary (never mid-command):
                        // a reader or crash between commits must never see
                        // part of this entry's writes. Also flush whenever
                        // this entry touches any key already staged in the
                        // current batch so conflicting sets/deletes across
                        // entries never reorder or share a commit marker.
                        let touches_staged_key = !staged_keys.is_empty()
                            && (cmd
                                .sets
                                .iter()
                                .any(|op| staged_keys.contains(op.key.as_bytes()))
                                || cmd.dels.iter().any(|k| staged_keys.contains(k.as_bytes())));
                        if !batch.is_empty()
                            && (touches_staged_key
                                || batch.op_count() + cmd.sets.len() + cmd.dels.len()
                                    > WriteBatch::MAX_OPS)
                        {
                            flush_staged(
                                &mut batch,
                                &mut staged_slots,
                                &mut staged_keys,
                                &mut staged_plain_keys,
                                &mut res,
                                &mut last_applied,
                                &mut config,
                            )
                            .map_err(io_err)?;
                        }
                        let is_plain_cmd = cmd.ssi.is_none();
                        let two_phase_owner = crate::dist_txn::command_2pc_commit_owner(&cmd);
                        for op in cmd.sets {
                            // The entry carries the ABSOLUTE expiry the
                            // originating node computed — apply it verbatim.
                            // Re-deriving `now + ttl` here would drift the
                            // expiry forward by the replication delay on
                            // every follower hop.
                            let key_bytes = op.key.as_bytes().to_vec();
                            if is_plain_cmd {
                                staged_plain_keys.push(key_bytes.clone());
                            }
                            staged_keys.insert(key_bytes);
                            batch
                                .set_with_expiry(&op.key, op.value, op.ttl)
                                .map_err(|e| storage_write_err(&e))?;
                        }
                        for key in &cmd.dels {
                            batch.delete(key).map_err(|e| storage_write_err(&e))?;
                            let key_bytes = key.as_bytes().to_vec();
                            if is_plain_cmd {
                                staged_plain_keys.push(key_bytes.clone());
                            }
                            staged_keys.insert(key_bytes);
                        }
                        // Placeholder: stamped with the batch's commit
                        // marker when it flushes. Empty until then.
                        res.push(String::new());
                        staged_slots.push((
                            res.len() - 1,
                            cmd.ssi.take().map(|ssi| (ssi, two_phase_owner)),
                        ));
                    } else if let Some(rest) = req.strip_prefix("SET ") {
                        let parts: Vec<&str> = rest.splitn(2, ' ').collect();
                        if parts.len() == 2
                            && parts[0] != "__COMMIT_MARKER__"
                            && !parts[0].starts_with("__sys__/raft/")
                            && !parts[0].starts_with("__2PC_")
                            && !crate::dist_txn::key_is_reserved_by_prepared_2pc(
                                &self.db, &batch, parts[0],
                            )
                            .map_err(io_err)?
                        {
                            let touches_staged_key = staged_keys.contains(parts[0].as_bytes());
                            if !batch.is_empty()
                                && (touches_staged_key
                                    || batch.op_count() + 1 > WriteBatch::MAX_OPS)
                            {
                                flush_staged(
                                    &mut batch,
                                    &mut staged_slots,
                                    &mut staged_keys,
                                    &mut staged_plain_keys,
                                    &mut res,
                                    &mut last_applied,
                                    &mut config,
                                )
                                .map_err(io_err)?;
                            }
                            let key_bytes = parts[0].as_bytes().to_vec();
                            staged_plain_keys.push(key_bytes.clone());
                            staged_keys.insert(key_bytes);
                            batch
                                .set(parts[0], parts[1].to_string())
                                .map_err(|e| storage_write_err(&e))?;
                            res.push(String::new());
                            staged_slots.push((res.len() - 1, None));
                        } else {
                            res.push("ERR".to_string());
                        }
                    } else {
                        res.push("ERR".to_string());
                    }
                }
                EntryPayload::Membership(m) => {
                    config.membership = Some(StoredMembership::new(Some(entry.log_id), m.clone()));
                    config.protocol = None;
                    res.push("".to_string());
                }
            }
            last_applied = Some(entry.log_id);
        }

        // Atomically flush any remaining staged user writes together with the
        // final `last_applied` / `membership` bookmark (or commit the bookmark
        // alone when the suffix contained only blank/rejected/membership entries).
        flush_staged(
            &mut batch,
            &mut staged_slots,
            &mut staged_keys,
            &mut staged_plain_keys,
            &mut res,
            &mut last_applied,
            &mut config,
        )
        .map_err(io_err)?;
        drop(_topology_guard);

        Ok(res)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<SnapshotData>, StorageError<u64>> {
        // Return an empty buffer that the Raft runtime will fill.
        Ok(Box::new(SnapshotData::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        snap_meta: &SnapshotMeta<u64, OmniNode>,
        mut snapshot: Box<SnapshotData>,
    ) -> Result<(), StorageError<u64>> {
        use std::fs;

        let io_err = |msg: &str| StorageError::IO {
            source: StorageIOError::new(
                openraft::ErrorSubject::Store,
                openraft::ErrorVerb::Write,
                AnyError::error(msg.to_string()),
            ),
        };

        // ── Deserialize snapshot envelope ──
        snapshot.rewind();
        let data = snapshot.get_ref();
        let SnapshotHeader { version } = serde_json::from_slice(data)
            .map_err(|e| io_err(&format!("Invalid snapshot version header: {e}")))?;
        let envelope = match version {
            SNAPSHOT_V3 | SNAPSHOT_V4 => serde_json::from_slice::<SnapshotEnvelope>(data)
                .map(|legacy| legacy.map_entries(|(key, value)| (key, value, 0_u64))),
            SNAPSHOT_V5 | SNAPSHOT_V6 | SNAPSHOT_V7 | SNAPSHOT_V8 => serde_json::from_slice(data),
            _ => return Err(io_err(&format!("Snapshot version mismatch: got {version}"))),
        }
        .map_err(|e| io_err(&format!("Snapshot deserialize: {e}")))?;
        if matches!(version, SNAPSHOT_V4 | SNAPSHOT_V6 | SNAPSHOT_V8)
            != envelope.guarded_protocol.is_some()
        {
            return Err(io_err(
                "Snapshot version disagrees with guarded protocol record",
            ));
        }
        if envelope.last_log_id != snap_meta.last_log_id {
            return Err(io_err(&format!(
                "Snapshot metadata mismatch: envelope last_log_id {:?} != Raft snap_meta last_log_id {:?}",
                envelope.last_log_id, snap_meta.last_log_id
            )));
        }
        if envelope.membership != snap_meta.last_membership {
            return Err(io_err(
                "Snapshot metadata mismatch: envelope membership != Raft snap_meta last_membership",
            ));
        }
        if envelope
            .guarded_protocol
            .is_some_and(|record| !record.valid_for(&envelope.membership, envelope.last_log_id))
        {
            return Err(io_err("inconsistent guarded protocol record in snapshot"));
        }
        if envelope
            .entries
            .iter()
            .any(|(key, _, _)| key.starts_with("__sys__/raft/"))
        {
            return Err(io_err("snapshot entries contain reserved Raft metadata"));
        }

        // ── Determine paths from current manifest ──
        let manifest_path = self.db.manifest_path.clone();
        let wal_path = self.db.wal_path.clone();

        // ── Phase A: Acquire EXCLUSIVE transition lock (freezes all writers) ──
        let _exclusive = self
            .db
            .transition_guard
            .write()
            .map_err(|_| io_err("transition_guard poisoned"))?;
        // Snapshot promotion moves the whole data directory, including staged files.
        let _merge = self
            .db
            .lock_table_merges()
            .map_err(|e| io_err(&e.to_string()))?;
        self.db
            .ensure_writes_not_fenced()
            .map_err(|e| io_err(&format!("refusing snapshot install on fenced storage: {e}")))?;

        let raw_data_dir = std::path::Path::new(&manifest_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."))
            .to_path_buf();
        let raw_wal_dir = std::path::Path::new(&wal_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."))
            .to_path_buf();
        let canonical_data_dir = fs::canonicalize(&raw_data_dir)
            .map_err(|e| io_err(&format!("canonicalize manifest directory: {e}")))?;
        let canonical_wal_dir = fs::canonicalize(&raw_wal_dir)
            .map_err(|e| io_err(&format!("canonicalize WAL directory: {e}")))?;
        if canonical_wal_dir != canonical_data_dir {
            return Err(io_err(
                "snapshot install requires manifest and WAL paths in the same directory",
            ));
        }
        // Reject symlinks on the manifest/WAL files themselves or any alias
        // (direct, relative, `..`-routed, or external-to-internal symlink
        // chain) that steps through a child entry inside `canonical_data_dir`,
        // because Phase D moves entries inside `canonical_data_dir` to
        // `old_dir`, which would invalidate such paths mid-promotion or
        // mid-rollback.
        if fs::symlink_metadata(&manifest_path).is_ok_and(|meta| meta.file_type().is_symlink())
            || fs::symlink_metadata(&wal_path).is_ok_and(|meta| meta.file_type().is_symlink())
        {
            return Err(io_err(
                "snapshot install refuses symlinked manifest or WAL file path",
            ));
        }
        if depends_on_entry_inside_data_dir(&raw_data_dir, &canonical_data_dir)
            .map_err(|e| io_err(&format!("inspect manifest directory alias: {e}")))?
            || depends_on_entry_inside_data_dir(&raw_wal_dir, &canonical_data_dir)
                .map_err(|e| io_err(&format!("inspect WAL directory alias: {e}")))?
        {
            return Err(io_err(
                "snapshot install refuses manifest or WAL path routed through an alias inside the data directory",
            ));
        }
        let data_dir = canonical_data_dir;
        if data_dir.to_str().is_none() {
            return Err(io_err(
                "snapshot install refuses canonical data directory path that is not valid UTF-8",
            ));
        }
        let manifest_file_name = std::path::Path::new(&manifest_path)
            .file_name()
            .ok_or_else(|| io_err("manifest path has no file name"))?;
        if manifest_file_name.to_str().is_none() {
            return Err(io_err(
                "snapshot install refuses manifest file name that is not valid UTF-8",
            ));
        }
        let wal_file_name = std::path::Path::new(&wal_path)
            .file_name()
            .ok_or_else(|| io_err("WAL path has no file name"))?;
        if wal_file_name.to_str().is_none() {
            return Err(io_err(
                "snapshot install refuses WAL file name that is not valid UTF-8",
            ));
        }
        let tmp_dir = data_dir.join(format!(
            "omni_snapshot_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        if tmp_dir.exists() {
            fs::remove_dir_all(&tmp_dir).map_err(|e| io_err(&format!("rm tmp dir: {}", e)))?;
        }
        fs::create_dir_all(&tmp_dir).map_err(|e| io_err(&format!("mkdir tmp: {}", e)))?;
        struct TempDirGuard {
            path: std::path::PathBuf,
            active: bool,
        }
        impl TempDirGuard {
            fn disarm(&mut self) {
                self.active = false;
            }
        }
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                if self.active {
                    let _ = std::fs::remove_dir_all(&self.path);
                }
            }
        }
        let mut tmp_cleanup = TempDirGuard {
            path: tmp_dir.clone(),
            active: true,
        };

        // ── Phase C: Write snapshot entries into a fresh WriteBatch in tmp engine ──
        let path_to_utf8 = |path: std::path::PathBuf, label: &str| -> Result<String, String> {
            path.to_str()
                .map(ToOwned::to_owned)
                .ok_or_else(|| format!("{label} is not valid UTF-8"))
        };
        let tmp_manifest_path = path_to_utf8(tmp_dir.join(manifest_file_name), "tmp manifest path")
            .map_err(|e| io_err(&e))?;
        let tmp_wal_path =
            path_to_utf8(tmp_dir.join(wal_file_name), "tmp WAL path").map_err(|e| io_err(&e))?;
        let tmp_heap_path =
            path_to_utf8(tmp_dir.join("data_heap.bin"), "tmp heap path").map_err(|e| io_err(&e))?;
        let tmp_base_path =
            path_to_utf8(tmp_dir.join("data_base.bin"), "tmp base path").map_err(|e| io_err(&e))?;

        OmniKV::init_empty_storage_files(&tmp_base_path, &tmp_heap_path)
            .map_err(|e| io_err(&format!("init tmp storage files: {}", e)))?;
        let mut format_version = self.db.load_roots().manifest.format_version;
        if matches!(version, SNAPSHOT_V7 | SNAPSHOT_V8) {
            format_version = format_version.max(crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES);
        } else if envelope.guarded_protocol.is_some() {
            format_version = format_version.max(crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL);
        }
        let tmp_manifest = crate::Manifest {
            format_version,
            heap_path: tmp_heap_path.clone(),
            base_path: tmp_base_path.clone(),
            sstables: vec![],
            l1_sstables: vec![],
            max_seq: 0,
            wal_checkpoint_seq: 0,
            read_seq_floor: 0,
            wal_path: None,
        };
        tmp_manifest
            .save(&tmp_manifest_path)
            .map_err(|e| io_err(&format!("save tmp manifest: {}", e)))?;

        let tmp_db = OmniKV::open(&tmp_manifest_path, &tmp_wal_path)
            .map_err(|e| io_err(&format!("open tmp db: {}", e)))?;

        let mut batch = crate::WriteBatch::new();
        for (k, v, expiry) in &envelope.entries {
            // The captured dataset can exceed one batch's op cap; stage
            // into a fresh tmp batch per chunk so a large snapshot
            // installs without BatchTooLarge.
            if batch.op_count() >= crate::WriteBatch::MAX_OPS {
                tmp_db
                    .commit_batch_local(&batch)
                    .map_err(|e| io_err(&format!("commit snapshot batch: {}", e)))?;
                batch = crate::WriteBatch::new();
            }
            let value = crate::dist_txn::sanitize_2pc_entry_for_snapshot_install(k, v)
                .unwrap_or_else(|| v.clone());
            batch
                .set_with_expiry(k, value, *expiry)
                .map_err(|e| io_err(&format!("batch set: {}", e)))?;
        }

        // ── Atomically include Raft metadata in the snapshot build ──
        // If the entries filled the batch to EXACTLY the cap, the meta
        // set below would hit BatchTooLarge and the snapshot install
        // would fail. Commit the full data chunk first (same guard as the
        // apply path): data before pointer.
        if batch.op_count() >= crate::WriteBatch::MAX_OPS {
            tmp_db
                .commit_batch_local(&batch)
                .map_err(|e| io_err(&format!("commit snapshot batch: {}", e)))?;
            batch = crate::WriteBatch::new();
        }
        let next_meta = {
            let meta = self
                .meta
                .lock()
                .expect("RaftStorage meta lock poisoned: fatal invariant");
            let mut next = meta.clone();
            next.last_applied = snap_meta.last_log_id;
            next.last_log_id = snap_meta.last_log_id;
            next.membership = snap_meta.last_membership.clone();
            next.last_purged_log_id = snap_meta.last_log_id;
            let json = self
                .encode_meta(&mut next)
                .map_err(|e| storage_write_err(&e))?;
            batch
                .set(RAFT_META_KEY, json)
                .map_err(|e| io_err(&format!("meta set: {}", e)))?;
            if let Some(record) = envelope.guarded_protocol {
                let json = serde_json::to_string(&record).map_err(|e| storage_write_err(&e))?;
                batch
                    .set_internal_meta(PROTOCOL_KEY, json)
                    .map_err(|e| io_err(&format!("protocol set: {e}")))?;
            }
            next
        };

        if !batch.is_empty() {
            tmp_db
                .commit_batch_local(&batch)
                .map_err(|e| io_err(&format!("commit snapshot batch: {}", e)))?;
            tmp_db
                .compact_sstables()
                .map_err(|e| io_err(&format!("compact snapshot: {}", e)))?;
        }
        // Rebuild and validate the 2PC prepared-reservation map from the staged
        // database BEFORE promoting files or publishing live roots/metadata so
        // any scan/read error leaves the original live state untouched.
        let prepared_reservations = crate::dist_txn::collect_prepared_reservations(&tmp_db)
            .map_err(|e| io_err(&format!("sync 2PC prepared reservations: {e}")))?;
        drop(tmp_db);

        let rebase_snapshot_path = |path: &str| -> Result<String, String> {
            let file_name = std::path::Path::new(path)
                .file_name()
                .ok_or_else(|| format!("snapshot path has no file name: {path}"))?;
            data_dir
                .join(file_name)
                .to_str()
                .map(ToOwned::to_owned)
                .ok_or_else(|| format!("rebased snapshot path is not valid UTF-8: {path}"))
        };
        let mut installed_manifest = crate::Manifest::load(&tmp_manifest_path)
            .map_err(|e| io_err(&format!("load installed snapshot manifest: {e}")))?;
        installed_manifest.heap_path =
            rebase_snapshot_path(&installed_manifest.heap_path).map_err(|e| io_err(&e))?;
        installed_manifest.base_path =
            rebase_snapshot_path(&installed_manifest.base_path).map_err(|e| io_err(&e))?;
        let mut rebased_sstables = Vec::with_capacity(installed_manifest.sstables.len());
        for path in &installed_manifest.sstables {
            rebased_sstables.push(rebase_snapshot_path(path).map_err(|e| io_err(&e))?);
        }
        installed_manifest.sstables = rebased_sstables;
        let mut rebased_l1_sstables = Vec::with_capacity(installed_manifest.l1_sstables.len());
        for path in &installed_manifest.l1_sstables {
            rebased_l1_sstables.push(rebase_snapshot_path(path).map_err(|e| io_err(&e))?);
        }
        installed_manifest.l1_sstables = rebased_l1_sstables;
        installed_manifest.wal_path = if self.db.load_roots().manifest.wal_path.is_some() {
            Some(
                path_to_utf8(data_dir.join(wal_file_name), "rebased snapshot WAL path")
                    .map_err(|e| io_err(&e))?,
            )
        } else {
            None
        };
        let cur_seq = self.db.global_seq.load(Ordering::SeqCst);
        let prev_floor = self.db.ssi_history().eviction_floor();
        let prev_read_floor = self.db.load_roots().read_seq_floor;
        let snapshot_floor = envelope
            .max_seq
            .max(installed_manifest.max_seq)
            .max(installed_manifest.wal_checkpoint_seq)
            .max(cur_seq.saturating_add(1))
            .max(prev_floor)
            .max(prev_read_floor)
            .max(envelope.ssi_eviction_floor);
        if snapshot_floor == u64::MAX {
            return Err(io_err("snapshot sequence floor overflow"));
        }
        installed_manifest.max_seq = snapshot_floor;
        installed_manifest.read_seq_floor = snapshot_floor;
        installed_manifest
            .save(&tmp_manifest_path)
            .map_err(|e| io_err(&format!("save installed snapshot manifest: {e}")))?;

        // ── Phase D: Same-filesystem directory promotion ──
        // Never delete a rollback directory left by an unresolved failed
        // promotion/rollback — it may hold the only copy of the original
        // manifest and data files. Retire only directories explicitly marked
        // `.install_complete`, and refuse promotion if any unresolved rollback
        // directory remains.
        // Both merge locks are held, so no new retirements can race promotion.
        self.db.drain_obsolete_files();
        let is_rollback_dir_name = |name: &std::ffi::OsStr| -> bool {
            name == LEGACY_OLD_SNAPSHOT_DIR
                || name
                    .to_str()
                    .is_some_and(|s| s.starts_with(OLD_SNAPSHOT_DIR_PREFIX))
        };
        for entry in
            fs::read_dir(&data_dir).map_err(|e| io_err(&format!("read data dir: {}", e)))?
        {
            let entry = entry.map_err(|e| io_err(&format!("read data dir entry: {}", e)))?;
            let name = entry.file_name();
            if is_rollback_dir_name(&name) {
                let path = entry.path();
                if has_valid_complete_marker(&path) && !path.join(ROLLBACK_FAILED_MARKER).exists() {
                    let _ = retire_completed_rollback_dir(&path);
                } else if path.is_dir() && is_empty_dir(&path).unwrap_or(false) {
                    // An empty rollback dir can only remain after a clean
                    // rollback or a crash between deleting `.install_complete`
                    // and removing the now-empty directory; remove it instead
                    // of wedging future snapshot installations.
                    let _ = fs::remove_dir(&path);
                } else {
                    return Err(io_err(&format!(
                        "unresolved snapshot rollback directory '{}' exists; restore or set it aside before installing another snapshot",
                        name.to_string_lossy()
                    )));
                }
            }
        }
        let rollback_nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let rollback_seq = NEXT_SNAPSHOT_ROLLBACK_SEQ.fetch_add(1, Ordering::Relaxed);
        let old_dir_name = std::ffi::OsString::from(format!(
            "{OLD_SNAPSHOT_DIR_PREFIX}{rollback_nanos:x}_{rollback_seq:x}"
        ));
        let old_dir = data_dir.join(&old_dir_name);
        fs::create_dir_all(&old_dir)
            .map_err(|e| io_err(&format!("create old snapshot dir: {e}")))?;

        let tmp_dir_name = tmp_dir
            .file_name()
            .ok_or_else(|| io_err("temporary snapshot directory has no file name"))?
            .to_os_string();
        let mut moved_to_old: Vec<std::ffi::OsString> = Vec::new();
        let mut promoted_from_tmp: Vec<std::ffi::OsString> = Vec::new();
        let rollback_promotion = |moved_to_old: &[std::ffi::OsString],
                                  promoted_from_tmp: &[std::ffi::OsString],
                                  tmp_cleanup: &mut TempDirGuard| {
            let mut rollback_ok = true;
            for name in promoted_from_tmp.iter().rev() {
                if fs::rename(data_dir.join(name), tmp_dir.join(name)).is_err() {
                    rollback_ok = false;
                }
            }
            for name in moved_to_old.iter().rev() {
                if fs::rename(old_dir.join(name), data_dir.join(name)).is_err() {
                    rollback_ok = false;
                }
            }
            if rollback_ok
                && crate::failpoints::maybe_fail("snapshot::rollback_sync_data_dir")
                    .and_then(|()| sync_dir(&data_dir))
                    .is_err()
            {
                rollback_ok = false;
            }
            if !rollback_ok {
                // Preserve both `old_dir` and `tmp_dir` for recovery whenever
                // any rollback rename or directory sync fails; mark the rollback
                // unresolved and trip the engine write fence BEFORE releasing
                // `_exclusive` so no subsequent write can land on an unresolved
                // database that will fail closed on restart.
                let _ = write_durable_marker(
                    &old_dir.join(ROLLBACK_FAILED_MARKER),
                    b"rollback_incomplete",
                );
                tmp_cleanup.disarm();
                self.db.trip_write_fence(format!(
                    "snapshot promotion rollback in '{}' did not complete cleanly; operator recovery required before restart",
                    old_dir.display()
                ));
            } else if fs::remove_dir(&old_dir).is_err()
                && write_durable_marker(&old_dir.join(INSTALL_COMPLETE_MARKER), b"rolled_back")
                    .is_err()
            {
                self.db.trip_write_fence(format!(
                    "snapshot rollback directory '{}' could not be removed or marked complete; operator recovery required before restart",
                    old_dir.display()
                ));
            }
        };

        // Move current files to old_dir with the manifest moved FIRST so a
        // reverse rollback restores all data files before restoring the manifest.
        let mut current_names: Vec<std::ffi::OsString> = Vec::new();
        for entry in
            fs::read_dir(&data_dir).map_err(|e| io_err(&format!("read data dir: {}", e)))?
        {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                    return Err(io_err(&format!("read data dir entry: {}", e)));
                }
            };
            let name = entry.file_name();
            if name != "LOCK"
                && name != tmp_dir_name
                && name != old_dir_name
                && !is_rollback_dir_name(&name)
            {
                current_names.push(name);
            }
        }
        current_names.sort_by(|a, b| {
            (a.as_os_str() != manifest_file_name)
                .cmp(&(b.as_os_str() != manifest_file_name))
                .then_with(|| a.cmp(b))
        });
        for name in current_names {
            if let Err(e) = fs::rename(data_dir.join(&name), old_dir.join(&name)) {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!(
                    "move current snapshot file {}: {}",
                    name.to_string_lossy(),
                    e
                )));
            }
            moved_to_old.push(name);
            if let Err(e) = crate::failpoints::maybe_fail("snapshot::after_move_to_old") {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!(
                    "injected failure after moving old snapshot file: {e}"
                )));
            }
        }
        // Durability barrier BEFORE promoting any new snapshot file:
        // durably record both `old_dir` (backup filenames) and `data_dir`
        // (removal of old live filenames) so a power loss during promotion
        // can never lose the original database backup.
        if let Err(e) = crate::failpoints::maybe_fail("snapshot::sync_old_dir")
            .and_then(|()| sync_dir(&old_dir))
        {
            rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
            return Err(io_err(&format!(
                "sync rollback snapshot directory before promotion: {e}"
            )));
        }
        if let Err(e) = crate::failpoints::maybe_fail("snapshot::sync_data_dir_pre_promote")
            .and_then(|()| sync_dir(&data_dir))
        {
            rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
            return Err(io_err(&format!(
                "sync data directory before promotion: {e}"
            )));
        }

        // Move tmp files to data_dir with the manifest promoted LAST so data
        // files (heap, SSTables, bloom, WAL) are in place before the manifest
        // points at them, and rollback removes the manifest first.
        let tmp_entries = match fs::read_dir(&tmp_dir) {
            Ok(entries) => entries,
            Err(e) => {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!("read temp snapshot dir: {}", e)));
            }
        };
        let mut tmp_names: Vec<std::ffi::OsString> = Vec::new();
        for entry in tmp_entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                    return Err(io_err(&format!("read temp snapshot entry: {}", e)));
                }
            };
            let name = entry.file_name();
            if name == "LOCK" {
                continue;
            }
            tmp_names.push(name);
        }
        tmp_names.sort_by(|a, b| {
            (a.as_os_str() == manifest_file_name)
                .cmp(&(b.as_os_str() == manifest_file_name))
                .then_with(|| a.cmp(b))
        });
        for name in tmp_names {
            if let Err(e) = fs::rename(tmp_dir.join(&name), data_dir.join(&name)) {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!(
                    "install snapshot file {}: {}",
                    name.to_string_lossy(),
                    e
                )));
            }
            promoted_from_tmp.push(name);
            if let Err(e) = crate::failpoints::maybe_fail("snapshot::after_promote_to_live") {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!(
                    "injected failure after promoting snapshot file: {e}"
                )));
            }
        }
        // Durability barrier: require `data_dir` directory sync to succeed
        // before publishing live roots/metadata or retiring the rollback backup.
        if let Err(e) = crate::failpoints::maybe_fail("snapshot::sync_data_dir_post_promote")
            .and_then(|()| sync_dir(&data_dir))
        {
            rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
            return Err(io_err(&format!("sync promoted snapshot directory: {e}")));
        }

        // ── Phase E: Recover fresh storage from installed snapshot ──
        let live_manifest_path = data_dir
            .join(manifest_file_name)
            .to_string_lossy()
            .to_string();
        let live_wal_path = data_dir.join(wal_file_name).to_string_lossy().to_string();
        let recovered = match OmniKV::recover_storage_roots(&live_manifest_path, &live_wal_path) {
            Ok(recovered) => recovered,
            Err(e) => {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err(&format!("recover snapshot storage: {}", e)));
            }
        };

        // CRITICAL: Advance global_seq strictly past the persisted snapshot
        // floor (and any recovered sequence) BEFORE publishing `new_roots` so
        // every pre-install `read_seq` sits strictly below `read_seq_floor`
        // while post-install snapshots (`global_seq - 1 == final_floor`) pass,
        // and no lock-free reader can observe `new_roots` alongside a stale
        // sequence counter, SSI history, 2PC reservation table, or Raft meta.
        let final_floor = snapshot_floor.max(recovered.max_seq);
        let next_global_seq = match final_floor.checked_add(1) {
            Some(next) => next,
            None => {
                rollback_promotion(&moved_to_old, &promoted_from_tmp, &mut tmp_cleanup);
                return Err(io_err("snapshot sequence floor overflow"));
            }
        };

        // ── Phase F: Swap mutable write handles & advance sequence/SSI/meta state ──
        *self
            .db
            .heap_file
            .lock()
            .expect("heap_file lock poisoned: fatal invariant") = recovered.heap_file;
        *self
            .db
            .wal
            .lock()
            .expect("wal lock poisoned: fatal invariant") = recovered.wal;
        self.db
            .heap_offset
            .store(recovered.heap_offset, Ordering::Release);
        self.db.global_seq.store(next_global_seq, Ordering::SeqCst);

        // The snapshot replaced the data wholesale, so the committed
        // history must be replaced too — otherwise a node promoted after
        // installing it validates against a history missing every commit
        // the snapshot carried (they never passed through its log apply).
        // The carried markers are ≤ max_seq, which the bump above keeps
        // below everything the node writes next, so they stay ordered
        // correctly against its own future commits.
        self.db.ssi_history().install_from(
            envelope
                .ssi_history
                .into_iter()
                .map(|e| (e.txn_id, e.commit_seq, e.record))
                .collect(),
            envelope.ssi_eviction_floor,
        );
        self.db.ssi_history().advance_eviction_floor(final_floor);
        // Publish the pre-validated 2PC prepared-reservation map infallibly
        // alongside the installed roots and Raft metadata.
        self.db
            .ssi_history()
            .replace_all_prepared_keys(prepared_reservations);

        // Publish in-memory Raft metadata only after disk promotion and
        // storage recovery succeeded so a failed install cannot diverge
        // in-memory metadata from on-disk state.
        *self
            .meta
            .lock()
            .expect("RaftStorage meta lock poisoned: fatal invariant") = next_meta;

        // ── Phase G: Single atomic StorageRoots publish ──
        let new_roots = crate::StorageRoots {
            base_mmap: recovered.base_mmap,
            base_bloom: recovered.base_bloom,
            sstables: recovered.sstables,
            l1_sstables: recovered.l1_sstables,
            memtable: recovered.memtable,
            frozen_memtables: Arc::new(Vec::new()),
            manifest: recovered.manifest,
            heap_reader: recovered.heap_reader,
            heap_generation: self.db.next_heap_generation.fetch_add(1, Ordering::Relaxed),
            read_seq_floor: final_floor,
        };
        self.db.roots.store(Arc::new(new_roots));
        self.db
            .snapshot_install_epoch
            .fetch_add(1, Ordering::SeqCst);
        self.db.block_cache.invalidate_all();

        // ── Phase H: Durably mark completion and retire rollback backup ──
        // Promoted filenames were already synced in Phase D before live
        // publication; durably record `.install_complete` (syncing marker and
        // rollback dir) before retiring backups. If persisting that marker
        // fails, preserve `old_dir` and surface an explicit recovery-required
        // error instead of reporting clean success.
        if let Err(e) = crate::failpoints::maybe_fail("snapshot::write_install_complete")
            .and_then(|()| write_durable_marker(&old_dir.join(INSTALL_COMPLETE_MARKER), b"ok"))
        {
            let msg = format!(
                "snapshot promoted live, but persisting completion marker in '{}' failed ({e}); rollback directory preserved — operator recovery required before restart or next snapshot install",
                old_dir.display()
            );
            // Trip the engine write fence BEFORE releasing `_exclusive` so no
            // mutator can accept new writes while an unresolved rollback
            // directory remains on disk (which fails closed on reopen).
            self.db.trip_write_fence(msg.clone());
            drop(_exclusive);
            return Err(io_err(&msg));
        }
        let _ = retire_completed_rollback_dir(&old_dir);
        self.current_snapshot.store(Some(Arc::new(Snapshot {
            meta: snap_meta.clone(),
            snapshot,
        })));

        // ── Phase I: Release exclusive lock (writers resume on new topology) ──
        drop(_exclusive);

        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        Ok(self.current_snapshot.load_full().as_deref().cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{CommittedLeaderId, EntryPayload, RaftStorage};

    fn open_snapshot_store(dir: &tempfile::TempDir) -> OmniRaftStorage {
        OmniRaftStorage::new(
            OmniKV::open(
                dir.path().join("manifest.json").to_str().unwrap(),
                dir.path().join("wal.bin").to_str().unwrap(),
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn snapshot_history_includes_the_value_visible_at_the_floor() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let mut source = open_snapshot_store(&src);
        let key = "__omnikv_ns:a:b:k";
        let mut batch = WriteBatch::new();
        batch
            .set_with_expiry(key, "original".into(), 4_102_444_800)
            .unwrap();
        source.db.commit_batch(&batch).unwrap();
        source
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
                payload: EntryPayload::Blank,
            }])
            .await
            .unwrap();
        let snapshot = source.build_snapshot().await.unwrap();
        let mut replica = open_snapshot_store(&dst);
        replica
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        let floor = replica.db.load_roots().manifest.read_seq_floor;
        let (seq, _) = replica.db.find_version(key, floor).unwrap().unwrap();
        assert!(seq < floor);
        assert!(matches!(
            replica.db.find(key, floor - 1),
            Err(crate::OmniError::StaleSnapshot { .. })
        ));
        drop(replica);

        let history = || {
            let mut buf = Vec::new();
            crate::embedded::NamespacePlan::export_history(dst.path(), "a:b:k", &mut buf).unwrap();
            serde_json::Deserializer::from_slice(&buf)
                .into_iter::<serde_json::Value>()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let base = serde_json::json!({"sequence": seq, "suffix": "a:b:k", "value": "original", "expires_at": 4_102_444_800_u64});
        assert_eq!(history().as_slice(), std::slice::from_ref(&base));
        let reopened = open_snapshot_store(&dst);
        let mut newer = WriteBatch::new();
        newer.set(key, "updated".into()).unwrap();
        reopened.db.commit_batch(&newer).unwrap();
        drop(reopened);
        let versions = history();
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0]["value"], "updated");
        assert_eq!(versions[1], base);
    }

    #[tokio::test]
    async fn snapshot_carries_embedded_reader_requirement_to_fresh_storage() {
        for guarded in [false, true] {
            let src = tempfile::tempdir().unwrap();
            let dst = tempfile::tempdir().unwrap();
            let scoped = crate::EmbeddedOmniKv::open_dir(src.path())
                .unwrap()
                .scoped("a:b")
                .unwrap();
            scoped.put("k", "scoped").unwrap();
            if guarded {
                scoped.put_with_ttl("expires", "later", 3600).unwrap();
            }
            drop(scoped);
            let mut source = open_snapshot_store(&src);
            let id = |i| LogId::new(CommittedLeaderId::new(1, 1), i);
            let mut entries = vec![Entry {
                log_id: id(1),
                payload: EntryPayload::Membership(openraft::Membership::new(
                    vec![std::collections::BTreeSet::from([1])],
                    std::collections::BTreeSet::<u64>::new(),
                )),
            }];
            if guarded {
                entries.push(Entry {
                    log_id: id(2),
                    payload: EntryPayload::Normal(format!(
                        "OMNI_PROTOCOL_V1 {}",
                        serde_json::to_string(&id(1)).unwrap()
                    )),
                });
            }
            source.apply_to_state_machine(&entries).await.unwrap();
            let snapshot = source.build_snapshot().await.unwrap();
            let mut replica = open_snapshot_store(&dst);
            let mut image: serde_json::Value =
                serde_json::from_slice(snapshot.snapshot.get_ref()).unwrap();
            let version = if guarded { SNAPSHOT_V8 } else { SNAPSHOT_V7 };
            assert_eq!(image["version"], version);
            image["version"] = if guarded { SNAPSHOT_V7 } else { SNAPSHOT_V8 }.into();
            let invalid = Box::new(SnapshotData::new(serde_json::to_vec(&image).unwrap()));
            assert!(
                replica
                    .install_snapshot(&snapshot.meta, invalid)
                    .await
                    .is_err()
            );
            assert_eq!(replica.db.load_roots().manifest.format_version, 1);
            replica
                .install_snapshot(&snapshot.meta, snapshot.snapshot)
                .await
                .unwrap();
            assert_eq!(
                replica.db.load_roots().manifest.format_version,
                crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES
            );
            assert_eq!(
                replica.db.guarded_protocol_record().unwrap().is_some(),
                guarded
            );
            let rebuilt = replica.build_snapshot().await.unwrap();
            let header: SnapshotHeader =
                serde_json::from_slice(rebuilt.snapshot.get_ref()).unwrap();
            assert_eq!(header.version, version);
            drop(replica);
            let reopened = open_snapshot_store(&dst);
            assert_eq!(
                reopened.db.load_roots().manifest.format_version,
                crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES
            );
            let read = |key| reopened.db.find_latest_internal(key).unwrap();
            assert_eq!(read("__omnikv_ns;a:b!k").as_deref(), Some("scoped"));
            assert_eq!(read("__omnikv_ns;a!b:k"), None);
            if guarded {
                assert_eq!(read("__omnikv_ns;a:b!expires").as_deref(), Some("later"));
            }
            drop(reopened);
            let err = crate::EmbeddedOmniKv::open_dir(dst.path())
                .err()
                .expect("opened a Raft snapshot for local writes");
            assert!(err.to_string().contains("Raft"), "{err}");
        }
    }

    #[tokio::test]
    async fn snapshot_does_not_infer_manifest_version_from_a_raw_key() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let mut source = open_snapshot_store(&src);
        source
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
                payload: EntryPayload::Normal("SET __omnikv_ns; v2".into()),
            }])
            .await
            .unwrap();
        let snapshot = source.build_snapshot().await.unwrap();
        let mut replica = open_snapshot_store(&dst);
        replica
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        assert_eq!(
            replica
                .db
                .find_latest_internal("__omnikv_ns;")
                .unwrap()
                .as_deref(),
            Some("v2")
        );
        assert_eq!(replica.db.load_roots().manifest.format_version, 1);
        drop(replica);
        assert!(crate::EmbeddedOmniKv::open_dir(dst.path()).is_err());
    }

    #[tokio::test]
    async fn snapshot_preserves_absolute_expiry_across_install_and_restart() {
        let src = tempfile::tempdir().unwrap();
        let dst = tempfile::tempdir().unwrap();
        let mut source = open_snapshot_store(&src);
        let deadline = u64::MAX - 1;
        let mut batch = WriteBatch::new();
        batch.set_with_expiry("a", "live".into(), deadline).unwrap();
        batch.set("b", "permanent".into()).unwrap();
        batch
            .set_with_expiry("c", "in transit".into(), deadline)
            .unwrap();
        batch.set_with_expiry("d", "expired".into(), 1).unwrap();
        let command = crate::raft_command::RaftCommand::from_batch(&batch).unwrap();
        source
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
                payload: EntryPayload::Normal(command.encode()),
            }])
            .await
            .unwrap();
        source.db.flush_memtable_to_disk(1).unwrap();
        let snapshot = source.build_snapshot().await.unwrap();
        let mut image: serde_json::Value =
            serde_json::from_slice(snapshot.snapshot.get_ref()).unwrap();
        assert_eq!(image["version"], SNAPSHOT_V5);
        assert_eq!(
            image["entries"],
            serde_json::json!([
                ["a", "live", deadline],
                ["b", "permanent", 0],
                ["c", "in transit", deadline],
            ])
        );

        let mut replica = open_snapshot_store(&dst);
        let bytes = |image: &serde_json::Value| {
            Box::new(SnapshotData::new(serde_json::to_vec(image).unwrap()))
        };
        for version in [SNAPSHOT_V3, SNAPSHOT_V6, 99] {
            let mut invalid = image.clone();
            invalid["version"] = version.into();
            assert!(
                replica
                    .install_snapshot(&snapshot.meta, bytes(&invalid))
                    .await
                    .is_err()
            );
        }
        for row in [
            serde_json::json!(["a", "live"]),
            serde_json::json!(["a", "live", -1]),
        ] {
            let mut invalid = image.clone();
            invalid["entries"][0] = row;
            assert!(
                replica
                    .install_snapshot(&snapshot.meta, bytes(&invalid))
                    .await
                    .is_err()
            );
        }
        assert!(replica.get_current_snapshot().await.unwrap().is_none());
        // Simulate a deadline passing in transit without sleeping.
        image["entries"][2][2] = 1.into();
        replica
            .install_snapshot(&snapshot.meta, bytes(&image))
            .await
            .unwrap();
        assert_eq!(replica.db.find_latest_internal("c").unwrap(), None);
        drop(replica);
        let mut reopened = open_snapshot_store(&dst);
        assert_eq!(reopened.db.find_latest_internal("c").unwrap(), None);
        let (mut logs, mut state) = openraft::storage::Adaptor::new(reopened.clone());
        openraft::StorageHelper::new(&mut logs, &mut state)
            .get_initial_state()
            .await
            .unwrap();
        let rebuilt = reopened.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(rebuilt.meta.last_log_id, snapshot.meta.last_log_id);
        let image: serde_json::Value = serde_json::from_slice(rebuilt.snapshot.get_ref()).unwrap();
        assert_eq!(
            image["entries"],
            serde_json::json!([["a", "live", deadline], ["b", "permanent", 0],])
        );
    }

    fn escaped_protocol_entry(index: u64) -> String {
        let id = |i| LogId::new(CommittedLeaderId::new(1, 1), i);
        let entry = Entry::<TypeConfig> {
            log_id: id(index),
            payload: EntryPayload::Normal(format!(
                "OMNI_PROTOCOL_V1 {}",
                serde_json::to_string(&id(1)).unwrap()
            )),
        };
        serde_json::to_string(&entry)
            .unwrap()
            .replace("OMNI_PROTOCOL_V1 ", r"\u004fMNI_PROTOCOL_V1\u0020")
    }

    #[test]
    fn protocol_check_decodes_escaped_entries_on_raw_append() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let storage = OmniRaftStorage::new(db);
        let raw = escaped_protocol_entry(2);
        assert!(!raw.contains(crate::raft_command::PROTOCOL_V1));
        let ordinary = escaped_protocol_entry(1).replace(r"\u004fMNI", r"SET k \u004fMNI");
        storage.append_log(1, &ordinary).unwrap();
        assert_eq!(storage.db.load_roots().manifest.format_version, 1);
        storage.append_log(2, &raw).unwrap();
        assert_eq!(storage.read_log(2).as_deref(), Some(raw.as_str()));
        assert_eq!(
            crate::Manifest::load(manifest.to_str().unwrap())
                .unwrap()
                .format_version,
            crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL
        );
    }

    #[test]
    fn protocol_check_upgrades_exhausted_storage_without_enabling_writes() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let path = manifest.to_str().unwrap();
        let open = || OmniKV::open(path, wal.to_str().unwrap()).unwrap();
        let db = open();
        let mut batch = WriteBatch::new();
        batch.set("keep", "readable".into()).unwrap();
        batch
            .set(
                &format!("{RAFT_LOG_PREFIX}{:020}", 2),
                "OMNI_PROTOCOL_V1 pending".into(),
            )
            .unwrap();
        db.commit_batch_local(&batch).unwrap();
        drop(db);
        let mut legacy = crate::Manifest::load(path).unwrap();
        legacy.read_seq_floor = u64::MAX;
        legacy.max_seq = u64::MAX;
        legacy.save(path).unwrap();
        for _ in 0..2 {
            let db = open();
            assert_eq!(
                crate::Manifest::load(path).unwrap().format_version,
                crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL
            );
            assert!(db.is_write_fenced());
            assert_eq!(
                db.find_latest_internal("keep").unwrap().as_deref(),
                Some("readable")
            );
            assert!(db.commit_batch_local(&batch).is_err());
            assert!(db.compact_sstables().is_err());
        }
    }

    #[tokio::test]
    async fn protocol_check_skips_verified_logs_but_detects_legacy_overwrites() {
        for (flush, legacy_meta) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let manifest = dir.path().join("manifest.json");
            let wal = dir.path().join("wal.bin");
            let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
            let id = |index| LogId::new(CommittedLeaderId::new(1, 1), index);
            let mut storage = OmniRaftStorage::new(open());
            storage
                .append_to_log((1..=257).map(|index| Entry {
                    log_id: id(index),
                    payload: EntryPayload::Normal(format!("SET startup-probe {index}")),
                }))
                .await
                .unwrap();
            if flush {
                storage.db.flush_memtable_to_disk(1).unwrap();
            }
            drop(storage);

            let db = open();
            assert_eq!(db.load_roots().manifest.format_version, 1);
            assert!(
                db.block_cache
                    .iter()
                    .all(|(_, value)| !value.contains("startup-probe"))
            );
            let mut meta = OmniRaftStorage::read_meta(&db);
            assert!(meta.protocol_log_checked);
            assert_eq!(meta.last_log_id, Some(id(257)));

            // A legacy append either stops before saving metadata or replaces it without the flag.
            let mut batch = WriteBatch::new();
            batch
                .set(
                    &format!("{RAFT_LOG_PREFIX}{:020}", 257),
                    escaped_protocol_entry(257),
                )
                .unwrap();
            if legacy_meta {
                meta.protocol_log_checked = false;
                batch
                    .set(RAFT_META_KEY, serde_json::to_string(&meta).unwrap())
                    .unwrap();
            }
            db.commit_batch_local(&batch).unwrap();
            if flush {
                db.flush_memtable_to_disk(2).unwrap();
            }
            drop(db);

            let db = open();
            assert_eq!(
                db.load_roots().manifest.format_version,
                crate::MANIFEST_FORMAT_VERSION_RAFT_PROTOCOL
            );
            assert!(db.guarded_protocol_record().unwrap().is_none());
        }
    }

    // A legacy replica advances its bookmark without touching the protocol key.
    fn replay_legacy_metadata(storage: &OmniRaftStorage, entries: &[Entry<TypeConfig>]) {
        let mut meta = OmniRaftStorage::read_meta(&storage.db);
        for entry in entries {
            match &entry.payload {
                EntryPayload::Normal(data)
                    if data.starts_with(crate::raft_command::PROTOCOL_V1) => {}
                EntryPayload::Membership(m) => {
                    meta.membership = StoredMembership::new(Some(entry.log_id), m.clone());
                }
                _ => panic!("unexpected entry in legacy replay"),
            }
            meta.last_applied = Some(entry.log_id);
        }
        meta.protocol_log_checked = false;
        let mut batch = WriteBatch::new();
        batch
            .set(RAFT_META_KEY, serde_json::to_string(&meta).unwrap())
            .unwrap();
        storage.db.commit_batch_local(&batch).unwrap();
    }

    #[tokio::test]
    async fn protocol_record_recovery_after_legacy_membership_replay() {
        use std::collections::BTreeSet;
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let open = || {
            let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
            OmniRaftStorage::new(db)
        };
        let id = |index| LogId::new(CommittedLeaderId::new(1, 1), index);
        let membership = |index, nodes: BTreeSet<u64>| Entry {
            log_id: id(index),
            payload: EntryPayload::Membership(openraft::Membership::new(
                vec![BTreeSet::from([1])],
                nodes,
            )),
        };
        let protocol = |index, config| Entry {
            log_id: id(index),
            payload: EntryPayload::Normal(format!(
                "OMNI_PROTOCOL_V1 {}",
                serde_json::to_string(&id(config)).unwrap()
            )),
        };
        let entries = vec![
            membership(1, BTreeSet::new()),
            Entry {
                log_id: id(2),
                payload: EntryPayload::Normal("SET live saved".into()),
            },
            protocol(3, 1),
            protocol(4, 1),
            membership(5, BTreeSet::from([2])),
        ];
        let mut storage = open();
        storage.append_to_log(entries.clone()).await.unwrap();
        storage.apply_to_state_machine(&entries[..3]).await.unwrap();
        let first = storage.db.guarded_protocol_record().unwrap().unwrap();
        assert_eq!(first.recorded_at, id(3));
        drop(storage);

        let mut legacy = open();
        let pending = legacy.try_get_log_entries(4..=5).await.unwrap();
        replay_legacy_metadata(&legacy, &pending);
        drop(legacy);

        let mut upgraded = open();
        let (applied, config) = upgraded.last_applied_state().await.unwrap();
        assert_eq!(applied, Some(id(5)));
        assert_eq!(*config.log_id(), Some(id(5)));
        assert!(config.membership().learner_ids().eq([2]));
        let err = upgraded.db.guarded_protocol_record().unwrap_err();
        assert!(
            err.to_string().contains("disagrees with Raft metadata"),
            "{err}"
        );
        #[cfg(feature = "raft-guarded-writes")]
        assert!(
            upgraded
                .db
                .guarded_protocol_covers(&config, applied)
                .is_err()
        );
        let Err(err) = upgraded.build_snapshot().await else {
            panic!("snapshot accepted stale protocol record");
        };
        assert!(
            err.to_string()
                .contains("inconsistent guarded protocol record"),
            "{err}"
        );

        let retry = vec![protocol(6, 1), protocol(7, 5)];
        upgraded.append_to_log(retry.clone()).await.unwrap();
        let stale = upgraded.apply_to_state_machine(&retry[..1]).await.unwrap();
        assert_eq!(stale, ["ERR"]);
        assert!(upgraded.db.guarded_protocol_record().is_err());
        let fresh = upgraded.apply_to_state_machine(&retry[1..]).await.unwrap();
        assert_eq!(fresh, [crate::raft_command::PROTOCOL_RECORDED]);
        drop(upgraded);

        let mut recovered = open();
        let record = recovered.db.guarded_protocol_record().unwrap().unwrap();
        assert_eq!(record.membership_log_id, id(5));
        assert_eq!(record.recorded_at, id(7));
        assert!(recovered.get_current_snapshot().await.unwrap().is_none());
        let mut builder = recovered.get_snapshot_builder().await;
        let mut built = builder.build_snapshot().await.unwrap();
        let cached = recovered.get_current_snapshot().await.unwrap().unwrap();
        assert!(std::ptr::eq(
            built.snapshot.get_ref(),
            cached.snapshot.get_ref()
        ));
        tokio::io::AsyncWriteExt::write_all(&mut built.snapshot, b"bad")
            .await
            .unwrap();
        let snapshot = recovered.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.meta, built.meta);
        let envelope: SnapshotEnvelope =
            serde_json::from_slice(snapshot.snapshot.get_ref()).unwrap();
        assert_eq!(envelope.version, SNAPSHOT_V4);
        assert_eq!(envelope.guarded_protocol, Some(record));
        assert_eq!(envelope.entries, [("live".to_owned(), "saved".to_owned())]);

        #[cfg(feature = "raft-guarded-writes")]
        {
            let dest = tempfile::tempdir().unwrap();
            let db = OmniKV::open(
                dest.path().join("manifest.json").to_str().unwrap(),
                dest.path().join("wal.bin").to_str().unwrap(),
            )
            .unwrap();
            let mut replica = OmniRaftStorage::new(db);
            replica
                .install_snapshot(&snapshot.meta, snapshot.snapshot.clone())
                .await
                .unwrap();
            let malformed = Box::new(SnapshotData::new(b"{}".to_vec()));
            assert!(
                replica
                    .install_snapshot(&snapshot.meta, malformed)
                    .await
                    .is_err()
            );
            let saved = replica.get_current_snapshot().await.unwrap().unwrap();
            assert_eq!(saved.meta, snapshot.meta);
            assert_eq!(saved.snapshot, snapshot.snapshot);
            assert!(std::ptr::eq(
                saved.snapshot.get_ref(),
                snapshot.snapshot.get_ref()
            ));
            let db = &replica.db;
            assert!(db.guarded_protocol_covers(&config, Some(id(7))).unwrap());
            assert!(!db.guarded_protocol_covers(&config, Some(id(6))).unwrap());
            let other = StoredMembership::new(
                Some(id(5)),
                openraft::Membership::new(vec![BTreeSet::from([1])], BTreeSet::from([3])),
            );
            assert!(!db.guarded_protocol_covers(&other, Some(id(7))).unwrap());

            db.require_manifest_version(crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES)
                .unwrap();
            replica
                .install_snapshot(&snapshot.meta, snapshot.snapshot)
                .await
                .unwrap();
            assert_eq!(
                crate::Manifest::load(dest.path().join("manifest.json").to_str().unwrap())
                    .unwrap()
                    .format_version,
                crate::MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES
            );
        }
    }

    #[tokio::test]
    async fn delete_conflict_logs_since_rejects_corrupt_predecessor_above_purge_floor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);

        storage
            .append_to_log(vec![
                Entry {
                    log_id: LogId::new(leader1, 1),
                    payload: EntryPayload::Normal("SET k1 v1".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 2),
                    payload: EntryPayload::Normal("SET k2 v2".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 3),
                    payload: EntryPayload::Normal("SET k3 v3".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 4),
                    payload: EntryPayload::Normal("SET k4 v4".into()),
                },
            ])
            .await
            .expect("append logs");
        storage
            .purge_logs_upto(LogId::new(leader1, 1))
            .await
            .expect("purge index 1");

        // Corrupt predecessor index 3 (above purge floor 1) directly in local storage.
        let mut corrupt_wb = WriteBatch::new();
        corrupt_wb
            .set(&format!("{RAFT_LOG_PREFIX}{:020}", 3u64), "{corrupt".into())
            .expect("stage corrupt log");
        db.commit_batch_local(&corrupt_wb)
            .expect("commit corrupt log");

        assert!(
            storage
                .delete_conflict_logs_since(LogId::new(leader1, 4))
                .await
                .is_err(),
            "corrupt predecessor above purge floor must return StorageError"
        );
        assert_eq!(
            storage
                .get_log_state()
                .await
                .expect("log state")
                .last_log_id,
            Some(LogId::new(leader1, 4)),
            "failed truncation must not report purge floor as last_log_id"
        );
    }

    #[tokio::test]
    async fn try_get_log_entries_fails_closed_on_corrupt_entry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);

        storage
            .append_to_log(vec![
                Entry {
                    log_id: LogId::new(leader1, 1),
                    payload: EntryPayload::Normal("SET k1 v1".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 2),
                    payload: EntryPayload::Normal("SET k2 v2".into()),
                },
            ])
            .await
            .expect("append logs");

        let mut corrupt_wb = WriteBatch::new();
        corrupt_wb
            .set(
                &format!("{RAFT_LOG_PREFIX}{:020}", 2u64),
                "{corrupt_log".into(),
            )
            .expect("stage corrupt log");
        db.commit_batch_local(&corrupt_wb)
            .expect("commit corrupt log");

        let err = storage
            .try_get_log_entries(1..=2)
            .await
            .expect_err("corrupt raft log entry must fail closed instead of silently truncating");
        assert!(
            err.to_string().contains("corrupt raft log at index 2"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn delete_conflict_logs_since_truncates_multi_chunk_tail_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);

        let total = WriteBatch::MAX_OPS as u64 + 25;
        let entries: Vec<Entry<TypeConfig>> = (1..=total)
            .map(|idx| Entry {
                log_id: LogId::new(leader1, idx),
                payload: EntryPayload::Blank,
            })
            .collect();
        storage.append_to_log(entries).await.expect("append tail");

        storage
            .delete_conflict_logs_since(LogId::new(leader1, 3))
            .await
            .expect("high-to-low chunked conflict truncation must succeed");

        assert_eq!(
            storage
                .get_log_state()
                .await
                .expect("log state")
                .last_log_id,
            Some(LogId::new(leader1, 2))
        );
        let reloaded = OmniRaftStorage::new(db);
        assert!(
            reloaded.read_log(2).is_some(),
            "surviving entry 2 must remain on disk"
        );
        assert_eq!(
            reloaded.read_log(3),
            None,
            "conflict start entry 3 must be deleted"
        );
        assert_eq!(
            reloaded.read_log(total),
            None,
            "conflict tail end entry must be deleted"
        );
    }

    #[tokio::test]
    async fn purge_logs_upto_persists_floor_per_chunk_and_handles_exact_cap_minus_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);

        let exact_cap_minus_one = WriteBatch::MAX_OPS.saturating_sub(1) as u64;
        let total = exact_cap_minus_one + 15;
        let entries: Vec<Entry<TypeConfig>> = (1..=total)
            .map(|idx| Entry {
                log_id: LogId::new(leader1, idx),
                payload: EntryPayload::Blank,
            })
            .collect();
        storage.append_to_log(entries).await.expect("append logs");

        // Purge exactly MAX_OPS - 1 entries (single atomic chunk with meta).
        storage
            .purge_logs_upto(LogId::new(leader1, exact_cap_minus_one))
            .await
            .expect("exact cap-1 purge must succeed");
        assert_eq!(
            storage
                .get_log_state()
                .await
                .expect("log state")
                .last_purged_log_id,
            Some(LogId::new(leader1, exact_cap_minus_one))
        );
        assert_eq!(storage.read_log(exact_cap_minus_one), None);
        assert!(storage.read_log(exact_cap_minus_one + 1).is_some());

        // Purge a multi-chunk range cleanly and verify reloaded floor.
        let more_start = total + 1;
        let more_end = more_start + WriteBatch::MAX_OPS as u64 + 10;
        let more_entries: Vec<Entry<TypeConfig>> = (more_start..=more_end)
            .map(|idx| Entry {
                log_id: LogId::new(leader1, idx),
                payload: EntryPayload::Blank,
            })
            .collect();
        storage
            .append_to_log(more_entries)
            .await
            .expect("append second wave");
        storage
            .purge_logs_upto(LogId::new(leader1, more_end - 2))
            .await
            .expect("multi-chunk purge must succeed");

        let mut reloaded = OmniRaftStorage::new(db);
        let state = reloaded.meta.lock().expect("meta lock").last_purged_log_id;
        assert_eq!(state, Some(LogId::new(leader1, more_end - 2)));
        assert_eq!(reloaded.read_log(more_end - 2), None);
        assert!(reloaded.read_log(more_end - 1).is_some());

        // Purging an older LogId must be a no-op and never regress `last_purged_log_id`.
        reloaded
            .purge_logs_upto(LogId::new(leader1, 500))
            .await
            .expect("older purge must succeed as no-op");
        let after_older = reloaded.meta.lock().expect("meta lock").last_purged_log_id;
        assert_eq!(after_older, Some(LogId::new(leader1, more_end - 2)));
    }

    #[tokio::test]
    async fn build_snapshot_propagates_heap_read_error_instead_of_truncating() {
        use openraft::RaftSnapshotBuilder;
        use std::io::{Seek, SeekFrom, Write};

        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);

        storage
            .apply_to_state_machine(&[
                Entry {
                    log_id: LogId::new(leader1, 1),
                    payload: EntryPayload::Normal("SET snap_a val_a".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 2),
                    payload: EntryPayload::Normal("SET snap_b val_b".into()),
                },
                Entry {
                    log_id: LogId::new(leader1, 3),
                    payload: EntryPayload::Normal("SET snap_c val_c".into()),
                },
            ])
            .await
            .expect("apply snapshot entries");

        // Corrupt bytes inside the active heap file so reading stored values
        // fails CRC verification instead of returning a truncated snapshot.
        let heap_path = db.load_roots().manifest.heap_path.clone();
        let mut heap = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&heap_path)
            .expect("open heap file");
        let heap_len = heap.metadata().expect("heap metadata").len();
        assert!(heap_len > 0, "heap must hold committed entries");
        heap.seek(SeekFrom::Start(0)).expect("seek heap");
        heap.write_all(&vec![0xFFu8; heap_len as usize])
            .expect("corrupt heap bytes");
        heap.sync_all().expect("sync corrupted heap");
        drop(heap);

        let err = storage
            .build_snapshot()
            .await
            .expect_err("heap CRC error during snapshot capture must fail closed");
        assert!(
            err.to_string().contains("snapshot heap read failed"),
            "unexpected snapshot error: {err}"
        );
    }

    #[tokio::test]
    async fn purge_logs_upto_rejects_corrupt_and_mismatched_intermediate_boundaries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);
        let boundary = WriteBatch::MAX_OPS as u64 - 1;
        let total = boundary + 5;

        let mut chunk = Vec::with_capacity(2_500);
        for idx in 1..=total {
            chunk.push(Entry {
                log_id: LogId::new(leader1, idx),
                payload: EntryPayload::Blank,
            });
            if chunk.len() == 2_500 {
                storage
                    .append_to_log(std::mem::take(&mut chunk))
                    .await
                    .expect("append chunk");
            }
        }
        if !chunk.is_empty() {
            storage.append_to_log(chunk).await.expect("append tail");
        }

        // Case 1: invalid JSON at intermediate boundary must fail BEFORE deleting the chunk.
        storage
            .append_log(boundary, "{corrupt json")
            .expect("seed corrupt boundary");
        let err = storage
            .purge_logs_upto(LogId::new(leader1, total))
            .await
            .expect_err("corrupt intermediate boundary must fail");
        assert!(err.to_string().contains("corrupt Raft log entry"));
        assert!(storage.read_log(1).is_some(), "chunk 1 must stay intact");
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );

        // Case 2: valid JSON with mismatched index at boundary must also fail closed.
        let wrong_entry: Entry<TypeConfig> = Entry {
            log_id: LogId::new(leader1, boundary + 42),
            payload: EntryPayload::Blank,
        };
        let wrong_json = serde_json::to_string(&wrong_entry).expect("serialize mismatched entry");
        storage
            .append_log(boundary, &wrong_json)
            .expect("seed mismatched boundary");
        let err2 = storage
            .purge_logs_upto(LogId::new(leader1, total))
            .await
            .expect_err("mismatched boundary index must fail");
        assert!(err2.to_string().contains("mismatched Raft log index"));
        assert!(
            storage.read_log(1).is_some(),
            "chunk 1 must still stay intact"
        );
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );
    }

    #[tokio::test]
    async fn apply_to_state_machine_persists_last_applied_with_each_intermediate_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader = CommittedLeaderId::new(1, 1);

        // Entry 1 reserves key `k_atom` via a durable 2PC PREPARED record.
        let prep_entry = serde_json::json!({
            "txn_id": [1, 1],
            "node_id": 10,
            "state": "PREPARED",
            "writes": [{"node_id": 10, "key": "k_atom", "value": "prep", "ttl": 0}],
            "prepare_seq": 1,
            "commit_seq": null,
            "snapshot_imported": false
        });
        let mut b1 = WriteBatch::new();
        b1.set("__2PC_PREPARE__/10/1_1", prep_entry.to_string())
            .expect("stage prepare");
        let cmd1 = crate::raft_command::RaftCommand::from_batch(&b1)
            .unwrap()
            .encode();
        storage
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(leader, 1),
                payload: EntryPayload::Normal(cmd1),
            }])
            .await
            .expect("apply prepare");

        // Entry 2 tries to write reserved `k_atom` (rejected ERR);
        // Entry 3 aborts owner (flushed atomically with last_applied=3 before entry 4);
        // Entry 4 writes `k_atom` touching the same key so entry 3 must flush first.
        let mut b2 = WriteBatch::new();
        b2.set("k_atom", "must_reject".into()).expect("stage b2");
        let abort_entry = serde_json::json!({
            "txn_id": [1, 1],
            "node_id": 10,
            "state": "ABORTED",
            "writes": [],
            "prepare_seq": 0,
            "commit_seq": null,
            "snapshot_imported": false
        });
        let mut b3 = WriteBatch::new();
        b3.set("__2PC_PREPARE__/10/1_1", abort_entry.to_string())
            .expect("stage abort");
        let mut b4 = WriteBatch::new();
        b4.set("__2PC_PREPARE__/10/1_1", abort_entry.to_string())
            .expect("stage touch");
        b4.set("k_atom", "after_abort".into()).expect("stage write");

        let res = storage
            .apply_to_state_machine(&[
                Entry {
                    log_id: LogId::new(leader, 2),
                    payload: EntryPayload::Normal(
                        crate::raft_command::RaftCommand::from_batch(&b2)
                            .unwrap()
                            .encode(),
                    ),
                },
                Entry {
                    log_id: LogId::new(leader, 3),
                    payload: EntryPayload::Normal(
                        crate::raft_command::RaftCommand::from_batch(&b3)
                            .unwrap()
                            .encode(),
                    ),
                },
                Entry {
                    log_id: LogId::new(leader, 4),
                    payload: EntryPayload::Normal(
                        crate::raft_command::RaftCommand::from_batch(&b4)
                            .unwrap()
                            .encode(),
                    ),
                },
            ])
            .await
            .expect("apply entries 2..=4");
        assert_eq!(res[0], "ERR");
        assert_ne!(res[1], "ERR");
        assert_ne!(res[2], "ERR");
        // Verify durable meta persisted AT the intermediate abort commit marker
        // already covers entries 2 (rejected) and 3 (abort) before entry 4 flushed.
        let abort_marker: u64 = res[1].parse().expect("parse abort commit marker");
        let mid_meta_raw = db
            .find(RAFT_META_KEY, abort_marker)
            .expect("read intermediate meta")
            .expect("intermediate meta present");
        let mid_meta: RaftStateMeta =
            serde_json::from_str(&mid_meta_raw).expect("parse intermediate meta");
        assert_eq!(
            mid_meta.last_applied,
            Some(LogId::new(leader, 3)),
            "intermediate flush must persist last_applied=3 atomically at abort marker"
        );
        // Verify durable meta persisted alongside the final flush covers all 4 entries.
        let meta_raw = db
            .find_latest_internal(RAFT_META_KEY)
            .expect("read meta")
            .expect("meta present");
        let meta: RaftStateMeta = serde_json::from_str(&meta_raw).expect("parse meta");
        assert_eq!(meta.last_applied, Some(LogId::new(leader, 4)));
        assert_eq!(
            db.find_latest_internal("k_atom").expect("read k_atom"),
            Some("after_abort".into())
        );
    }

    #[tokio::test]
    async fn install_snapshot_refuses_promotion_when_unresolved_rollback_dir_exists() {
        use openraft::RaftSnapshotBuilder;

        let src_dir = tempfile::tempdir().expect("src tempdir");
        let src_db = OmniKV::open(
            src_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("src manifest"),
            src_dir.path().join("wal.bin").to_str().expect("src wal"),
        )
        .expect("open src db");
        let mut src_storage = OmniRaftStorage::new(src_db);
        let leader = CommittedLeaderId::new(1, 1);
        src_storage
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(leader, 1),
                payload: EntryPayload::Normal("SET snap_k v1".into()),
            }])
            .await
            .expect("apply src");
        let snapshot = src_storage.build_snapshot().await.expect("build snapshot");

        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut dst_storage = OmniRaftStorage::new(dst_db);

        // Plant an unresolved rollback directory containing the original manifest copy.
        let unresolved = dst_dir.path().join("old_snapshot_unresolved");
        std::fs::create_dir_all(&unresolved).expect("create unresolved dir");
        let sentinel = unresolved.join("manifest.json");
        std::fs::write(&sentinel, b"original-manifest-backup").expect("write sentinel");

        let err = dst_storage
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect_err(
                "install_snapshot must refuse promotion when unresolved rollback dir exists",
            );
        assert!(
            err.to_string()
                .contains("unresolved snapshot rollback directory"),
            "unexpected error: {err}"
        );
        assert_eq!(
            std::fs::read(&sentinel).expect("sentinel must survive untouched"),
            b"original-manifest-backup"
        );
    }

    #[tokio::test]
    async fn purge_logs_upto_rejects_corrupt_or_mismatched_final_target_log_id() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);
        let leader2 = CommittedLeaderId::new(2, 1);

        let entries: Vec<Entry<TypeConfig>> = (1..=5)
            .map(|idx| Entry {
                log_id: LogId::new(leader1, idx),
                payload: EntryPayload::Blank,
            })
            .collect();
        storage.append_to_log(entries).await.expect("append logs");

        // Mismatched term/leader at the final purge target must fail closed
        // before deleting any log entries.
        let err = storage
            .purge_logs_upto(LogId::new(leader2, 5))
            .await
            .expect_err("mismatched final target LogId must fail");
        assert!(
            err.to_string().contains("mismatched Raft log id"),
            "unexpected error: {err}"
        );
        assert!(storage.read_log(1).is_some(), "entry 1 must remain intact");
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );

        // Corrupt JSON at the final purge target must also fail closed.
        storage
            .append_log(5, "{corrupt target json")
            .expect("seed corrupt target");
        let err2 = storage
            .purge_logs_upto(LogId::new(leader1, 5))
            .await
            .expect_err("corrupt final target entry must fail");
        assert!(
            err2.to_string()
                .contains("corrupt Raft log entry at purge target"),
            "unexpected error: {err2}"
        );
        assert!(storage.read_log(1).is_some(), "entry 1 must remain intact");
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );

        // When the final target entry is absent (e.g., snapshot already moved
        // past local log), advancing the purge floor remains permitted.
        let mut del = WriteBatch::new();
        del.delete(&format!("{RAFT_LOG_PREFIX}{:020}", 5))
            .expect("stage delete target");
        db.commit_batch_local(&del).expect("delete target entry");
        storage
            .purge_logs_upto(LogId::new(leader1, 5))
            .await
            .expect("purge past absent target entry should succeed");
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            Some(LogId::new(leader1, 5))
        );
        assert_eq!(storage.read_log(1), None);
    }

    #[tokio::test]
    async fn install_snapshot_retires_empty_and_completed_rollback_dirs_without_wedging() {
        use openraft::RaftSnapshotBuilder;

        let src_dir = tempfile::tempdir().expect("src tempdir");
        let src_db = OmniKV::open(
            src_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("src manifest"),
            src_dir.path().join("wal.bin").to_str().expect("src wal"),
        )
        .expect("open src db");
        let mut src_storage = OmniRaftStorage::new(src_db);
        let leader = CommittedLeaderId::new(1, 1);
        src_storage
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(leader, 1),
                payload: EntryPayload::Normal("SET snap_k v_ok".into()),
            }])
            .await
            .expect("apply src");
        let snapshot = src_storage.build_snapshot().await.expect("build snapshot");

        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut dst_storage = OmniRaftStorage::new(dst_db.clone());

        // 1. Empty rollback dir left by a crash between removing `.install_complete`
        //    and removing the empty directory must NOT wedge future installs.
        let empty_old = dst_dir.path().join("old_snapshot_empty_crash");
        std::fs::create_dir_all(&empty_old).expect("create empty rollback dir");

        // 2. Completed rollback dir with `.install_complete` and leftover backup file
        //    must be retired cleanly (removing backup files before the marker).
        let completed_old = dst_dir.path().join("old_snapshot_completed_retry");
        std::fs::create_dir_all(&completed_old).expect("create completed rollback dir");
        std::fs::write(completed_old.join("stale_backup.bin"), b"stale")
            .expect("write stale backup");
        write_durable_marker(&completed_old.join(INSTALL_COMPLETE_MARKER), b"ok")
            .expect("write durable install-complete marker");

        // 3. Direct guard check: `retire_completed_rollback_dir` refuses to touch
        //    a directory carrying `.rollback_failed` even if `.install_complete` exists.
        let conflicted_dir = tempfile::tempdir().expect("conflicted tempdir");
        std::fs::write(conflicted_dir.path().join("keep.bin"), b"keep").expect("write keep");
        std::fs::write(conflicted_dir.path().join(INSTALL_COMPLETE_MARKER), b"ok")
            .expect("write complete marker");
        std::fs::write(
            conflicted_dir.path().join(ROLLBACK_FAILED_MARKER),
            b"rollback_incomplete",
        )
        .expect("write failed marker");
        assert!(
            retire_completed_rollback_dir(conflicted_dir.path()).is_err(),
            "directory marked rollback_failed must never be retired automatically"
        );
        assert!(conflicted_dir.path().join("keep.bin").exists());

        dst_storage
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("install_snapshot must succeed past empty and completed rollback dirs");

        assert!(
            !empty_old.exists(),
            "empty rollback directory must be removed"
        );
        assert!(
            !completed_old.exists(),
            "completed rollback directory must be retired"
        );
        assert_eq!(
            dst_db
                .find_latest_internal("snap_k")
                .expect("read installed key"),
            Some("v_ok".into())
        );
    }

    #[tokio::test]
    async fn purge_logs_upto_advances_over_empty_local_prefix_past_batch_cap() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader = CommittedLeaderId::new(1, 1);

        // Seed index 0 (initial membership log entry) and a durable vote under
        // both the RaftStorage trait and legacy `__sys__/raft/log/vote` key.
        let vote = Vote::new(1, 1);
        RaftStorage::save_vote(&mut storage, &vote)
            .await
            .expect("save trait vote");
        storage
            .save_vote("{\"term\":1,\"node_id\":1}")
            .expect("save raw log-prefix vote");
        storage
            .append_to_log(vec![Entry {
                log_id: LogId::new(CommittedLeaderId::new(0, 0), 0),
                payload: EntryPayload::Blank,
            }])
            .await
            .expect("append index 0");

        // No local log entries exist past index 0, and target index exceeds MAX_OPS.
        let target = LogId::new(leader, WriteBatch::MAX_OPS as u64 + 2_000);
        storage
            .purge_logs_upto(target)
            .await
            .expect("purge over empty local prefix past batch cap must succeed");
        assert_eq!(
            storage.read_log(0),
            None,
            "log index 0 must be purged when last_purged_log_id started at None"
        );
        let reloaded = OmniRaftStorage::new(db.clone());
        {
            let meta = reloaded.meta.lock().expect("meta lock");
            assert_eq!(
                meta.last_purged_log_id,
                Some(target),
                "persisted RAFT_META_KEY must reflect advanced purge floor"
            );
            assert_eq!(
                meta.last_log_id,
                Some(target),
                "persisted last_log_id must advance to purge floor when no local entries remain"
            );
        }

        // Purging at u64::MAX must never overflow or delete `__sys__/raft/log/vote`.
        let max_target = LogId::new(leader, u64::MAX);
        storage
            .purge_logs_upto(max_target)
            .await
            .expect("purge at u64::MAX must succeed");
        assert_eq!(
            RaftStorage::read_vote(&mut storage)
                .await
                .expect("read trait vote"),
            Some(vote),
            "purge at u64::MAX must preserve trait Raft vote"
        );
        assert_eq!(
            storage.read_vote(),
            Some("{\"term\":1,\"node_id\":1}".to_string()),
            "purge at u64::MAX must preserve `__sys__/raft/log/vote`"
        );
        // Higher-term purge at u64::MAX must not overflow `id.index + 1`.
        let higher_term_max = LogId::new(CommittedLeaderId::new(2, 1), u64::MAX);
        storage
            .purge_logs_upto(higher_term_max)
            .await
            .expect("higher-term purge at u64::MAX must not overflow");
        assert_eq!(
            OmniRaftStorage::new(db)
                .meta
                .lock()
                .expect("meta lock")
                .last_purged_log_id,
            Some(higher_term_max)
        );
    }

    #[tokio::test]
    async fn purge_logs_upto_rejects_non_monotonic_intermediate_boundary_term() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db);
        let leader2 = CommittedLeaderId::new(2, 1);
        let leader5 = CommittedLeaderId::new(5, 1);
        let boundary = WriteBatch::MAX_OPS as u64 - 1;
        let total = boundary + 5;

        let mut chunk = Vec::with_capacity(2_500);
        for idx in 1..=total {
            let entry_leader = if idx == boundary { leader5 } else { leader2 };
            chunk.push(Entry {
                log_id: LogId::new(entry_leader, idx),
                payload: EntryPayload::Blank,
            });
            if chunk.len() == 2_500 {
                storage
                    .append_to_log(std::mem::take(&mut chunk))
                    .await
                    .expect("append chunk");
            }
        }
        if !chunk.is_empty() {
            storage.append_to_log(chunk).await.expect("append tail");
        }

        let err = storage
            .purge_logs_upto(LogId::new(leader2, total))
            .await
            .expect_err("higher-term intermediate boundary above target LogId must fail");
        assert!(
            err.to_string().contains("non-monotonic Raft log id"),
            "unexpected error: {err}"
        );
        assert!(storage.read_log(1).is_some(), "chunk 1 must stay intact");
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );
    }

    #[tokio::test]
    async fn install_snapshot_invalidates_pre_install_read_only_transactions() {
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let src_db = OmniKV::open(
            src_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("src manifest"),
            src_dir.path().join("wal.bin").to_str().expect("src wal"),
        )
        .expect("open src db");
        let mut src_storage = OmniRaftStorage::new(src_db.clone());
        let leader = CommittedLeaderId::new(1, 1);
        src_storage
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(leader, 1),
                payload: EntryPayload::Normal("SET k new".into()),
            }])
            .await
            .expect("apply src write");
        let snapshot = src_storage.build_snapshot().await.expect("build snapshot");

        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut dst_storage = OmniRaftStorage::new(dst_db.clone());
        // Advance dst_db sequence above src_db's temporary record sequences so
        // pre-install read_seq > snapshot record seq reproduces the MVCC leak.
        let mut seed = WriteBatch::new();
        seed.set("k", "old".into()).expect("seed k");
        for i in 0..8 {
            seed.set(&format!("pad_{i}"), "x".into()).expect("seed pad");
        }
        dst_db.commit_batch_local(&seed).expect("commit dst seed");

        let tm = crate::transaction::TransactionManager::new(dst_db.clone());
        let mut txn_read = tm.begin();
        let mut txn_commit_only = tm.begin();
        assert_eq!(
            tm.get(&mut txn_commit_only, "k").expect("pre-install read"),
            Some("old".into())
        );
        let mut pre_iter = dst_db
            .scan_iter("k", "k\u{10ffff}", txn_read.read_seq)
            .expect("pre-install scan_iter");

        dst_storage
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .expect("install snapshot");

        let get_err = tm
            .get(&mut txn_read, "k")
            .expect_err("stale read-only txn get must fail closed after install_snapshot");
        assert!(
            matches!(get_err, crate::OmniError::StaleSnapshot { .. }),
            "expected StaleSnapshot on get, got: {get_err}"
        );
        assert_eq!(txn_read.state, crate::transaction::TxnState::Aborted);
        assert!(tm.commit(&mut txn_read).is_err());

        let scan_err = dst_db
            .scan("k", "k\u{10ffff}", txn_read.read_seq)
            .expect_err("stale scan must fail closed after install_snapshot");
        assert!(
            matches!(scan_err, crate::OmniError::StaleSnapshot { .. }),
            "expected StaleSnapshot on scan, got: {scan_err}"
        );

        let commit_err = tm
            .commit(&mut txn_commit_only)
            .expect_err("pre-install read-only txn commit must fail closed after install_snapshot");
        assert!(
            matches!(commit_err, crate::OmniError::StaleSnapshot { .. }),
            "expected StaleSnapshot on read-only commit, got: {commit_err}"
        );
        assert_eq!(txn_commit_only.state, crate::transaction::TxnState::Aborted);
        assert_eq!(tm.active_count(), 0);
        assert_eq!(
            pre_iter.next(),
            Some(("k".into(), "old".into())),
            "pre-install ScanIterator must stay pinned to old heap/roots"
        );

        let mut fresh_txn = tm.begin();
        assert_eq!(
            tm.get(&mut fresh_txn, "k").expect("post-install read"),
            Some("new".into())
        );
        tm.commit(&mut fresh_txn)
            .expect("post-install read-only txn must commit cleanly");

        // Reopen DB: persisted read_seq_floor must keep rejecting the stale pre-install seq.
        let stale_seq = txn_read.read_seq;
        drop(pre_iter);
        drop(tm);
        drop(dst_storage);
        drop(dst_db);
        let reopened = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("reopen manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("reopen wal"),
        )
        .expect("reopen dst db");
        assert!(
            matches!(
                reopened.find("k", stale_seq),
                Err(crate::OmniError::StaleSnapshot { .. })
            ),
            "stale pre-install seq must remain rejected after restart"
        );
        let fresh_snap = reopened.snapshot();
        assert_eq!(
            reopened
                .find("k", fresh_snap)
                .expect("fresh post-reopen read"),
            Some("new".into())
        );
        reopened.unregister_snapshot(fresh_snap);
    }

    #[tokio::test]
    async fn purge_logs_upto_rejects_interior_chunk_defects() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().expect("manifest"),
            dir.path().join("wal.bin").to_str().expect("wal"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader2 = CommittedLeaderId::new(2, 1);
        let leader5 = CommittedLeaderId::new(5, 1);
        let boundary = WriteBatch::MAX_OPS as u64 - 1;
        let total = boundary + 5;
        let interior = 3u64;
        let interior_key = format!("{RAFT_LOG_PREFIX}{interior:020}");

        let mut chunk = Vec::with_capacity(2_500);
        for idx in 1..=total {
            chunk.push(Entry {
                log_id: LogId::new(leader2, idx),
                payload: EntryPayload::Blank,
            });
            if chunk.len() == 2_500 {
                storage
                    .append_to_log(std::mem::take(&mut chunk))
                    .await
                    .expect("append chunk");
            }
        }
        if !chunk.is_empty() {
            storage.append_to_log(chunk).await.expect("append tail");
        }

        let cases = [
            (
                "not_valid_json".to_string(),
                "corrupt Raft log entry",
                "malformed interior entry",
            ),
            (
                serde_json::to_string(&Entry::<TypeConfig> {
                    log_id: LogId::new(leader5, interior),
                    payload: EntryPayload::Blank,
                })
                .expect("serialize higher term"),
                "non-monotonic Raft log id",
                "higher-term interior entry",
            ),
            (
                serde_json::to_string(&Entry::<TypeConfig> {
                    log_id: LogId::new(leader2, 999),
                    payload: EntryPayload::Blank,
                })
                .expect("serialize mismatched index"),
                "mismatched Raft log index",
                "mismatched key/index interior entry",
            ),
        ];

        for (bad_val, expected_msg, label) in cases {
            let mut wb = WriteBatch::new();
            wb.set(&interior_key, bad_val).expect("set bad interior");
            db.commit_batch_local(&wb).expect("commit bad interior");
            let err = storage
                .purge_logs_upto(LogId::new(leader2, total))
                .await
                .expect_err(label);
            assert!(
                err.to_string().contains(expected_msg),
                "{label}: unexpected error: {err}"
            );
            assert!(
                storage.read_log(1).is_some(),
                "{label}: chunk 1 must stay intact"
            );
            assert_eq!(
                storage.meta.lock().expect("meta lock").last_purged_log_id,
                None,
                "{label}: purge floor must not advance"
            );
        }
    }

    #[tokio::test]
    async fn purge_logs_upto_rejects_defects_in_final_partial_chunk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().expect("manifest"),
            dir.path().join("wal.bin").to_str().expect("wal"),
        )
        .expect("open db");
        let mut storage = OmniRaftStorage::new(db.clone());
        let leader1 = CommittedLeaderId::new(1, 1);
        let leader2 = CommittedLeaderId::new(2, 1);
        let leader5 = CommittedLeaderId::new(5, 1);

        let entries: Vec<Entry<TypeConfig>> = (1..=6u64)
            .map(|idx| Entry {
                log_id: LogId::new(leader2, idx),
                payload: EntryPayload::Blank,
            })
            .collect();
        storage.append_to_log(entries).await.expect("append logs");

        let key3 = format!("{RAFT_LOG_PREFIX}{:020}", 3);
        let key4 = format!("{RAFT_LOG_PREFIX}{:020}", 4);

        // 1. Corrupt entry in final partial chunk (has_more == false).
        let mut wb = WriteBatch::new();
        wb.set(&key3, "{broken".into()).expect("set corrupt");
        db.commit_batch_local(&wb).expect("commit corrupt");
        let err = storage
            .purge_logs_upto(LogId::new(leader2, 6))
            .await
            .expect_err("corrupt entry in final partial chunk must fail");
        assert!(err.to_string().contains("corrupt Raft log entry"));
        assert!(storage.read_log(1).is_some());
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );

        // 2. Non-monotonic term regression (term 2 at idx 3 -> term 1 at idx 4).
        let mut wb2 = WriteBatch::new();
        wb2.set(
            &key3,
            serde_json::to_string(&Entry::<TypeConfig> {
                log_id: LogId::new(leader2, 3),
                payload: EntryPayload::Blank,
            })
            .expect("serialize valid idx 3"),
        )
        .expect("restore idx 3");
        wb2.set(
            &key4,
            serde_json::to_string(&Entry::<TypeConfig> {
                log_id: LogId::new(leader1, 4),
                payload: EntryPayload::Blank,
            })
            .expect("serialize regressed term"),
        )
        .expect("set regressed idx 4");
        db.commit_batch_local(&wb2).expect("commit term regression");
        let err = storage
            .purge_logs_upto(LogId::new(leader2, 6))
            .await
            .expect_err("term regression inside final chunk must fail");
        assert!(err.to_string().contains("non-monotonic Raft log id"));
        assert!(storage.read_log(1).is_some());

        // 3. Higher term than purge target inside final partial chunk.
        let mut wb3 = WriteBatch::new();
        wb3.set(
            &key4,
            serde_json::to_string(&Entry::<TypeConfig> {
                log_id: LogId::new(leader5, 4),
                payload: EntryPayload::Blank,
            })
            .expect("serialize higher term"),
        )
        .expect("set higher term idx 4");
        db.commit_batch_local(&wb3).expect("commit higher term");
        let err = storage
            .purge_logs_upto(LogId::new(leader2, 6))
            .await
            .expect_err("higher-term entry inside final chunk must fail");
        assert!(err.to_string().contains("non-monotonic Raft log id"));
        assert!(storage.read_log(1).is_some());
        assert_eq!(
            storage.meta.lock().expect("meta lock").last_purged_log_id,
            None
        );
    }

    #[tokio::test]
    async fn malformed_authoritative_2pc_record_fails_open_and_snapshot_install_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        {
            let db = OmniKV::open(
                manifest.to_str().expect("manifest"),
                wal.to_str().expect("wal"),
            )
            .expect("open db");
            let mut wb = WriteBatch::new();
            wb.set("live_k", "keep".into()).expect("set live_k");
            wb.set("__2PC_PREPARE__/1/1_1", "{not_valid_json".into())
                .expect("set corrupt 2pc");
            db.commit_batch_local(&wb).expect("commit corrupt 2pc");
        }
        let open_res = OmniKV::open(
            manifest.to_str().expect("manifest"),
            wal.to_str().expect("wal"),
        );
        assert!(
            open_res.is_err(),
            "OmniKV::open must fail closed on a malformed authoritative 2PC record"
        );

        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut init = WriteBatch::new();
        init.set("live_k", "original".into()).expect("set original");
        dst_db.commit_batch_local(&init).expect("commit original");

        let mut dst_storage = OmniRaftStorage::new(dst_db.clone());
        let snap_log = LogId::new(CommittedLeaderId::new(1, 1), 10);
        let envelope: SnapshotEnvelope = SnapshotEnvelope {
            version: SNAPSHOT_V3,
            last_log_id: Some(snap_log),
            membership: StoredMembership::default(),
            max_seq: 100,
            entries: vec![
                ("live_k".into(), "corrupted_snap".into()),
                ("__2PC_PREPARE__/1/1_1".into(), "{not_valid_json".into()),
            ],
            ssi_history: Vec::new(),
            ssi_eviction_floor: 0,
            guarded_protocol: None,
        };
        let snap_meta = SnapshotMeta {
            last_log_id: Some(snap_log),
            last_membership: StoredMembership::default(),
            snapshot_id: "bad-2pc-snap".into(),
        };
        let bytes = serde_json::to_vec(&envelope).expect("encode envelope");
        let err = dst_storage
            .install_snapshot(&snap_meta, Box::new(SnapshotData::new(bytes)))
            .await
            .expect_err("install_snapshot must fail closed on malformed 2PC record");
        assert!(
            err.to_string().contains("sync 2PC prepared reservations"),
            "unexpected error: {err}"
        );
        assert_eq!(
            dst_db
                .find_latest_internal("live_k")
                .expect("read untouched key"),
            Some("original".into()),
            "failed snapshot install must leave live state untouched"
        );
    }

    #[tokio::test]
    async fn snapshot_install_rejects_2pc_write_targeting_wrong_participant() {
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut init = WriteBatch::new();
        init.set("customer:42", "local_ok".into())
            .expect("set local_ok");
        dst_db.commit_batch_local(&init).expect("commit init");

        let mut dst_storage = OmniRaftStorage::new(dst_db.clone());
        let snap_log = LogId::new(CommittedLeaderId::new(1, 1), 12);
        let bad_2pc_json = r#"{"txn_id":[1,9],"node_id":10,"state":"PREPARED","writes":[{"node_id":11,"key":"customer:42","value":"wrong_shard","ttl":0}],"prepare_seq":1,"commit_seq":null}"#;
        let envelope: SnapshotEnvelope = SnapshotEnvelope {
            version: SNAPSHOT_V3,
            last_log_id: Some(snap_log),
            membership: StoredMembership::default(),
            max_seq: 100,
            entries: vec![
                ("customer:42".into(), "replaced".into()),
                ("__2PC_PREPARE__/10/1_9".into(), bad_2pc_json.into()),
            ],
            ssi_history: Vec::new(),
            ssi_eviction_floor: 0,
            guarded_protocol: None,
        };
        let snap_meta = SnapshotMeta {
            last_log_id: Some(snap_log),
            last_membership: StoredMembership::default(),
            snapshot_id: "wrong-target-2pc-snap".into(),
        };
        let bytes = serde_json::to_vec(&envelope).expect("encode envelope");
        let err = dst_storage
            .install_snapshot(&snap_meta, Box::new(SnapshotData::new(bytes)))
            .await
            .expect_err("snapshot with wrong-node DistWrite must fail before live promotion");
        assert!(
            err.to_string()
                .contains("targets participant node 11 instead of node 10"),
            "unexpected error: {err}"
        );
        assert_eq!(
            dst_db
                .find_latest_internal("customer:42")
                .expect("read preserved key"),
            Some("local_ok".into()),
            "live DB must remain untouched after rejected snapshot"
        );
    }

    #[tokio::test]
    async fn snapshot_reinstall_survives_pending_compaction_and_gc_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let db = open();
        let mut storage = OmniRaftStorage::new(db.clone());
        for index in 1..=3 {
            let id = LogId::new(CommittedLeaderId::new(1, 1), index);
            let meta = SnapshotMeta {
                last_log_id: Some(id),
                last_membership: StoredMembership::default(),
                snapshot_id: format!("reinstall-{index}"),
            };
            let envelope: SnapshotEnvelope = SnapshotEnvelope {
                version: SNAPSHOT_V3,
                last_log_id: Some(id),
                membership: StoredMembership::default(),
                max_seq: 100 * index,
                entries: vec![("key".into(), format!("value-{index}"))],
                ssi_history: Vec::new(),
                ssi_eviction_floor: 0,
                guarded_protocol: None,
            };
            let bytes = serde_json::to_vec(&envelope).unwrap();
            storage
                .install_snapshot(&meta, Box::new(SnapshotData::new(bytes)))
                .await
                .unwrap();
            assert_eq!(
                db.find_latest_internal("key").unwrap(),
                Some(format!("value-{index}"))
            );
            match index {
                1 => {
                    db.compact_l0_to_l1().unwrap();
                    db.compact_l1_to_l2().unwrap();
                }
                2 => db.run_garbage_collection().unwrap(),
                _ => {}
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        let live = db.load_roots().manifest.clone();
        assert!(
            std::path::Path::new(&live.base_path).exists(),
            "missing live base"
        );
        assert!(
            std::path::Path::new(&live.heap_path).exists(),
            "missing live heap"
        );
        assert!(
            std::path::Path::new(&live.base_path)
                .with_extension("bloom")
                .exists()
        );
        drop(storage);
        drop(db);
        let reopened = open();
        assert_eq!(
            reopened.find_latest_internal("key").unwrap().as_deref(),
            Some("value-3")
        );
    }

    #[tokio::test]
    async fn snapshot_install_honors_write_fence_and_preserves_tombstone_protection() {
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");

        let mut dst_storage = OmniRaftStorage::new(dst_db.clone());
        let snap_log = LogId::new(CommittedLeaderId::new(1, 1), 15);
        let envelope: SnapshotEnvelope = SnapshotEnvelope {
            version: SNAPSHOT_V3,
            last_log_id: Some(snap_log),
            membership: StoredMembership::default(),
            max_seq: 100,
            entries: vec![("snap_k".into(), "from_snap".into())],
            ssi_history: Vec::new(),
            ssi_eviction_floor: 0,
            guarded_protocol: None,
        };
        let snap_meta = SnapshotMeta {
            last_log_id: Some(snap_log),
            last_membership: StoredMembership::default(),
            snapshot_id: "tombstone-install-snap".into(),
        };
        let bytes = serde_json::to_vec(&envelope).expect("encode envelope");
        dst_storage
            .install_snapshot(&snap_meta, Box::new(SnapshotData::new(bytes.clone())))
            .await
            .expect("install snapshot");
        assert_eq!(
            dst_db
                .find_latest_internal("snap_k")
                .expect("read installed snap_k"),
            Some("from_snap".into()),
            "snapshot must actually install snap_k before tombstone check"
        );

        // After snapshot install replaces `StorageRoots`, verify that a newer
        // L1 tombstone is NOT dropped while an older version of `snap_k` sits
        // in the installed topology's L0.
        let low_seq = dst_db.global_seq.fetch_add(2, Ordering::SeqCst);
        let mut del = WriteBatch::new();
        del.delete("snap_k").expect("stage delete");
        let del_marker = dst_db.commit_batch_local(&del).expect("commit delete");
        assert!(del_marker > low_seq);
        dst_db.compact_sstables().expect("flush delete to L0");
        dst_db.compact_l0_to_l1().expect("compact delete to L1");

        let offset = dst_db
            .append_to_heap(b"stale_resurrect")
            .expect("append stale payload");
        dst_db.insert_replica_record(
            b"snap_k".to_vec(),
            low_seq,
            offset,
            crate::storage::core::UNCOMPRESSED_FLAG | b"stale_resurrect".len() as u64,
            crc32fast::hash(b"stale_resurrect"),
            0,
        );
        dst_db
            .compact_sstables()
            .expect("flush older put into installed roots L0");
        dst_db
            .compact_l1_to_l2()
            .expect("compact L1->L2 must see installed L0 older put");

        assert_eq!(
            dst_db
                .find_latest_internal("snap_k")
                .expect("find snap_k after L1->L2"),
            None,
            "installed topology L0 must protect L1->L2 tombstone against resurrection"
        );

        // Once the storage engine enters fail-stop write-fenced state,
        // `install_snapshot` must refuse to promote a new snapshot directory.
        dst_db.trip_write_fence("simulated write fence".into());
        let err = dst_storage
            .install_snapshot(&snap_meta, Box::new(SnapshotData::new(bytes)))
            .await
            .expect_err("install_snapshot must fail closed when storage is write-fenced");
        assert!(
            err.to_string()
                .contains("refusing snapshot install on fenced storage"),
            "unexpected fenced install_snapshot error: {err}"
        );
        assert_eq!(
            dst_db
                .find_latest_internal("snap_k")
                .expect("read snap_k after rejected fenced install"),
            None,
            "rejected fenced snapshot install must leave storage state unchanged"
        );
    }

    #[cfg(unix)]
    #[test]
    fn depends_on_entry_inside_data_dir_catches_all_internal_alias_shapes() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().expect("temp root");
        let db_dir = root.path().join("db");
        std::fs::create_dir(&db_dir).expect("create db dir");
        let canonical_db = std::fs::canonicalize(&db_dir).expect("canonical db");

        let sub_dir = db_dir.join("sub");
        std::fs::create_dir(&sub_dir).expect("create sub dir");

        let internal_alias = db_dir.join("alias");
        symlink(&db_dir, &internal_alias).expect("create internal alias");

        let external_clean = root.path().join("ext_clean");
        symlink(&db_dir, &external_clean).expect("create clean external symlink");

        let external_to_internal = root.path().join("ext_to_internal");
        symlink(&internal_alias, &external_to_internal)
            .expect("create external-to-internal symlink");

        assert!(
            !depends_on_entry_inside_data_dir(&db_dir, &canonical_db).expect("plain dir"),
            "plain data dir must be allowed"
        );
        assert!(
            !depends_on_entry_inside_data_dir(&external_clean, &canonical_db)
                .expect("clean external symlink"),
            "clean external symlink pointing directly to data dir must be allowed"
        );
        assert!(
            depends_on_entry_inside_data_dir(&internal_alias, &canonical_db)
                .expect("direct internal alias"),
            "direct internal alias /db/alias -> /db must be rejected"
        );
        assert!(
            depends_on_entry_inside_data_dir(&sub_dir.join(".."), &canonical_db)
                .expect("parent traversal through child subdir"),
            "path stepping through /db/sub/.. must be rejected"
        );
        assert!(
            depends_on_entry_inside_data_dir(&external_to_internal, &canonical_db)
                .expect("external-to-internal symlink chain"),
            "external symlink hopping through /db/alias must be rejected"
        );

        let loop_a = root.path().join("loop_a");
        let loop_b = root.path().join("loop_b");
        symlink(&loop_b, &loop_a).expect("create loop_a");
        symlink(&loop_a, &loop_b).expect("create loop_b");
        assert!(
            depends_on_entry_inside_data_dir(&loop_a, &canonical_db).is_err(),
            "cyclic symlinks must fail closed with hop limit error"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn install_snapshot_rejects_non_utf8_canonical_data_dir_before_staging() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().expect("temp root");
        let non_utf8_dir = root.path().join(OsStr::from_bytes(b"db_\xff_nonutf8"));
        std::fs::create_dir(&non_utf8_dir).expect("create non-utf8 dir");
        let utf8_link = root.path().join("utf8_alias");
        symlink(&non_utf8_dir, &utf8_link).expect("create utf8 symlink to non-utf8 dir");

        let manifest_str = utf8_link
            .join("manifest.json")
            .to_str()
            .expect("utf8 manifest path")
            .to_string();
        let wal_str = utf8_link
            .join("wal.bin")
            .to_str()
            .expect("utf8 wal path")
            .to_string();
        let db = OmniKV::open(&manifest_str, &wal_str).expect("open db through utf8 alias");
        let mut wb = WriteBatch::new();
        wb.set("live_k", "keep_me".into()).expect("stage live_k");
        db.commit_batch_local(&wb).expect("commit live_k");

        let mut storage = OmniRaftStorage::new(db.clone());
        let snap_log = LogId::new(CommittedLeaderId::new(1, 1), 10);
        let envelope: SnapshotEnvelope = SnapshotEnvelope {
            version: SNAPSHOT_V3,
            last_log_id: Some(snap_log),
            membership: StoredMembership::default(),
            max_seq: 50,
            entries: vec![("snap_k".into(), "snap_v".into())],
            ssi_history: Vec::new(),
            ssi_eviction_floor: 0,
            guarded_protocol: None,
        };
        let snap_meta = SnapshotMeta {
            last_log_id: Some(snap_log),
            last_membership: StoredMembership::default(),
            snapshot_id: "non-utf8-canonical-reject".into(),
        };
        let bytes = serde_json::to_vec(&envelope).expect("encode envelope");
        let err = storage
            .install_snapshot(&snap_meta, Box::new(SnapshotData::new(bytes)))
            .await
            .expect_err("install_snapshot must reject non-UTF-8 canonical data dir");
        assert!(
            err.to_string().contains("not valid UTF-8"),
            "expected UTF-8 rejection error, got: {err}"
        );
        // Verify no staging/rollback directory was created and original data is intact.
        for entry in std::fs::read_dir(&non_utf8_dir).expect("read target dir") {
            let name = entry.expect("dir entry").file_name();
            let lossy = name.to_string_lossy();
            assert!(
                !lossy.starts_with("omni_snapshot_") && !lossy.starts_with(OLD_SNAPSHOT_DIR_PREFIX),
                "rejected snapshot install must not stage or move files, found: {lossy}"
            );
        }
        assert_eq!(
            db.find_latest_internal("live_k").expect("read live_k"),
            Some("keep_me".into())
        );
    }

    #[tokio::test]
    async fn install_snapshot_rejects_mismatched_envelope_log_id_and_membership() {
        use openraft::Membership;
        use std::collections::BTreeSet;

        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let dst_db = OmniKV::open(
            dst_dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("dst manifest"),
            dst_dir.path().join("wal.bin").to_str().expect("dst wal"),
        )
        .expect("open dst db");
        let mut init = WriteBatch::new();
        init.set("live_k", "original".into()).expect("set original");
        dst_db.commit_batch_local(&init).expect("commit original");

        let mut storage = OmniRaftStorage::new(dst_db.clone());
        let initial_log = LogId::new(CommittedLeaderId::new(1, 1), 5);
        let voters_1: BTreeSet<u64> = BTreeSet::from([1u64]);
        let membership_1 = StoredMembership::new(
            Some(initial_log),
            Membership::new(vec![voters_1], BTreeSet::new()),
        );
        {
            let mut m = storage.meta.lock().expect("lock meta");
            m.last_applied = Some(initial_log);
            m.last_log_id = Some(initial_log);
            m.membership = membership_1.clone();
            m.last_purged_log_id = Some(initial_log);
        }
        let meta_before = storage.meta.lock().expect("lock meta before").clone();

        let env_log = LogId::new(CommittedLeaderId::new(1, 1), 100);
        let envelope: SnapshotEnvelope = SnapshotEnvelope {
            version: SNAPSHOT_V3,
            last_log_id: Some(env_log),
            membership: membership_1.clone(),
            max_seq: 50,
            entries: vec![("snap_k".into(), "from_snap".into())],
            ssi_history: Vec::new(),
            ssi_eviction_floor: 0,
            guarded_protocol: None,
        };
        let bytes = serde_json::to_vec(&envelope).expect("encode envelope");

        // 1. Mismatched `last_log_id` (payload index 100 vs Raft meta index 150).
        let wrong_log_meta = SnapshotMeta {
            last_log_id: Some(LogId::new(CommittedLeaderId::new(1, 1), 150)),
            last_membership: membership_1.clone(),
            snapshot_id: "mismatch-log-id".into(),
        };
        let err_log = storage
            .install_snapshot(&wrong_log_meta, Box::new(SnapshotData::new(bytes.clone())))
            .await
            .expect_err("mismatched last_log_id must be rejected");
        assert!(
            err_log.to_string().contains("Snapshot metadata mismatch")
                && err_log.to_string().contains("last_log_id"),
            "unexpected log-id mismatch error: {err_log}"
        );

        // 2. Mismatched `membership` (payload voters {1} vs Raft meta voters {1, 2}).
        let voters_12: BTreeSet<u64> = BTreeSet::from([1u64, 2u64]);
        let membership_12 = StoredMembership::new(
            Some(env_log),
            Membership::new(vec![voters_12], BTreeSet::new()),
        );
        let wrong_member_meta = SnapshotMeta {
            last_log_id: Some(env_log),
            last_membership: membership_12,
            snapshot_id: "mismatch-membership".into(),
        };
        let err_member = storage
            .install_snapshot(
                &wrong_member_meta,
                Box::new(SnapshotData::new(bytes.clone())),
            )
            .await
            .expect_err("mismatched membership must be rejected");
        assert!(
            err_member
                .to_string()
                .contains("Snapshot metadata mismatch")
                && err_member.to_string().contains("membership"),
            "unexpected membership mismatch error: {err_member}"
        );

        // Neither rejected install may touch DB data, Raft metadata, or create staging dirs.
        assert_eq!(
            dst_db.find_latest_internal("live_k").expect("read live_k"),
            Some("original".into())
        );
        assert_eq!(
            dst_db.find_latest_internal("snap_k").expect("read snap_k"),
            None
        );
        let meta_after = storage.meta.lock().expect("lock meta after").clone();
        assert_eq!(meta_after.last_applied, meta_before.last_applied);
        assert_eq!(meta_after.last_log_id, meta_before.last_log_id);
        assert_eq!(meta_after.membership, meta_before.membership);
        assert_eq!(
            meta_after.last_purged_log_id,
            meta_before.last_purged_log_id
        );
        for entry in std::fs::read_dir(dst_dir.path()).expect("read dst_dir") {
            let name = entry.expect("entry").file_name();
            let lossy = name.to_string_lossy();
            assert!(
                !lossy.starts_with("omni_snapshot_") && !lossy.starts_with(OLD_SNAPSHOT_DIR_PREFIX),
                "rejected mismatch must not stage snapshot files, found: {lossy}"
            );
        }

        // 3. Matching metadata succeeds cleanly.
        let matching_meta = SnapshotMeta {
            last_log_id: Some(env_log),
            last_membership: membership_1,
            snapshot_id: "matching-meta".into(),
        };
        storage
            .install_snapshot(&matching_meta, Box::new(SnapshotData::new(bytes)))
            .await
            .expect("matching snapshot metadata must install cleanly");
        assert_eq!(
            dst_db.find_latest_internal("snap_k").expect("read snap_k"),
            Some("from_snap".into())
        );
    }
}
