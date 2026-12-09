//! Serializable Snapshot Isolation (SSI) Transaction Engine
//!
//! Provides multi-key ACID transactions with full snapshot isolation and
//! write-write conflict detection. Inspired by PostgreSQL's SSI and
//! CockroachDB's transaction model.
//!
//! ## How It Works
//!
//! 1. **BEGIN**: Transaction acquires a read snapshot (`read_seq`).
//!    All reads see a consistent point-in-time view.
//!
//! 2. **READ**: Reads go through the snapshot — invisible to concurrent writers.
//!    Read keys are tracked in the `read_set` for conflict detection.
//!
//! 3. **WRITE**: Writes are buffered in the `write_set` (not yet visible to others).
//!
//! 4. **COMMIT**:
//!    a. Acquire the global transaction lock (serialization point).
//!    b. For each key in our write_set, check if any other transaction
//!    committed a write to that key AFTER our snapshot. If yes → ABORT.
//!    c. If no conflicts, commit all buffered writes atomically via WriteBatch.
//!    d. Release the lock.
//!
//! This guarantees Serializable isolation — the strongest level.
//!
//! ## Production Features
//!
//! - **Transaction timeouts**: Long-running transactions are automatically aborted.
//! - **Savepoints**: Partial rollback to named checkpoints within a transaction.
//! - **Metrics**: Commit/abort/conflict counters for observability.
//! - **RW-dependency pruning**: Bounded memory usage for the dependency graph.
//! - **Dangerous structure detection**: PostgreSQL-compatible SSI cycle detection.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::{OmniError, OmniKV, WriteBatch};

/// Unique transaction identifier.
pub type TxnId = u64;

/// Transaction state.
#[derive(Debug, Clone, PartialEq)]
pub enum TxnState {
    Active,
    Committed,
    Aborted,
}

/// A savepoint within a transaction — captures the `write_set` at a specific
/// point so the transaction can partially roll back writes while preserving
/// accumulated SSI read dependencies (`read_set` and `read_ranges`).
#[derive(Debug, Clone)]
pub struct Savepoint {
    /// Name of the savepoint.
    pub name: String,
    /// Snapshot of the write_set at the time of the savepoint.
    write_set_snapshot: HashMap<String, (Option<String>, u64)>,
}

/// Process-unique identifier generator for [`TransactionManager`] instances so
/// each [`Transaction`]'s cleanup guard binds strictly to its creating manager.
static NEXT_TXN_MANAGER_ID: AtomicU64 = AtomicU64::new(1);

/// Releases a transaction's active-table slot and MVCC snapshot pin if the
/// handle is dropped without an explicit `commit()` or `abort()`.
struct TxnCleanupGuard {
    manager_id: u64,
    db: Weak<OmniKV>,
    active_txns: Weak<Mutex<HashMap<TxnId, Instant>>>,
    txn_id: TxnId,
    read_seq: u64,
    released: bool,
}

impl TxnCleanupGuard {
    fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(active_txns) = self.active_txns.upgrade() {
            let mut active = active_txns.lock().unwrap_or_else(|e| e.into_inner());
            active.remove(&self.txn_id);
        }
        if let Some(db) = self.db.upgrade() {
            db.unregister_snapshot(self.read_seq);
        }
    }
}

impl Drop for TxnCleanupGuard {
    fn drop(&mut self) {
        self.release();
    }
}

impl fmt::Debug for TxnCleanupGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TxnCleanupGuard")
            .field("manager_id", &self.manager_id)
            .field("txn_id", &self.txn_id)
            .field("read_seq", &self.read_seq)
            .field("released", &self.released)
            .finish_non_exhaustive()
    }
}

/// A single in-flight transaction with read/write tracking.
#[derive(Debug)]
pub struct Transaction {
    /// Unique transaction ID.
    pub id: TxnId,
    /// The MVCC snapshot sequence number (all reads see data ≤ this seq).
    pub read_seq: u64,
    /// State of this transaction.
    pub state: TxnState,
    /// Keys read during this transaction (for SSI conflict detection).
    pub read_set: HashSet<String>,
    /// Ranges `[start, end)` scanned during this transaction — predicate
    /// locks. Inclusive scans `[start, end]` are represented equivalently as
    /// `[start, format!("{end}\0"))`. A key written by a concurrently committed
    /// transaction that falls in one of our read ranges aborts our COMMIT
    /// exactly like a point-read conflict: this is what stops phantom writes
    /// from sneaking past a scan — and a concurrently inserted row from
    /// surviving a DROP TABLE that scanned the same range earlier.
    pub read_ranges: Vec<(String, String)>,
    /// Buffered writes: key → (value, ttl). None value = delete.
    pub write_set: HashMap<String, (Option<String>, u64)>,
    /// When this transaction was started.
    pub started_at: Instant,
    /// Stack of savepoints for partial rollback.
    pub savepoints: Vec<Savepoint>,
    /// Automatic cleanup guard on drop if the caller abandons an active handle.
    cleanup: Option<TxnCleanupGuard>,
}

impl Transaction {
    /// Constructs a detached transaction view (not pinned in any live
    /// [`TransactionManager`] or MVCC snapshot table). Useful for downstream
    /// callers or tests that build an [`SsiCommitRecord`] via
    /// [`SsiCommitRecord::from_committed_view`] without starting a live
    /// transaction.
    ///
    /// Detached views are not owned by any [`TransactionManager`]: manager
    /// lifecycle operations (`get`, `scan`, `set`, `delete`, savepoints, and
    /// `commit`) reject them with an error and `abort` ignores them so they
    /// can never release a live transaction's snapshot or active-table slot.
    #[must_use]
    pub fn detached(id: TxnId, read_seq: u64) -> Self {
        Self::new_with_cleanup(id, read_seq, Instant::now(), None)
    }

    #[cfg(test)]
    fn new(id: TxnId, read_seq: u64) -> Self {
        Self::detached(id, read_seq)
    }

    fn new_with_cleanup(
        id: TxnId,
        read_seq: u64,
        started_at: Instant,
        cleanup: Option<TxnCleanupGuard>,
    ) -> Self {
        Self {
            id,
            read_seq,
            state: TxnState::Active,
            read_set: HashSet::new(),
            read_ranges: Vec::new(),
            write_set: HashMap::new(),
            started_at,
            savepoints: Vec::new(),
            cleanup,
        }
    }
}

/// The SSI commit record carried INSIDE a replicated [`RaftCommand`] so
/// that every node's apply path can record the transaction in its own
/// committed history. Without this, the history that powers serializable
/// conflict detection exists only on the leader that ran the COMMIT: a
/// transaction that began before a failover and commits after it would
/// validate against a history missing the old leader's records, and a
/// write-write or rw anti-dependency against a pre-failover commit would
/// slip through. Carrying the record in the command makes the history
/// converge on all nodes. The storage-space `commit_seq` is NOT carried:
/// it is per-node (each node's sequence counter is its own), so the apply
/// records it locally — see [`SsiHistory::record_committed`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SsiCommitRecord {
    /// The transaction ID (leader-local, but unique enough for the
    /// history's purpose: conflict detection only compares records
    /// against each other within one node's history).
    pub txn_id: TxnId,
    /// Keys written by this transaction.
    pub write_keys: Vec<String>,
    /// Keys read by this transaction.
    pub read_keys: Vec<String>,
    /// Ranges (start, end) scanned by this transaction — its predicate
    /// locks, kept in the committed history so transactions that write
    /// inside a range scanned by an EARLIER committed transaction can
    /// be caught at their own COMMIT.
    pub read_ranges: Vec<(String, String)>,
}

/// Record of a committed transaction, used for conflict detection.
#[derive(Debug, Clone)]
pub(crate) struct CommittedTxn {
    /// The transaction ID.
    txn_id: TxnId,
    /// The commit sequence number.
    commit_seq: u64,
    /// Keys written by this transaction.
    write_keys: HashSet<String>,
    /// Keys read by this transaction.
    read_keys: HashSet<String>,
    /// Ranges (start, end) scanned by this transaction — its predicate
    /// locks, kept in the committed history so transactions that write
    /// inside a range scanned by an EARLIER committed transaction can
    /// be caught at their own COMMIT.
    read_ranges: Vec<(String, String)>,
    /// Lossless `(participant_node_id, (coordinator_node_id, local_seq))` owner
    /// for commits with verified 2PC participant provenance (`Some` ONLY when
    /// recorded via `commit_2pc_batch_with_ssi`, a Raft-applied `RaftCommand`
    /// carrying an authoritative `__2PC_PREPARE__/` `COMMITTED` record, or
    /// explicit `record_2pc_committed`). Preserving the full `(u64, (u64, u64))`
    /// identity avoids any lossy hash collision on pre-upgrade out-of-range 2PC
    /// retries, isolates co-located participants, and excludes all single-node /
    /// clustered `TransactionManager`, DDL, and snapshot-installed commits.
    two_phase_owner: Option<PreparedKeyOwner>,
}

impl From<&CommittedTxn> for SsiCommitRecord {
    fn from(txn: &CommittedTxn) -> Self {
        Self {
            txn_id: txn.txn_id,
            // Sets are unordered; the order here is irrelevant because
            // the receiver rebuilds them into sets.
            write_keys: txn.write_keys.iter().cloned().collect(),
            read_keys: txn.read_keys.iter().cloned().collect(),
            read_ranges: txn.read_ranges.clone(),
        }
    }
}

impl SsiCommitRecord {
    /// Constructs a commit record directly without needing a live
    /// [`Transaction`] handle.
    #[must_use]
    pub const fn new(
        txn_id: TxnId,
        write_keys: Vec<String>,
        read_keys: Vec<String>,
        read_ranges: Vec<(String, String)>,
    ) -> Self {
        Self {
            txn_id,
            write_keys,
            read_keys,
            read_ranges,
        }
    }

    /// Builds the record from a live transaction at COMMIT time — the
    /// shape that travels inside the replicated command so every node's
    /// apply can record it locally.
    pub fn from_committed_view(txn: &Transaction) -> Self {
        Self {
            txn_id: txn.id,
            write_keys: txn.write_set.keys().cloned().collect(),
            read_keys: txn.read_set.iter().cloned().collect(),
            read_ranges: txn.read_ranges.clone(),
        }
    }
}

/// Observable metrics for the transaction engine.
/// All counters are monotonically increasing atomics.
pub struct TxnMetrics {
    /// Total transactions started (begin() calls).
    pub txns_started: AtomicU64,
    /// Total transactions successfully committed.
    pub txns_committed: AtomicU64,
    /// Total transactions aborted (explicit or conflict).
    pub txns_aborted: AtomicU64,
    /// Total SSI conflict detections (write-write, read-write, or
    /// range/predicate).
    pub conflicts_detected: AtomicU64,
    /// Total savepoints created.
    pub savepoints_created: AtomicU64,
    /// Total savepoint rollbacks performed.
    pub savepoints_rolled_back: AtomicU64,
    /// Total transactions timed out.
    pub txns_timed_out: AtomicU64,
}

impl TxnMetrics {
    fn new() -> Self {
        Self {
            txns_started: AtomicU64::new(0),
            txns_committed: AtomicU64::new(0),
            txns_aborted: AtomicU64::new(0),
            conflicts_detected: AtomicU64::new(0),
            savepoints_created: AtomicU64::new(0),
            savepoints_rolled_back: AtomicU64::new(0),
            txns_timed_out: AtomicU64::new(0),
        }
    }

    /// Returns a snapshot of all metrics as a HashMap for export.
    pub fn snapshot(&self) -> HashMap<String, u64> {
        let mut m = HashMap::new();
        m.insert(
            "txns_started".into(),
            self.txns_started.load(Ordering::Relaxed),
        );
        m.insert(
            "txns_committed".into(),
            self.txns_committed.load(Ordering::Relaxed),
        );
        m.insert(
            "txns_aborted".into(),
            self.txns_aborted.load(Ordering::Relaxed),
        );
        m.insert(
            "conflicts_detected".into(),
            self.conflicts_detected.load(Ordering::Relaxed),
        );
        m.insert(
            "savepoints_created".into(),
            self.savepoints_created.load(Ordering::Relaxed),
        );
        m.insert(
            "savepoints_rolled_back".into(),
            self.savepoints_rolled_back.load(Ordering::Relaxed),
        );
        m.insert(
            "txns_timed_out".into(),
            self.txns_timed_out.load(Ordering::Relaxed),
        );
        m
    }
}

/// The Transaction Manager — coordinates all in-flight and recently
/// committed transactions for SSI conflict detection.
///
/// Number of stripes in the commit lock array.
/// Must be a power of 2 for fast modular hashing.
const COMMIT_STRIPE_COUNT: usize = 64;

/// The committed-transaction history that powers SSI conflict detection,
/// held by [`OmniKV`] so that BOTH transaction paths reach the same store:
///
/// - the leader's [`TransactionManager::commit`] records the transaction
///   it just committed, and
/// - the raft state machine's apply path records the SSI commit record
///   carried inside each replicated [`crate::raft_command::RaftCommand`].
///
/// Both paths must land in the same store: carrying the record in the
/// replicated command keeps every node's history converged across a
/// failover.
///
/// The `commit_seq` each entry is recorded at is per-node (every node's
/// sequence counter is its own), so it is stamped by the apply from the
/// LOCAL batch marker, never carried across the wire.
type PreparedKeyOwner = (u64, (u64, u64));

#[derive(Default)]
struct PreparedKeyState {
    /// Reservations backed by committed/durable `__2PC_PREPARE__/` records.
    /// Consulted by both pre-proposal admission checks and deterministic Raft
    /// state-machine apply.
    durable: HashMap<String, PreparedKeyOwner>,
    /// Node-local in-flight `prepare_locked` reservations not yet committed to
    /// storage/Raft. Consulted ONLY by pre-proposal admission checks, never by
    /// `apply_to_state_machine` (preserving replica determinism).
    tentative: HashMap<String, PreparedKeyOwner>,
}

impl PreparedKeyState {
    fn effective_owner(&self, key: &str) -> Option<PreparedKeyOwner> {
        self.durable
            .get(key)
            .or_else(|| self.tentative.get(key))
            .copied()
    }

    fn is_empty(&self) -> bool {
        self.durable.is_empty() && self.tentative.is_empty()
    }
}

#[derive(Default)]
struct PlainWriteState {
    /// Durable/published plain-batch write sequences ordered by raw key bytes
    /// so point lookups are O(log N) and SSI range checks visit only keys in
    /// `[start, end)` in O(log N + k).
    committed: BTreeMap<Vec<u8>, u64>,
    /// Secondary `(commit_seq, key)` index over `committed` so `prune()` and
    /// `max_entries` cap eviction pop only the oldest entries in O(k log N)
    /// instead of scanning or sorting the entire map on every commit.
    committed_by_seq: BTreeSet<(u64, Vec<u8>)>,
    /// In-flight plain batches registered during Phase 2 sequence reservation
    /// (keyed by unique `commit_marker_seq`) so concurrent SSI / 2PC checks
    /// cannot slip past them during Phase 3 I/O — even when a racing reader
    /// samples `read_seq >= commit_marker_seq` before memtable publication.
    /// Promoted into `committed` on successful publication or removed
    /// individually on any error via [`PlainWriteGuard`].
    pending_batches: HashMap<u64, Vec<Vec<u8>>>,
    /// Key-ordered index over all keys currently in `pending_batches`:
    /// `key -> in-flight commit_marker_seqs` for O(log P) point lookups and
    /// O(log P + k) range lookups under `write_mutex`.
    pending_by_key: BTreeMap<Vec<u8>, BTreeSet<u64>>,
}

impl PlainWriteState {
    fn is_empty(&self) -> bool {
        self.committed.is_empty() && self.pending_batches.is_empty()
    }

    fn clear(&mut self) {
        self.committed.clear();
        self.committed_by_seq.clear();
        self.pending_batches.clear();
        self.pending_by_key.clear();
    }

    fn insert_pending(&mut self, commit_seq: u64, keys: Vec<Vec<u8>>) {
        let _ = self.remove_pending(commit_seq);
        for key in &keys {
            self.pending_by_key
                .entry(key.clone())
                .or_default()
                .insert(commit_seq);
        }
        self.pending_batches.insert(commit_seq, keys);
    }

    fn remove_pending(&mut self, commit_seq: u64) -> Option<Vec<Vec<u8>>> {
        let keys = self.pending_batches.remove(&commit_seq)?;
        for key in &keys {
            if let Some(seqs) = self.pending_by_key.get_mut(key) {
                seqs.remove(&commit_seq);
                if seqs.is_empty() {
                    self.pending_by_key.remove(key);
                }
            }
        }
        Some(keys)
    }

    fn pending_seq_for_key(&self, key: &[u8]) -> Option<u64> {
        self.pending_by_key
            .get(key)
            .and_then(|seqs| seqs.last().copied())
    }

    fn pending_conflict_in_range(&self, start: &[u8], end: &[u8]) -> Option<(&[u8], u64)> {
        if start >= end {
            return None;
        }
        self.pending_by_key
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .next()
            .and_then(|(key, seqs)| seqs.last().map(|&seq| (key.as_slice(), seq)))
    }

    fn committed_seq_for_key(&self, key: &[u8]) -> Option<u64> {
        self.committed.get(key).copied()
    }

    fn committed_conflict_in_range(
        &self,
        start: &[u8],
        end: &[u8],
        read_seq: u64,
    ) -> Option<(&[u8], u64)> {
        if start >= end {
            return None;
        }
        self.committed
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .find_map(|(key, &seq)| (seq > read_seq).then_some((key.as_slice(), seq)))
    }

    fn insert_committed(
        &mut self,
        keys: impl IntoIterator<Item = Vec<u8>>,
        commit_seq: u64,
        max_entries: usize,
    ) -> Option<u64> {
        for key in keys {
            match self.committed.get_mut(&key) {
                Some(prev) if *prev >= commit_seq => {}
                Some(prev) => {
                    let old_seq = *prev;
                    *prev = commit_seq;
                    self.committed_by_seq.remove(&(old_seq, key.clone()));
                    self.committed_by_seq.insert((commit_seq, key));
                }
                None => {
                    self.committed.insert(key.clone(), commit_seq);
                    self.committed_by_seq.insert((commit_seq, key));
                }
            }
        }
        if self.committed.len() > max_entries {
            let target_evict = (self.committed.len() / 4) + 1;
            let mut cutoff = 0u64;
            for _ in 0..target_evict {
                if let Some((seq, key)) = self.committed_by_seq.pop_first() {
                    self.committed.remove(&key);
                    cutoff = seq;
                } else {
                    break;
                }
            }
            while self
                .committed_by_seq
                .first()
                .is_some_and(|(seq, _)| *seq <= cutoff)
            {
                if let Some((_, key)) = self.committed_by_seq.pop_first() {
                    self.committed.remove(&key);
                }
            }
            return Some(cutoff);
        }
        None
    }

    fn prune_committed(&mut self, min_active_seq: u64) -> Option<u64> {
        let mut max_pruned = None;
        while self
            .committed_by_seq
            .first()
            .is_some_and(|(seq, _)| *seq < min_active_seq)
        {
            if let Some((seq, key)) = self.committed_by_seq.pop_first() {
                self.committed.remove(&key);
                max_pruned = Some(seq);
            }
        }
        max_pruned
    }
}

/// RAII guard for a plain (non-SSI) batch registered in [`SsiHistory`] during
/// Phase 2 sequence reservation.
///
/// While live, the batch's keys remain visible to concurrent SSI / 2PC
/// conflict checks so no racing transaction can slip past the in-flight write.
/// Calling [`Self::commit`] atomically promotes the pending entry into
/// committed plain-write history on memtable publication; dropping the guard
/// on any earlier failure removes ONLY this batch's pending entry without
/// affecting other concurrent or already-committed plain writes.
pub(crate) struct PlainWriteGuard {
    history: Arc<SsiHistory>,
    commit_seq: u64,
    disarmed: bool,
}

impl PlainWriteGuard {
    pub(crate) fn commit(mut self) {
        self.disarmed = true;
        let mut plain = self
            .history
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(keys) = plain.remove_pending(self.commit_seq)
            && let Some(cutoff) =
                plain.insert_committed(keys, self.commit_seq, self.history.max_entries)
        {
            self.history
                .plain_evicted_max_seq
                .fetch_max(cutoff, Ordering::SeqCst);
        }
    }
}

impl Drop for PlainWriteGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            let mut plain = self
                .history
                .plain_write_seqs
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let _ = plain.remove_pending(self.commit_seq);
        }
    }
}

pub struct SsiHistory {
    /// Recently committed transactions, kept for conflict detection.
    committed_txns: Mutex<Vec<CommittedTxn>>,
    prepared_keys: Mutex<PreparedKeyState>,
    plain_write_seqs: Mutex<PlainWriteState>,
    evicted_max_seq: AtomicU64,
    plain_evicted_max_seq: AtomicU64,
    /// Hard ceiling to prevent unbounded growth between prunes.
    max_entries: usize,
}

impl SsiHistory {
    /// Records a transaction that committed at the given sequence. Called
    /// by the single-node commit path, the clustered leader's commit
    /// closure, AND by every follower's apply path — all three must land
    /// in the same store or histories diverge across a failover.
    pub fn record_committed(&self, txn_id: TxnId, commit_seq: u64, record: &SsiCommitRecord) {
        let mut committed = self.lock_committed();
        self.record_committed_locked(&mut committed, txn_id, commit_seq, record);
    }

    /// Records a 2PC participant commit at the given sequence with its lossless
    /// `(node_id, (coordinator_node_id, local_seq))` owner identity so
    /// pre-upgrade commit-sequence recovery matches exact participant + global
    /// transaction identities without lossy hashing or collisions with
    /// local/clustered transactions.
    ///
    /// Internal/integration-test hook introduced in PR #173; not a stable
    /// external API.
    #[doc(hidden)]
    pub fn record_2pc_committed(
        &self,
        txn_id: TxnId,
        node_id: u64,
        global_txn_id: (u64, u64),
        commit_seq: u64,
        record: &SsiCommitRecord,
    ) {
        let mut committed = self.lock_committed();
        self.record_2pc_committed_locked(
            &mut committed,
            txn_id,
            node_id,
            global_txn_id,
            commit_seq,
            record,
        );
    }

    pub(crate) fn lock_committed(&self) -> std::sync::MutexGuard<'_, Vec<CommittedTxn>> {
        self.committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn record_committed_locked(
        &self,
        committed: &mut Vec<CommittedTxn>,
        txn_id: TxnId,
        commit_seq: u64,
        record: &SsiCommitRecord,
    ) {
        self.record_committed_with_provenance_locked(committed, txn_id, None, commit_seq, record);
    }

    pub(crate) fn record_2pc_committed_locked(
        &self,
        committed: &mut Vec<CommittedTxn>,
        txn_id: TxnId,
        node_id: u64,
        global_txn_id: (u64, u64),
        commit_seq: u64,
        record: &SsiCommitRecord,
    ) {
        self.record_committed_with_provenance_locked(
            committed,
            txn_id,
            Some((node_id, global_txn_id)),
            commit_seq,
            record,
        );
    }

    fn record_committed_with_provenance_locked(
        &self,
        committed: &mut Vec<CommittedTxn>,
        txn_id: TxnId,
        two_phase_owner: Option<PreparedKeyOwner>,
        commit_seq: u64,
        record: &SsiCommitRecord,
    ) {
        self.push_committed_locked(
            committed,
            CommittedTxn {
                txn_id,
                commit_seq,
                write_keys: record.write_keys.iter().cloned().collect(),
                read_keys: record.read_keys.iter().cloned().collect(),
                read_ranges: record.read_ranges.clone(),
                two_phase_owner,
            },
        );
    }

    /// Resolves a committed sequence for a 2PC participant commit by its exact
    /// lossless `(participant_node_id, (coordinator_node_id, local_seq))`
    /// identity.
    ///
    /// Only entries with verified 2PC provenance (`two_phase_owner ==
    /// Some((node_id, global_txn_id))`) can match — excluding single-node and
    /// clustered [`TransactionManager`] commits, DDL commits, snapshot-imported
    /// entries, co-located commits for other participant nodes, and any distinct
    /// out-of-range legacy 2PC transaction even if their 64-bit `txn_id` values
    /// collide and their write sets are identical. Also validates exact
    /// write-key set, empty reads/ranges, and `commit_seq > min_commit_seq`,
    /// failing closed (`None`) on ambiguous distinct sequences.
    pub(crate) fn committed_seq_for_2pc_txn(
        &self,
        node_id: u64,
        global_txn_id: (u64, u64),
        expected_write_keys: &[String],
        min_commit_seq: u64,
    ) -> Option<u64> {
        let expected_writes: HashSet<&str> =
            expected_write_keys.iter().map(String::as_str).collect();
        let committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut matched_seq: Option<u64> = None;
        for entry in committed.iter().rev() {
            if entry.two_phase_owner != Some((node_id, global_txn_id))
                || entry.commit_seq <= min_commit_seq
                || !entry.read_keys.is_empty()
                || !entry.read_ranges.is_empty()
                || entry.write_keys.len() != expected_writes.len()
                || !entry
                    .write_keys
                    .iter()
                    .all(|k| expected_writes.contains(k.as_str()))
            {
                continue;
            }
            match matched_seq {
                None => matched_seq = Some(entry.commit_seq),
                Some(prev) if prev == entry.commit_seq => {}
                Some(_) => return None,
            }
        }
        matched_seq
    }

    fn push_committed_locked(&self, committed: &mut Vec<CommittedTxn>, entry: CommittedTxn) {
        if committed.len() >= self.max_entries {
            let drain_count = self.max_entries / 4;
            let max_evicted = committed
                .drain(..drain_count)
                .map(|c| c.commit_seq)
                .max()
                .unwrap_or(0);
            if max_evicted > 0 {
                self.evicted_max_seq
                    .fetch_max(max_evicted, Ordering::SeqCst);
            }
        }
        committed.push(entry);
    }

    /// The number of committed transaction records being held for
    /// conflict detection.
    pub fn committed_record_count(&self) -> usize {
        self.committed_txns.lock().map(|c| c.len()).unwrap_or(0)
    }

    pub(crate) fn reserve_prepared_keys(
        &self,
        node_id: u64,
        txn_id: (u64, u64),
        keys: &[String],
    ) -> Result<(), String> {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((conflict_key, (_, conflict_txn))) = keys.iter().find_map(|key| {
            prepared
                .effective_owner(key)
                .filter(|&owner| owner != (node_id, txn_id))
                .map(|owner| (key, owner))
        }) {
            return Err(format!(
                "prepared key '{}' is reserved by transaction {:?}",
                conflict_key, conflict_txn
            ));
        }
        for key in keys {
            prepared.tentative.insert(key.clone(), (node_id, txn_id));
        }
        Ok(())
    }

    pub(crate) fn release_prepared_keys(&self, node_id: u64, txn_id: (u64, u64), keys: &[String]) {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        for key in keys {
            if prepared
                .tentative
                .get(key)
                .is_some_and(|&owner| owner == (node_id, txn_id))
            {
                prepared.tentative.remove(key);
            }
        }
    }

    pub(crate) fn release_prepared_keys_for_txn(&self, node_id: u64, txn_id: (u64, u64)) {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        prepared
            .durable
            .retain(|_, &mut owner| owner != (node_id, txn_id));
        prepared
            .tentative
            .retain(|_, &mut owner| owner != (node_id, txn_id));
    }

    pub(crate) fn clear_tentative_prepared_keys_for_node(&self, node_id: u64) {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        prepared
            .tentative
            .retain(|_, (owner_node, _)| *owner_node != node_id);
    }

    pub(crate) fn replace_all_prepared_keys(&self, keys: HashMap<String, PreparedKeyOwner>) {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        let prev_durable_owners: HashSet<PreparedKeyOwner> =
            prepared.durable.values().copied().collect();
        let next_durable_owners: HashSet<PreparedKeyOwner> = keys.values().copied().collect();
        prepared.tentative.retain(|_, owner| {
            !prev_durable_owners.contains(owner) || next_durable_owners.contains(owner)
        });
        prepared.durable = keys;
    }

    pub(crate) fn merge_durable_prepared_keys(
        &self,
        reservations: HashMap<String, PreparedKeyOwner>,
    ) {
        let mut prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        for (key, owner) in reservations {
            if prepared
                .tentative
                .get(&key)
                .is_some_and(|&tentative_owner| tentative_owner == owner)
            {
                prepared.tentative.remove(&key);
            }
            prepared.durable.insert(key, owner);
        }
    }

    pub(crate) fn check_prepared_write_conflict(&self, key: &str) -> Option<String> {
        let prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        prepared.effective_owner(key).map(|(node_id, txn_id)| {
            format!(
                "SSI CONFLICT (2PC): prepared key '{}' is reserved by node {} txn {:?}",
                key, node_id, txn_id
            )
        })
    }

    pub(crate) fn durable_prepared_owner(&self, key: &str) -> Option<PreparedKeyOwner> {
        let prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        prepared.durable.get(key).copied()
    }

    pub(crate) fn has_durable_prepared_keys(&self) -> bool {
        let prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        !prepared.durable.is_empty()
    }

    pub(crate) fn check_batch_prepared_conflicts(&self, batch: &WriteBatch) -> Option<String> {
        let prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        if prepared.is_empty() {
            return None;
        }
        batch
            .buffered_writes
            .iter()
            .map(|(key, _, _)| key.as_slice())
            .chain(batch.buffered_deletes.iter().map(Vec::as_slice))
            .find_map(|key| {
                let key_str = std::str::from_utf8(key).ok()?;
                prepared.effective_owner(key_str).map(|(node_id, txn_id)| {
                    format!(
                        "SSI CONFLICT (2PC): prepared key '{}' is reserved by node {} txn {:?}",
                        key_str, node_id, txn_id
                    )
                })
            })
    }

    pub(crate) fn check_prepared_txn_conflicts(&self, txn: &Transaction) -> Option<String> {
        let prepared = self.prepared_keys.lock().unwrap_or_else(|e| e.into_inner());
        if prepared.is_empty() {
            return None;
        }
        if let Some(conflict) = txn.write_set.keys().find_map(|key| {
            prepared.effective_owner(key).map(|(node_id, txn_id)| {
                format!(
                    "SSI CONFLICT (2PC): prepared key '{}' is reserved by node {} txn {:?}",
                    key, node_id, txn_id
                )
            })
        }) {
            return Some(conflict);
        }
        if let Some(conflict) = txn.read_set.iter().find_map(|key| {
            prepared.effective_owner(key).map(|(node_id, txn_id)| {
                format!(
                    "SSI CONFLICT (2PC): read key '{}' is reserved by prepared node {} txn {:?}",
                    key, node_id, txn_id
                )
            })
        }) {
            return Some(conflict);
        }
        if !txn.read_ranges.is_empty() {
            for (key, &(node_id, txn_id)) in
                prepared.durable.iter().chain(prepared.tentative.iter())
            {
                for (start, end) in &txn.read_ranges {
                    if key.as_str() >= start.as_str() && key.as_str() < end.as_str() {
                        return Some(format!(
                            "SSI CONFLICT (2PC): prepared key '{}' reserved by node {} txn {:?} falls in our read range [{}, {})",
                            key, node_id, txn_id, start, end
                        ));
                    }
                }
            }
        }
        None
    }

    pub(crate) fn check_plain_write_conflicts(&self, txn: &Transaction) -> Option<String> {
        let plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let plain_evicted = self.plain_evicted_max_seq.load(Ordering::SeqCst);
        if txn.read_seq < plain_evicted {
            return Some(format!(
                "SSI CONFLICT: snapshot {} predates pruned plain-write history at seq {}",
                txn.read_seq, plain_evicted
            ));
        }
        if plain.is_empty() {
            return None;
        }
        for key in txn.write_set.keys() {
            if let Some(seq) = plain.pending_seq_for_key(key.as_bytes()) {
                return Some(format!(
                    "SSI CONFLICT (WW): key '{}' has an in-flight plain batch at seq {}",
                    key, seq
                ));
            }
            if let Some(seq) = plain.committed_seq_for_key(key.as_bytes())
                && seq > txn.read_seq
            {
                return Some(format!(
                    "SSI CONFLICT (WW): key '{}' written by plain batch at seq {}",
                    key, seq
                ));
            }
        }
        for key in &txn.read_set {
            if let Some(seq) = plain.pending_seq_for_key(key.as_bytes()) {
                return Some(format!(
                    "SSI CONFLICT (RW): key '{}' read by us, has an in-flight plain batch at seq {}",
                    key, seq
                ));
            }
            if let Some(seq) = plain.committed_seq_for_key(key.as_bytes())
                && seq > txn.read_seq
            {
                return Some(format!(
                    "SSI CONFLICT (RW): key '{}' read by us, written by plain batch at seq {}",
                    key, seq
                ));
            }
        }
        for (start, end) in &txn.read_ranges {
            if let Some((key, seq)) =
                plain.pending_conflict_in_range(start.as_bytes(), end.as_bytes())
            {
                return Some(format!(
                    "SSI CONFLICT (RANGE): key '{}' has an in-flight plain batch at seq {} inside our read range [{}, {})",
                    String::from_utf8_lossy(key),
                    seq,
                    start,
                    end
                ));
            }
            if let Some((key, seq)) =
                plain.committed_conflict_in_range(start.as_bytes(), end.as_bytes(), txn.read_seq)
            {
                return Some(format!(
                    "SSI CONFLICT (RANGE): key '{}' written by plain batch at seq {} inside our read range [{}, {})",
                    String::from_utf8_lossy(key),
                    seq,
                    start,
                    end
                ));
            }
        }
        None
    }

    #[must_use]
    pub(crate) fn begin_plain_batch(
        self: &Arc<Self>,
        tx: &crate::WriteBatch,
        commit_seq: u64,
    ) -> Option<PlainWriteGuard> {
        let keys: Vec<Vec<u8>> = tx
            .buffered_writes
            .iter()
            .map(|(k, _, _)| k.as_slice())
            .chain(tx.buffered_deletes.iter().map(Vec::as_slice))
            .filter(|key| !key.starts_with(b"__sys__/raft/") && !key.starts_with(b"__2PC_"))
            .map(<[u8]>::to_vec)
            .collect();
        if keys.is_empty() {
            return None;
        }
        let mut plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        plain.insert_pending(commit_seq, keys);
        Some(PlainWriteGuard {
            history: Arc::clone(self),
            commit_seq,
            disarmed: false,
        })
    }

    pub(crate) fn record_plain_batch(&self, tx: &crate::WriteBatch, commit_seq: u64) {
        self.record_plain_key_slices(
            tx.buffered_writes
                .iter()
                .map(|(k, _, _)| k.as_slice())
                .chain(tx.buffered_deletes.iter().map(Vec::as_slice)),
            commit_seq,
        );
    }

    pub(crate) fn record_plain_keys(&self, keys: &[Vec<u8>], commit_seq: u64) {
        self.record_plain_key_slices(keys.iter().map(Vec::as_slice), commit_seq);
    }

    fn record_plain_key_slices<'a>(&self, keys: impl Iterator<Item = &'a [u8]>, commit_seq: u64) {
        let filtered: Vec<Vec<u8>> = keys
            .filter(|key| !key.starts_with(b"__sys__/raft/") && !key.starts_with(b"__2PC_"))
            .map(<[u8]>::to_vec)
            .collect();
        if filtered.is_empty() {
            return;
        }
        let mut plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cutoff) = plain.insert_committed(filtered, commit_seq, self.max_entries) {
            self.plain_evicted_max_seq
                .fetch_max(cutoff, Ordering::SeqCst);
        }
    }

    pub(crate) fn advance_eviction_floor(&self, seq: u64) {
        self.evicted_max_seq.fetch_max(seq, Ordering::SeqCst);
        self.plain_evicted_max_seq.fetch_max(seq, Ordering::SeqCst);
    }

    /// Checks whether a distributed prepare would conflict with any committed
    /// transaction (WW, RW point read, or predicate range read) or plain write
    /// that became visible after its snapshot.
    pub(crate) fn check_write_conflicts(
        &self,
        read_seq: u64,
        write_keys: &[String],
    ) -> Option<String> {
        let committed = self.lock_committed();
        self.check_write_conflicts_locked(&committed, read_seq, write_keys)
    }

    pub(crate) fn check_write_conflicts_locked(
        &self,
        committed: &[CommittedTxn],
        read_seq: u64,
        write_keys: &[String],
    ) -> Option<String> {
        let plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let evicted_max = self
            .evicted_max_seq
            .load(Ordering::SeqCst)
            .max(self.plain_evicted_max_seq.load(Ordering::SeqCst));
        if read_seq < evicted_max {
            return Some(format!(
                "SSI CONFLICT: snapshot {} predates pruned history at seq {}",
                read_seq, evicted_max
            ));
        }
        for entry in committed.iter().filter(|entry| entry.commit_seq > read_seq) {
            for key in write_keys {
                if entry.write_keys.contains(key) {
                    return Some(format!(
                        "SSI CONFLICT (WW): key '{}' written by txn {} at seq {}",
                        key, entry.txn_id, entry.commit_seq
                    ));
                }
                if entry.read_keys.contains(key) {
                    return Some(format!(
                        "SSI CONFLICT (RW): key '{}' read by txn {} at seq {}",
                        key, entry.txn_id, entry.commit_seq
                    ));
                }
                for (start, end) in &entry.read_ranges {
                    if key.as_str() >= start.as_str() && key.as_str() < end.as_str() {
                        return Some(format!(
                            "SSI CONFLICT (RANGE): key '{}' falls in txn {}'s read range [{}, {}) (seq {})",
                            key, entry.txn_id, start, end, entry.commit_seq
                        ));
                    }
                }
            }
        }
        write_keys.iter().find_map(|key| {
            if let Some(seq) = plain.pending_seq_for_key(key.as_bytes()) {
                return Some(format!(
                    "SSI CONFLICT (WW): key '{}' has an in-flight plain batch at seq {}",
                    key, seq
                ));
            }
            plain
                .committed_seq_for_key(key.as_bytes())
                .filter(|&seq| seq > read_seq)
                .map(|seq| format!("SSI CONFLICT (WW): key '{}' written at seq {}", key, seq))
        })
    }

    /// A serializable snapshot of the committed history, for a raft
    /// snapshot envelope. A node that installs that snapshot replays these
    /// so it keeps detecting conflicts against commits the snapshot
    /// carried (which never passed through its log-apply path).
    pub fn snapshot_entries(&self) -> Vec<(TxnId, u64, SsiCommitRecord)> {
        let committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        committed
            .iter()
            .map(|c| {
                (
                    c.txn_id,
                    c.commit_seq,
                    SsiCommitRecord {
                        txn_id: c.txn_id,
                        write_keys: c.write_keys.iter().cloned().collect(),
                        read_keys: c.read_keys.iter().cloned().collect(),
                        read_ranges: c.read_ranges.clone(),
                    },
                )
            })
            .collect()
    }

    /// Returns the current eviction floor for snapshot serialization.
    pub fn eviction_floor(&self) -> u64 {
        self.evicted_max_seq
            .load(Ordering::SeqCst)
            .max(self.plain_evicted_max_seq.load(Ordering::SeqCst))
    }

    /// Replaces the whole history, used by snapshot install: the data was
    /// replaced wholesale, so the in-memory history must be too, then
    /// refilled from what the snapshot carried.
    pub fn install_from(&self, entries: Vec<(TxnId, u64, SsiCommitRecord)>, eviction_floor: u64) {
        let mut committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.evicted_max_seq.store(eviction_floor, Ordering::SeqCst);
        self.plain_evicted_max_seq
            .store(eviction_floor, Ordering::SeqCst);
        committed.clear();
        plain.clear();
        for (txn_id, commit_seq, record) in entries {
            committed.push(CommittedTxn {
                txn_id,
                commit_seq,
                write_keys: record.write_keys.iter().cloned().collect(),
                read_keys: record.read_keys.iter().cloned().collect(),
                read_ranges: record.read_ranges,
                two_phase_owner: None,
            });
        }
    }

    /// Runs the SSI conflict scan — write-write, rw anti-dependency
    /// (point and range/predicate) — of `txn` against the committed
    /// history, and returns the history guard alongside the result.
    ///
    /// The guard is the whole point: the single-node commit path MUST
    /// hold it across the batch commit AND its own record insertion.
    /// Without that span, two transactions whose range scans hash to
    /// disjoint stripes (only the range ENDPOINTS are striped, so
    /// overlapping ranges can land in different stripes) both validate
    /// against a history missing the other and both commit — a
    /// serializability violation. Returning the guard keeps
    /// check-and-record atomic without holding a lock across an
    /// await-able propose.
    fn detect_conflicts_locked(
        &self,
        txn: &Transaction,
    ) -> (Option<String>, std::sync::MutexGuard<'_, Vec<CommittedTxn>>) {
        // Lock committed_txns BEFORE checking prepared_keys (matching the
        // global lock hierarchy `transition_guard -> committed_txns ->
        // write_mutex -> prepared_keys`) so no 2PC prepare/commit can slip
        // between the prepared-key check and the committed-history scan.
        let committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prepared_conflict = self.check_prepared_txn_conflicts(txn);
        let plain_conflict = prepared_conflict
            .as_ref()
            .map_or_else(|| self.check_plain_write_conflicts(txn), |_| None);
        let evicted_max = self.evicted_max_seq.load(Ordering::SeqCst);

        let found = prepared_conflict
            .or(plain_conflict)
            .or_else(|| Self::scan_conflicts(txn, &committed, evicted_max));
        (found, committed)
    }

    /// The pure conflict scan — no locking. Separated so the clustered
    /// path (whose serialization point is the gateway's flight lock, not
    /// this mutex) can validate without holding the history lock across
    /// the await-able propose, while the single-node path holds the lock
    /// across both scan and record via `detect_conflicts_locked`.
    fn scan_conflicts(
        txn: &Transaction,
        committed: &[CommittedTxn],
        evicted_max_seq: u64,
    ) -> Option<String> {
        if txn.read_seq < evicted_max_seq {
            return Some(format!(
                "SSI CONFLICT: snapshot {} predates pruned history at seq {}",
                txn.read_seq, evicted_max_seq
            ));
        }
        let mut found = None;
        'outer: for committed_txn in committed.iter() {
            if committed_txn.commit_seq > txn.read_seq {
                // Write-write conflict check
                for key in txn.write_set.keys() {
                    if committed_txn.write_keys.contains(key) {
                        found = Some(format!(
                            "SSI CONFLICT (WW): key '{}' written by txn {} at seq {}",
                            key, committed_txn.txn_id, committed_txn.commit_seq
                        ));
                        break 'outer;
                    }
                }

                // Read-write anti-dependency: we read key, they wrote it
                // This alone is a conflict — abort (PostgreSQL-compatible)
                for key in &txn.read_set {
                    if committed_txn.write_keys.contains(key) {
                        found = Some(format!(
                            "SSI CONFLICT (RW): key '{}' read by us, written by txn {} at seq {}",
                            key, committed_txn.txn_id, committed_txn.commit_seq
                        ));
                        break 'outer;
                    }
                }

                // Write-read anti-dependency is deliberately NOT an abort: a
                // single rw-antidependency is legal in the PostgreSQL SSI
                // model — the anomaly needs a pivot in a rw-CYCLE. Write-skew
                // is still caught by the RW branch above.

                // ── Range (predicate) conflicts ─────────────────
                // A write they committed inside one of OUR read
                // ranges: we scanned the range, they changed it after
                // our snapshot — the phantom-write conflict, caught
                // at COMMIT. This is the DROP TABLE vs. concurrent
                // INSERT race and every seq-scan write-skew.
                for key in committed_txn.write_keys.iter() {
                    for (start, end) in &txn.read_ranges {
                        if key.as_str() >= start.as_str() && key.as_str() < end.as_str() {
                            found = Some(format!(
                                "SSI CONFLICT (RANGE): key '{}' written by txn {} at seq {} inside our read range [{}, {}]",
                                key, committed_txn.txn_id, committed_txn.commit_seq, start, end
                            ));
                            break 'outer;
                        }
                    }
                }

                // Our writes inside one of THEIR committed read
                // ranges: they scanned the range, we changed it
                // after their snapshot — the mirror image, so the
                // race cannot slip through by ordering alone.
                for key in txn.write_set.keys() {
                    for (start, end) in &committed_txn.read_ranges {
                        if key.as_str() >= start.as_str() && key.as_str() < end.as_str() {
                            found = Some(format!(
                                "SSI CONFLICT (RANGE): our key '{}' falls in txn {}'s read range [{}, {}] (seq {})",
                                key, committed_txn.txn_id, start, end, committed_txn.commit_seq
                            ));
                            break 'outer;
                        }
                    }
                }
            }
        }

        found
    }

    /// The clustered-path entry point: scan and release. The gateway's
    /// flight lock is the serialization point there — it serializes
    /// proposals, and the apply (which records the history) completes
    /// before the lock releases — so the history mutex does not need to
    /// span the await-able propose. Holding it there would needlessly
    /// stall every concurrent commit on the node for each consensus
    /// round trip.
    fn detect_conflicts(&self, txn: &Transaction) -> Option<String> {
        let committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(conflict) = self.check_prepared_txn_conflicts(txn) {
            return Some(conflict);
        }
        if let Some(conflict) = self.check_plain_write_conflicts(txn) {
            return Some(conflict);
        }
        let evicted_max = self.evicted_max_seq.load(Ordering::SeqCst);
        Self::scan_conflicts(txn, &committed, evicted_max)
    }

    /// Removes committed transaction records and plain-batch write records
    /// that are no longer needed for conflict detection (all active
    /// transactions started after them). Called after every commit on every
    /// node — without it, a follower that never runs a local COMMIT would grow
    /// its history without bound. The floor is the caller's oldest in-play
    /// snapshot: a record whose commit_seq is strictly below it is already
    /// visible to every live transaction and can never again be a conflict.
    pub(crate) fn prune(&self, min_active_seq: u64) {
        let mut committed = self
            .committed_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(max_pruned) = committed
            .iter()
            .filter(|c| c.commit_seq < min_active_seq)
            .map(|c| c.commit_seq)
            .max()
        {
            self.evicted_max_seq.fetch_max(max_pruned, Ordering::SeqCst);
        }
        committed.retain(|c| c.commit_seq >= min_active_seq);
        let mut plain = self
            .plain_write_seqs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(max_plain_pruned) = plain.prune_committed(min_active_seq) {
            self.plain_evicted_max_seq
                .fetch_max(max_plain_pruned, Ordering::SeqCst);
        }
    }
}

impl Default for SsiHistory {
    fn default() -> Self {
        Self {
            committed_txns: Mutex::new(Vec::new()),
            prepared_keys: Mutex::new(PreparedKeyState::default()),
            plain_write_seqs: Mutex::new(PlainWriteState::default()),
            evicted_max_seq: AtomicU64::new(0),
            plain_evicted_max_seq: AtomicU64::new(0),
            max_entries: 100_000,
        }
    }
}

pub struct TransactionManager {
    /// Process-unique manager instance ID used to verify transaction ownership.
    manager_id: u64,
    db: Arc<OmniKV>,
    /// The shared committed-transaction history. Held by reference so the
    /// raft apply path (recording replicated SSI records) and this
    /// manager (recording locally-committed ones) see the same store.
    history: Arc<SsiHistory>,
    /// Monotonically increasing transaction ID counter.
    next_txn_id: AtomicU64,
    /// Striped commit locks — transactions lock only the stripes that cover
    /// their write keys, allowing non-overlapping transactions to commit in
    /// parallel.
    commit_stripes: Vec<Mutex<()>>,
    /// Active transactions, indexed by TxnId → start Instant.
    active_txns: Arc<Mutex<HashMap<TxnId, Instant>>>,
    /// Transaction timeout duration. Transactions older than this are
    /// rejected at commit time and can be detected via check_timeouts().
    txn_timeout: Duration,
    /// Observable metrics for monitoring and alerting.
    pub metrics: Arc<TxnMetrics>,
}

impl TransactionManager {
    /// Creates a new TransactionManager bound to the given OmniKV instance.
    /// Uses a default transaction timeout of 30 seconds.
    pub fn new(db: Arc<OmniKV>) -> Self {
        Self::with_timeout(db, Duration::from_secs(30))
    }

    /// Creates a new TransactionManager with a custom transaction timeout.
    pub fn with_timeout(db: Arc<OmniKV>, timeout: Duration) -> Self {
        let stripes = (0..COMMIT_STRIPE_COUNT).map(|_| Mutex::new(())).collect();
        Self {
            manager_id: NEXT_TXN_MANAGER_ID.fetch_add(1, Ordering::Relaxed),
            history: db.ssi_history(),
            db,
            next_txn_id: AtomicU64::new(1),
            commit_stripes: stripes,
            active_txns: Arc::new(Mutex::new(HashMap::new())),
            txn_timeout: timeout,
            metrics: Arc::new(TxnMetrics::new()),
        }
    }

    fn owns_live_guard(&self, txn: &Transaction) -> bool {
        txn.cleanup
            .as_ref()
            .is_some_and(|guard| guard.manager_id == self.manager_id && !guard.released)
    }

    fn ensure_owned_active(&self, txn: &Transaction) -> Result<(), OmniError> {
        let Some(guard) = txn.cleanup.as_ref() else {
            return Err(OmniError::IoError(
                "Transaction is detached or belongs to a different TransactionManager".into(),
            ));
        };
        if guard.manager_id != self.manager_id {
            return Err(OmniError::IoError(
                "Transaction is detached or belongs to a different TransactionManager".into(),
            ));
        }
        if txn.state != TxnState::Active || guard.released {
            return Err(OmniError::IoError("Transaction is not active".into()));
        }
        if (guard.txn_id, guard.read_seq) != (txn.id, txn.read_seq) {
            return Err(OmniError::IoError(
                "Transaction metadata no longer matches its active manager guard".into(),
            ));
        }
        Ok(())
    }

    /// The shared SSI history — the raft apply path uses this to record
    /// replicated commit records so a promoted follower's conflict checks
    /// see pre-failover commits.
    pub fn history(&self) -> Arc<SsiHistory> {
        self.history.clone()
    }

    /// BEGIN — starts a new transaction with a consistent snapshot.
    pub fn begin(&self) -> Transaction {
        let txn_id = self.next_txn_id.fetch_add(1, Ordering::SeqCst);
        let read_seq = self.db.snapshot();
        let started_at = Instant::now();

        let mut active = self.active_txns.lock().unwrap_or_else(|e| e.into_inner());
        active.insert(txn_id, started_at);

        self.metrics.txns_started.fetch_add(1, Ordering::Relaxed);

        let cleanup = TxnCleanupGuard {
            manager_id: self.manager_id,
            db: Arc::downgrade(&self.db),
            active_txns: Arc::downgrade(&self.active_txns),
            txn_id,
            read_seq,
            released: false,
        };
        Transaction::new_with_cleanup(txn_id, read_seq, started_at, Some(cleanup))
    }

    /// GET — reads a key within a transaction's snapshot.
    /// Checks the write_set first (read-your-own-writes), then falls through
    /// to the storage engine at the transaction's snapshot seq.
    pub fn get(&self, txn: &mut Transaction, key: &str) -> Result<Option<String>, OmniError> {
        self.ensure_owned_active(txn)?;

        // Enforce transaction timeout on read operations
        if txn.started_at.elapsed() > self.txn_timeout {
            self.metrics.txns_timed_out.fetch_add(1, Ordering::Relaxed);
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            return Err(OmniError::IoError(format!(
                "Transaction {} timed out after {:?}",
                txn.id, self.txn_timeout
            )));
        }

        let floor = self.db.load_roots().read_seq_floor;
        if txn.read_seq < floor {
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            return Err(OmniError::StaleSnapshot {
                read_seq: txn.read_seq,
                floor,
            });
        }

        // Read-your-own-writes: check local write buffer first
        if let Some((value, _ttl)) = txn.write_set.get(key) {
            txn.read_set.insert(key.to_string());
            return Ok(value.clone());
        }

        // Read from storage at our snapshot
        txn.read_set.insert(key.to_string());
        match self.db.find(key, txn.read_seq) {
            Ok(value) => Ok(value),
            Err(err @ OmniError::StaleSnapshot { .. }) => {
                self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                txn.state = TxnState::Aborted;
                self.cleanup_txn(txn);
                Err(err)
            }
            Err(err) => Err(err),
        }
    }

    /// Records a half-open range read (`[start, end)`) for SSI conflict
    /// detection — a predicate lock. Called for scans serving a statement in
    /// an explicit transaction so a write committed inside `[start, end)`
    /// after this transaction's snapshot aborts its COMMIT.
    pub fn record_read_range(
        &self,
        txn: &mut Transaction,
        start_key: &str,
        end_key: &str,
    ) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;
        txn.read_ranges
            .push((start_key.to_string(), end_key.to_string()));
        Ok(())
    }

    /// Records an inclusive range read (`[start, end]`) for SSI conflict
    /// detection by encoding it as the mathematically equivalent half-open
    /// range `[start, format!("{end}\0"))`.
    pub fn record_read_range_inclusive(
        &self,
        txn: &mut Transaction,
        start_key: &str,
        end_key: &str,
    ) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;
        let mut end_exclusive = String::with_capacity(end_key.len() + 1);
        end_exclusive.push_str(end_key);
        end_exclusive.push('\0');
        txn.read_ranges.push((start_key.to_string(), end_exclusive));
        Ok(())
    }

    /// SCAN — performs an inclusive range scan `[start_key, end_key]` at the
    /// transaction's MVCC snapshot with read-your-own-writes overlay and
    /// inclusive SSI predicate-lock tracking (`[start_key, end_key\0)`).
    pub fn scan(
        &self,
        txn: &mut Transaction,
        start_key: &str,
        end_key: &str,
    ) -> Result<Vec<(String, String)>, OmniError> {
        self.ensure_owned_active(txn)?;

        if txn.started_at.elapsed() > self.txn_timeout {
            self.metrics.txns_timed_out.fetch_add(1, Ordering::Relaxed);
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            return Err(OmniError::IoError(format!(
                "Transaction {} timed out after {:?}",
                txn.id, self.txn_timeout
            )));
        }

        let floor = self.db.load_roots().read_seq_floor;
        if txn.read_seq < floor {
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            return Err(OmniError::StaleSnapshot {
                read_seq: txn.read_seq,
                floor,
            });
        }

        self.record_read_range_inclusive(txn, start_key, end_key)?;
        let mut results = match self.db.scan(start_key, end_key, txn.read_seq) {
            Ok(rows) => rows,
            Err(err @ OmniError::StaleSnapshot { .. }) => {
                self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                txn.state = TxnState::Aborted;
                self.cleanup_txn(txn);
                return Err(err);
            }
            Err(err) => return Err(err),
        };

        if !txn.write_set.is_empty() {
            results.retain(|(key, _)| !txn.write_set.contains_key(key));
            for (key, (value, _ttl)) in &txn.write_set {
                if key.as_str() >= start_key
                    && key.as_str() <= end_key
                    && let Some(value) = value
                {
                    results.push((key.clone(), value.clone()));
                }
            }
            results.sort_by(|(a, _), (b, _)| a.cmp(b));
        }

        Ok(results)
    }

    /// SET — buffers a write in the transaction (not yet committed).
    pub fn set(&self, txn: &mut Transaction, key: &str, value: String) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;
        txn.write_set.insert(key.to_string(), (Some(value), 0));
        Ok(())
    }

    /// SET_WITH_TTL — buffers a write with TTL.
    pub fn set_with_ttl(
        &self,
        txn: &mut Transaction,
        key: &str,
        value: String,
        ttl: u64,
    ) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;
        txn.write_set.insert(key.to_string(), (Some(value), ttl));
        Ok(())
    }

    /// DELETE — buffers a deletion in the transaction.
    pub fn delete(&self, txn: &mut Transaction, key: &str) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;
        txn.write_set.insert(key.to_string(), (None, 0));
        Ok(())
    }

    /// SAVEPOINT — creates a named savepoint that captures the current
    /// transaction state. You can later rollback to this savepoint to
    /// undo writes made after it, without aborting the entire transaction.
    pub fn savepoint(&self, txn: &mut Transaction, name: &str) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;

        txn.savepoints.push(Savepoint {
            name: name.to_string(),
            write_set_snapshot: txn.write_set.clone(),
        });

        self.metrics
            .savepoints_created
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// ROLLBACK TO SAVEPOINT — rolls back the transaction's `write_set` to the
    /// state captured at the named savepoint while preserving `read_set` and
    /// `read_ranges` (PostgreSQL SSI invariant: reads performed before a
    /// subtransaction rollback may still have influenced control flow and must
    /// remain tracked for serialization conflict detection).
    /// Retains the target savepoint (PostgreSQL/SQL standard so subsequent
    /// rollbacks to the same savepoint succeed) and discards savepoints created
    /// after the target.
    pub fn rollback_to_savepoint(
        &self,
        txn: &mut Transaction,
        name: &str,
    ) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;

        // Find the savepoint by name (search from most recent)
        let pos = txn
            .savepoints
            .iter()
            .rposition(|sp| sp.name == name)
            .ok_or_else(|| OmniError::IoError(format!("Savepoint '{}' not found", name)))?;

        // Restore write_set ONLY; keep all accumulated SSI read dependencies.
        let savepoint = txn.savepoints[pos].clone();
        txn.write_set = savepoint.write_set_snapshot;

        // Retain the target savepoint (PostgreSQL/SQL standard) and discard
        // only savepoints created strictly after it.
        txn.savepoints.truncate(pos + 1);

        self.metrics
            .savepoints_rolled_back
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// RELEASE SAVEPOINT — removes the named savepoint and any savepoints
    /// created after it without rolling back writes (PostgreSQL/SQL:2003
    /// standard semantics).
    pub fn release_savepoint(&self, txn: &mut Transaction, name: &str) -> Result<(), OmniError> {
        self.ensure_owned_active(txn)?;

        let pos = txn
            .savepoints
            .iter()
            .rposition(|sp| sp.name == name)
            .ok_or_else(|| OmniError::IoError(format!("Savepoint '{}' not found", name)))?;

        txn.savepoints.truncate(pos);
        Ok(())
    }

    /// COMMIT — validates the transaction and atomically applies all writes.
    ///
    /// Returns the commit sequence number on success, or an error if a
    /// write-write conflict is detected (the caller should retry).
    ///
    /// Clustered mode: consensus is the commit. The gateway serializes
    /// validate → propose → local apply → record under its flight lock,
    /// and the returned number is the commit marker's STORAGE sequence —
    /// the sequence at which the write became visible. The marker is
    /// stamped by the state machine during the apply and carried back
    /// through the proposal's response (see `WriteAck::commit_seq`), never
    /// reconstructed from `db.get_seq()`: the apply's own meta record, and
    /// any concurrent purge or snapshot install, reserve from the same
    /// counter afterwards and would yield a different number. The
    /// single-node path below gets this same number from commit_batch's
    /// return value; it is the number space the read_seq the conflict
    /// checks compare against lives in.
    pub fn commit(&self, txn: &mut Transaction) -> Result<u64, OmniError> {
        self.ensure_owned_active(txn)?;

        // Enforce transaction timeout
        if txn.started_at.elapsed() > self.txn_timeout {
            self.metrics.txns_timed_out.fetch_add(1, Ordering::Relaxed);
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            return Err(OmniError::IoError(format!(
                "Transaction {} timed out after {:?}",
                txn.id, self.txn_timeout
            )));
        }

        if txn.write_set.is_empty() {
            // Verify this read-only snapshot was not superseded by a Raft
            // snapshot installation before marking it committed.
            let floor = self.db.load_roots().read_seq_floor;
            if txn.read_seq < floor {
                self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                txn.state = TxnState::Aborted;
                self.cleanup_txn(txn);
                return Err(OmniError::StaleSnapshot {
                    read_seq: txn.read_seq,
                    floor,
                });
            }
            txn.state = TxnState::Committed;
            self.cleanup_txn(txn);
            self.metrics.txns_committed.fetch_add(1, Ordering::Relaxed);
            return Ok(txn.read_seq);
        }

        // ═══════════════════════════════════════════════════════════════
        // Clustered: consensus IS the commit — and the SERIALIZATION
        // POINT moves with it. Everything (stripes, conflict check,
        // propose, local apply, record) runs inside the gateway's single
        // flight lock, so no other proposal can land between this
        // transaction's validation and its commit record — the clustered
        // counterpart of holding the committed-set lock across
        // check-and-insert in single-node mode below. Engine locks are
        // taken and released INSIDE that lock, never held across the
        // await-able propose, so the global lock order is always
        // flight → stripes → committed-history with no cycle.
        //
        // The SSI commit record rides INSIDE the replicated command, so
        // every follower's apply path records this transaction in its OWN
        // history too. The leader does NOT double-record: its own state
        // machine apply records the same command, and that apply is what
        // the flight lock waits on before releasing, so the record is in
        // place for the next transaction's check.
        // ═══════════════════════════════════════════════════════════════
        if let Some(gateway) = self.db.cluster_gateway() {
            let txn_ref: &Transaction = txn;
            let outcome = gateway.commit_ssi_blocking(
                // The SSI record carried in the replicated command. The
                // commit_seq is deliberately NOT here: it is per-node
                // (each node's sequence counter is its own), so each
                // apply stamps it from its LOCAL batch marker.
                SsiCommitRecord::from_committed_view(txn_ref),
                move || {
                    // Full re-validation under the flight lock, against
                    // the LIVE committed set: the gateway serializes all
                    // clustered writers behind this lock, so this check
                    // sees every commit that landed before ours. Nothing
                    // here holds a lock across the propose that follows.
                    let _stripe_guards = self.acquire_commit_stripes(txn_ref);
                    if let Some(conflict) = self.history.detect_conflicts(txn_ref) {
                        return Err(conflict);
                    }
                    Self::build_write_batch(txn_ref).map_err(|e| e.to_string())
                },
            );

            return match outcome {
                Ok(commit_seq) => {
                    txn.state = TxnState::Committed;
                    self.cleanup_txn(txn);
                    self.metrics.txns_committed.fetch_add(1, Ordering::Relaxed);
                    Ok(commit_seq)
                }
                Err(msg) => {
                    txn.state = TxnState::Aborted;
                    self.cleanup_txn(txn);
                    if msg.starts_with("SSI CONFLICT") {
                        self.metrics
                            .conflicts_detected
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                    Err(OmniError::IoError(msg))
                }
            };
        }

        // ═══════════════════════════════════════════════════════════════
        // SERIALIZATION POINT (single-node): acquire striped commit locks
        //
        // Sorted stripe indices over the txn's write keys + read keys +
        // read-range endpoints (deadlock prevention via lock ordering);
        // held across validation+commit. Non-overlapping transactions
        // proceed fully in parallel.
        //
        // The shared transition lock is taken FIRST and held across the
        // history guard and the commit below, so the order is transition
        // -> history everywhere. The commit uses commit_batch_local_locked
        // (it does not re-take this guard: std::sync::RwLock read is not
        // reentrant) — taking the history guard first and then the
        // transition lock through a plain commit_batch_local would invert
        // against build_snapshot/install_snapshot (transition -> history)
        // and deadlock. Uncontended in single-node mode: the write side is
        // only ever held by a raft snapshot capture/install, and a node
        // running this path has no gateway and so no raft.
        // ═══════════════════════════════════════════════════════════════
        let _topology_guard = self
            .db
            .transition_guard
            .read()
            .map_err(|_| OmniError::LockPoisoned("transition_guard".into()))?;
        let _guards = self.acquire_commit_stripes(txn);

        // ═══════════════════════════════════════════════════════════════
        // SSI Conflict Detection
        //
        // CRITICAL: The history's committed-set lock is held across BOTH
        // the conflict check AND the insertion of our own commit record
        // below — the guard returned here also spans the batch commit.
        // Without that span, two transactions whose range scans hash into
        // DISJOINT stripes (only the range endpoints are striped, so
        // overlapping ranges can land in different stripes) would both
        // validate against a history missing the other and both commit —
        // a serializability violation. (The clustered branch above gets
        // the same guarantee from the gateway's flight lock instead.)
        // ═══════════════════════════════════════════════════════════════
        let (conflict, mut committed_guard) = self.history.detect_conflicts_locked(txn);

        if let Some(conflict_msg) = conflict {
            drop(committed_guard);
            txn.state = TxnState::Aborted;
            self.cleanup_txn(txn);
            self.metrics
                .conflicts_detected
                .fetch_add(1, Ordering::Relaxed);
            self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
            return Err(OmniError::IoError(conflict_msg));
        }

        // No conflicts! Build the batch the SSI engine would apply.
        let batch = match Self::build_write_batch(txn) {
            Ok(batch) => batch,
            Err(error) => {
                drop(committed_guard);
                txn.state = TxnState::Aborted;
                self.cleanup_txn(txn);
                self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        let commit_seq = match self.db.commit_ssi_batch_local_locked(&batch, txn) {
            Ok(seq) => seq,
            Err(error) => {
                drop(committed_guard);
                txn.state = TxnState::Aborted;
                self.cleanup_txn(txn);
                if matches!(&error, OmniError::IoError(msg) if msg.starts_with("SSI CONFLICT")) {
                    self.metrics
                        .conflicts_detected
                        .fetch_add(1, Ordering::Relaxed);
                }
                self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };

        // Record this transaction by pushing into the guard we still hold
        // — no other txn can have snuck between our validation and this
        // record.
        self.history.push_committed_locked(
            &mut committed_guard,
            CommittedTxn {
                txn_id: txn.id,
                commit_seq,
                write_keys: txn.write_set.keys().cloned().collect(),
                read_keys: txn.read_set.clone(),
                read_ranges: txn.read_ranges.clone(),
                two_phase_owner: None,
            },
        );
        drop(committed_guard);

        txn.state = TxnState::Committed;
        self.cleanup_txn(txn);

        // Prune records that no live snapshot can conflict with. The floor
        // is the db-wide oldest snapshot: a record below it can never
        // conflict with any transaction that can still commit, and the
        // apply path uses the same source so both paths agree.
        self.history.prune(self.db.min_active_snapshot());

        self.metrics.txns_committed.fetch_add(1, Ordering::Relaxed);

        Ok(commit_seq)
    }

    /// ABORT — discards all buffered writes without applying them.
    ///
    /// Detached transactions and transactions created by a different
    /// [`TransactionManager`] are ignored so they can never release another
    /// live transaction's snapshot or active-table entry.
    pub fn abort(&self, txn: &mut Transaction) {
        if !self.owns_live_guard(txn) || txn.state != TxnState::Active {
            return;
        }
        txn.state = TxnState::Aborted;
        txn.write_set.clear();
        txn.read_set.clear();
        txn.read_ranges.clear();
        txn.savepoints.clear();
        self.cleanup_txn(txn);
        self.metrics.txns_aborted.fetch_add(1, Ordering::Relaxed);
    }

    /// CHECK_TIMEOUTS — returns the list of active transaction IDs whose
    /// elapsed lifetime exceeds `txn_timeout`. Transactions are NOT
    /// automatically aborted here; they will be rejected at the next
    /// `get()`, `scan()`, or `commit()` call.
    pub fn check_timeouts(&self) -> Vec<TxnId> {
        let active = self.active_txns.lock().unwrap_or_else(|e| e.into_inner());
        active
            .iter()
            .filter_map(|(&txn_id, &started_at)| {
                (started_at.elapsed() > self.txn_timeout).then_some(txn_id)
            })
            .collect()
    }

    /// Returns the number of currently active transactions.
    pub fn active_count(&self) -> usize {
        self.active_txns.lock().map(|a| a.len()).unwrap_or(0)
    }

    /// Returns the number of committed transaction records being held
    /// for conflict detection.
    pub fn committed_record_count(&self) -> usize {
        self.history.committed_record_count()
    }

    /// Acquires the striped commit locks covering a transaction's write
    /// keys, read keys, and read-range endpoints, in sorted order
    /// (deadlock prevention via lock ordering). The single-node path
    /// holds them across validate+commit+record; the clustered path
    /// takes them inside the gateway's flight lock and drops them
    /// before the propose — they must never be held across an
    /// await-able call.
    fn acquire_commit_stripes(&self, txn: &Transaction) -> Vec<std::sync::MutexGuard<'_, ()>> {
        let mut stripe_indices: Vec<usize> = txn
            .write_set
            .keys()
            .chain(txn.read_set.iter())
            .chain(txn.read_ranges.iter().flat_map(|(s, e)| [s, e]))
            .map(|k| Self::stripe_index_for_key(k))
            .collect();
        stripe_indices.sort_unstable();
        stripe_indices.dedup();
        stripe_indices
            .iter()
            .map(|&i| {
                self.commit_stripes[i]
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
            })
            .collect()
    }

    /// The stripe a key belongs to (djb2-style hash). The mapping only
    /// has to be stable within a process: stripes serialize concurrent
    /// commits, they persist nothing.
    fn stripe_index_for_key(key: &str) -> usize {
        let mut h: u64 = 5381;
        for b in key.bytes() {
            h = h.wrapping_mul(33).wrapping_add(b as u64);
        }
        (h as usize) % COMMIT_STRIPE_COUNT
    }

    /// Builds the atomic WriteBatch from a transaction's buffered
    /// writes — the unit of apply in single-node mode and the single
    /// replicated raft entry in clustered mode.
    fn build_write_batch(txn: &Transaction) -> Result<WriteBatch, OmniError> {
        let mut batch = WriteBatch::new();
        for (key, (value, ttl)) in &txn.write_set {
            OmniKV::validate_client_key_bytes(key.as_bytes())?;
            match value {
                Some(val) => {
                    if *ttl > 0 {
                        batch.set_with_ttl(key, val.clone(), *ttl)?;
                    } else {
                        batch.set(key, val.clone())?;
                    }
                }
                None => {
                    batch.delete(key)?;
                }
            }
        }
        Ok(batch)
    }

    /// Removes a manager-owned transaction from the active set and unregisters
    /// its snapshot via its cleanup guard.
    fn cleanup_txn(&self, txn: &mut Transaction) {
        if let Some(guard) = txn.cleanup.as_mut()
            && guard.manager_id == self.manager_id
        {
            guard.release();
        }
    }
}

#[cfg(test)]
mod commit_seq_number_space {
    //! Guards the commit-sequence number space that SSI conflict detection
    //! depends on. The clustered commit path records `db.get_seq() - 1` —
    //! the commit marker's sequence — so that a transaction started AFTER a
    //! clustered commit (whose `read_seq` is exactly that marker) sees the
    //! commit as already visible rather than concurrent.

    use super::{CommittedTxn, SsiHistory, Transaction, TransactionManager};
    use crate::{OmniKV, WriteBatch};
    use std::collections::HashSet;

    /// Records a committed transaction directly into a manager's shared
    /// history — the shape the raft apply path uses on a follower, which
    /// never runs a local COMMIT of its own.
    fn record_committed(mgr: &TransactionManager, txn: &CommittedTxn) {
        mgr.history.record_committed(
            txn.txn_id,
            txn.commit_seq,
            &super::SsiCommitRecord::from(txn),
        );
    }

    fn temp_db() -> std::sync::Arc<OmniKV> {
        let dir = tempfile::tempdir().expect("temp dir");
        OmniKV::open(
            dir.path()
                .join("manifest.json")
                .to_str()
                .expect("manifest path is utf-8"),
            dir.path()
                .join("wal.bin")
                .to_str()
                .expect("wal path is utf-8"),
        )
        .expect("open db")
    }

    /// `commit_batch_local` reserves one sequence per op plus a final one
    /// for the commit marker, and returns the MARKER's sequence. This pins
    /// that `get_seq()` afterwards is exactly one past it — the identity the
    /// clustered path relies on when it records `get_seq() - 1`.
    #[test]
    fn commit_marker_is_exactly_get_seq_minus_one() {
        let db = temp_db();

        let mut batch = WriteBatch::new();
        batch.set("k1", "v1".into()).expect("stage k1");
        batch.set("k2", "v2".into()).expect("stage k2");

        let marker = db
            .commit_batch_local(&batch)
            .expect("commit a two-op batch");

        assert_eq!(
            db.get_seq(),
            marker + 1,
            "get_seq() after commit_batch_local must be exactly one past the marker"
        );
        assert_eq!(
            db.get_seq().saturating_sub(1),
            marker,
            "the clustered path's get_seq()-1 must equal the marker the \
             single-node path records"
        );
    }

    /// A committed txn whose `commit_seq` EQUALS a later txn's `read_seq`
    /// is visible to that snapshot and must NOT conflict; one higher must.
    #[test]
    fn committed_at_exactly_read_seq_is_visible_not_a_conflict() {
        let mgr = TransactionManager::new(temp_db());

        let read_seq = 100;
        let mut later = Transaction::new(2, read_seq);
        later.write_set.insert("k".into(), (Some("v2".into()), 0));

        // commit_seq == read_seq: the write is already in our snapshot.
        let visible = CommittedTxn {
            txn_id: 1,
            commit_seq: read_seq,
            write_keys: ["k".into()].into(),
            read_keys: HashSet::new(),
            read_ranges: vec![],
            two_phase_owner: None,
        };
        record_committed(&mgr, &visible);
        assert!(
            mgr.history.detect_conflicts(&later).is_none(),
            "commit_seq == read_seq must be visible: recording the marker \
             keeps a later txn from aborting spuriously"
        );

        // commit_seq == read_seq + 1: genuinely after our snapshot.
        let after = CommittedTxn {
            commit_seq: read_seq + 1,
            ..visible
        };
        record_committed(&mgr, &after);
        assert!(
            mgr.history.detect_conflicts(&later).is_some(),
            "commit_seq == read_seq + 1 must conflict: this is the abort \
             the off-by-one produced when it should not have"
        );
    }

    /// The end-to-end property on the single-node path, which the
    /// clustered path must match exactly: a transaction started right
    /// after a commit takes `read_seq` == that commit's marker, so the
    /// write is visible to it. This is why the clustered path records the
    /// marker reported by the apply rather than the sequence one past it.
    #[test]
    fn next_snapshot_sees_a_just_committed_write() {
        let mgr = TransactionManager::new(temp_db());

        let mut t1 = mgr.begin();
        mgr.set(&mut t1, "k", "v1".into()).expect("stage write");
        let commit_seq = mgr.commit(&mut t1).expect("commit t1");

        // A txn begun immediately after snapshots the marker itself.
        let mut t2 = mgr.begin();
        assert_eq!(
            t2.read_seq, commit_seq,
            "the next txn's read_seq must equal the commit marker — the \
             clustered path must record that same number"
        );
        assert_eq!(
            mgr.get(&mut t2, "k").expect("read k"),
            Some("v1".into()),
            "a write committed before our snapshot must be visible"
        );
    }

    #[test]
    fn plain_write_visibility_and_eviction_fail_closed_for_ssi_and_2pc() {
        let history = SsiHistory {
            max_entries: 4,
            ..Default::default()
        };

        for idx in 1..=5u64 {
            let mut batch = WriteBatch::new();
            batch
                .set(&format!("plain_{idx}"), "v".into())
                .expect("stage plain write");
            history.record_plain_batch(&batch, idx * 10);
        }

        assert_eq!(
            history.eviction_floor(),
            20,
            "plain-write eviction must advance eviction_floor so snapshots and SSI fail closed"
        );

        let mut stale_local_txn = Transaction::new(1, 5);
        stale_local_txn
            .write_set
            .insert("local_only".into(), (Some("ok".into()), 0));
        let stale_local_err = history.detect_conflicts(&stale_local_txn);
        assert!(
            stale_local_err
                .as_deref()
                .is_some_and(|msg| msg.contains("predates pruned plain-write history")),
            "stale local SSI transaction must fail closed after plain-write eviction, got: {stale_local_err:?}"
        );

        let mut fresh_unrelated = Transaction::new(2, 20);
        fresh_unrelated
            .write_set
            .insert("local_only".into(), (Some("ok".into()), 0));
        assert!(
            history.detect_conflicts(&fresh_unrelated).is_none(),
            "local SSI transaction at eviction cutoff must pass for unaffected keys"
        );

        let mut fresh_rw_conflict = Transaction::new(3, 20);
        fresh_rw_conflict.read_set.insert("plain_5".into());
        fresh_rw_conflict
            .write_set
            .insert("other".into(), (Some("v".into()), 0));
        assert!(
            history
                .detect_conflicts(&fresh_rw_conflict)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RW)")),
            "local SSI transaction must detect RW conflict against surviving plain write"
        );

        let mut fresh_range_conflict = Transaction::new(4, 20);
        fresh_range_conflict
            .read_ranges
            .push(("plain_4".into(), "plain_5\0".into()));
        fresh_range_conflict
            .write_set
            .insert("other".into(), (Some("v".into()), 0));
        assert!(
            history
                .detect_conflicts(&fresh_range_conflict)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RANGE)")),
            "local SSI transaction must detect range conflict against surviving plain write"
        );

        let stale_prepare = history.check_write_conflicts(5, &["other".to_string()]);
        assert!(
            stale_prepare
                .as_deref()
                .is_some_and(|msg| msg.contains("predates pruned history")),
            "stale 2PC prepare must still fail closed after plain-write eviction, got: {stale_prepare:?}"
        );

        assert!(
            history
                .check_write_conflicts(20, &["other".to_string()])
                .is_none(),
            "2PC prepare at the plain eviction cutoff must pass for unaffected keys"
        );
        assert!(
            history
                .check_write_conflicts(20, &["plain_5".to_string()])
                .is_some(),
            "2PC prepare must still detect surviving plain writes above cutoff"
        );

        history.install_from(Vec::new(), 15);
        assert!(
            history
                .check_write_conflicts(14, &["other".to_string()])
                .is_some(),
            "install_from must restore the plain eviction floor"
        );
        assert!(
            history
                .check_write_conflicts(15, &["other".to_string()])
                .is_none(),
            "read_seq at the installed floor must pass"
        );
    }

    #[test]
    fn detached_and_foreign_transactions_cannot_release_live_snapshots() {
        let db = temp_db();
        let tm1 = TransactionManager::new(db.clone());
        let tm2 = TransactionManager::new(db.clone());

        let mut live = tm1.begin();
        let live_seq = live.read_seq;
        assert_eq!(tm1.active_count(), 1);
        assert_eq!(db.min_active_snapshot(), live_seq);

        // Detached view carrying the live transaction's exact id and read_seq.
        let mut detached = Transaction::detached(live.id, live.read_seq);
        assert!(tm1.get(&mut detached, "k").is_err());
        assert!(tm1.scan(&mut detached, "a", "z").is_err());
        assert!(tm1.record_read_range(&mut detached, "a", "z").is_err());
        assert!(
            tm1.record_read_range_inclusive(&mut detached, "a", "z")
                .is_err()
        );
        assert!(tm1.set(&mut detached, "k", "v".into()).is_err());
        assert!(
            tm1.set_with_ttl(&mut detached, "k", "v".into(), 60)
                .is_err()
        );
        assert!(tm1.delete(&mut detached, "k").is_err());
        assert!(tm1.savepoint(&mut detached, "sp").is_err());
        assert!(tm1.rollback_to_savepoint(&mut detached, "sp").is_err());
        assert!(tm1.release_savepoint(&mut detached, "sp").is_err());
        assert!(tm1.commit(&mut detached).is_err());

        // Aborting a detached view must be a complete no-op for live snapshots and metrics.
        tm1.abort(&mut detached);
        assert_eq!(detached.state, super::TxnState::Active);
        assert_eq!(tm1.active_count(), 1);
        assert_eq!(db.min_active_snapshot(), live_seq);
        assert_eq!(
            tm1.metrics
                .txns_aborted
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // Downstream commit-record construction from detached views still works.
        detached.write_set.insert("k".into(), (Some("v".into()), 0));
        let rec = super::SsiCommitRecord::from_committed_view(&detached);
        assert_eq!(rec.txn_id, live.id);
        assert_eq!(rec.write_keys, vec!["k".to_string()]);
        let direct = super::SsiCommitRecord::new(live.id, vec!["k".into()], vec![], vec![]);
        assert_eq!(direct.write_keys, vec!["k".to_string()]);

        // A live transaction owned by another TransactionManager must also be rejected/ignored.
        let mut foreign = tm2.begin();
        assert_eq!(tm2.active_count(), 1);
        assert!(tm1.get(&mut foreign, "k").is_err());
        assert!(tm1.set(&mut foreign, "k", "v".into()).is_err());
        assert!(tm1.commit(&mut foreign).is_err());
        tm1.abort(&mut foreign);
        assert_eq!(foreign.state, super::TxnState::Active);
        assert_eq!(tm2.active_count(), 1);
        assert_eq!(tm1.active_count(), 1);
        assert_eq!(db.min_active_snapshot(), live_seq);

        // Both real transactions remain healthy and commit cleanly on their own managers.
        tm1.set(&mut live, "live_k", "ok".into()).expect("set live");
        tm1.commit(&mut live).expect("commit live");
        assert_eq!(tm1.active_count(), 0);

        // Manually resetting state after commit must not resurrect a released guard.
        live.state = super::TxnState::Active;
        assert!(tm1.set(&mut live, "x", "y".into()).is_err());
        assert!(tm1.commit(&mut live).is_err());

        tm2.set(&mut foreign, "foreign_k", "ok".into())
            .expect("set foreign");
        tm2.commit(&mut foreign).expect("commit foreign");
        assert_eq!(tm2.active_count(), 0);
    }

    #[test]
    fn plain_write_guard_blocks_while_pending_and_rolls_back_cleanly_under_overlap() {
        let history = std::sync::Arc::new(SsiHistory::default());

        let mut batch_k = WriteBatch::new();
        batch_k.set("k", "v1".into()).expect("stage k");
        let guard_10 = history
            .begin_plain_batch(&batch_k, 10)
            .expect("pending guard at seq 10");

        let mut rw_txn = Transaction::detached(1, 5);
        rw_txn.read_set.insert("k".into());
        rw_txn.write_set.insert("out".into(), (Some("1".into()), 0));
        assert!(
            history
                .detect_conflicts(&rw_txn)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RW)")),
            "in-flight pending plain write must block concurrent SSI RW commit"
        );

        let mut range_txn = Transaction::detached(2, 5);
        range_txn.read_ranges.push(("j".into(), "l".into()));
        range_txn
            .write_set
            .insert("out".into(), (Some("2".into()), 0));
        assert!(
            history
                .detect_conflicts(&range_txn)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RANGE)")),
            "in-flight pending plain write must block concurrent SSI range commit"
        );
        assert!(
            history
                .check_write_conflicts(5, &["k".to_string()])
                .is_some(),
            "in-flight pending plain write must block concurrent 2PC prepare"
        );

        // Rolling back the failed batch clears its pending conflict with zero phantom state.
        drop(guard_10);
        assert!(history.detect_conflicts(&rw_txn).is_none());
        assert!(history.detect_conflicts(&range_txn).is_none());
        assert!(
            history
                .check_write_conflicts(5, &["k".to_string()])
                .is_none()
        );
        assert_eq!(history.eviction_floor(), 0);

        // Concurrent overlap case 1: newer seq 30 commits while older seq 20 fails.
        let guard_20 = history.begin_plain_batch(&batch_k, 20).expect("guard 20");
        let guard_30 = history.begin_plain_batch(&batch_k, 30).expect("guard 30");
        guard_30.commit();
        drop(guard_20);

        let mut txn_at_25 = Transaction::detached(3, 25);
        txn_at_25.read_set.insert("k".into());
        txn_at_25
            .write_set
            .insert("out".into(), (Some("3".into()), 0));
        assert!(
            history.detect_conflicts(&txn_at_25).is_some(),
            "rolling back older seq 20 must not erase committed seq 30"
        );
        let mut txn_at_30 = Transaction::detached(4, 30);
        txn_at_30.read_set.insert("k".into());
        txn_at_30
            .write_set
            .insert("out".into(), (Some("4".into()), 0));
        assert!(history.detect_conflicts(&txn_at_30).is_none());

        // Concurrent overlap case 2: older seq 40 commits while newer seq 50 fails.
        let mut batch_k2 = WriteBatch::new();
        batch_k2.set("k2", "v".into()).expect("stage k2");
        let guard_40 = history.begin_plain_batch(&batch_k2, 40).expect("guard 40");
        let guard_50 = history.begin_plain_batch(&batch_k2, 50).expect("guard 50");
        guard_40.commit();
        drop(guard_50);

        let mut txn_at_35 = Transaction::detached(5, 35);
        txn_at_35.read_set.insert("k2".into());
        txn_at_35
            .write_set
            .insert("out".into(), (Some("5".into()), 0));
        assert!(
            history.detect_conflicts(&txn_at_35).is_some(),
            "rolling back newer seq 50 must preserve committed seq 40"
        );
        let mut txn_at_40 = Transaction::detached(6, 40);
        txn_at_40.read_set.insert("k2".into());
        txn_at_40
            .write_set
            .insert("out".into(), (Some("6".into()), 0));
        assert!(
            history.detect_conflicts(&txn_at_40).is_none(),
            "failed seq 50 must not cause phantom conflicts for snapshots at seq 40"
        );
    }

    #[test]
    fn pending_plain_write_blocks_at_equal_snapshot_and_tracks_non_utf8_keys() {
        let history = std::sync::Arc::new(SsiHistory::default());

        // 1. An unpublished pending plain write at marker M must block both 2PC
        //    prepare and SSI commits even when read_seq >= M; once committed,
        //    read_seq == M passes cleanly.
        let mut batch_k = WriteBatch::new();
        batch_k.set("k", "v".into()).expect("stage k");
        let guard_10 = history
            .begin_plain_batch(&batch_k, 10)
            .expect("pending guard at seq 10");

        assert!(
            history
                .check_write_conflicts(10, &["k".to_string()])
                .is_some(),
            "pending plain write at marker 10 must block 2PC prepare at read_seq == 10"
        );
        assert!(
            history
                .check_write_conflicts(12, &["k".to_string()])
                .is_some(),
            "pending plain write at marker 10 must block 2PC prepare at read_seq > 10 while unpublished"
        );
        let mut ssi_at_10 = Transaction::detached(1, 10);
        ssi_at_10.read_set.insert("k".into());
        ssi_at_10
            .write_set
            .insert("out".into(), (Some("1".into()), 0));
        assert!(
            history.detect_conflicts(&ssi_at_10).is_some(),
            "pending plain write at marker 10 must block SSI commit at read_seq == 10"
        );

        guard_10.commit();
        assert!(
            history
                .check_write_conflicts(10, &["k".to_string()])
                .is_none(),
            "committed plain write at marker 10 must pass 2PC prepare at read_seq == 10"
        );
        assert!(
            history.detect_conflicts(&ssi_at_10).is_none(),
            "committed plain write at marker 10 must pass SSI commit at read_seq == 10"
        );

        // 2. Non-UTF-8 raw byte keys inside a WriteBatch must participate in SSI
        //    byte-range conflict checks both while pending and after commit.
        let mut raw_batch = WriteBatch::new();
        raw_batch
            .buffered_writes
            .push((b"m\xff".to_vec(), "raw".into(), 0));
        let raw_guard = history
            .begin_plain_batch(&raw_batch, 20)
            .expect("raw non-UTF-8 key must register pending guard");

        let mut scanner = Transaction::detached(2, 15);
        scanner.read_ranges.push(("a".into(), "z\0".into()));
        scanner
            .write_set
            .insert("out".into(), (Some("2".into()), 0));
        assert!(
            history
                .detect_conflicts(&scanner)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RANGE)")),
            "pending non-UTF-8 key b\"m\\xff\" must trigger SSI range conflict"
        );

        raw_guard.commit();
        assert!(
            history
                .detect_conflicts(&scanner)
                .as_deref()
                .is_some_and(|msg| msg.contains("SSI CONFLICT (RANGE)")),
            "committed non-UTF-8 key b\"m\\xff\" must trigger SSI range conflict"
        );
    }

    #[test]
    fn plain_write_state_indexed_ranges_eviction_and_pruning_preserve_invariants() {
        let mut state = super::PlainWriteState::default();
        // Inverted/empty ranges must return None without panicking.
        state.insert_pending(10, vec![b"b".to_vec(), b"b".to_vec()]);
        assert_eq!(state.pending_seq_for_key(b"b"), Some(10));
        assert_eq!(state.pending_conflict_in_range(b"z", b"a"), None);
        assert_eq!(state.pending_conflict_in_range(b"b", b"b"), None);
        assert_eq!(
            state.pending_conflict_in_range(b"a", b"c"),
            Some((b"b".as_slice(), 10))
        );
        let promoted = state.remove_pending(10).expect("remove pending");
        assert_eq!(state.pending_by_key.len(), 0);
        assert_eq!(state.insert_committed(promoted, 10, 4), None);

        // Overwriting a key updates both committed and committed_by_seq cleanly.
        assert_eq!(state.insert_committed(vec![b"b".to_vec()], 20, 4), None);
        assert_eq!(state.committed.len(), 1);
        assert_eq!(state.committed_by_seq.len(), 1);
        assert_eq!(state.committed_seq_for_key(b"b"), Some(20));

        // Fill past max_entries=4 to trigger cap eviction.
        assert_eq!(state.insert_committed(vec![b"a".to_vec()], 5, 4), None);
        assert_eq!(state.insert_committed(vec![b"c".to_vec()], 12, 4), None);
        assert_eq!(state.insert_committed(vec![b"d".to_vec()], 15, 4), None);
        let cutoff = state
            .insert_committed(vec![b"e".to_vec()], 25, 4)
            .expect("5th entry must trigger cap eviction");
        assert_eq!(cutoff, 12);
        assert_eq!(state.committed.len(), state.committed_by_seq.len());
        assert_eq!(state.committed_seq_for_key(b"a"), None);
        assert_eq!(state.committed_seq_for_key(b"c"), None);
        assert_eq!(state.committed_conflict_in_range(b"z", b"a", 0), None);
        assert_eq!(
            state.committed_conflict_in_range(b"b", b"e", 15),
            Some((b"b".as_slice(), 20))
        );

        // Prune everything < 20 and verify secondary index stays in lockstep.
        assert_eq!(state.prune_committed(20), Some(15));
        assert_eq!(state.committed.len(), 2);
        assert_eq!(state.committed_by_seq.len(), 2);
        assert_eq!(state.committed_seq_for_key(b"b"), Some(20));
        assert_eq!(state.committed_seq_for_key(b"e"), Some(25));
    }
}
