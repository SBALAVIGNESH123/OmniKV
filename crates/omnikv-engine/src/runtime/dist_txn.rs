//! Two-Phase Commit (2PC) Distributed Transaction Coordinator
//!
//! Extends OmniKV's single-node SSI transactions to span multiple nodes
//! in the Raft cluster. Guarantees atomic commit across all participants.
//!
//! ## How 2PC Works
//!
//! ```text
//!  Coordinator                  Participant A          Participant B
//!      |                              |                       |
//!      |--- PREPARE (txn, writes) --->|                       |
//!      |--- PREPARE (txn, writes) --------------------------->|
//!      |                              |                       |
//!      |<-- VOTE_COMMIT --------------|                       |
//!      |<-- VOTE_COMMIT --------------------------------------|
//!      |                              |                       |
//!      |  (all voted COMMIT)          |                       |
//!      |                              |                       |
//!      |--- COMMIT ------------------>|                       |
//!      |--- COMMIT ------------------------------------------>|
//!      |                              |                       |
//!      |<-- ACK ----------------------|                       |
//!      |<-- ACK ------------------------------------------- --|
//! ```
//!
//! ## Recovery Guarantees
//!
//! - If coordinator crashes after writing PREPARE to its log → abort on recovery
//! - If coordinator crashes after writing COMMIT to its log → re-send commits
//! - If participant crashes after voting COMMIT → it MUST commit on recovery
//! - Participants write PREPARE/COMMIT records to WAL before responding
//!
//! ## Integration with SSI
//!
//! Each participant runs its own SSI conflict detection during PREPARE.
//! If any participant detects a conflict → VOTE_ABORT → entire txn aborts.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::{OmniError, OmniKV, WriteBatch};

/// Global transaction ID for distributed transactions.
/// Format: (coordinator_node_id, local_txn_sequence)
pub type GlobalTxnId = (u64, u64);

/// State of a distributed transaction.
#[derive(Debug, Clone, PartialEq)]
pub enum DistTxnState {
    /// Transaction is being assembled (writes buffered).
    Preparing,
    /// PREPARE messages sent to all participants, awaiting votes.
    WaitingForVotes,
    /// All participants voted COMMIT — sending COMMIT messages.
    Committing,
    /// Transaction successfully committed on all participants.
    Committed,
    /// Transaction aborted (at least one participant voted ABORT or timeout).
    Aborted,
    /// Unknown state (used during recovery).
    InDoubt,
}

/// A write operation targeted at a specific node.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DistWrite {
    /// Target node ID.
    pub node_id: u64,
    /// Key to write.
    pub key: String,
    /// Value (None = delete).
    pub value: Option<String>,
    /// TTL in seconds (0 = no expiry).
    pub ttl: u64,
}

/// The coordinator's view of a distributed transaction.
#[derive(Debug, Clone)]
pub struct DistTransaction {
    /// Global transaction ID.
    pub id: GlobalTxnId,
    /// Current state.
    pub state: DistTxnState,
    /// Writes grouped by participant node.
    pub writes_by_node: HashMap<u64, Vec<DistWrite>>,
    /// Votes received from participants.
    pub votes: HashMap<u64, Vote>,
    /// Wall-clock unix timestamp (ms) when the transaction was created (observability).
    pub created_at: u64,
    /// Monotonic start instant used for timeout checks (immune to wall-clock jumps).
    started_at: Instant,
    /// Timeout for vote collection (milliseconds).
    pub timeout_ms: u64,
}

impl DistTransaction {
    /// Constructs a [`DistTransaction`] with a monotonic start instant captured
    /// at creation time for timeout enforcement.
    #[must_use]
    pub fn new(
        id: GlobalTxnId,
        state: DistTxnState,
        writes_by_node: HashMap<u64, Vec<DistWrite>>,
        votes: HashMap<u64, Vote>,
        created_at: u64,
        timeout_ms: u64,
    ) -> Self {
        Self {
            id,
            state,
            writes_by_node,
            votes,
            created_at,
            started_at: Instant::now(),
            timeout_ms,
        }
    }

    /// Returns the monotonic [`Instant`] captured when this transaction was created.
    #[must_use]
    pub const fn started_at(&self) -> Instant {
        self.started_at
    }
}

/// A participant's vote in the 2PC protocol.
#[derive(Debug, Clone, PartialEq)]
pub enum Vote {
    /// Participant can commit — it has acquired locks and written PREPARE to WAL.
    Commit,
    /// Participant cannot commit — SSI conflict or resource unavailable.
    Abort(String),
}

/// Result of a PREPARE request on a participant.
#[derive(Debug, Clone)]
pub struct PrepareResult {
    pub node_id: u64,
    pub txn_id: GlobalTxnId,
    pub vote: Vote,
    /// The participant's prepare sequence (for recovery).
    pub prepare_seq: u64,
}

/// Outcome of committing a 2PC transaction on a participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    /// Committed locally (or idempotently retried on the original storage
    /// history) at this exact local MVCC commit sequence.
    CommittedAt(u64),
    /// Already committed prior to a Raft snapshot install; the committed state
    /// is durable locally, but the source node's historical MVCC commit marker
    /// cannot be mapped onto this replica's rebuilt sequence history.
    AlreadyCommittedViaSnapshot,
    /// Already committed durably under a pre-upgrade record that did not persist
    /// `commit_seq` and whose volatile in-memory SSI history is no longer
    /// retained (for example after a cold upgrade restart). The committed writes
    /// are durable locally and terminal reservations are released, while the
    /// historical local MVCC commit marker is explicitly unavailable.
    AlreadyCommittedLegacyWithoutSeq,
}

/// An in-doubt transaction that could not be marked `COMPLETE` because one or
/// more participants failed to acknowledge its decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRecovery {
    pub txn_id: GlobalTxnId,
    pub decision: String,
    pub failures: Vec<(u64, String)>,
}

/// Summary produced by [`TwoPhaseCoordinator::recover_with`] and
/// [`TwoPhaseCoordinator::recover_participants`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    /// `(txn_id, decision)` pairs acknowledged by every participant and marked
    /// `COMPLETE` in the coordinator's recovery log.
    pub completed: Vec<(GlobalTxnId, String)>,
    /// Transactions where at least one participant did not acknowledge, so
    /// `COMPLETE` was NOT logged.
    pub pending: Vec<PendingRecovery>,
}

pub(crate) enum PrepareCommitError {
    /// Validation failed before any durable `PREPARED` record was proposed or
    /// committed; releasing in-memory/tentative locks is sufficient.
    PreProposal(OmniError),
    /// Failure occurred during or after proposing/committing `PREPARED`;
    /// participant reconciliation must write `ABORTED` to clear any durable
    /// reservation before releasing locks.
    PostProposal(OmniError),
}

/// Recovery log entry for 2PC coordinator.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TwoPhaseLogEntry {
    pub txn_id: (u64, u64),
    pub state: String, // "PREPARE", "COMMIT", "ABORT"
    pub participants: Vec<u64>,
    pub timestamp: u64,
}

/// ═══════════════════════════════════════════════════════════════════════
/// 2PC COORDINATOR
/// ═══════════════════════════════════════════════════════════════════════
///
/// The coordinator lives on the node that initiated the distributed
/// transaction. It drives the 2PC protocol and handles recovery.
static NEXT_COORDINATOR_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

pub struct TwoPhaseCoordinator {
    /// This node's ID.
    node_id: u64,
    /// Unique per-handle owner ID for shared in-flight coordination tracking.
    instance_id: u64,
    /// Local OmniKV instance (used for coordinator log storage).
    db: Arc<OmniKV>,
    /// Next local transaction sequence.
    next_seq: AtomicU64,
    /// Active distributed transactions.
    active_txns: Mutex<HashMap<GlobalTxnId, DistTransaction>>,
    /// Vote collection timeout (milliseconds).
    default_timeout_ms: u64,
}

impl Drop for TwoPhaseCoordinator {
    fn drop(&mut self) {
        let mut live = self
            .db
            .active_2pc_coord_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        live.retain(|_, owner| *owner != self.instance_id);
        drop(live);
        let mut handles = self
            .db
            .live_2pc_coord_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        handles.retain(|_, owners| {
            owners.remove(&self.instance_id);
            !owners.is_empty()
        });
    }
}

impl TwoPhaseCoordinator {
    /// Creates a new 2PC coordinator.
    pub fn new(node_id: u64, db: Arc<OmniKV>, timeout_ms: u64) -> Self {
        if let Err(error) = two_phase_ssi_txn_id((node_id, 1)) {
            tracing::error!(
                node_id,
                ?error,
                "2PC coordinator node_id exceeds injective SSI identity bound; begin() will fail"
            );
        }
        if let Err(error) = Self::load_next_seq(node_id, &db) {
            tracing::error!(node_id, ?error, "2PC coordinator sequence recovery failed");
        }
        let instance_id = NEXT_COORDINATOR_INSTANCE_ID.fetch_add(1, Ordering::Relaxed);
        Self {
            node_id,
            instance_id,
            db,
            next_seq: AtomicU64::new(0),
            active_txns: Mutex::new(HashMap::new()),
            default_timeout_ms: timeout_ms,
        }
    }

    fn decision_lock(
        &self,
        txn_id: GlobalTxnId,
    ) -> Result<Arc<crate::storage::core::SqlTableLock>, OmniError> {
        self.db
            .sql_table_lock(&format!("\x002PC_COORD_TXN\x00{}_{}", txn_id.0, txn_id.1))
    }

    fn mark_live_in_flight(&self, txn_id: GlobalTxnId) {
        let mut live = self
            .db
            .active_2pc_coord_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        live.insert(txn_id, self.instance_id);
    }

    fn unmark_live_in_flight(&self, txn_id: GlobalTxnId) {
        let mut live = self
            .db
            .active_2pc_coord_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if live.get(&txn_id) == Some(&self.instance_id) {
            live.remove(&txn_id);
        }
    }

    fn has_live_in_flight(&self, txn_id: GlobalTxnId) -> bool {
        let live = self
            .db
            .active_2pc_coord_txns
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        live.contains_key(&txn_id)
    }

    fn mark_live_handle(&self, txn_id: GlobalTxnId) {
        let mut handles = self
            .db
            .live_2pc_coord_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        handles.entry(txn_id).or_default().insert(self.instance_id);
    }

    fn unmark_live_handle(&self, txn_id: GlobalTxnId) {
        let mut handles = self
            .db
            .live_2pc_coord_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(owners) = handles.get_mut(&txn_id) {
            owners.remove(&self.instance_id);
            if owners.is_empty() {
                handles.remove(&txn_id);
            }
        }
    }

    fn has_live_coordinator_handle(&self, txn_id: GlobalTxnId) -> bool {
        if self.has_live_in_flight(txn_id) {
            return true;
        }
        let handles = self
            .db
            .live_2pc_coord_handles
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        handles
            .get(&txn_id)
            .is_some_and(|owners| !owners.is_empty())
    }

    fn read_persisted_hwm(node_id: u64, db: &OmniKV, seq: u64) -> Result<Option<u64>, OmniError> {
        let hwm_key = format!("__2PC_LOG__/NEXT_SEQ/{node_id}");
        match db.find(&hwm_key, seq)? {
            Some(v) => v.parse::<u64>().map(Some).map_err(|error| {
                OmniError::IoError(format!("invalid 2PC NEXT_SEQ watermark: {error}"))
            }),
            None => Ok(None),
        }
    }

    fn load_next_seq(node_id: u64, db: &OmniKV) -> Result<u64, OmniError> {
        let seq = db.get_seq();
        let my_hwm_key = format!("__2PC_LOG__/NEXT_SEQ/{node_id}");
        let mut persisted_hwm = 0u64;
        let mut scan_max = 0u64;
        let mut committed_txns: HashSet<GlobalTxnId> = HashSet::new();
        let mut aborted_txns: HashSet<GlobalTxnId> = HashSet::new();
        let mut completed_txns: HashSet<GlobalTxnId> = HashSet::new();
        for (key, value) in db.scan_prefix("__2PC_LOG__/", seq)? {
            if is_canonical_next_seq_key(&key) {
                let parsed = value.parse::<u64>().map_err(|error| {
                    OmniError::IoError(format!("invalid 2PC NEXT_SEQ watermark '{key}': {error}"))
                })?;
                if key == my_hwm_key {
                    persisted_hwm = parsed;
                }
                continue;
            }
            let (txn_id, entry) = parse_coordinator_log_entry(&key, &value)?;
            match entry.state.as_str() {
                "COMMIT" => {
                    if aborted_txns.contains(&txn_id) {
                        return Err(OmniError::IoError(format!(
                            "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
                        )));
                    }
                    committed_txns.insert(txn_id);
                }
                "ABORT" => {
                    if committed_txns.contains(&txn_id) {
                        return Err(OmniError::IoError(format!(
                            "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
                        )));
                    }
                    aborted_txns.insert(txn_id);
                }
                "COMPLETE" => {
                    completed_txns.insert(txn_id);
                }
                _ => {}
            }
            if txn_id.0 == node_id {
                scan_max = scan_max.max(txn_id.1);
            }
        }
        for txn_id in completed_txns {
            if !committed_txns.contains(&txn_id) && !aborted_txns.contains(&txn_id) {
                return Err(OmniError::IoError(format!(
                    "2PC coordinator log for txn {txn_id:?} has COMPLETE without durable COMMIT or ABORT"
                )));
            }
        }
        persisted_hwm
            .max(scan_max)
            .checked_add(1)
            .ok_or_else(|| OmniError::IoError("2PC transaction sequence exhausted".into()))
    }

    /// BEGIN DISTRIBUTED — creates a new distributed transaction.
    pub fn begin(&self) -> Result<GlobalTxnId, OmniError> {
        let txn_id = {
            let coord_lock = self
                .db
                .sql_table_lock(&format!("\x002PC_COORD\x00{}", self.node_id))?;
            let _coord_guard = coord_lock
                .lock()
                .map_err(|_| OmniError::LockPoisoned("coordinator sequence".into()))?;
            let current = self.next_seq.load(Ordering::SeqCst);
            let durable_seq = if current == 0 {
                Self::load_next_seq(self.node_id, &self.db)?
            } else {
                match Self::read_persisted_hwm(self.node_id, &self.db, self.db.get_seq())? {
                    Some(hwm) => hwm.checked_add(1).ok_or_else(|| {
                        OmniError::IoError("2PC transaction sequence exhausted".into())
                    })?,
                    None => Self::load_next_seq(self.node_id, &self.db)?,
                }
            };
            let seq = current.max(durable_seq);
            let candidate = (self.node_id, seq);
            two_phase_ssi_txn_id(candidate)?;

            let hwm_key = format!("__2PC_LOG__/NEXT_SEQ/{}", self.node_id);
            let mut hwm_batch = WriteBatch::new();
            hwm_batch.set(&hwm_key, seq.to_string())?;
            self.db.commit_2pc_batch(&hwm_batch)?;

            self.next_seq.store(seq.saturating_add(1), Ordering::SeqCst);
            candidate
        };

        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;

        let txn = DistTransaction::new(
            txn_id,
            DistTxnState::Preparing,
            HashMap::new(),
            HashMap::new(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            self.default_timeout_ms,
        );

        active.insert(txn_id, txn);
        self.mark_live_handle(txn_id);
        Ok(txn_id)
    }

    /// Buffer a write for a specific participant node.
    pub fn add_write(
        &self,
        txn_id: GlobalTxnId,
        node_id: u64,
        key: String,
        value: Option<String>,
        ttl: u64,
    ) -> Result<(), OmniError> {
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;

        let txn = active
            .get_mut(&txn_id)
            .ok_or_else(|| OmniError::IoError("Transaction not found".into()))?;

        if txn.state != DistTxnState::Preparing {
            return Err(OmniError::IoError(
                "Transaction is not in PREPARING state".into(),
            ));
        }

        let write = DistWrite {
            node_id,
            key,
            value,
            ttl,
        };
        txn.writes_by_node.entry(node_id).or_default().push(write);
        Ok(())
    }

    /// PREPARE PHASE — sends prepare requests to all participants.
    /// Returns the list of participant node IDs that need to be contacted.
    pub fn prepare(&self, txn_id: GlobalTxnId) -> Result<Vec<u64>, OmniError> {
        let txn_lock = self.decision_lock(txn_id)?;
        let _txn_guard = txn_lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;

        let txn = active
            .get_mut(&txn_id)
            .ok_or_else(|| OmniError::IoError("Transaction not found".into()))?;

        if txn.state != DistTxnState::Preparing {
            return Err(OmniError::IoError(
                "Transaction is not in PREPARING state".into(),
            ));
        }

        if txn.writes_by_node.is_empty() {
            return Err(OmniError::IoError(
                "Cannot prepare a distributed transaction with no participants".into(),
            ));
        }

        // Write PREPARE record to coordinator's WAL
        self.log_state(
            txn_id,
            "PREPARE",
            &txn.writes_by_node.keys().copied().collect::<Vec<_>>(),
        )?;

        txn.state = DistTxnState::WaitingForVotes;
        self.mark_live_in_flight(txn_id);

        Ok(txn.writes_by_node.keys().copied().collect())
    }

    fn durable_state_entry(
        &self,
        txn_id: GlobalTxnId,
        state: &str,
    ) -> Result<Option<TwoPhaseLogEntry>, OmniError> {
        let key = coordinator_log_key(txn_id, state);
        match self.db.find(&key, self.db.get_seq())? {
            Some(raw) => parse_coordinator_log_entry(&key, &raw).map(|(_, entry)| Some(entry)),
            None => Ok(None),
        }
    }

    fn has_durable_state(&self, txn_id: GlobalTxnId, state: &str) -> Result<bool, OmniError> {
        Ok(self.durable_state_entry(txn_id, state)?.is_some())
    }

    /// Record a participant's vote.
    pub fn receive_vote(
        &self,
        txn_id: GlobalTxnId,
        result: PrepareResult,
    ) -> Result<DistTxnState, OmniError> {
        let txn_lock = self.decision_lock(txn_id)?;
        let _txn_guard = txn_lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;
        if matches!(
            active.get(&txn_id).map(|t| &t.state),
            Some(DistTxnState::InDoubt | DistTxnState::Committing)
        ) {
            self.db.ensure_cluster_linearizable()?;
        }
        let durable_commit = self.has_durable_state(txn_id, "COMMIT")?;
        let durable_abort = self.has_durable_state(txn_id, "ABORT")?;
        let durable_complete = self.has_durable_state(txn_id, "COMPLETE")?;
        let durable_prepare = self.has_durable_state(txn_id, "PREPARE")?;

        let txn = active
            .get_mut(&txn_id)
            .ok_or_else(|| OmniError::IoError("Transaction not found".into()))?;

        if result.txn_id != txn_id {
            return Err(OmniError::IoError(format!(
                "Vote txn_id {:?} does not match target {:?}",
                result.txn_id, txn_id
            )));
        }

        let all_participants: HashSet<u64> = txn.writes_by_node.keys().copied().collect();
        if !all_participants.contains(&result.node_id) {
            return Err(OmniError::IoError(format!(
                "Vote from unknown participant node {} for txn {:?}",
                result.node_id, txn_id
            )));
        }

        if durable_commit && durable_abort {
            return Err(OmniError::IoError(format!(
                "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
            )));
        }
        if durable_complete {
            if durable_abort {
                self.unmark_live_in_flight(txn_id);
                txn.state = DistTxnState::Aborted;
                return Err(OmniError::IoError(
                    "Distributed transaction was already aborted".into(),
                ));
            }
            if durable_commit
                || matches!(
                    txn.state,
                    DistTxnState::Committing | DistTxnState::Committed
                )
            {
                self.unmark_live_in_flight(txn_id);
                txn.state = DistTxnState::Committed;
                return Ok(DistTxnState::Committed);
            }
            return Err(OmniError::IoError(format!(
                "2PC coordinator log has COMPLETE without durable COMMIT or ABORT decision for txn {txn_id:?}"
            )));
        }
        if durable_commit {
            txn.state = DistTxnState::Committing;
            self.unmark_live_in_flight(txn_id);
            return Ok(DistTxnState::Committing);
        }
        if durable_abort {
            txn.state = DistTxnState::Aborted;
            self.unmark_live_in_flight(txn_id);
            return Err(OmniError::IoError(
                "Distributed transaction was already aborted".into(),
            ));
        }
        if matches!(
            txn.state,
            DistTxnState::Committing | DistTxnState::Committed
        ) {
            // A prior commit decision was already recorded and subsequently
            // completed/GC'd by another coordinator; never downgrade to ABORT.
            txn.state = DistTxnState::Committed;
            self.unmark_live_in_flight(txn_id);
            return Ok(DistTxnState::Committed);
        }

        if !matches!(
            txn.state,
            DistTxnState::WaitingForVotes | DistTxnState::InDoubt | DistTxnState::Committing
        ) {
            return Err(OmniError::IoError("Not waiting for votes".into()));
        }
        if matches!(
            txn.state,
            DistTxnState::WaitingForVotes | DistTxnState::InDoubt
        ) && !durable_prepare
        {
            active.remove(&txn_id);
            self.unmark_live_in_flight(txn_id);
            self.unmark_live_handle(txn_id);
            return Err(OmniError::IoError(
                "cannot process vote after durable coordinator records were already completed and garbage-collected".into(),
            ));
        }

        // Never overwrite an already-recorded `Vote::Abort` with a retried or
        // reordered `Vote::Commit` (e.g. if the prior durable `ABORT` write
        // failed and is being retried).
        let is_abort_vote = matches!(result.vote, Vote::Abort(_));
        let already_aborted = txn.votes.values().any(|v| matches!(v, Vote::Abort(_)));
        if is_abort_vote || !matches!(txn.votes.get(&result.node_id), Some(Vote::Abort(_))) {
            txn.votes.insert(result.node_id, result.vote);
        }

        // Short-circuit immediately on any Abort vote instead of blocking on
        // remaining (potentially partitioned or crashed) participants.
        if is_abort_vote || already_aborted {
            let abort_reasons: Vec<String> = txn
                .votes
                .values()
                .filter_map(|v| match v {
                    Vote::Abort(reason) => Some(reason.clone()),
                    _ => None,
                })
                .collect();
            let participants: Vec<u64> = all_participants.into_iter().collect();
            txn.state = DistTxnState::InDoubt;
            self.unmark_live_in_flight(txn_id);
            self.log_state(txn_id, "ABORT", &participants)?;
            txn.state = DistTxnState::Aborted;
            return Err(OmniError::IoError(format!(
                "Distributed transaction aborted: {}",
                abort_reasons.join("; ")
            )));
        }

        let voted: HashSet<u64> = txn.votes.keys().copied().collect();
        if voted == all_participants {
            txn.state = DistTxnState::InDoubt;
            self.unmark_live_in_flight(txn_id);
            let participants: Vec<u64> = all_participants.into_iter().collect();
            if let Err(err) = self.log_state(txn_id, "COMMIT", &participants) {
                let _ = self.db.ensure_cluster_linearizable();
                if matches!(self.has_durable_state(txn_id, "COMMIT"), Ok(true)) {
                    txn.state = DistTxnState::Committing;
                    return Ok(DistTxnState::Committing);
                }
                return Err(err);
            }
            txn.state = DistTxnState::Committing;
            return Ok(DistTxnState::Committing);
        }

        Ok(DistTxnState::WaitingForVotes)
    }

    /// COMMIT PHASE — marks the transaction as committed after all ACKs.
    pub fn finalize_commit(&self, txn_id: GlobalTxnId) -> Result<(), OmniError> {
        let txn_lock = self.decision_lock(txn_id)?;
        let _txn_guard = txn_lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;
        if matches!(
            active.get(&txn_id).map(|t| &t.state),
            Some(DistTxnState::InDoubt | DistTxnState::Committing)
        ) {
            self.db.ensure_cluster_linearizable()?;
        }
        let durable_commit = self.durable_state_entry(txn_id, "COMMIT")?;
        let durable_abort = self.has_durable_state(txn_id, "ABORT")?;
        let durable_complete = self.has_durable_state(txn_id, "COMPLETE")?;
        let durable_prepare = self.has_durable_state(txn_id, "PREPARE")?;
        if durable_commit.is_some() && durable_abort {
            return Err(OmniError::IoError(format!(
                "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
            )));
        }
        if durable_abort {
            return Err(OmniError::IoError(
                "cannot finalize commit for an aborted transaction".into(),
            ));
        }
        if durable_complete
            && durable_commit.is_none()
            && !matches!(
                active.get(&txn_id).map(|txn| &txn.state),
                Some(DistTxnState::Committing | DistTxnState::Committed)
            )
        {
            return Err(OmniError::IoError(format!(
                "2PC coordinator log for txn {txn_id:?} has COMPLETE without durable COMMIT or ABORT"
            )));
        }
        let participants = if let Some(txn) = active.get(&txn_id) {
            let all_participants: HashSet<u64> = txn.writes_by_node.keys().copied().collect();
            if all_participants.is_empty()
                || matches!(txn.state, DistTxnState::Preparing | DistTxnState::Aborted)
            {
                return Err(OmniError::IoError(
                    "cannot finalize commit for an unprepared, empty, or aborted transaction"
                        .into(),
                ));
            }
            if matches!(
                txn.state,
                DistTxnState::WaitingForVotes | DistTxnState::InDoubt
            ) && !durable_prepare
                && durable_commit.is_none()
                && !durable_complete
            {
                active.remove(&txn_id);
                self.unmark_live_in_flight(txn_id);
                self.unmark_live_handle(txn_id);
                return Err(OmniError::IoError(
                    "cannot finalize commit after durable coordinator records were already completed and garbage-collected".into(),
                ));
            }
            let voted: HashSet<u64> = txn.votes.keys().copied().collect();
            let all_commit =
                voted == all_participants && txn.votes.values().all(|v| *v == Vote::Commit);
            if !all_commit
                && !matches!(
                    txn.state,
                    DistTxnState::Committing | DistTxnState::Committed
                )
            {
                return Err(OmniError::IoError(
                    "cannot finalize commit before all participants vote COMMIT".into(),
                ));
            }
            let list: Vec<u64> = txn.writes_by_node.keys().copied().collect();
            if durable_commit.is_none() {
                self.log_state(txn_id, "COMMIT", &list)?;
            }
            list
        } else {
            durable_commit
                .map(|entry| entry.participants)
                .ok_or_else(|| {
                    OmniError::IoError(format!("No durable COMMIT decision for {txn_id:?}"))
                })?
        };
        if !durable_complete {
            self.log_state(txn_id, "COMPLETE", &participants)?;
        }
        if let Some(txn) = active.get_mut(&txn_id) {
            txn.state = DistTxnState::Committed;
            active.remove(&txn_id);
        }
        self.unmark_live_in_flight(txn_id);
        self.unmark_live_handle(txn_id);
        Ok(())
    }

    /// Marks an aborted transaction as completed once all participants acknowledge the abort.
    pub fn finalize_abort(&self, txn_id: GlobalTxnId) -> Result<(), OmniError> {
        let txn_lock = self.decision_lock(txn_id)?;
        let _txn_guard = txn_lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;
        if matches!(
            active.get(&txn_id).map(|t| &t.state),
            Some(DistTxnState::InDoubt | DistTxnState::Committing)
        ) {
            self.db.ensure_cluster_linearizable()?;
        }
        let durable_commit = self.has_durable_state(txn_id, "COMMIT")?;
        let durable_complete = self.has_durable_state(txn_id, "COMPLETE")?;
        let durable_abort = self.durable_state_entry(txn_id, "ABORT")?;
        let durable_prepare = self.has_durable_state(txn_id, "PREPARE")?;
        if durable_commit && durable_abort.is_some() {
            return Err(OmniError::IoError(format!(
                "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
            )));
        }
        if durable_commit {
            return Err(OmniError::IoError(
                "cannot finalize abort after a durable commit decision".into(),
            ));
        }
        if durable_complete && durable_abort.is_none() {
            active.remove(&txn_id);
            self.unmark_live_in_flight(txn_id);
            self.unmark_live_handle(txn_id);
            return Err(OmniError::IoError(
                "cannot finalize abort for an already completed transaction".into(),
            ));
        }
        let participants = if let Some(txn) = active.get(&txn_id) {
            if matches!(
                txn.state,
                DistTxnState::Committing | DistTxnState::Committed
            ) {
                return Err(OmniError::IoError(
                    "cannot finalize abort for a committed transaction".into(),
                ));
            }
            if matches!(
                txn.state,
                DistTxnState::WaitingForVotes | DistTxnState::InDoubt
            ) && !durable_prepare
                && durable_abort.is_none()
            {
                active.remove(&txn_id);
                self.unmark_live_in_flight(txn_id);
                self.unmark_live_handle(txn_id);
                return Err(OmniError::IoError(
                    "cannot finalize abort after durable coordinator records were already completed and garbage-collected".into(),
                ));
            }
            let list: Vec<u64> = txn.writes_by_node.keys().copied().collect();
            if durable_abort.is_none() {
                self.log_state(txn_id, "ABORT", &list)?;
            }
            list
        } else {
            durable_abort
                .map(|entry| entry.participants)
                .ok_or_else(|| {
                    OmniError::IoError(format!("No durable ABORT decision for {txn_id:?}"))
                })?
        };
        if !durable_complete {
            self.log_state(txn_id, "COMPLETE", &participants)?;
        }
        active.remove(&txn_id);
        self.unmark_live_in_flight(txn_id);
        self.unmark_live_handle(txn_id);
        Ok(())
    }

    /// ABORT — aborts a transaction if no commit or terminal completion decision
    /// has been durably recorded.
    pub fn abort(&self, txn_id: GlobalTxnId) -> Result<Vec<u64>, OmniError> {
        let txn_lock = self.decision_lock(txn_id)?;
        let _txn_guard = txn_lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
        let mut active = self
            .active_txns
            .lock()
            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?;
        if matches!(
            active.get(&txn_id).map(|t| &t.state),
            Some(DistTxnState::InDoubt | DistTxnState::Committing)
        ) {
            self.db.ensure_cluster_linearizable()?;
        }
        let durable_commit = self.has_durable_state(txn_id, "COMMIT")?;
        let durable_complete = self.has_durable_state(txn_id, "COMPLETE")?;
        let durable_abort = self.has_durable_state(txn_id, "ABORT")?;
        let durable_prepare = self.has_durable_state(txn_id, "PREPARE")?;

        let txn = active
            .get_mut(&txn_id)
            .ok_or_else(|| OmniError::IoError("Transaction not found".into()))?;
        if durable_commit && durable_abort {
            return Err(OmniError::IoError(format!(
                "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
            )));
        }
        if matches!(
            txn.state,
            DistTxnState::Committing | DistTxnState::Committed
        ) || durable_commit
        {
            if durable_complete || (txn.state == DistTxnState::Committing && !durable_commit) {
                active.remove(&txn_id);
                self.unmark_live_in_flight(txn_id);
                self.unmark_live_handle(txn_id);
            } else {
                if txn.state != DistTxnState::Committed {
                    txn.state = DistTxnState::Committing;
                }
                self.unmark_live_in_flight(txn_id);
            }
            return Err(OmniError::IoError(
                "cannot abort a transaction after its commit decision".into(),
            ));
        }
        if durable_complete {
            active.remove(&txn_id);
            self.unmark_live_in_flight(txn_id);
            self.unmark_live_handle(txn_id);
            return Err(OmniError::IoError(
                "cannot abort a transaction that is already COMPLETE".into(),
            ));
        }
        if matches!(
            txn.state,
            DistTxnState::WaitingForVotes | DistTxnState::InDoubt
        ) && !durable_prepare
            && !durable_abort
        {
            // `PREPARE` was durably written before entering WaitingForVotes/InDoubt,
            // so the absence of all coordinator logs means another coordinator
            // already completed and garbage-collected the transaction.
            active.remove(&txn_id);
            self.unmark_live_in_flight(txn_id);
            self.unmark_live_handle(txn_id);
            return Err(OmniError::IoError(
                "cannot abort a transaction whose durable coordinator logs were already completed and garbage-collected".into(),
            ));
        }

        let participants: Vec<u64> = txn.writes_by_node.keys().copied().collect();
        if !durable_abort {
            self.log_state(txn_id, "ABORT", &participants)?;
        }
        txn.state = DistTxnState::Aborted;
        active.remove(&txn_id);
        self.unmark_live_in_flight(txn_id);
        self.unmark_live_handle(txn_id);

        Ok(participants)
    }

    /// Check for timed-out transactions using monotonic elapsed time.
    pub fn check_timeouts(&self) -> Vec<GlobalTxnId> {
        let active = self.active_txns.lock().unwrap_or_else(|e| e.into_inner());
        let mut timed_out = Vec::new();

        for (id, txn) in active.iter() {
            let can_timeout = match txn.state {
                DistTxnState::WaitingForVotes | DistTxnState::InDoubt => {
                    !self.has_durable_state(*id, "COMMIT").unwrap_or(true)
                        && !self.has_durable_state(*id, "COMPLETE").unwrap_or(true)
                        && self.has_durable_state(*id, "PREPARE").unwrap_or(false)
                }
                // Never select `Committing`, `Committed`, or `Aborted` for timeout abort.
                _ => false,
            };
            if can_timeout {
                let elapsed_ms = txn.started_at.elapsed().as_millis() as u64;
                if elapsed_ms > txn.timeout_ms {
                    timed_out.push(*id);
                }
            }
        }
        timed_out
    }

    /// Get the state of a distributed transaction.
    pub fn get_state(&self, txn_id: GlobalTxnId) -> Option<DistTxnState> {
        let active = self.active_txns.lock().ok()?;
        active.get(&txn_id).map(|t| t.state.clone())
    }

    /// Get the writes for a specific participant.
    pub fn get_participant_writes(
        &self,
        txn_id: GlobalTxnId,
        node_id: u64,
    ) -> Option<Vec<DistWrite>> {
        let active = self.active_txns.lock().ok()?;
        active
            .get(&txn_id)
            .and_then(|t| t.writes_by_node.get(&node_id))
            .cloned()
    }

    /// Returns the number of active distributed transactions.
    pub fn active_count(&self) -> usize {
        self.active_txns.lock().map(|a| a.len()).unwrap_or(0)
    }

    /// Recover uncompleted distributed transactions after a coordinator crash.
    pub fn recover(&self) -> Result<Vec<(GlobalTxnId, String, Vec<u64>)>, OmniError> {
        let seq = self.db.get_seq();
        let entries = self.db.scan_prefix("__2PC_LOG__/", seq)?;

        let mut txn_states: HashMap<GlobalTxnId, HashMap<String, TwoPhaseLogEntry>> =
            HashMap::new();

        for (key, value) in &entries {
            if is_canonical_next_seq_key(key) {
                continue;
            }
            let (txn_id, entry) = parse_coordinator_log_entry(key, value)?;
            txn_states
                .entry(txn_id)
                .or_default()
                .insert(entry.state.clone(), entry);
        }

        let mut in_doubt = Vec::new();

        for (txn_id, states) in &txn_states {
            if states.contains_key("COMMIT") && states.contains_key("ABORT") {
                return Err(OmniError::IoError(format!(
                    "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
                )));
            }
            if states.contains_key("COMPLETE") {
                if !states.contains_key("COMMIT") && !states.contains_key("ABORT") {
                    return Err(OmniError::IoError(format!(
                        "2PC coordinator log for txn {txn_id:?} has COMPLETE without durable COMMIT or ABORT"
                    )));
                }
                continue;
            }
            if let Some(entry) = states.get("COMMIT") {
                in_doubt.push((*txn_id, "COMMIT".to_string(), entry.participants.clone()));
            } else if let Some(entry) = states.get("ABORT") {
                in_doubt.push((*txn_id, "ABORT".to_string(), entry.participants.clone()));
            } else if let Some(entry) = states.get("PREPARE") {
                in_doubt.push((*txn_id, "PREPARE".to_string(), entry.participants.clone()));
            }
        }

        Ok(in_doubt)
    }

    /// Drives recovery for every in-doubt transaction returned by [`Self::recover`].
    ///
    /// Dispatches `"COMMIT"` and `"ABORT"` decisions (applying presumed-abort
    /// by durably logging `"ABORT"` first for `"PREPARE"`-only records) to each
    /// participant via `dispatch(participant_id, txn_id, decision)`. Writes
    /// `"COMPLETE"` ONLY after every participant acknowledges the decision.
    pub fn recover_with<F>(&self, dispatch: F) -> Result<RecoveryReport, OmniError>
    where
        F: FnMut(u64, GlobalTxnId, &str) -> Result<(), OmniError>,
    {
        self.recover_with_before_lock_hook(dispatch, |_| {})
    }

    fn recover_with_before_lock_hook<F, H>(
        &self,
        mut dispatch: F,
        mut before_lock: H,
    ) -> Result<RecoveryReport, OmniError>
    where
        F: FnMut(u64, GlobalTxnId, &str) -> Result<(), OmniError>,
        H: FnMut(GlobalTxnId),
    {
        self.db.ensure_cluster_linearizable()?;
        let mut in_doubt = self.recover()?;
        in_doubt.sort_by_key(|(txn_id, _, _)| *txn_id);

        let mut report = RecoveryReport {
            completed: Vec::new(),
            pending: Vec::new(),
        };

        for (txn_id, state, _initial_participants) in in_doubt {
            if !matches!(state.as_str(), "COMMIT" | "ABORT" | "PREPARE") {
                report.pending.push(PendingRecovery {
                    txn_id,
                    decision: state,
                    failures: vec![(
                        self.node_id,
                        "unrecognized coordinator log state".to_string(),
                    )],
                });
                continue;
            }
            before_lock(txn_id);
            // Serialize with any live coordinator handle sharing this DB and
            // re-read the coordinator records for `txn_id` from one consistent
            // snapshot under the decision lock so a transaction that committed,
            // finalized, and was garbage-collected after the initial scan can
            // never receive a spurious presumed ABORT.
            let Some((decision, participants)) = ({
                let txn_lock = self.decision_lock(txn_id)?;
                let _txn_guard = txn_lock
                    .lock()
                    .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
                self.db.ensure_cluster_linearizable()?;
                let read_seq = self.db.get_seq();
                let txn_prefix = format!("__2PC_LOG__/{}_{}/", txn_id.0, txn_id.1);
                let records = self.db.scan_prefix(&txn_prefix, read_seq)?;
                let mut has_complete = false;
                let mut commit_entry: Option<TwoPhaseLogEntry> = None;
                let mut abort_entry: Option<TwoPhaseLogEntry> = None;
                let mut prepare_entry: Option<TwoPhaseLogEntry> = None;
                for (key, value) in &records {
                    let (entry_txn_id, entry) = parse_coordinator_log_entry(key, value)?;
                    if entry_txn_id != txn_id {
                        return Err(OmniError::IoError(format!(
                            "mismatched 2PC coordinator log key '{key}' under prefix '{txn_prefix}'"
                        )));
                    }
                    match entry.state.as_str() {
                        "COMPLETE" => has_complete = true,
                        "COMMIT" => commit_entry = Some(entry),
                        "ABORT" => abort_entry = Some(entry),
                        "PREPARE" => prepare_entry = Some(entry),
                        other => {
                            return Err(OmniError::IoError(format!(
                                "invalid 2PC coordinator log state '{other}' in '{key}'"
                            )));
                        }
                    }
                }
                if commit_entry.is_some() && abort_entry.is_some() {
                    return Err(OmniError::IoError(format!(
                        "contradictory durable 2PC coordinator decisions (COMMIT and ABORT) for txn {txn_id:?}"
                    )));
                }
                if has_complete {
                    if commit_entry.is_none() && abort_entry.is_none() {
                        return Err(OmniError::IoError(format!(
                            "2PC coordinator log for txn {txn_id:?} has COMPLETE without durable COMMIT or ABORT"
                        )));
                    }
                    None
                } else if let Some(entry) = commit_entry {
                    Some(("COMMIT", entry.participants))
                } else if let Some(entry) = abort_entry {
                    Some(("ABORT", entry.participants))
                } else if let Some(entry) = prepare_entry {
                    let in_flight = self.has_live_in_flight(txn_id)
                        || self
                            .active_txns
                            .lock()
                            .map_err(|_| OmniError::LockPoisoned("coordinator".into()))?
                            .get(&txn_id)
                            .is_some_and(|txn| {
                                matches!(
                                    txn.state,
                                    DistTxnState::Preparing | DistTxnState::WaitingForVotes
                                )
                            });
                    if in_flight {
                        None
                    } else if let Err(err) = self.log_state(txn_id, "ABORT", &entry.participants) {
                        let _ = self.db.ensure_cluster_linearizable();
                        let commit_key = coordinator_log_key(txn_id, "COMMIT");
                        if let Some(raw_commit) = self.db.find(&commit_key, self.db.get_seq())? {
                            let (_, commit_entry) =
                                parse_coordinator_log_entry(&commit_key, &raw_commit)?;
                            Some(("COMMIT", commit_entry.participants))
                        } else {
                            return Err(err);
                        }
                    } else {
                        Some(("ABORT", entry.participants))
                    }
                } else {
                    // Records were already finalized and garbage-collected.
                    None
                }
            }) else {
                continue;
            };

            let mut failures = Vec::new();
            for &participant_id in &participants {
                if let Err(err) = dispatch(participant_id, txn_id, decision) {
                    failures.push((participant_id, err.to_string()));
                }
            }

            if failures.is_empty() {
                self.log_state(txn_id, "COMPLETE", &participants)?;
                if let Ok(mut active) = self.active_txns.lock() {
                    active.remove(&txn_id);
                }
                self.unmark_live_in_flight(txn_id);
                self.unmark_live_handle(txn_id);
                report.completed.push((txn_id, decision.to_string()));
            } else {
                if let Ok(mut active) = self.active_txns.lock()
                    && let Some(txn) = active.get_mut(&txn_id)
                {
                    txn.state = if decision == "COMMIT" {
                        DistTxnState::Committing
                    } else {
                        DistTxnState::Aborted
                    };
                }
                report.pending.push(PendingRecovery {
                    txn_id,
                    decision: decision.to_string(),
                    failures,
                });
            }
        }

        Ok(report)
    }

    /// Convenience recovery driver that dispatches every in-doubt coordinator
    /// decision directly to the provided in-process [`TwoPhaseParticipant`]s.
    pub fn recover_participants(
        &self,
        participants: &[&TwoPhaseParticipant],
    ) -> Result<RecoveryReport, OmniError> {
        let by_node: HashMap<u64, &TwoPhaseParticipant> =
            participants.iter().map(|p| (p.node_id(), *p)).collect();
        self.recover_with(|node_id, txn_id, decision| {
            let participant = by_node.get(&node_id).ok_or_else(|| {
                OmniError::IoError(format!(
                    "2PC recovery participant node {node_id} unavailable"
                ))
            })?;
            match decision {
                "COMMIT" => participant.commit_outcome(txn_id).map(|_| ()),
                "ABORT" => participant.abort(txn_id),
                other => Err(OmniError::IoError(format!(
                    "unsupported 2PC recovery decision '{other}'"
                ))),
            }
        })
    }

    /// Write a 2PC state change to the coordinator's recovery log.
    fn log_state(
        &self,
        txn_id: GlobalTxnId,
        state: &str,
        participants: &[u64],
    ) -> Result<(), OmniError> {
        let entry = TwoPhaseLogEntry {
            txn_id,
            state: state.to_string(),
            participants: participants.to_vec(),
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        };

        let log_key = format!("__2PC_LOG__/{}_{}/{}", txn_id.0, txn_id.1, state);
        let log_value = serde_json::to_string(&entry)
            .map_err(|e| OmniError::IoError(format!("2PC log serialize: {}", e)))?;

        let mut batch = WriteBatch::new();
        batch.set(&log_key, log_value)?;
        self.db.commit_2pc_batch(&batch)?;
        Ok(())
    }

    /// GC completed coordinator log entries older than `max_age_secs`.
    pub fn gc_completed_logs(&self, max_age_secs: u64) -> Result<usize, OmniError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let entries = self.db.scan_prefix("__2PC_LOG__/", self.db.get_seq())?;
        let mut by_txn: HashMap<GlobalTxnId, Vec<(String, TwoPhaseLogEntry)>> = HashMap::new();
        let mut max_seq_by_coord: HashMap<u64, u64> = HashMap::new();
        for (key, value) in entries {
            if is_canonical_next_seq_key(&key) {
                if let Err(error) = value.parse::<u64>() {
                    // Retain completed coordinator logs when any NEXT_SEQ watermark
                    // is corrupt so `load_next_seq`'s log-scan fallback preserves
                    // the sequence high-water mark until repaired.
                    tracing::warn!(
                        key,
                        %error,
                        "2PC NEXT_SEQ watermark is corrupt; skipping GC to preserve sequence evidence"
                    );
                    return Ok(0);
                }
                continue;
            }
            match parse_coordinator_log_entry(&key, &value) {
                Ok((txn_id, entry)) => {
                    max_seq_by_coord
                        .entry(txn_id.0)
                        .and_modify(|max_seq| *max_seq = (*max_seq).max(txn_id.1))
                        .or_insert(txn_id.1);
                    by_txn.entry(txn_id).or_default().push((key, entry));
                }
                Err(error) => {
                    // Fail safe: when ANY authoritative `__2PC_LOG__/` entry is
                    // malformed, non-canonical, or identity-mismatched, refuse
                    // to purge any coordinator log records so manual recovery
                    // retains full evidence (even if the corrupt key cannot be
                    // mapped canonically to a specific `GlobalTxnId`).
                    tracing::warn!(
                        key,
                        %error,
                        "2PC coordinator log contains malformed entry; skipping GC to preserve recovery evidence"
                    );
                    return Ok(0);
                }
            }
        }
        let mut purged = 0usize;
        for (txn_id, records) in by_txn {
            let terminal_entry = records
                .iter()
                .find(|(_, e)| e.state == "COMPLETE")
                .map(|(_, e)| e);
            let Some(terminal) = terminal_entry else {
                continue;
            };
            if now.saturating_sub(terminal.timestamp) <= max_age_secs {
                continue;
            }
            // Acquire `coord_lock(txn_id.0)` BEFORE `decision_lock(txn_id)` (strict
            // DAG: `begin()` acquires `coord_lock` alone; no path takes `coord_lock`
            // under `decision_lock`) so advancing `NEXT_SEQ/{coord}` is serialized
            // with `begin()` and atomic with deleting completed log records.
            let coord_lock = self
                .db
                .sql_table_lock(&format!("\x002PC_COORD\x00{}", txn_id.0))?;
            let _coord_guard = coord_lock
                .lock()
                .map_err(|_| OmniError::LockPoisoned("coordinator sequence".into()))?;
            let txn_lock = self.decision_lock(txn_id)?;
            let _txn_guard = txn_lock
                .lock()
                .map_err(|_| OmniError::LockPoisoned("coordinator txn".into()))?;
            if self.has_live_coordinator_handle(txn_id) {
                continue;
            }
            let read_seq = self.db.get_seq();
            let persisted_hwm = match Self::read_persisted_hwm(txn_id.0, &self.db, read_seq) {
                Ok(hwm) => hwm.unwrap_or(0),
                Err(error) => {
                    tracing::warn!(
                        coord_node = txn_id.0,
                        %error,
                        "2PC NEXT_SEQ watermark became corrupt; skipping GC to preserve sequence evidence"
                    );
                    return Ok(purged);
                }
            };
            let txn_prefix = format!("__2PC_LOG__/{}_{}/", txn_id.0, txn_id.1);
            let current_records = self.db.scan_prefix(&txn_prefix, read_seq)?;
            let mut still_complete = false;
            let mut has_commit = false;
            let mut has_abort = false;
            let mut valid_all = true;
            for (key, val) in &current_records {
                let Ok((entry_txn_id, entry)) = parse_coordinator_log_entry(key, val) else {
                    valid_all = false;
                    break;
                };
                if entry_txn_id != txn_id {
                    valid_all = false;
                    break;
                }
                match entry.state.as_str() {
                    "COMPLETE" => still_complete = true,
                    "COMMIT" => has_commit = true,
                    "ABORT" => has_abort = true,
                    _ => {}
                }
            }
            if !valid_all || !still_complete || (has_commit == has_abort) {
                continue;
            }
            let min_hwm = max_seq_by_coord
                .get(&txn_id.0)
                .copied()
                .unwrap_or(0)
                .max(txn_id.1);
            let mut batch = WriteBatch::new();
            if persisted_hwm < min_hwm {
                let hwm_key = format!("__2PC_LOG__/NEXT_SEQ/{}", txn_id.0);
                batch.set(&hwm_key, min_hwm.to_string())?;
            }
            for (key, _) in &current_records {
                batch.delete(key)?;
            }
            if !batch.is_empty() {
                self.db.commit_2pc_batch(&batch)?;
                purged += current_records.len();
            }
        }
        Ok(purged)
    }
}

pub struct TwoPhaseParticipant {
    node_id: u64,
    db: Arc<OmniKV>,
    prepared: Mutex<HashMap<GlobalTxnId, PreparedState>>,
    key_locks: Mutex<HashMap<String, GlobalTxnId>>,
    needs_recovery: std::sync::atomic::AtomicBool,
}

/// State of a prepared transaction on a participant.
struct PreparedState {
    /// The prepared write batch (ready to commit).
    batch: WriteBatch,
    /// Original writes retained so the prepared record can be reconstructed
    /// after a process restart.
    writes: Vec<DistWrite>,
    /// Sequence at which this was prepared (for recovery).
    prepare_seq: u64,
    /// When this was prepared.
    prepared_at: Instant,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ParticipantLogEntry {
    txn_id: GlobalTxnId,
    node_id: u64,
    state: String,
    writes: Vec<DistWrite>,
    prepare_seq: u64,
    commit_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_imported: bool,
    /// Set on clustered `PREPARED` records before post-apply snapshot
    /// validation completes. An `unvalidated` record keeps its write keys
    /// reserved so concurrent writers cannot slip past it, but is NEVER
    /// eligible for an affirmative `Vote::Commit` retry or `commit_outcome`;
    /// recovery reconciles any lingering unvalidated record to `ABORTED`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    unvalidated: bool,
    /// Set on clustered `unvalidated: true -> unvalidated: false` transitions
    /// so deterministic Raft state-machine validation can require an intact,
    /// non-snapshot-imported `unvalidated: true` predecessor record.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    validated_from_unvalidated: bool,
}

fn participant_prepare_key(node_id: u64, txn_id: GlobalTxnId) -> String {
    format!("__2PC_PREPARE__/{node_id}/{}_{}", txn_id.0, txn_id.1)
}

fn parse_participant_prepare_key(key: &str) -> Option<(u64, GlobalTxnId)> {
    let rest = key.strip_prefix("__2PC_PREPARE__/")?;
    let (node_str, txn_str) = rest.split_once('/')?;
    let (coord_str, seq_str) = txn_str.split_once('_')?;
    let node_id: u64 = node_str.parse().ok()?;
    let txn_id: GlobalTxnId = (coord_str.parse().ok()?, seq_str.parse().ok()?);
    (participant_prepare_key(node_id, txn_id) == key).then_some((node_id, txn_id))
}

fn is_canonical_legacy_participant_key(key: &str) -> bool {
    let Some(rest) = key.strip_prefix("__2PC_PREPARE__/") else {
        return false;
    };
    if rest.contains('/') {
        return false;
    }
    let Some((coord_str, seq_str)) = rest.split_once('_') else {
        return false;
    };
    let (Ok(coord), Ok(seq)) = (coord_str.parse::<u64>(), seq_str.parse::<u64>()) else {
        return false;
    };
    legacy_participant_prepare_key((coord, seq)) == key
}

fn legacy_participant_prepare_key(txn_id: GlobalTxnId) -> String {
    format!("__2PC_PREPARE__/{}_{}", txn_id.0, txn_id.1)
}

fn validate_participant_writes(
    participant_node_id: u64,
    writes: &[DistWrite],
) -> Result<(), String> {
    for write in writes {
        if write.node_id != participant_node_id {
            return Err(format!(
                "2PC write for key '{}' targets participant node {} instead of node {}",
                write.key, write.node_id, participant_node_id
            ));
        }
    }
    Ok(())
}

fn build_write_batch(writes: &[DistWrite]) -> Result<WriteBatch, String> {
    if writes.len().saturating_add(2) > WriteBatch::MAX_OPS {
        return Err("2PC batch exceeds maximum size after decision records".into());
    }
    let mut batch = WriteBatch::new();
    for write in writes {
        match &write.value {
            Some(value) if write.ttl > 0 => batch
                .set_with_ttl(&write.key, value.clone(), write.ttl)
                .map_err(|error| error.to_string())?,
            Some(value) => batch
                .set(&write.key, value.clone())
                .map_err(|error| error.to_string())?,
            None => batch
                .delete(&write.key)
                .map_err(|error| error.to_string())?,
        }
    }
    crate::raft_command::RaftCommand::from_batch(&batch)
        .map_err(|e| e.to_string())?
        .protects_system_keys()?;
    Ok(batch)
}

fn coordinator_log_key(txn_id: GlobalTxnId, state: &str) -> String {
    format!("__2PC_LOG__/{}_{}/{}", txn_id.0, txn_id.1, state)
}

fn is_canonical_next_seq_key(key: &str) -> bool {
    let Some(node_str) = key.strip_prefix("__2PC_LOG__/NEXT_SEQ/") else {
        return false;
    };
    node_str
        .parse::<u64>()
        .is_ok_and(|node_id| format!("__2PC_LOG__/NEXT_SEQ/{node_id}") == key)
}

fn parse_coordinator_log_key(key: &str) -> Option<(GlobalTxnId, &str)> {
    let rest = key.strip_prefix("__2PC_LOG__/")?;
    let (txn_str, state) = rest.split_once('/')?;
    if !matches!(state, "PREPARE" | "COMMIT" | "ABORT" | "COMPLETE") {
        return None;
    }
    let (coord_str, seq_str) = txn_str.split_once('_')?;
    let txn_id: GlobalTxnId = (coord_str.parse().ok()?, seq_str.parse().ok()?);
    (coordinator_log_key(txn_id, state) == key).then_some((txn_id, state))
}

fn parse_coordinator_log_entry(
    key: &str,
    value: &str,
) -> Result<(GlobalTxnId, TwoPhaseLogEntry), OmniError> {
    let Some((key_txn_id, key_state)) = parse_coordinator_log_key(key) else {
        return Err(OmniError::IoError(format!(
            "malformed authoritative 2PC coordinator log key '{key}'"
        )));
    };
    let entry: TwoPhaseLogEntry = serde_json::from_str(value).map_err(|error| {
        OmniError::IoError(format!(
            "malformed authoritative 2PC coordinator log record '{key}': {error}"
        ))
    })?;
    if entry.txn_id != key_txn_id || entry.state != key_state {
        return Err(OmniError::IoError(format!(
            "mismatched authoritative 2PC coordinator log identity in '{key}': payload txn {:?} state '{}'",
            entry.txn_id, entry.state
        )));
    }
    Ok((key_txn_id, entry))
}

fn opposite_2pc_decision_key(key: &str) -> Option<String> {
    if !key.starts_with("__2PC_LOG__/") {
        return None;
    }
    if let Some(prefix) = key.strip_suffix("/COMMIT") {
        return Some(format!("{prefix}/ABORT"));
    }
    if let Some(prefix) = key.strip_suffix("/ABORT") {
        return Some(format!("{prefix}/COMMIT"));
    }
    None
}

fn is_authoritative_participant_key(key: &str) -> bool {
    key.strip_prefix("__2PC_PREPARE__/")
        .is_some_and(|rest| rest.contains('/'))
}

fn parse_participant_entry(key: &str, value: &str) -> Option<ParticipantLogEntry> {
    if !is_authoritative_participant_key(key) {
        return None;
    }
    serde_json::from_str(value).ok()
}

fn commit_entry_exceeds_storage_limit(
    node_id: u64,
    txn_id: GlobalTxnId,
    writes: &[DistWrite],
    write_keys: &[String],
    clustered: bool,
) -> Result<bool, OmniError> {
    let worst_committed = ParticipantLogEntry {
        txn_id,
        node_id,
        state: "COMMITTED".into(),
        writes: writes.to_vec(),
        prepare_seq: u64::MAX,
        commit_seq: Some(u64::MAX),
        snapshot_imported: false,
        unvalidated: false,
        validated_from_unvalidated: false,
    };
    let committed_encoded = serde_json::to_string(&worst_committed)
        .map_err(|error| OmniError::IoError(format!("commit log serialization failed: {error}")))?;
    if committed_encoded.len() > crate::storage::core::MAX_VALUE_SIZE {
        return Ok(true);
    }

    let mut commit_batch = WriteBatch::new();
    for write in writes {
        match &write.value {
            Some(val) if write.ttl > 0 => {
                if commit_batch
                    .set_with_expiry(&write.key, val.clone(), u64::MAX)
                    .is_err()
                {
                    return Ok(true);
                }
            }
            Some(val) => {
                if commit_batch.set(&write.key, val.clone()).is_err() {
                    return Ok(true);
                }
            }
            None => {
                if commit_batch.delete(&write.key).is_err() {
                    return Ok(true);
                }
            }
        }
    }
    if commit_batch
        .set(&participant_prepare_key(node_id, txn_id), committed_encoded)
        .is_err()
    {
        return Ok(true);
    }
    if commit_batch
        .set(
            &legacy_participant_prepare_key(txn_id),
            format!("COMMITTED:{node_id}"),
        )
        .is_err()
    {
        return Ok(true);
    }
    if !clustered {
        return Ok(false);
    }

    let cmd = crate::raft_command::RaftCommand::from_batch_with_ssi(
        &commit_batch,
        crate::transaction::SsiCommitRecord {
            txn_id: u64::MAX,
            write_keys: write_keys.to_vec(),
            read_keys: Vec::new(),
            read_ranges: Vec::new(),
        },
    )?;
    let raft_entry = openraft::Entry::<crate::raft_impl::TypeConfig> {
        log_id: openraft::LogId::new(
            openraft::CommittedLeaderId::new(u64::MAX, u64::MAX),
            u64::MAX,
        ),
        payload: openraft::EntryPayload::Normal(cmd.encode()),
    };
    let raft_encoded_len = serde_json::to_string(&raft_entry)
        .map_err(|error| OmniError::IoError(format!("raft commit serialization failed: {error}")))?
        .len();
    Ok(raft_encoded_len > crate::storage::core::MAX_VALUE_SIZE)
}

fn is_illegal_participant_transition(prev_state: &str, next_state: &str) -> bool {
    matches!(prev_state, "COMMITTED" | "ABORTED") && prev_state != next_state
}

/// Derives a strictly injective `TxnId` in the high-bit 2PC namespace (`1 << 63`)
/// so distributed commits never collide with local `TransactionManager` IDs
/// (which start at 1) and distinct `(coord_node_id, local_seq)` pairs can never
/// share an SSI identity. Pairs outside the injective packed range
/// (`coord_node_id < 2^24`, `local_seq < 2^39`) are rejected cleanly instead of
/// falling back to a lossy hash.
fn two_phase_ssi_txn_id(txn_id: GlobalTxnId) -> Result<u64, OmniError> {
    const TWO_PHASE_TAG: u64 = 1u64 << 63;
    const MAX_COORD_NODE_ID: u64 = 1u64 << 24;
    const MAX_LOCAL_SEQ: u64 = 1u64 << 39;
    if txn_id.0 >= MAX_COORD_NODE_ID || txn_id.1 >= MAX_LOCAL_SEQ {
        return Err(OmniError::IoError(format!(
            "2PC transaction ID {:?} exceeds injective SSI identity bounds (coord < {}, seq < {})",
            txn_id, MAX_COORD_NODE_ID, MAX_LOCAL_SEQ
        )));
    }
    Ok(TWO_PHASE_TAG | (txn_id.0 << 39) | txn_id.1)
}

/// Resolves the 64-bit `SsiCommitRecord.txn_id` wire tag used when committing
/// an already-durable `PREPARED` participant record.
///
/// Fresh transactions are validated up-front by [`two_phase_ssi_txn_id`] during
/// `begin()` and `prepare_with_snapshot()`. If an already-`PREPARED` record from
/// a pre-upgrade database has a coordinator ID or sequence outside the injective
/// packed range, we must still execute its durable `COMMIT` decision and release
/// its prepared reservations. Those legacy commits carry the non-packed sentinel
/// tag `1 << 62` on the wire (disjoint from both local `TransactionManager` IDs
/// and new packed `1 << 63` 2PC IDs) and are NEVER matched by a lossy hash:
/// [`crate::transaction::SsiHistory`] stores the lossless
/// `(participant_node_id, GlobalTxnId)` owner directly for commit-sequence
/// recovery.
fn two_phase_commit_ssi_txn_id(txn_id: GlobalTxnId) -> u64 {
    const LEGACY_MIGRATION_TAG: u64 = 1u64 << 62;
    two_phase_ssi_txn_id(txn_id).unwrap_or(LEGACY_MIGRATION_TAG)
}

pub(crate) fn command_2pc_commit_owner(
    cmd: &crate::raft_command::RaftCommand,
) -> Option<(u64, GlobalTxnId)> {
    let mut found: Option<(u64, GlobalTxnId)> = None;
    for op in &cmd.sets {
        if cmd.dels.iter().any(|k| k == &op.key) {
            continue;
        }
        let Some(entry) = parse_participant_entry(&op.key, &op.value) else {
            continue;
        };
        if entry.state != "COMMITTED" {
            continue;
        }
        let owner = (entry.node_id, entry.txn_id);
        match found {
            None => found = Some(owner),
            Some(prev) if prev == owner => {}
            Some(_) => return None,
        }
    }
    found
}

fn latest_participant_entry(
    db: &OmniKV,
    staged: Option<&WriteBatch>,
    key: &str,
) -> Result<Option<ParticipantLogEntry>, OmniError> {
    if let Some(staged) = staged {
        let key_bytes = key.as_bytes();
        if staged
            .buffered_deletes
            .iter()
            .any(|k| k.as_slice() == key_bytes)
        {
            return Ok(None);
        }
        if let Some((_, value, _)) = staged
            .buffered_writes
            .iter()
            .rev()
            .find(|(k, _, _)| k.as_slice() == key_bytes)
        {
            return Ok(parse_participant_entry(key, value));
        }
    }
    Ok(db
        .find_latest_internal(key)?
        .and_then(|value| parse_participant_entry(key, &value)))
}

fn check_2pc_participant_writes(
    db: &OmniKV,
    staged: Option<&WriteBatch>,
    incoming_writes: &[(&str, &str)],
    incoming_deletes: &[&str],
) -> Result<Option<String>, OmniError> {
    let mut has_incoming_prepared = false;
    let mut seen_entries: HashMap<&str, ParticipantLogEntry> = HashMap::new();
    for &(key, value) in incoming_writes {
        if !is_authoritative_participant_key(key) {
            continue;
        }
        let entry: ParticipantLogEntry = match serde_json::from_str(value) {
            Ok(entry) => entry,
            Err(error) => {
                return Ok(Some(format!(
                    "invalid 2PC participant record for key '{key}': {error}"
                )));
            }
        };
        if !matches!(entry.state.as_str(), "PREPARED" | "COMMITTED" | "ABORTED") {
            return Ok(Some(format!(
                "invalid 2PC participant state '{}' for key '{key}'",
                entry.state
            )));
        }
        if participant_prepare_key(entry.node_id, entry.txn_id) != key {
            return Ok(Some(format!(
                "mismatched 2PC participant record key '{key}' for node {} txn {:?}",
                entry.node_id, entry.txn_id
            )));
        }
        if let Err(reason) = validate_participant_writes(entry.node_id, &entry.writes) {
            return Ok(Some(format!(
                "invalid 2PC participant record for key '{key}': {reason}"
            )));
        }
        let prev_entry = match seen_entries.get(key) {
            Some(prev) => Some(prev.clone()),
            None => latest_participant_entry(db, staged, key)?,
        };
        if let Some(prev) = &prev_entry {
            if is_illegal_participant_transition(&prev.state, &entry.state) {
                return Ok(Some(format!(
                    "conflicting 2PC participant decision for key '{key}': {} -> {}",
                    prev.state, entry.state
                )));
            }
            if prev.state == "PREPARED"
                && prev.writes != entry.writes
                && !(entry.state == "ABORTED" && entry.writes.is_empty())
            {
                return Ok(Some(format!(
                    "conflicting 2PC participant writes for key '{key}'"
                )));
            }
        }
        if entry.state == "PREPARED" && !entry.unvalidated {
            if let Some(prev) = &prev_entry
                && prev.state == "PREPARED"
                && prev.unvalidated
                && prev.snapshot_imported
            {
                return Ok(Some(format!(
                    "cannot validate snapshot-imported 2PC prepared record '{key}'"
                )));
            }
            if entry.validated_from_unvalidated
                && !prev_entry.as_ref().is_some_and(|prev| {
                    prev.state == "PREPARED" && prev.unvalidated && !prev.snapshot_imported
                })
            {
                return Ok(Some(format!(
                    "cannot validate 2PC prepared record '{key}': prior unvalidated record is missing or was imported via snapshot"
                )));
            }
        }
        if entry.state == "PREPARED" {
            has_incoming_prepared = true;
        }
        seen_entries.insert(key, entry);
    }
    if !has_incoming_prepared {
        return Ok(None);
    }

    let mut active_records: HashMap<String, String> = db
        .scan_prefix("__2PC_PREPARE__/", u64::MAX)?
        .into_iter()
        .collect();
    if let Some(staged) = staged {
        for (key_bytes, val, _) in &staged.buffered_writes {
            if let Ok(key) = std::str::from_utf8(key_bytes)
                && key.starts_with("__2PC_PREPARE__/")
            {
                active_records.insert(key.to_string(), val.clone());
            }
        }
        for del in &staged.buffered_deletes {
            if let Ok(key) = std::str::from_utf8(del) {
                active_records.remove(key);
            }
        }
    }
    for &(key, val) in incoming_writes {
        if key.starts_with("__2PC_PREPARE__/") {
            active_records.insert(key.to_string(), val.to_string());
        }
    }
    for &del in incoming_deletes {
        active_records.remove(del);
    }

    let mut owners: HashMap<String, (u64, GlobalTxnId)> = HashMap::new();
    for (key, val) in active_records {
        let Some(entry) = parse_participant_entry(&key, &val) else {
            continue;
        };
        if entry.state != "PREPARED" {
            continue;
        }
        let owner = (entry.node_id, entry.txn_id);
        for write in entry.writes {
            if let Some(&existing) = owners.get(&write.key)
                && existing != owner
            {
                return Ok(Some(format!(
                    "conflicting 2PC prepared reservation for key '{}'",
                    write.key
                )));
            }
            owners.insert(write.key, owner);
        }
    }
    Ok(None)
}

pub(crate) fn validate_2pc_decision_writes(
    db: &OmniKV,
    staged: Option<&WriteBatch>,
    batch: &WriteBatch,
) -> Result<(), OmniError> {
    let mut touches_prepare = false;
    for (key_bytes, _, _) in &batch.buffered_writes {
        let Ok(key) = std::str::from_utf8(key_bytes) else {
            continue;
        };
        if key.starts_with("__2PC_PREPARE__/") {
            touches_prepare = true;
        }
        let Some(opposite_key) = opposite_2pc_decision_key(key) else {
            continue;
        };
        let opp_bytes = opposite_key.as_bytes();
        let conflict_in_batch = batch
            .buffered_writes
            .iter()
            .any(|(w, _, _)| w.as_slice() == opp_bytes)
            && !batch
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == opp_bytes);
        let conflict_in_staged = staged.is_some_and(|s| {
            s.buffered_writes
                .iter()
                .any(|(w, _, _)| w.as_slice() == opp_bytes)
                && !s.buffered_deletes.iter().any(|k| k.as_slice() == opp_bytes)
        });
        let deleted_in_batch_or_staged = batch
            .buffered_deletes
            .iter()
            .any(|k| k.as_slice() == opp_bytes)
            || staged.is_some_and(|s| s.buffered_deletes.iter().any(|k| k.as_slice() == opp_bytes));
        let conflict_in_db =
            !deleted_in_batch_or_staged && db.find_latest_internal(&opposite_key)?.is_some();
        if conflict_in_batch || conflict_in_staged || conflict_in_db {
            return Err(OmniError::IoError(format!(
                "conflicting 2PC coordinator decision for {key}"
            )));
        }
    }
    if touches_prepare {
        let incoming_writes: Vec<(&str, &str)> = batch
            .buffered_writes
            .iter()
            .filter_map(|(k, v, _)| std::str::from_utf8(k).ok().map(|s| (s, v.as_str())))
            .collect();
        let incoming_deletes: Vec<&str> = batch
            .buffered_deletes
            .iter()
            .filter_map(|k| std::str::from_utf8(k).ok())
            .collect();
        if let Some(reason) =
            check_2pc_participant_writes(db, staged, &incoming_writes, &incoming_deletes)?
        {
            return Err(OmniError::IoError(reason));
        }
    }
    Ok(())
}

fn effective_prepared_owner(
    db: &OmniKV,
    staged: &WriteBatch,
    key: &str,
) -> Result<Option<(u64, GlobalTxnId)>, OmniError> {
    let staged_touches_prepare = staged
        .buffered_writes
        .iter()
        .any(|(k, _, _)| k.starts_with(b"__2PC_PREPARE__/"))
        || staged
            .buffered_deletes
            .iter()
            .any(|k| k.starts_with(b"__2PC_PREPARE__/"));
    if !db.ssi_history.has_durable_prepared_keys() && !staged_touches_prepare {
        return Ok(None);
    }
    if staged
        .buffered_deletes
        .iter()
        .any(|k| k.starts_with(b"__2PC_PREPARE__/"))
    {
        let mut active_records: HashMap<String, String> = db
            .scan_prefix("__2PC_PREPARE__/", u64::MAX)?
            .into_iter()
            .collect();
        for (k_bytes, val, _) in &staged.buffered_writes {
            if let Ok(k_str) = std::str::from_utf8(k_bytes)
                && k_str.starts_with("__2PC_PREPARE__/")
            {
                active_records.insert(k_str.to_string(), val.clone());
            }
        }
        for del in &staged.buffered_deletes {
            if let Ok(k_str) = std::str::from_utf8(del) {
                active_records.remove(k_str);
            }
        }
        for (rec_key, rec_val) in active_records {
            let Some(entry) = parse_participant_entry(&rec_key, &rec_val) else {
                continue;
            };
            if entry.state == "PREPARED" && entry.writes.iter().any(|w| w.key == key) {
                return Ok(Some((entry.node_id, entry.txn_id)));
            }
        }
        return Ok(None);
    }

    let mut owner = db.ssi_history.durable_prepared_owner(key);
    for (k_bytes, val, _) in &staged.buffered_writes {
        if !k_bytes.starts_with(b"__2PC_PREPARE__/") {
            continue;
        }
        let Ok(k_str) = std::str::from_utf8(k_bytes) else {
            continue;
        };
        let Some(entry) = parse_participant_entry(k_str, val) else {
            continue;
        };
        match entry.state.as_str() {
            "PREPARED" if entry.writes.iter().any(|w| w.key == key) => {
                owner = Some((entry.node_id, entry.txn_id));
            }
            "COMMITTED" | "ABORTED" if owner == Some((entry.node_id, entry.txn_id)) => {
                owner = None;
            }
            _ => {}
        }
    }
    Ok(owner)
}

pub(crate) fn key_is_reserved_by_prepared_2pc(
    db: &OmniKV,
    staged: &WriteBatch,
    key: &str,
) -> Result<bool, OmniError> {
    Ok(effective_prepared_owner(db, staged, key)?.is_some())
}

pub(crate) fn conflicts_with_2pc_decision(
    db: &OmniKV,
    staged: &WriteBatch,
    cmd: &crate::raft_command::RaftCommand,
) -> Result<bool, OmniError> {
    let mut touches_prepare = false;
    let mut cmd_commit_owners: HashMap<(u64, GlobalTxnId), HashSet<String>> = HashMap::new();
    for op in &cmd.sets {
        if op.key.starts_with("__2PC_PREPARE__/") {
            touches_prepare = true;
            if !cmd.dels.iter().any(|k| k == &op.key)
                && let Some(entry) = parse_participant_entry(&op.key, &op.value)
                && entry.state == "COMMITTED"
            {
                let entry_keys = cmd_commit_owners
                    .entry((entry.node_id, entry.txn_id))
                    .or_default();
                for write in entry.writes {
                    entry_keys.insert(write.key);
                }
            }
        }
        let Some(opposite_key) = opposite_2pc_decision_key(&op.key) else {
            continue;
        };
        let opp_bytes = opposite_key.as_bytes();
        let conflict_in_cmd = cmd.sets.iter().any(|w| w.key == opposite_key)
            && !cmd.dels.iter().any(|k| k == &opposite_key);
        let conflict_in_staged = staged
            .buffered_writes
            .iter()
            .any(|(w, _, _)| w.as_slice() == opp_bytes)
            && !staged
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == opp_bytes);
        let deleted_in_cmd_or_staged = cmd.dels.iter().any(|k| k == &opposite_key)
            || staged
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == opp_bytes);
        let conflict_in_db =
            !deleted_in_cmd_or_staged && db.find_latest_internal(&opposite_key)?.is_some();
        if conflict_in_cmd || conflict_in_staged || conflict_in_db {
            return Ok(true);
        }
    }
    if touches_prepare {
        let incoming_writes: Vec<(&str, &str)> = cmd
            .sets
            .iter()
            .map(|op| (op.key.as_str(), op.value.as_str()))
            .collect();
        let incoming_deletes: Vec<&str> = cmd.dels.iter().map(String::as_str).collect();
        if check_2pc_participant_writes(db, Some(staged), &incoming_writes, &incoming_deletes)?
            .is_some()
        {
            return Ok(true);
        }
    }
    for key in cmd
        .sets
        .iter()
        .map(|op| op.key.as_str())
        .chain(cmd.dels.iter().map(String::as_str))
    {
        if key.starts_with("__2PC_") {
            continue;
        }
        if let Some(active_owner) = effective_prepared_owner(db, staged, key)?
            && !cmd_commit_owners
                .get(&active_owner)
                .is_some_and(|keys| keys.contains(key))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn stamp_2pc_commit_seq(
    key_bytes: &[u8],
    value: &str,
    commit_seq: u64,
) -> Option<String> {
    let rest = key_bytes.strip_prefix(b"__2PC_PREPARE__/")?;
    if !rest.contains(&b'/') {
        return None;
    }
    let mut entry: ParticipantLogEntry = serde_json::from_str(value).ok()?;
    if entry.state != "COMMITTED" || entry.commit_seq.is_some() || entry.snapshot_imported {
        return None;
    }
    entry.commit_seq = Some(commit_seq);
    serde_json::to_string(&entry).ok()
}

/// Clears a source node's local `commit_seq` when importing a `COMMITTED` 2PC
/// participant record during Raft snapshot installation. Snapshot installation
/// assigns new storage sequences on the destination node, so reusing the
/// source's `commit_seq` could return a marker at which the installed value is
/// not visible locally.
pub(crate) fn sanitize_2pc_entry_for_snapshot_install(key: &str, value: &str) -> Option<String> {
    let mut entry = parse_participant_entry(key, value)?;
    match entry.state.as_str() {
        "COMMITTED" => {
            entry.commit_seq = None;
            entry.snapshot_imported = true;
            serde_json::to_string(&entry).ok()
        }
        "PREPARED" if entry.unvalidated => {
            entry.snapshot_imported = true;
            serde_json::to_string(&entry).ok()
        }
        _ => None,
    }
}

pub(crate) fn collect_prepared_reservations(
    db: &OmniKV,
) -> Result<HashMap<String, (u64, GlobalTxnId)>, OmniError> {
    let entries = db.scan_prefix("__2PC_PREPARE__/", u64::MAX)?;
    let mut reserved: HashMap<String, (u64, GlobalTxnId)> = HashMap::new();
    for (key, value) in entries {
        if !is_authoritative_participant_key(&key) {
            if is_canonical_legacy_participant_key(&key) {
                // Explicit canonical legacy marker (`__2PC_PREPARE__/{coord}_{seq}`): skip.
                continue;
            }
            return Err(OmniError::IoError(format!(
                "malformed 2PC participant key '{key}'"
            )));
        }
        let Some((key_node_id, key_txn_id)) = parse_participant_prepare_key(&key) else {
            return Err(OmniError::IoError(format!(
                "malformed authoritative 2PC participant key '{key}'"
            )));
        };
        let entry: ParticipantLogEntry = serde_json::from_str(&value).map_err(|error| {
            OmniError::IoError(format!(
                "malformed authoritative 2PC participant record '{key}': {error}"
            ))
        })?;
        if entry.node_id != key_node_id || entry.txn_id != key_txn_id {
            return Err(OmniError::IoError(format!(
                "mismatched authoritative 2PC participant identity in '{key}'"
            )));
        }
        if !matches!(entry.state.as_str(), "PREPARED" | "COMMITTED" | "ABORTED") {
            return Err(OmniError::IoError(format!(
                "invalid 2PC participant state '{}' in '{key}'",
                entry.state
            )));
        }
        validate_participant_writes(entry.node_id, &entry.writes).map_err(|reason| {
            OmniError::IoError(format!("invalid 2PC participant record '{key}': {reason}"))
        })?;
        if entry.state != "PREPARED" {
            continue;
        }
        let owner = (entry.node_id, entry.txn_id);
        for write in entry.writes {
            if let Some(&existing) = reserved.get(&write.key)
                && existing != owner
            {
                return Err(OmniError::IoError(format!(
                    "conflicting 2PC prepared reservation for key '{}': owned by {:?} and {:?}",
                    write.key, existing, owner
                )));
            }
            reserved.insert(write.key, owner);
        }
    }
    Ok(reserved)
}

pub(crate) fn sync_all_prepared_reservations(db: &OmniKV) -> Result<(), OmniError> {
    let reserved = collect_prepared_reservations(db)?;
    db.ssi_history.replace_all_prepared_keys(reserved);
    Ok(())
}

pub(crate) fn sync_prepared_reservations_from_batch(
    db: &OmniKV,
    batch: &WriteBatch,
) -> Result<(), OmniError> {
    if batch
        .buffered_deletes
        .iter()
        .any(|key| key.starts_with(b"__2PC_PREPARE__/"))
    {
        for key_bytes in &batch.buffered_deletes {
            if let Ok(key) = std::str::from_utf8(key_bytes)
                && let Some((node_id, txn_id)) = parse_participant_prepare_key(key)
            {
                db.ssi_history
                    .release_prepared_keys_for_txn(node_id, txn_id);
            }
        }
        return sync_all_prepared_reservations(db);
    }
    for (key_bytes, value, _) in &batch.buffered_writes {
        let Ok(key) = std::str::from_utf8(key_bytes) else {
            continue;
        };
        let Some(entry) = parse_participant_entry(key, value) else {
            continue;
        };
        match entry.state.as_str() {
            "PREPARED" => {
                let mut reservations = HashMap::new();
                for write in &entry.writes {
                    reservations.insert(write.key.clone(), (entry.node_id, entry.txn_id));
                }
                db.ssi_history.merge_durable_prepared_keys(reservations);
            }
            "COMMITTED" | "ABORTED" => {
                db.ssi_history
                    .release_prepared_keys_for_txn(entry.node_id, entry.txn_id);
            }
            _ => {}
        }
    }
    Ok(())
}

impl TwoPhaseParticipant {
    pub fn new(node_id: u64, db: Arc<OmniKV>) -> Self {
        let participant = Self {
            node_id,
            db,
            prepared: Mutex::new(HashMap::new()),
            key_locks: Mutex::new(HashMap::new()),
            needs_recovery: std::sync::atomic::AtomicBool::new(true),
        };
        if let Err(error) = participant.recover() {
            tracing::error!(node_id, ?error, "2PC participant recovery failed");
        }
        participant
    }

    /// Returns this participant's node ID.
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// PREPARE — validate writes and vote.
    ///
    /// This is the critical path: the participant validates that the writes
    /// don't conflict with any locally committed transactions (SSI check),
    /// then writes a PREPARE record to its WAL and votes COMMIT.
    ///
    /// If validation fails (SSI conflict, disk full, etc.) → votes ABORT.
    pub fn prepare(&self, txn_id: GlobalTxnId, writes: &[DistWrite]) -> PrepareResult {
        let read_seq = self.db.get_seq().saturating_sub(1);
        self.prepare_with_snapshot(txn_id, writes, read_seq)
    }

    /// PREPARE with an explicit coordinator snapshot. This is the SSI-aware
    /// entry point; the compatibility `prepare` method uses the participant's
    /// current committed point.
    pub fn prepare_with_snapshot(
        &self,
        txn_id: GlobalTxnId,
        writes: &[DistWrite],
        read_seq: u64,
    ) -> PrepareResult {
        let result = (|| -> Result<PrepareResult, OmniError> {
            let lock = self
                .db
                .sql_table_lock(&format!("\x002PC\x00{}", self.node_id))?;
            let _guard = lock
                .lock()
                .map_err(|_| OmniError::LockPoisoned("2PC participant".into()))?;
            self.db.ensure_cluster_linearizable()?;
            validate_participant_writes(self.node_id, writes).map_err(OmniError::IoError)?;
            self.recover_locked()?;
            if let Some(existing) = self.load_participant_log(txn_id)? {
                if existing.writes != writes && existing.state != "ABORTED" {
                    return Err(OmniError::IoError(
                        "transaction ID was reused with different writes".into(),
                    ));
                }
                return Ok(match existing.state.as_str() {
                    "PREPARED" if !existing.unvalidated => PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Commit,
                        prepare_seq: existing.prepare_seq,
                    },
                    "PREPARED" => PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Abort(
                            "prepared transaction did not complete snapshot validation".into(),
                        ),
                        prepare_seq: 0,
                    },
                    "COMMITTED" => PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Commit,
                        prepare_seq: existing.prepare_seq,
                    },
                    "ABORTED" => PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Abort("transaction was already aborted".into()),
                        prepare_seq: existing.prepare_seq,
                    },
                    _ => PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Abort("unknown participant recovery state".into()),
                        prepare_seq: 0,
                    },
                });
            }
            build_write_batch(writes).map_err(OmniError::IoError)?;
            two_phase_ssi_txn_id(txn_id)?;
            Ok(self.prepare_locked(txn_id, writes, read_seq))
        })();
        result.unwrap_or_else(|error| PrepareResult {
            node_id: self.node_id,
            txn_id,
            vote: Vote::Abort(error.to_string()),
            prepare_seq: 0,
        })
    }

    fn prepare_locked(
        &self,
        txn_id: GlobalTxnId,
        writes: &[DistWrite],
        read_seq: u64,
    ) -> PrepareResult {
        if let Err(reason) = validate_participant_writes(self.node_id, writes) {
            return PrepareResult {
                node_id: self.node_id,
                txn_id,
                vote: Vote::Abort(reason),
                prepare_seq: 0,
            };
        }
        let write_keys: Vec<String> = writes.iter().map(|write| write.key.clone()).collect();
        {
            let mut key_locks = match self.key_locks.lock() {
                Ok(locks) => locks,
                Err(_) => {
                    return PrepareResult {
                        node_id: self.node_id,
                        txn_id,
                        vote: Vote::Abort("participant key-lock registry poisoned".into()),
                        prepare_seq: 0,
                    };
                }
            };
            if let Some(conflict) = write_keys.iter().find_map(|key| {
                key_locks
                    .get(key)
                    .copied()
                    .filter(|owner| *owner != txn_id)
                    .map(|owner| (key, owner))
            }) {
                return PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort(format!(
                        "prepared key '{}' is reserved by transaction {:?}",
                        conflict.0, conflict.1
                    )),
                    prepare_seq: 0,
                };
            }
            for key in &write_keys {
                key_locks.insert(key.clone(), txn_id);
            }
        }
        if let Err(reason) =
            self.db
                .ssi_history
                .reserve_prepared_keys(self.node_id, txn_id, &write_keys)
        {
            self.release_key_locks(txn_id, &write_keys);
            return PrepareResult {
                node_id: self.node_id,
                txn_id,
                vote: Vote::Abort(reason),
                prepare_seq: 0,
            };
        }
        if let Err(error) = self.db.fence_write_reservation() {
            self.release_key_locks(txn_id, &write_keys);
            return PrepareResult {
                node_id: self.node_id,
                txn_id,
                vote: Vote::Abort(error.to_string()),
                prepare_seq: 0,
            };
        }
        if let Some(reason) = self
            .db
            .ssi_history
            .check_write_conflicts(read_seq, &write_keys)
            .or_else(|| {
                write_keys.iter().find_map(|key| {
                    let latest_seq = self.db.get_seq_for_key(key, u64::MAX);
                    (latest_seq > read_seq).then(|| {
                        format!(
                            "SSI CONFLICT (WW): key '{}' written at seq {}",
                            key, latest_seq
                        )
                    })
                })
            })
        {
            self.release_key_locks(txn_id, &write_keys);
            return PrepareResult {
                node_id: self.node_id,
                txn_id,
                vote: Vote::Abort(reason),
                prepare_seq: 0,
            };
        }

        // Build the write batch
        let mut batch = WriteBatch::new();
        for write in writes {
            match &write.value {
                Some(val) => {
                    if write.ttl > 0 {
                        if let Err(e) = batch.set_with_ttl(&write.key, val.clone(), write.ttl) {
                            self.release_key_locks(txn_id, &write_keys);
                            return PrepareResult {
                                node_id: self.node_id,
                                txn_id,
                                vote: Vote::Abort(format!("Batch error: {}", e)),
                                prepare_seq: 0,
                            };
                        }
                    } else {
                        if let Err(e) = batch.set(&write.key, val.clone()) {
                            self.release_key_locks(txn_id, &write_keys);
                            return PrepareResult {
                                node_id: self.node_id,
                                txn_id,
                                vote: Vote::Abort(format!("Batch error: {}", e)),
                                prepare_seq: 0,
                            };
                        }
                    }
                }
                None => {
                    if let Err(e) = batch.delete(&write.key) {
                        self.release_key_locks(txn_id, &write_keys);
                        return PrepareResult {
                            node_id: self.node_id,
                            txn_id,
                            vote: Vote::Abort(format!("Delete error: {}", e)),
                            prepare_seq: 0,
                        };
                    }
                }
            }
        }

        // Write the complete prepared record durably before voting COMMIT.
        // In clustered mode, mark it `unvalidated: true` until post-apply
        // snapshot validation succeeds so a failed/indeterminate prepare can
        // never turn into a `Vote::Commit` on retry.
        let is_clustered = self.db.is_clustered();
        let prepare_key = participant_prepare_key(self.node_id, txn_id);
        let log_entry = ParticipantLogEntry {
            txn_id,
            node_id: self.node_id,
            state: "PREPARED".into(),
            writes: writes.to_vec(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: is_clustered,
            validated_from_unvalidated: false,
        };
        let mut prepare_batch = WriteBatch::new();
        let encoded = match serde_json::to_string(&log_entry) {
            Ok(encoded) => encoded,
            Err(error) => {
                self.release_key_locks(txn_id, &write_keys);
                return PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort(format!("prepare log serialization failed: {error}")),
                    prepare_seq: 0,
                };
            }
        };
        // Reject if the COMMITTED record or its clustered Raft log entry would
        // exceed MAX_VALUE_SIZE.
        match commit_entry_exceeds_storage_limit(
            self.node_id,
            txn_id,
            writes,
            &write_keys,
            is_clustered,
        ) {
            Ok(false) => {}
            Ok(true) => {
                self.release_key_locks(txn_id, &write_keys);
                return PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort("decision record would exceed value size limit".into()),
                    prepare_seq: 0,
                };
            }
            Err(error) => {
                self.release_key_locks(txn_id, &write_keys);
                return PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort(error.to_string()),
                    prepare_seq: 0,
                };
            }
        }
        if let Err(error) = prepare_batch.set(&prepare_key, encoded) {
            self.release_key_locks(txn_id, &write_keys);
            return PrepareResult {
                node_id: self.node_id,
                txn_id,
                vote: Vote::Abort(format!("prepare log construction failed: {error}")),
                prepare_seq: 0,
            };
        }
        let _ = prepare_batch.set(
            &legacy_participant_prepare_key(txn_id),
            format!("PREPARED:{}", self.node_id),
        );
        let node_id = self.node_id;
        let prepare_key_ref = &prepare_key;
        match self.db.commit_2pc_prepare_checked(
            &prepare_batch,
            read_seq,
            &write_keys,
            |prepare_seq| {
                let persisted = ParticipantLogEntry {
                    txn_id,
                    node_id,
                    state: "PREPARED".into(),
                    writes: writes.to_vec(),
                    prepare_seq,
                    commit_seq: None,
                    snapshot_imported: false,
                    unvalidated: false,
                    validated_from_unvalidated: is_clustered,
                };
                let encoded = serde_json::to_string(&persisted).map_err(|error| {
                    OmniError::IoError(format!("prepare log serialization failed: {error}"))
                })?;
                let mut update = WriteBatch::new();
                update.set(prepare_key_ref, encoded)?;
                Ok(update)
            },
        ) {
            Ok(prepare_seq) => {
                // Store the prepared batch for later commit
                let mut prepared = self.prepared.lock().unwrap_or_else(|e| e.into_inner());
                prepared.insert(
                    txn_id,
                    PreparedState {
                        batch,
                        writes: writes.to_vec(),
                        prepare_seq,
                        prepared_at: Instant::now(),
                    },
                );

                PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Commit,
                    prepare_seq,
                }
            }
            Err(PrepareCommitError::PreProposal(e)) => {
                self.release_key_locks(txn_id, &write_keys);
                PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort(e.to_string()),
                    prepare_seq: 0,
                }
            }
            Err(PrepareCommitError::PostProposal(e)) => {
                self.reconcile_failed_prepare(txn_id, writes, &write_keys, &e);
                PrepareResult {
                    node_id: self.node_id,
                    txn_id,
                    vote: Vote::Abort(format!("WAL write failed: {}", e)),
                    prepare_seq: 0,
                }
            }
        }
    }

    fn reconcile_failed_prepare(
        &self,
        txn_id: GlobalTxnId,
        writes: &[DistWrite],
        write_keys: &[String],
        error: &OmniError,
    ) {
        if matches!(error, OmniError::NotLeader { .. })
            && matches!(self.load_participant_log(txn_id), Ok(None))
        {
            self.release_key_locks(txn_id, write_keys);
            return;
        }
        if !self.db.is_clustered() && matches!(self.load_participant_log(txn_id), Ok(None)) {
            self.release_key_locks(txn_id, write_keys);
            return;
        }
        let abort_entry = ParticipantLogEntry {
            txn_id,
            node_id: self.node_id,
            state: "ABORTED".into(),
            writes: writes.to_vec(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut abort_batch = WriteBatch::new();
        let abort_committed = serde_json::to_string(&abort_entry)
            .ok()
            .and_then(|encoded| {
                abort_batch
                    .set(&participant_prepare_key(self.node_id, txn_id), encoded)
                    .ok()?;
                let _ = abort_batch.set(
                    &legacy_participant_prepare_key(txn_id),
                    format!("ABORTED:{}", self.node_id),
                );
                self.db.commit_2pc_batch(&abort_batch).ok()
            })
            .is_some();
        if abort_committed {
            self.release_key_locks(txn_id, write_keys);
        } else {
            self.needs_recovery.store(true, Ordering::SeqCst);
        }
    }

    fn load_participant_log(
        &self,
        txn_id: GlobalTxnId,
    ) -> Result<Option<ParticipantLogEntry>, OmniError> {
        let key = participant_prepare_key(self.node_id, txn_id);
        let Some(value) = self.db.find(&key, self.db.get_seq())? else {
            return Ok(None);
        };
        let entry: ParticipantLogEntry = serde_json::from_str(&value)
            .map_err(|error| OmniError::IoError(format!("2PC participant log: {error}")))?;
        if entry.node_id != self.node_id || entry.txn_id != txn_id {
            return Err(OmniError::IoError(format!(
                "mismatched 2PC participant record identity for node {} txn {:?}",
                self.node_id, txn_id
            )));
        }
        if !matches!(entry.state.as_str(), "PREPARED" | "COMMITTED" | "ABORTED") {
            return Err(OmniError::IoError(format!(
                "invalid 2PC participant state '{}' for node {} txn {:?}",
                entry.state, self.node_id, txn_id
            )));
        }
        validate_participant_writes(self.node_id, &entry.writes).map_err(OmniError::IoError)?;
        Ok(Some(entry))
    }

    fn release_key_locks(&self, txn_id: GlobalTxnId, keys: &[String]) {
        let mut locks = self.key_locks.lock().unwrap_or_else(|e| e.into_inner());
        for key in keys {
            if locks.get(key).is_some_and(|owner| *owner == txn_id) {
                locks.remove(key);
            }
        }
        drop(locks);
        self.db
            .ssi_history
            .release_prepared_keys(self.node_id, txn_id, keys);
    }

    fn cleanup_terminal_state(&self, txn_id: GlobalTxnId) -> Result<(), OmniError> {
        self.key_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, owner| *owner != txn_id);
        self.db
            .ssi_history
            .release_prepared_keys_for_txn(self.node_id, txn_id);
        self.prepared
            .lock()
            .map_err(|_| OmniError::LockPoisoned("participant prepared".into()))?
            .remove(&txn_id);
        Ok(())
    }

    /// Rebuilds in-memory prepared batches after a participant restart. The
    /// durable records remain authoritative; this method is safe to call more
    /// than once and leaves committed/aborted records out of the prepared set.
    pub fn recover(&self) -> Result<usize, OmniError> {
        let lock = self
            .db
            .sql_table_lock(&format!("\x002PC\x00{}", self.node_id))?;
        let _guard = lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("2PC participant".into()))?;
        self.recover_locked()
    }

    fn recover_locked(&self) -> Result<usize, OmniError> {
        let prefix = format!("__2PC_PREPARE__/{}/", self.node_id);
        let entries = self.db.scan_prefix(&prefix, self.db.get_seq())?;
        let mut recovered = 0;
        let mut recovered_prepared = HashMap::new();
        let mut recovered_locks = HashMap::new();
        let mut parsed_prepared = Vec::new();
        for (key, value) in entries {
            let Some((key_node_id, key_txn_id)) = parse_participant_prepare_key(&key) else {
                return Err(OmniError::IoError(format!(
                    "malformed authoritative 2PC participant key '{key}'"
                )));
            };
            let entry: ParticipantLogEntry = serde_json::from_str(&value).map_err(|error| {
                OmniError::IoError(format!("invalid prepared transaction log '{key}': {error}"))
            })?;
            if key_node_id != self.node_id
                || entry.node_id != self.node_id
                || entry.txn_id != key_txn_id
            {
                return Err(OmniError::IoError(format!(
                    "mismatched authoritative 2PC participant identity in '{key}'"
                )));
            }
            if !matches!(entry.state.as_str(), "PREPARED" | "COMMITTED" | "ABORTED") {
                return Err(OmniError::IoError(format!(
                    "invalid 2PC participant state '{}' in '{key}'",
                    entry.state
                )));
            }
            validate_participant_writes(self.node_id, &entry.writes).map_err(|reason| {
                OmniError::IoError(format!(
                    "invalid prepared transaction log '{key}': {reason}"
                ))
            })?;
            if entry.state != "PREPARED" {
                continue;
            }
            if entry.unvalidated {
                // An unvalidated PREPARED record never passed snapshot
                // validation and never voted Commit. Reconcile it to ABORTED
                // before clearing `needs_recovery`; if reconciliation fails,
                // keep durable reservations intact and fail closed.
                let abort_entry = ParticipantLogEntry {
                    txn_id: entry.txn_id,
                    node_id: self.node_id,
                    state: "ABORTED".into(),
                    writes: entry.writes,
                    prepare_seq: 0,
                    commit_seq: None,
                    snapshot_imported: false,
                    unvalidated: false,
                    validated_from_unvalidated: false,
                };
                let mut abort_batch = WriteBatch::new();
                abort_batch.set(
                    &participant_prepare_key(self.node_id, entry.txn_id),
                    serde_json::to_string(&abort_entry).map_err(|error| {
                        OmniError::IoError(format!("unvalidated abort log: {error}"))
                    })?,
                )?;
                abort_batch.set(
                    &legacy_participant_prepare_key(entry.txn_id),
                    format!("ABORTED:{}", self.node_id),
                )?;
                if let Err(err) = self.db.commit_2pc_batch(&abort_batch) {
                    self.needs_recovery.store(true, Ordering::SeqCst);
                    return Err(err);
                }
                continue;
            }
            parsed_prepared.push(entry);
        }
        let mut prepared = self
            .prepared
            .lock()
            .map_err(|_| OmniError::LockPoisoned("participant prepared".into()))?;
        let mut key_locks = self
            .key_locks
            .lock()
            .map_err(|_| OmniError::LockPoisoned("participant key locks".into()))?;
        for entry in parsed_prepared {
            let batch = build_write_batch(&entry.writes)
                .map_err(|error| OmniError::IoError(format!("recover prepared batch: {error}")))?;
            for write in &entry.writes {
                if let Some(owner) = recovered_locks.insert(write.key.clone(), entry.txn_id)
                    && owner != entry.txn_id
                {
                    return Err(OmniError::IoError(
                        "conflicting durable prepared reservations".into(),
                    ));
                }
            }
            let prepared_at = prepared
                .get(&entry.txn_id)
                .map_or_else(Instant::now, |existing| existing.prepared_at);
            recovered_prepared.insert(
                entry.txn_id,
                PreparedState {
                    batch,
                    writes: entry.writes,
                    prepare_seq: entry.prepare_seq,
                    prepared_at,
                },
            );
            recovered += 1;
        }
        // Leave the durable ownership map exclusively owned by OmniKV::open,
        // Raft apply, snapshot installation, and local 2PC commits so a stale
        // recovery scan can never reinstate an ABORTED or COMMITTED owner.
        // Recovery clears only stale tentative reservations for this node and
        // rebuilds the participant's local prepared/key_locks caches.
        self.db
            .ssi_history
            .clear_tentative_prepared_keys_for_node(self.node_id);
        *prepared = recovered_prepared;
        *key_locks = recovered_locks;
        self.needs_recovery.store(false, Ordering::SeqCst);
        Ok(recovered)
    }

    /// COMMIT — apply the previously prepared writes and return the exact local
    /// storage commit sequence.
    ///
    /// Retries on the original storage history return the exact persisted
    /// marker. If the transaction was already committed before a Raft snapshot
    /// install replaced this replica's storage history, returns an error rather
    /// than a source-node sequence that cannot address the installed value
    /// locally; callers that only need idempotent commit acknowledgement should
    /// use [`Self::commit_outcome`].
    pub fn commit(&self, txn_id: GlobalTxnId) -> Result<u64, OmniError> {
        match self.commit_outcome(txn_id)? {
            CommitOutcome::CommittedAt(seq) => Ok(seq),
            CommitOutcome::AlreadyCommittedViaSnapshot => Err(OmniError::IoError(format!(
                "Transaction {txn_id:?} already committed before snapshot install; \
                 historical local commit sequence is unavailable"
            ))),
            CommitOutcome::AlreadyCommittedLegacyWithoutSeq => Err(OmniError::IoError(format!(
                "Transaction {txn_id:?} already committed under a legacy record without \
                 a persisted commit_seq; historical local commit sequence is unavailable"
            ))),
        }
    }

    /// COMMIT with explicit distinction between a local commit marker and an
    /// already-committed transaction imported via Raft snapshot installation.
    pub fn commit_outcome(&self, txn_id: GlobalTxnId) -> Result<CommitOutcome, OmniError> {
        let lock = self
            .db
            .sql_table_lock(&format!("\x002PC\x00{}", self.node_id))?;
        let _guard = lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("2PC participant".into()))?;
        self.db.ensure_cluster_linearizable()?;
        if self.needs_recovery.load(Ordering::SeqCst) {
            self.recover_locked()?;
        }
        let state = self
            .load_participant_log(txn_id)?
            .ok_or_else(|| OmniError::IoError(format!("No prepared transaction {txn_id:?}")))?;
        if state.node_id != self.node_id || state.txn_id != txn_id {
            return Err(OmniError::IoError(format!(
                "mismatched 2PC participant record identity for node {} txn {:?}",
                self.node_id, txn_id
            )));
        }
        validate_participant_writes(self.node_id, &state.writes).map_err(OmniError::IoError)?;
        let write_keys: Vec<String> = state.writes.iter().map(|w| w.key.clone()).collect();
        match state.state.as_str() {
            "COMMITTED" => {
                if state.snapshot_imported {
                    self.cleanup_terminal_state(txn_id)?;
                    return Ok(CommitOutcome::AlreadyCommittedViaSnapshot);
                }
                let commit_seq = match state.commit_seq {
                    Some(seq) => seq,
                    None => {
                        let history = self.db.ssi_history();
                        // In single-node mode `prepare_seq` and `commit_seq` share one
                        // monotonic counter (`commit_seq > prepare_seq`). In clustered
                        // mode `state.prepare_seq` comes from the proposing leader's
                        // counter while `SsiHistory` records this replica's local
                        // apply marker, which can legitimately be `<= state.prepare_seq`.
                        let is_raft_backed = self.db.is_clustered()
                            || self
                                .db
                                .find("__sys__/raft/meta", self.db.get_seq())?
                                .is_some();
                        let min_commit_seq = if is_raft_backed { 0 } else { state.prepare_seq };
                        let recovered_seq = history.committed_seq_for_2pc_txn(
                            self.node_id,
                            txn_id,
                            &write_keys,
                            min_commit_seq,
                        );
                        let Some(recovered_seq) = recovered_seq else {
                            // Durable pre-upgrade `COMMITTED` record whose `commit_seq`
                            // was never persisted and whose volatile SSI history is no
                            // longer present (e.g. after a cold restart). The writes
                            // already committed atomically with this record; release
                            // terminal reservations and report the explicit legacy
                            // outcome so coordinator recovery converges cleanly.
                            self.cleanup_terminal_state(txn_id)?;
                            return Ok(CommitOutcome::AlreadyCommittedLegacyWithoutSeq);
                        };
                        let prep_key = participant_prepare_key(self.node_id, txn_id);
                        let mut final_log = WriteBatch::new();
                        final_log.set(
                            &prep_key,
                            serde_json::to_string(&ParticipantLogEntry {
                                commit_seq: Some(recovered_seq),
                                ..state
                            })
                            .map_err(|error| {
                                OmniError::IoError(format!("commit log update: {error}"))
                            })?,
                        )?;
                        // Propagate persistence failure: never acknowledge `CommittedAt`
                        // until the backfilled `commit_seq` is durable on disk.
                        self.db.commit_2pc_batch(&final_log)?;
                        recovered_seq
                    }
                };
                self.cleanup_terminal_state(txn_id)?;
                return Ok(CommitOutcome::CommittedAt(commit_seq));
            }
            "PREPARED" if !state.unvalidated => {}
            "PREPARED" => {
                return Err(OmniError::IoError(
                    "cannot commit an unvalidated prepared transaction".into(),
                ));
            }
            _ => {
                return Err(OmniError::IoError(
                    "cannot commit an aborted or invalid transaction".into(),
                ));
            }
        }

        let mut commit_batch = build_write_batch(&state.writes)
            .map_err(|error| OmniError::IoError(format!("commit prepared batch: {error}")))?;
        let log_entry = ParticipantLogEntry {
            txn_id,
            node_id: self.node_id,
            state: "COMMITTED".into(),
            writes: state.writes.clone(),
            prepare_seq: state.prepare_seq,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        commit_batch.set(
            &participant_prepare_key(self.node_id, txn_id),
            serde_json::to_string(&log_entry)
                .map_err(|error| OmniError::IoError(format!("commit log: {error}")))?,
        )?;
        commit_batch.set(
            &legacy_participant_prepare_key(txn_id),
            format!("COMMITTED:{}", self.node_id),
        )?;
        let ssi_txn_id = two_phase_commit_ssi_txn_id(txn_id);
        let commit_seq = self.db.commit_2pc_batch_with_ssi(
            &commit_batch,
            self.node_id,
            txn_id,
            crate::transaction::SsiCommitRecord {
                txn_id: ssi_txn_id,
                write_keys: write_keys.clone(),
                read_keys: Vec::new(),
                read_ranges: Vec::new(),
            },
        )?;
        self.cleanup_terminal_state(txn_id)?;

        Ok(CommitOutcome::CommittedAt(commit_seq))
    }

    /// ABORT — discard the prepared writes.
    pub fn abort(&self, txn_id: GlobalTxnId) -> Result<(), OmniError> {
        let lock = self
            .db
            .sql_table_lock(&format!("\x002PC\x00{}", self.node_id))?;
        let _guard = lock
            .lock()
            .map_err(|_| OmniError::LockPoisoned("2PC participant".into()))?;
        self.db.ensure_cluster_linearizable()?;
        if self.needs_recovery.load(Ordering::SeqCst) {
            self.recover_locked()?;
        }
        let writes = match self.load_participant_log(txn_id)? {
            Some(entry) if entry.state == "COMMITTED" => {
                return Err(OmniError::IoError(
                    "cannot abort a committed transaction".into(),
                ));
            }
            Some(entry) if entry.state == "ABORTED" => {
                self.cleanup_terminal_state(txn_id)?;
                return Ok(());
            }
            Some(entry) if entry.state == "PREPARED" => entry.writes,
            Some(_) => return Err(OmniError::IoError("invalid participant decision".into())),
            None => Vec::new(),
        };

        let abort_key = participant_prepare_key(self.node_id, txn_id);
        let abort_entry = ParticipantLogEntry {
            txn_id,
            node_id: self.node_id,
            state: "ABORTED".into(),
            writes: writes.clone(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut log_batch = WriteBatch::new();
        log_batch.set(
            &abort_key,
            serde_json::to_string(&abort_entry)
                .map_err(|error| OmniError::IoError(format!("abort log: {error}")))?,
        )?;
        let _ = log_batch.set(
            &legacy_participant_prepare_key(txn_id),
            format!("ABORTED:{}", self.node_id),
        );
        self.db.commit_2pc_batch(&log_batch)?;
        self.cleanup_terminal_state(txn_id)?;

        Ok(())
    }

    /// Returns the number of prepared (in-doubt) transactions.
    pub fn prepared_count(&self) -> usize {
        self.prepared.lock().map(|p| p.len()).unwrap_or(0)
    }

    /// Check for stale prepared transactions (for recovery).
    pub fn stale_prepared(&self, max_age: Duration) -> Vec<GlobalTxnId> {
        let prepared = self.prepared.lock().unwrap_or_else(|e| e.into_inner());
        prepared
            .iter()
            .filter(|(_, state)| state.prepared_at.elapsed() > max_age)
            .map(|(id, _)| *id)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_db() -> (Arc<OmniKV>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();
        (db, dir)
    }

    #[test]
    fn corrupt_next_seq_watermark_fails_closed_until_repaired() {
        let (db, _dir) = test_db();
        let mut batch = WriteBatch::new();
        batch
            .set("__2PC_LOG__/NEXT_SEQ/5", "not-a-u64".into())
            .unwrap();
        db.commit_2pc_batch(&batch).unwrap();

        let coord = TwoPhaseCoordinator::new(5, db.clone(), 5000);
        assert!(coord.begin().is_err());

        let mut fix = WriteBatch::new();
        fix.set("__2PC_LOG__/NEXT_SEQ/5", "41".into()).unwrap();
        db.commit_2pc_batch(&fix).unwrap();

        assert_eq!(coord.begin().unwrap(), (5, 42));
    }

    #[test]
    fn unacknowledged_abort_survives_gc_until_complete() {
        let (db, _dir) = test_db();
        let txn_id = (1, 77);
        let prepare = TwoPhaseLogEntry {
            txn_id,
            state: "PREPARE".into(),
            participants: vec![2, 3],
            timestamp: 10,
        };
        let abort = TwoPhaseLogEntry {
            txn_id,
            state: "ABORT".into(),
            participants: vec![2, 3],
            timestamp: 11,
        };
        let mut batch = WriteBatch::new();
        batch
            .set(
                "__2PC_LOG__/1_77/PREPARE",
                serde_json::to_string(&prepare).unwrap(),
            )
            .unwrap();
        batch
            .set(
                "__2PC_LOG__/1_77/ABORT",
                serde_json::to_string(&abort).unwrap(),
            )
            .unwrap();
        db.commit_2pc_batch(&batch).unwrap();

        let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);
        assert_eq!(coord.gc_completed_logs(0).unwrap(), 0);
        assert_eq!(
            coord.recover().unwrap(),
            vec![(txn_id, "ABORT".to_string(), vec![2, 3])]
        );

        let complete = TwoPhaseLogEntry {
            txn_id,
            state: "COMPLETE".into(),
            participants: vec![2, 3],
            timestamp: 12,
        };
        let mut fin = WriteBatch::new();
        fin.set(
            "__2PC_LOG__/1_77/COMPLETE",
            serde_json::to_string(&complete).unwrap(),
        )
        .unwrap();
        db.commit_2pc_batch(&fin).unwrap();

        assert_eq!(coord.recover().unwrap().len(), 0);
        assert_eq!(coord.gc_completed_logs(0).unwrap(), 3);
    }

    #[test]
    fn multiple_coordinators_on_same_node_allocate_distinct_sequences() {
        let (db, _dir) = test_db();
        let coord_a = TwoPhaseCoordinator::new(7, db.clone(), 5000);
        let coord_b = TwoPhaseCoordinator::new(7, db, 5000);

        assert_eq!(coord_a.begin().unwrap(), (7, 1));
        assert_eq!(coord_b.begin().unwrap(), (7, 2));
        assert_eq!(coord_a.begin().unwrap(), (7, 3));
    }

    #[test]
    fn finalize_commit_rejects_missing_or_aborted_decision_and_conflicting_writes_fail() {
        let (db, _dir) = test_db();
        let coord = TwoPhaseCoordinator::new(3, db.clone(), 5000);

        assert!(coord.finalize_commit((3, 999)).is_err());

        let txn_id = coord.begin().unwrap();
        coord
            .add_write(txn_id, 2, "k".into(), Some("v".into()), 0)
            .unwrap();
        coord.prepare(txn_id).unwrap();
        coord.abort(txn_id).unwrap();
        assert!(coord.finalize_commit(txn_id).is_err());

        let conflict_entry = TwoPhaseLogEntry {
            txn_id,
            state: "COMMIT".into(),
            participants: vec![2],
            timestamp: 1,
        };
        let mut conflicting = WriteBatch::new();
        conflicting
            .set(
                &format!("__2PC_LOG__/{}_{}/COMMIT", txn_id.0, txn_id.1),
                serde_json::to_string(&conflict_entry).unwrap(),
            )
            .unwrap();
        assert!(db.commit_2pc_batch(&conflicting).is_err());
    }

    #[test]
    fn participant_commit_retry_recovers_original_commit_seq_after_later_writes() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let txn_id = (1, 55);
        let writes = vec![
            DistWrite {
                node_id: 2,
                key: "k_keep".into(),
                value: Some("v_keep".into()),
                ttl: 0,
            },
            DistWrite {
                node_id: 2,
                key: "k_del".into(),
                value: None,
                ttl: 0,
            },
        ];

        assert_eq!(participant.prepare(txn_id, &writes).vote, Vote::Commit);

        let mut commit_batch = build_write_batch(&writes).unwrap();
        let log_entry = ParticipantLogEntry {
            txn_id,
            node_id: 2,
            state: "COMMITTED".into(),
            writes: writes.clone(),
            prepare_seq: 1,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        commit_batch
            .set(
                &participant_prepare_key(2, txn_id),
                serde_json::to_string(&log_entry).unwrap(),
            )
            .unwrap();
        commit_batch
            .set(
                &legacy_participant_prepare_key(txn_id),
                "COMMITTED:2".into(),
            )
            .unwrap();
        let cmd1 = crate::raft_command::RaftCommand::from_batch_with_ssi(
            &commit_batch,
            crate::transaction::SsiCommitRecord {
                txn_id: two_phase_ssi_txn_id(txn_id).expect("valid 2PC SSI txn id"),
                write_keys: vec!["k_keep".into(), "k_del".into()],
                read_keys: Vec::new(),
                read_ranges: Vec::new(),
            },
        )
        .unwrap();
        let mut follow_up_batch = WriteBatch::new();
        follow_up_batch
            .set("grouped_follow_up", "after".into())
            .unwrap();
        let cmd2 = crate::raft_command::RaftCommand::from_batch(&follow_up_batch).unwrap();

        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let entries = [
            openraft::Entry {
                log_id: openraft::LogId::new(leader, 1),
                payload: openraft::EntryPayload::Normal(cmd1.encode()),
            },
            openraft::Entry {
                log_id: openraft::LogId::new(leader, 2),
                payload: openraft::EntryPayload::Normal(cmd2.encode()),
            },
        ];
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let responses = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &entries,
            ))
            .unwrap();
        let original_seq: u64 = responses[0].parse().unwrap();
        let prep_seq = db.get_seq_for_key(&participant_prepare_key(2, txn_id), u64::MAX);
        assert!(
            original_seq > prep_seq + 3,
            "grouped Raft apply must assign a shared batch commit marker beyond the participant's own ops"
        );
        let durable: ParticipantLogEntry = serde_json::from_str(
            &db.find(&participant_prepare_key(2, txn_id), u64::MAX)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(durable.commit_seq, Some(original_seq));

        for i in 0..10 {
            let mut unrelated = WriteBatch::new();
            unrelated
                .set(&format!("unrelated_{i}"), "val".into())
                .unwrap();
            db.commit_batch(&unrelated).unwrap();
        }
        assert!(db.get_seq() > original_seq);

        assert_eq!(participant.commit(txn_id).unwrap(), original_seq);
    }

    #[test]
    fn terminal_participant_retries_release_lingering_ssi_reservations() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let committed_txn = (1, 10);
        let aborted_txn = (1, 11);

        assert_eq!(
            participant
                .prepare(
                    committed_txn,
                    &[DistWrite {
                        node_id: 2,
                        key: "k_committed".into(),
                        value: Some("v1".into()),
                        ttl: 0,
                    }]
                )
                .vote,
            Vote::Commit
        );
        participant.commit(committed_txn).unwrap();

        db.ssi_history
            .reserve_prepared_keys(2, committed_txn, &["k_committed".to_string()])
            .unwrap();
        let mut plain_c = WriteBatch::new();
        plain_c.set("k_committed", "blocked".into()).unwrap();
        assert!(db.commit_batch(&plain_c).is_err());

        participant.commit(committed_txn).unwrap();
        assert!(db.commit_batch(&plain_c).is_ok());

        assert_eq!(
            participant
                .prepare(
                    aborted_txn,
                    &[DistWrite {
                        node_id: 2,
                        key: "k_aborted".into(),
                        value: Some("v2".into()),
                        ttl: 0,
                    }]
                )
                .vote,
            Vote::Commit
        );
        participant.abort(aborted_txn).unwrap();

        db.ssi_history
            .reserve_prepared_keys(2, aborted_txn, &["k_aborted".to_string()])
            .unwrap();
        let mut plain_a = WriteBatch::new();
        plain_a.set("k_aborted", "blocked".into()).unwrap();
        assert!(db.commit_batch(&plain_a).is_err());

        participant.abort(aborted_txn).unwrap();
        assert!(db.commit_batch(&plain_a).is_ok());
    }

    #[test]
    fn prepared_participant_records_enforce_exclusive_ownership_and_terminal_transitions() {
        let (db, _dir) = test_db();
        let make_batch = |node_id: u64, txn_id: GlobalTxnId, state: &str, key: &str| {
            let entry = ParticipantLogEntry {
                txn_id,
                node_id,
                state: state.into(),
                writes: vec![DistWrite {
                    node_id,
                    key: key.into(),
                    value: Some("v".into()),
                    ttl: 0,
                }],
                prepare_seq: 1,
                commit_seq: None,
                snapshot_imported: false,
                unvalidated: false,
                validated_from_unvalidated: false,
            };
            let mut batch = WriteBatch::new();
            batch
                .set(
                    &participant_prepare_key(node_id, txn_id),
                    serde_json::to_string(&entry).unwrap(),
                )
                .unwrap();
            batch
        };

        let t1 = (1, 1);
        let t2 = (1, 2);
        let t3 = (1, 3);
        let t4 = (1, 4);

        db.commit_2pc_batch(&make_batch(2, t1, "PREPARED", "shared_k"))
            .unwrap();
        db.commit_2pc_batch(&make_batch(2, t1, "PREPARED", "shared_k"))
            .unwrap();
        assert!(
            db.commit_2pc_batch(&make_batch(2, t2, "PREPARED", "shared_k"))
                .is_err(),
            "local 2PC commit must reject overlapping PREPARED key ownership"
        );

        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let t2_cmd = crate::raft_command::RaftCommand::from_batch(&make_batch(
            2, t2, "PREPARED", "shared_k",
        ))
        .unwrap();
        let t3_cmd = crate::raft_command::RaftCommand::from_batch(&make_batch(
            2,
            t3,
            "PREPARED",
            "grouped_k",
        ))
        .unwrap();
        let t4_cmd = crate::raft_command::RaftCommand::from_batch(&make_batch(
            2,
            t4,
            "PREPARED",
            "grouped_k",
        ))
        .unwrap();
        let entries = [
            openraft::Entry {
                log_id: openraft::LogId::new(leader, 1),
                payload: openraft::EntryPayload::Normal(t2_cmd.encode()),
            },
            openraft::Entry {
                log_id: openraft::LogId::new(leader, 2),
                payload: openraft::EntryPayload::Normal(t3_cmd.encode()),
            },
            openraft::Entry {
                log_id: openraft::LogId::new(leader, 3),
                payload: openraft::EntryPayload::Normal(t4_cmd.encode()),
            },
        ];
        let responses = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &entries,
            ))
            .unwrap();
        assert_eq!(
            responses[0], "ERR",
            "Raft apply must reject PREPARED record overlapping durable PREPARED owner"
        );
        assert!(
            responses[1].parse::<u64>().is_ok(),
            "non-overlapping PREPARED record in grouped apply must succeed"
        );
        assert_eq!(
            responses[2], "ERR",
            "Raft apply must reject second PREPARED record overlapping staged PREPARED owner"
        );

        let restarted = TwoPhaseParticipant::new(2, db.clone());
        assert_eq!(
            restarted.recover().unwrap(),
            2,
            "participant recovery must see only non-overlapping durable PREPARED records"
        );

        db.commit_2pc_batch(&make_batch(2, t1, "ABORTED", "shared_k"))
            .unwrap();
        assert!(
            db.commit_2pc_batch(&make_batch(2, t1, "PREPARED", "shared_k"))
                .is_err(),
            "ABORTED participant record must not regress to PREPARED"
        );
        db.commit_2pc_batch(&make_batch(2, t2, "PREPARED", "shared_k"))
            .unwrap();
    }

    #[test]
    fn reconcile_failed_prepare_aborts_durable_prepared_record_before_releasing_locks() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let t1 = (1, 100);
        let t2 = (1, 101);
        let writes = vec![DistWrite {
            node_id: 2,
            key: "indeterminate_k".into(),
            value: Some("v1".into()),
            ttl: 0,
        }];
        let write_keys = vec!["indeterminate_k".to_string()];

        participant
            .key_locks
            .lock()
            .unwrap()
            .insert("indeterminate_k".into(), t1);
        db.ssi_history
            .reserve_prepared_keys(2, t1, &write_keys)
            .unwrap();
        let durable_prepare = ParticipantLogEntry {
            txn_id: t1,
            node_id: 2,
            state: "PREPARED".into(),
            writes: writes.clone(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut prepare_batch = WriteBatch::new();
        prepare_batch
            .set(
                &participant_prepare_key(2, t1),
                serde_json::to_string(&durable_prepare).unwrap(),
            )
            .unwrap();
        db.commit_2pc_batch(&prepare_batch).unwrap();

        participant.reconcile_failed_prepare(
            t1,
            &writes,
            &write_keys,
            &OmniError::IoError("cluster write applied but await failed".into()),
        );

        let after = participant.load_participant_log(t1).unwrap().unwrap();
        assert_eq!(after.state, "ABORTED");
        assert_eq!(
            participant.prepare(t2, &writes).vote,
            Vote::Commit,
            "second transaction must prepare cleanly after indeterminate prepare is aborted"
        );
        let restarted = TwoPhaseParticipant::new(2, db);
        assert_eq!(restarted.recover().unwrap(), 1);
    }

    #[test]
    fn participant_record_validation_rejects_mismatched_keys_mutated_writes_and_syncs_deletes() {
        let (db, _dir) = test_db();
        let make_entry = |node_id: u64, txn_id: GlobalTxnId, state: &str, key: &str| {
            serde_json::to_string(&ParticipantLogEntry {
                txn_id,
                node_id,
                state: state.into(),
                writes: vec![DistWrite {
                    node_id,
                    key: key.into(),
                    value: Some("v".into()),
                    ttl: 0,
                }],
                prepare_seq: 1,
                commit_seq: None,
                snapshot_imported: false,
                unvalidated: false,
                validated_from_unvalidated: false,
            })
            .unwrap()
        };

        // 1. Mismatched key vs payload (key says node 2 txn 1_1, payload says node 2 txn 1_99)
        let mut spoofed = WriteBatch::new();
        spoofed
            .set(
                &participant_prepare_key(2, (1, 1)),
                make_entry(2, (1, 99), "PREPARED", "k_spoof"),
            )
            .unwrap();
        assert!(
            db.commit_2pc_batch(&spoofed).is_err(),
            "mismatched key vs ParticipantLogEntry payload must be rejected"
        );

        // 2. Valid PREPARED record, followed by an attempt to mutate its write set
        let t1 = (1, 1);
        let mut valid_prep = WriteBatch::new();
        valid_prep
            .set(
                &participant_prepare_key(2, t1),
                make_entry(2, t1, "PREPARED", "k_orig"),
            )
            .unwrap();
        db.commit_2pc_batch(&valid_prep).unwrap();

        for bad_state in ["PREPARED", "COMMITTED", "ABORTED"] {
            let mut mutated = WriteBatch::new();
            mutated
                .set(
                    &participant_prepare_key(2, t1),
                    make_entry(2, t1, bad_state, "k_different"),
                )
                .unwrap();
            assert!(
                db.commit_2pc_batch(&mutated).is_err(),
                "transition from PREPARED to {bad_state} must reject mutated write set"
            );
        }

        // 3. Raft apply deleting a __2PC_PREPARE__ record must release its SSI reservation
        db.ssi_history
            .reserve_prepared_keys(2, t1, &["k_orig".to_string()])
            .unwrap();
        let mut plain = WriteBatch::new();
        plain.set("k_orig", "plain_val".into()).unwrap();
        assert!(db.commit_batch(&plain).is_err());

        let mut del_batch = WriteBatch::new();
        del_batch.delete(&participant_prepare_key(2, t1)).unwrap();
        let del_cmd = crate::raft_command::RaftCommand::from_batch(&del_batch).unwrap();
        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let responses = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[openraft::Entry {
                    log_id: openraft::LogId::new(leader, 1),
                    payload: openraft::EntryPayload::Normal(del_cmd.encode()),
                }],
            ))
            .unwrap();
        assert!(responses[0].parse::<u64>().is_ok());
        assert!(
            db.commit_batch(&plain).is_ok(),
            "deleting a durable PREPARED record through Raft apply must release its SSI reservation"
        );

        // 4. NotLeader error in reconcile_failed_prepare releases locks without writing ABORTED
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let t_nl = (1, 200);
        let nl_keys = vec!["k_not_leader".to_string()];
        participant
            .key_locks
            .lock()
            .unwrap()
            .insert("k_not_leader".into(), t_nl);
        db.ssi_history
            .reserve_prepared_keys(2, t_nl, &nl_keys)
            .unwrap();
        participant.reconcile_failed_prepare(
            t_nl,
            &[DistWrite {
                node_id: 2,
                key: "k_not_leader".into(),
                value: Some("v".into()),
                ttl: 0,
            }],
            &nl_keys,
            &OmniError::NotLeader { leader_id: Some(1) },
        );
        assert!(participant.load_participant_log(t_nl).unwrap().is_none());
        let mut nl_plain = WriteBatch::new();
        nl_plain.set("k_not_leader", "ok".into()).unwrap();
        assert!(db.commit_batch(&nl_plain).is_ok());

        // 5. Presumed-abort (ABORTED with empty writes) applied through Raft after PREPARED
        //    must succeed and release all SSI prepared reservations for that (node_id, txn_id).
        let t_pa = (1, 201);
        let mut pa_prep = WriteBatch::new();
        pa_prep
            .set(
                &participant_prepare_key(2, t_pa),
                make_entry(2, t_pa, "PREPARED", "k_presumed_abort"),
            )
            .unwrap();
        db.commit_2pc_batch(&pa_prep).unwrap();
        db.ssi_history
            .reserve_prepared_keys(2, t_pa, &["k_presumed_abort".to_string()])
            .unwrap();

        let presumed_abort = ParticipantLogEntry {
            txn_id: t_pa,
            node_id: 2,
            state: "ABORTED".into(),
            writes: Vec::new(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut pa_abort = WriteBatch::new();
        pa_abort
            .set(
                &participant_prepare_key(2, t_pa),
                serde_json::to_string(&presumed_abort).unwrap(),
            )
            .unwrap();
        let pa_cmd = crate::raft_command::RaftCommand::from_batch(&pa_abort).unwrap();
        let pa_resp = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[openraft::Entry {
                    log_id: openraft::LogId::new(leader, 2),
                    payload: openraft::EntryPayload::Normal(pa_cmd.encode()),
                }],
            ))
            .unwrap();
        assert!(
            pa_resp[0].parse::<u64>().is_ok(),
            "presumed-abort with empty writes must be accepted against PREPARED"
        );
        let mut pa_plain = WriteBatch::new();
        pa_plain.set("k_presumed_abort", "freed".into()).unwrap();
        assert!(
            db.commit_batch(&pa_plain).is_ok(),
            "presumed-abort with empty writes must still release all SSI prepared keys for the txn"
        );

        // 6. abort() when no durable log exists still clears lingering in-memory locks/SSI reservations
        let t_ghost = (1, 202);
        participant
            .key_locks
            .lock()
            .unwrap()
            .insert("k_ghost".into(), t_ghost);
        db.ssi_history
            .reserve_prepared_keys(2, t_ghost, &["k_ghost".to_string()])
            .unwrap();
        participant.abort(t_ghost).unwrap();
        assert!(
            !participant
                .key_locks
                .lock()
                .unwrap()
                .contains_key("k_ghost")
        );
        let mut ghost_plain = WriteBatch::new();
        ghost_plain.set("k_ghost", "freed".into()).unwrap();
        assert!(db.commit_batch(&ghost_plain).is_ok());
    }

    #[test]
    fn malformed_authoritative_participant_record_is_rejected_while_legacy_keys_pass() {
        let (db, _dir) = test_db();
        let t1 = (1, 301);
        let auth_key = participant_prepare_key(2, t1);
        let valid_entry = ParticipantLogEntry {
            txn_id: t1,
            node_id: 2,
            state: "PREPARED".into(),
            writes: vec![DistWrite {
                node_id: 2,
                key: "k_keep_valid".into(),
                value: Some("v".into()),
                ttl: 0,
            }],
            prepare_seq: 1,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut init = WriteBatch::new();
        init.set(&auth_key, serde_json::to_string(&valid_entry).unwrap())
            .unwrap();
        init.set(&legacy_participant_prepare_key(t1), "PREPARED:2".into())
            .unwrap();
        db.commit_2pc_batch(&init).unwrap();

        let mut malformed = WriteBatch::new();
        malformed.set(&auth_key, "{not valid json".into()).unwrap();
        assert!(
            db.commit_2pc_batch(&malformed).is_err(),
            "malformed JSON on authoritative participant key must be rejected"
        );

        let bogus_state_entry = ParticipantLogEntry {
            state: "BOGUS".into(),
            ..valid_entry
        };
        let mut bogus_state = WriteBatch::new();
        bogus_state
            .set(
                &auth_key,
                serde_json::to_string(&bogus_state_entry).unwrap(),
            )
            .unwrap();
        assert!(
            db.commit_2pc_batch(&bogus_state).is_err(),
            "invalid participant state must be rejected"
        );

        let bad_cmd = crate::raft_command::RaftCommand::from_batch(&malformed).unwrap();
        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let responses = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[openraft::Entry {
                    log_id: openraft::LogId::new(leader, 1),
                    payload: openraft::EntryPayload::Normal(bad_cmd.encode()),
                }],
            ))
            .unwrap();
        assert_eq!(
            responses[0], "ERR",
            "Raft apply must reject malformed authoritative participant JSON"
        );

        let participant = TwoPhaseParticipant::new(2, db.clone());
        assert_eq!(
            participant.recover().unwrap(),
            1,
            "existing valid PREPARED record must remain intact after malformed write rejection"
        );
    }

    #[test]
    fn commit_entry_size_check_accounts_for_clustered_raft_duplicate_payload() {
        let six_mib = "a".repeat(6 * 1024 * 1024);
        let big_writes = vec![DistWrite {
            node_id: 2,
            key: "big_k".into(),
            value: Some(six_mib),
            ttl: 0,
        }];
        let big_keys = vec!["big_k".to_string()];

        assert!(
            !commit_entry_exceeds_storage_limit(2, (1, 1), &big_writes, &big_keys, false).unwrap(),
            "single-node commit fits a 6 MiB value within MAX_VALUE_SIZE"
        );
        assert!(
            commit_entry_exceeds_storage_limit(2, (1, 1), &big_writes, &big_keys, true).unwrap(),
            "clustered Raft COMMIT carries two copies of the 6 MiB payload and must be rejected at prepare"
        );

        let four_mib = "b".repeat(4 * 1024 * 1024);
        let fit_writes = vec![DistWrite {
            node_id: 2,
            key: "fit_k".into(),
            value: Some(four_mib),
            ttl: 0,
        }];
        let fit_keys = vec!["fit_k".to_string()];
        assert!(
            !commit_entry_exceeds_storage_limit(2, (1, 2), &fit_writes, &fit_keys, true).unwrap(),
            "clustered Raft COMMIT whose complete encoded entry fits MAX_VALUE_SIZE must still be accepted"
        );

        // Quotes double-escape inside the Raft Entry<TypeConfig> JSON string
        // (each `"` expands to `\\\"` across the nested JSON layers), so a 2 MiB
        // quote-heavy payload fits locally but overflows clustered Raft storage.
        let quote_payload = "\"".repeat(2 * 1024 * 1024);
        let quote_writes = vec![DistWrite {
            node_id: 2,
            key: "quote_k".into(),
            value: Some(quote_payload),
            ttl: 0,
        }];
        let quote_keys = vec!["quote_k".to_string()];
        assert!(
            !commit_entry_exceeds_storage_limit(2, (1, 3), &quote_writes, &quote_keys, false)
                .unwrap(),
            "single-node commit fits a 2 MiB quote-heavy value"
        );
        assert!(
            commit_entry_exceeds_storage_limit(2, (1, 3), &quote_writes, &quote_keys, true)
                .unwrap(),
            "clustered Raft COMMIT must account for nested JSON escaping expansion"
        );
    }

    #[test]
    fn prepare_rejects_writes_whose_commit_batch_would_exceed_max_ops_in_local_mode() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());

        // MAX_OPS - 1 writes fits in the user batch, but commit() appends 2
        // participant log records (MAX_OPS + 1 total) and would fail after
        // voting COMMIT unless prepare rejects it up front.
        let overflow_writes: Vec<DistWrite> = (0..(WriteBatch::MAX_OPS - 1))
            .map(|i| DistWrite {
                node_id: 2,
                key: format!("k_{i}"),
                value: Some("v".into()),
                ttl: 0,
            })
            .collect();
        let res = participant.prepare((1, 401), &overflow_writes);
        assert!(
            matches!(res.vote, Vote::Abort(_)),
            "prepare must abort when commit_batch (writes + 2 participant records) exceeds MAX_OPS"
        );

        let fitting_writes: Vec<DistWrite> = (0..(WriteBatch::MAX_OPS - 2))
            .map(|i| DistWrite {
                node_id: 2,
                key: format!("f_{i}"),
                value: Some("v".into()),
                ttl: 0,
            })
            .collect();
        let ok_res = participant.prepare((1, 402), &fitting_writes);
        assert_eq!(ok_res.vote, Vote::Commit);
        participant
            .commit((1, 402))
            .expect("MAX_OPS - 2 writes + 2 participant records must commit cleanly");
    }

    #[test]
    fn raft_apply_rejects_non_owner_writes_and_legacy_sets_against_prepared_2pc_key() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let tid = (1, 501);
        let res = participant.prepare(
            tid,
            &[DistWrite {
                node_id: 2,
                key: "reserved_k".into(),
                value: Some("committed_v".into()),
                ttl: 0,
            }],
        );
        assert_eq!(res.vote, Vote::Commit);

        let mut rogue_batch = WriteBatch::new();
        rogue_batch.set("reserved_k", "rogue_v".into()).unwrap();
        let rogue_cmd = crate::raft_command::RaftCommand::from_batch(&rogue_batch).unwrap();

        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let responses = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[
                    openraft::Entry {
                        log_id: openraft::LogId::new(leader, 1),
                        payload: openraft::EntryPayload::Normal(rogue_cmd.encode()),
                    },
                    openraft::Entry {
                        log_id: openraft::LogId::new(leader, 2),
                        payload: openraft::EntryPayload::Normal(
                            "SET reserved_k rogue_legacy".into(),
                        ),
                    },
                ],
            ))
            .unwrap();
        assert_eq!(
            responses,
            vec!["ERR", "ERR"],
            "Raft state machine apply must reject non-owner structured and legacy writes to a PREPARED key"
        );
        assert_eq!(db.find("reserved_k", db.get_seq()).unwrap(), None);

        participant
            .commit(tid)
            .expect("owner 2PC commit must still succeed");
        assert_eq!(
            db.find("reserved_k", db.get_seq()).unwrap(),
            Some("committed_v".into())
        );

        // Node-local tentative reservations block pre-proposal admission checks,
        // but Raft state-machine apply MUST ignore them so leader and followers
        // deterministically apply already-committed entries.
        db.ssi_history
            .reserve_prepared_keys(2, (1, 502), &["tentative_k".to_string()])
            .unwrap();
        let mut local_plain = WriteBatch::new();
        local_plain
            .set("tentative_k", "blocked_locally".into())
            .unwrap();
        assert!(
            db.commit_batch(&local_plain).is_err(),
            "local admission must block tentative prepared key"
        );
        let committed_cmd = crate::raft_command::RaftCommand::from_batch(&local_plain).unwrap();
        let apply_res = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[openraft::Entry {
                    log_id: openraft::LogId::new(leader, 3),
                    payload: openraft::EntryPayload::Normal(committed_cmd.encode()),
                }],
            ))
            .unwrap();
        assert!(
            apply_res[0].parse::<u64>().is_ok(),
            "Raft apply must deterministically apply committed entries despite node-local tentative reservations"
        );
        assert_eq!(
            db.find("tentative_k", db.get_seq()).unwrap(),
            Some("blocked_locally".into())
        );
        db.ssi_history
            .release_prepared_keys(2, (1, 502), &["tentative_k".to_string()]);
    }

    #[test]
    fn participant_recover_does_not_reinstall_aborted_durable_owner() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(2, db.clone());
        let tid = (1, 601);
        let writes = vec![DistWrite {
            node_id: 2,
            key: "recover_race_k".into(),
            value: Some("v".into()),
            ttl: 0,
        }];
        assert_eq!(participant.prepare(tid, &writes).vote, Vote::Commit);

        // Apply ABORTED directly through Raft state machine (releasing prepared.durable).
        let abort_entry = ParticipantLogEntry {
            txn_id: tid,
            node_id: 2,
            state: "ABORTED".into(),
            writes,
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut abort_batch = WriteBatch::new();
        abort_batch
            .set(
                &participant_prepare_key(2, tid),
                serde_json::to_string(&abort_entry).unwrap(),
            )
            .unwrap();
        let cmd = crate::raft_command::RaftCommand::from_batch(&abort_batch).unwrap();
        let mut raft_storage = crate::raft_storage::OmniRaftStorage::new(db.clone());
        let leader = openraft::CommittedLeaderId::new(1, 1);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let resp = rt
            .block_on(openraft::RaftStorage::apply_to_state_machine(
                &mut raft_storage,
                &[openraft::Entry {
                    log_id: openraft::LogId::new(leader, 1),
                    payload: openraft::EntryPayload::Normal(cmd.encode()),
                }],
            ))
            .unwrap();
        assert!(resp[0].parse::<u64>().is_ok());

        // Calling participant.recover() must rebuild local cache to 0 and must NOT
        // reinstate the aborted owner in prepared.durable.
        assert_eq!(participant.recover().unwrap(), 0);
        assert_eq!(
            db.ssi_history.durable_prepared_owner("recover_race_k"),
            None
        );
        let mut plain = WriteBatch::new();
        plain.set("recover_race_k", "post_abort".into()).unwrap();
        assert!(db.commit_batch(&plain).is_ok());
    }

    #[test]
    fn local_2pc_commit_ssi_visibility_rejects_concurrent_rw_conflict() {
        let (db, _dir) = test_db();
        let mut seed = WriteBatch::new();
        seed.set("k_read", "v0".into()).unwrap();
        seed.set("j_write", "v0".into()).unwrap();
        db.commit_batch(&seed).unwrap();

        let participant = TwoPhaseParticipant::new(1, db.clone());
        let tm = crate::transaction::TransactionManager::new(db.clone());

        // Start an SSI transaction that reads `k_read` and buffers a write to `j_write`.
        let mut ssi_txn = tm.begin();
        assert_eq!(tm.get(&mut ssi_txn, "k_read").unwrap(), Some("v0".into()));
        tm.set(&mut ssi_txn, "j_write", "from_ssi".into()).unwrap();

        // Prepare and commit a local 2PC write to `k_read`. Because commit_2pc_batch_with_ssi
        // holds the committed-history guard across publication and history insertion,
        // `ssi_txn` must observe the RW anti-dependency and abort.
        let tid = (1, 701);
        let writes = vec![DistWrite {
            node_id: 1,
            key: "k_read".into(),
            value: Some("from_2pc".into()),
            ttl: 0,
        }];
        assert_eq!(participant.prepare(tid, &writes).vote, Vote::Commit);
        participant.commit(tid).unwrap();

        let err = tm
            .commit(&mut ssi_txn)
            .expect_err("SSI txn reading k_read must abort after local 2PC commit wrote k_read");
        assert!(
            err.to_string().contains("SSI CONFLICT (RW)"),
            "expected RW conflict, got: {err}"
        );
    }

    #[test]
    fn coordinator_recovery_driver_dispatches_missed_abort_commit_and_presumed_abort() {
        let (coord_db, _cdir) = test_db();
        let (p1_db, _p1dir) = test_db();
        let (p2_db, _p2dir) = test_db();
        let coord = TwoPhaseCoordinator::new(1, coord_db.clone(), 5_000);
        let p1 = TwoPhaseParticipant::new(10, p1_db.clone());
        let p2 = TwoPhaseParticipant::new(20, p2_db.clone());

        // Case 1: Missed ABORT — p1 voted Commit (holding reservation on "blocked_k"),
        // p2 voted Abort, coordinator logged ABORT and crashed before notifying p1.
        let abort_txn = coord.begin().unwrap();
        coord
            .add_write(
                abort_txn,
                10,
                "blocked_k".into(),
                Some("never_committed".into()),
                0,
            )
            .unwrap();
        coord
            .add_write(abort_txn, 20, "other_k".into(), Some("v".into()), 0)
            .unwrap();
        coord.prepare(abort_txn).unwrap();
        let p1_vote = p1.prepare(
            abort_txn,
            &coord.get_participant_writes(abort_txn, 10).unwrap(),
        );
        assert_eq!(p1_vote.vote, Vote::Commit);
        assert_eq!(
            coord.receive_vote(abort_txn, p1_vote).unwrap(),
            DistTxnState::WaitingForVotes
        );
        assert!(
            coord
                .receive_vote(
                    abort_txn,
                    PrepareResult {
                        node_id: 20,
                        txn_id: abort_txn,
                        vote: Vote::Abort("simulated conflict".into()),
                        prepare_seq: 0,
                    },
                )
                .is_err()
        );

        // Plain write on p1 is blocked while p1 holds its missed-ABORT reservation.
        let mut blocked_write = WriteBatch::new();
        blocked_write.set("blocked_k", "plain".into()).unwrap();
        assert!(
            p1_db.commit_batch(&blocked_write).is_err(),
            "participant holding missed-ABORT PREPARED record must still block plain writes"
        );

        // First recovery attempt fails to reach node 10 -> COMPLETE must NOT be written.
        let restarted = TwoPhaseCoordinator::new(1, coord_db.clone(), 5_000);
        let partial = restarted
            .recover_with(|node_id, txn_id, decision| {
                if node_id == 10 {
                    return Err(OmniError::IoError("participant 10 unreachable".into()));
                }
                assert_eq!(decision, "ABORT");
                p2.abort(txn_id)
            })
            .unwrap();
        assert_eq!(partial.completed.len(), 0);
        assert_eq!(partial.pending.len(), 1);
        assert_eq!(partial.pending[0].txn_id, abort_txn);
        assert_eq!(restarted.recover().unwrap().len(), 1);
        assert!(p1_db.commit_batch(&blocked_write).is_err());

        // Case 2: Missed COMMIT — prepared, coordinator logged COMMIT and crashed.
        let commit_txn = restarted.begin().unwrap();
        restarted
            .add_write(
                commit_txn,
                10,
                "commit_recovery_k".into(),
                Some("committed_via_recovery".into()),
                0,
            )
            .unwrap();
        restarted.prepare(commit_txn).unwrap();
        let commit_vote = p1.prepare(
            commit_txn,
            &restarted.get_participant_writes(commit_txn, 10).unwrap(),
        );
        assert_eq!(commit_vote.vote, Vote::Commit);
        assert_eq!(
            restarted.receive_vote(commit_txn, commit_vote).unwrap(),
            DistTxnState::Committing
        );

        // Case 3: Presumed abort — coordinator crashed after logging PREPARE only.
        let prepare_only_txn = (1, 999);
        let p1_pa_vote = p1.prepare(
            prepare_only_txn,
            &[DistWrite {
                node_id: 10,
                key: "presumed_abort_k".into(),
                value: Some("never".into()),
                ttl: 0,
            }],
        );
        assert_eq!(p1_pa_vote.vote, Vote::Commit);
        restarted
            .log_state(prepare_only_txn, "PREPARE", &[10])
            .unwrap();

        // Full recovery dispatches all three decisions and writes COMPLETE for each.
        let report = restarted.recover_participants(&[&p1, &p2]).unwrap();
        assert_eq!(report.pending.len(), 0);
        assert_eq!(report.completed.len(), 3);
        assert_eq!(restarted.recover().unwrap().len(), 0);

        // Missed ABORT and presumed-abort reservations are cleared; missed COMMIT landed.
        p1_db
            .commit_batch(&blocked_write)
            .expect("plain write to blocked_k must succeed once recovery delivered ABORT");
        let mut pa_plain = WriteBatch::new();
        pa_plain.set("presumed_abort_k", "freed".into()).unwrap();
        p1_db.commit_batch(&pa_plain).expect(
            "plain write to presumed_abort_k must succeed once presumed-abort delivered ABORT",
        );
        assert_eq!(
            p1_db.find("commit_recovery_k", p1_db.get_seq()).unwrap(),
            Some("committed_via_recovery".into())
        );
    }

    #[test]
    fn recover_with_skips_in_flight_prepare_on_live_coordinator() {
        let (coord_db, _coord_dir) = test_db();
        let (p1_db, _p1_dir) = test_db();
        let coord = TwoPhaseCoordinator::new(1, coord_db, 5_000);
        let p1 = TwoPhaseParticipant::new(10, p1_db.clone());

        // Start a live transaction in WaitingForVotes (logged PREPARE).
        let live_txn = coord.begin().unwrap();
        coord
            .add_write(live_txn, 10, "live_key".into(), Some("live_val".into()), 0)
            .unwrap();
        coord.prepare(live_txn).unwrap();
        let vote = p1.prepare(
            live_txn,
            &coord.get_participant_writes(live_txn, 10).unwrap(),
        );
        assert_eq!(vote.vote, Vote::Commit);

        // Running recover_with on the live coordinator must NOT abort live_txn.
        let report = coord.recover_participants(&[&p1]).unwrap();
        assert_eq!(report.completed.len(), 0);
        assert_eq!(report.pending.len(), 0);
        assert_eq!(
            coord.get_state(live_txn),
            Some(DistTxnState::WaitingForVotes)
        );

        // The live transaction can still collect its vote and commit cleanly.
        assert_eq!(
            coord.receive_vote(live_txn, vote).unwrap(),
            DistTxnState::Committing
        );
        p1.commit(live_txn).unwrap();
        coord.finalize_commit(live_txn).unwrap();
        assert_eq!(
            p1_db.find("live_key", p1_db.get_seq()).unwrap(),
            Some("live_val".into())
        );
    }

    #[test]
    fn second_coordinator_recover_with_respects_live_owner_and_aborts_after_drop() {
        let (coord_db, _coord_dir) = test_db();
        let (p1_db, _p1_dir) = test_db();
        let primary_coord = TwoPhaseCoordinator::new(1, coord_db.clone(), 5_000);
        let recovery_coord = TwoPhaseCoordinator::new(1, coord_db, 5_000);
        let p1 = TwoPhaseParticipant::new(10, p1_db.clone());

        let txn_a = primary_coord.begin().unwrap();
        assert!(
            !primary_coord.has_live_in_flight(txn_a),
            "begin() must not mark live-in-flight before PREPARE is durable"
        );
        primary_coord
            .add_write(txn_a, 10, "shared_live_k".into(), Some("v1".into()), 0)
            .unwrap();
        primary_coord.prepare(txn_a).unwrap();
        assert!(primary_coord.has_live_in_flight(txn_a));
        let vote = p1.prepare(
            txn_a,
            &primary_coord.get_participant_writes(txn_a, 10).unwrap(),
        );
        assert_eq!(vote.vote, Vote::Commit);

        // A second coordinator handle sharing the same DB must NOT abort txn_a
        // while primary_coord is still alive and collecting votes.
        let while_alive = recovery_coord.recover_participants(&[&p1]).unwrap();
        assert_eq!(while_alive.completed.len(), 0);
        assert_eq!(while_alive.pending.len(), 0);

        // Dropping primary_coord releases live ownership (simulating coordinator crash);
        // recovery_coord can now presumed-abort the abandoned PREPARE cleanly.
        drop(primary_coord);
        let after_drop = recovery_coord.recover_participants(&[&p1]).unwrap();
        assert_eq!(after_drop.completed, vec![(txn_a, "ABORT".to_string())]);
        assert_eq!(after_drop.pending.len(), 0);

        let mut plain = WriteBatch::new();
        plain.set("shared_live_k", "after_abort".into()).unwrap();
        p1_db
            .commit_batch(&plain)
            .expect("abandoned reservation must be released after presumed abort");
    }

    #[test]
    fn unvalidated_prepared_record_cannot_vote_commit_on_retry_and_aborts_on_recovery() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(10, db.clone());
        let txn_id = (1, 777);
        let writes = vec![DistWrite {
            node_id: 10,
            key: "unvalidated_k".into(),
            value: Some("stale".into()),
            ttl: 0,
        }];
        let unvalidated_entry = ParticipantLogEntry {
            txn_id,
            node_id: 10,
            state: "PREPARED".into(),
            writes: writes.clone(),
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: true,
            validated_from_unvalidated: false,
        };
        let mut seed = WriteBatch::new();
        seed.set(
            &participant_prepare_key(10, txn_id),
            serde_json::to_string(&unvalidated_entry).unwrap(),
        )
        .unwrap();
        db.commit_2pc_batch(&seed).unwrap();

        // Key is reserved while the indeterminate record sits unvalidated.
        let mut blocked = WriteBatch::new();
        blocked.set("unvalidated_k", "plain".into()).unwrap();
        assert!(db.commit_batch(&blocked).is_err());

        // Retrying prepare_with_snapshot must reconcile the unvalidated record
        // to ABORTED and vote Abort rather than turning it into Vote::Commit.
        let retry = participant.prepare_with_snapshot(txn_id, &writes, db.get_seq());
        assert!(
            matches!(retry.vote, Vote::Abort(_)),
            "unvalidated PREPARED record must never vote Commit on retry, got {:?}",
            retry.vote
        );
        assert!(
            participant.commit(txn_id).is_err(),
            "reconciled unvalidated record must reject commit"
        );
        db.commit_batch(&blocked)
            .expect("key reservation must be freed once recovery aborts unvalidated record");
    }

    #[test]
    fn recover_with_skips_gc_removed_prepare_without_writing_spurious_abort() {
        let (coord_db, _coord_dir) = test_db();
        let (p1_db, _p1_dir) = test_db();
        let primary = TwoPhaseCoordinator::new(1, coord_db.clone(), 5_000);
        let peer = TwoPhaseCoordinator::new(1, coord_db.clone(), 5_000);
        let p1 = TwoPhaseParticipant::new(10, p1_db);

        let txn_id = primary.begin().unwrap();
        primary
            .add_write(txn_id, 10, "gc_race_k".into(), Some("v".into()), 0)
            .unwrap();
        primary.prepare(txn_id).unwrap();

        // Hold `decision_lock(txn_id)` while a background recovery runs its
        // initial `recover()` scan and signals right after selecting `txn_id`
        // (before attempting to acquire `decision_lock`).
        let lock = peer.decision_lock(txn_id).unwrap();
        let guard = lock.lock().unwrap();
        let (selected_tx, selected_rx) = std::sync::mpsc::channel();

        let peer_db = coord_db.clone();
        let handle = std::thread::spawn(move || {
            let recovery = TwoPhaseCoordinator::new(1, peer_db, 5_000);
            recovery
                .recover_with_before_lock_hook(
                    |participant, dispatched_txn, decision| {
                        panic!(
                            "recover_with must not dispatch a decision for GC'd txn (participant={participant}, txn={dispatched_txn:?}, decision={decision})"
                        )
                    },
                    |selected| {
                        let _ = selected_tx.send(selected);
                    },
                )
                .unwrap()
        });
        let selected = selected_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("recovery must select txn_id during initial scan");
        assert_eq!(selected, txn_id);

        // Simulate primary committing, finalizing, clearing live owner, and GC
        // removing all coordinator log entries for `txn_id` before releasing lock.
        let vote = p1.prepare(txn_id, &primary.get_participant_writes(txn_id, 10).unwrap());
        assert_eq!(vote.vote, Vote::Commit);
        p1.commit(txn_id).unwrap();
        primary.unmark_live_in_flight(txn_id);
        let mut gc = WriteBatch::new();
        gc.delete(&format!("__2PC_LOG__/{}_{}/PREPARE", txn_id.0, txn_id.1))
            .unwrap();
        coord_db.commit_2pc_batch(&gc).unwrap();
        drop(guard);

        let report = handle.join().unwrap();
        assert_eq!(report.completed.len(), 0);
        assert_eq!(report.pending.len(), 0);
        assert_eq!(
            coord_db
                .find(
                    &format!("__2PC_LOG__/{}_{}/ABORT", txn_id.0, txn_id.1),
                    coord_db.get_seq()
                )
                .unwrap(),
            None,
            "recover_with must not write spurious ABORT after PREPARE was finalized and GC'd"
        );
    }

    #[test]
    fn collect_prepared_reservations_rejects_malformed_authoritative_records_and_conflicting_owners()
     {
        // Case 1: legacy marker skipped, repeated keys for same owner valid,
        // conflicting owners for the same key rejected.
        let (db, _dir) = test_db();
        let t1 = (1, 10);
        let t2 = (1, 11);
        let entry1 = ParticipantLogEntry {
            txn_id: t1,
            node_id: 10,
            state: "PREPARED".into(),
            writes: vec![
                DistWrite {
                    node_id: 10,
                    key: "shared_k".into(),
                    value: Some("v1".into()),
                    ttl: 0,
                },
                DistWrite {
                    node_id: 10,
                    key: "shared_k".into(),
                    value: Some("v1b".into()),
                    ttl: 0,
                },
            ],
            prepare_seq: 1,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut seed = WriteBatch::new();
        seed.set(&legacy_participant_prepare_key(t1), "PREPARED:10".into())
            .unwrap();
        seed.set(
            &participant_prepare_key(10, t1),
            serde_json::to_string(&entry1).unwrap(),
        )
        .unwrap();
        db.commit_batch_local(&seed).unwrap();
        let reserved = collect_prepared_reservations(&db).unwrap();
        assert_eq!(reserved.get("shared_k"), Some(&(10, t1)));

        // Insert a second valid PREPARED record reserving the same key for t2.
        let entry2 = ParticipantLogEntry {
            txn_id: t2,
            node_id: 10,
            state: "PREPARED".into(),
            writes: vec![DistWrite {
                node_id: 10,
                key: "shared_k".into(),
                value: Some("v2".into()),
                ttl: 0,
            }],
            prepare_seq: 2,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut conflict = WriteBatch::new();
        conflict
            .set(
                &participant_prepare_key(10, t2),
                serde_json::to_string(&entry2).unwrap(),
            )
            .unwrap();
        db.commit_batch_local(&conflict).unwrap();
        let conflict_err = collect_prepared_reservations(&db)
            .expect_err("conflicting owners in prepared reservations must fail");
        assert!(
            conflict_err
                .to_string()
                .contains("conflicting 2PC prepared")
        );

        // Case 2: malformed JSON on an authoritative key must fail closed.
        let (db2, _dir2) = test_db();
        let mut corrupt = WriteBatch::new();
        corrupt
            .set(&participant_prepare_key(10, t1), "{not-json".into())
            .unwrap();
        db2.commit_batch_local(&corrupt).unwrap();
        let corrupt_err = collect_prepared_reservations(&db2)
            .expect_err("malformed authoritative 2PC record must fail closed");
        assert!(
            corrupt_err
                .to_string()
                .contains("malformed authoritative 2PC participant record")
        );
    }

    #[test]
    fn collect_prepared_reservations_rejects_non_canonical_high_unicode_and_invalid_state_keys() {
        let valid_entry = ParticipantLogEntry {
            txn_id: (1, 1),
            node_id: 10,
            state: "PREPARED".into(),
            writes: vec![DistWrite {
                node_id: 10,
                key: "k1".into(),
                value: Some("v".into()),
                ttl: 0,
            }],
            prepare_seq: 1,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let valid_json = serde_json::to_string(&valid_entry).unwrap();

        for (bad_key, bad_val, expected_substr) in [
            (
                "__2PC_PREPARE__/010/1_1",
                valid_json.clone(),
                "malformed authoritative 2PC participant key",
            ),
            (
                "__2PC_PREPARE__/\u{0080}/1_1",
                valid_json.clone(),
                "malformed authoritative 2PC participant key",
            ),
            (
                "__2PC_PREPARE__/corrupt",
                "PREPARED:10".to_string(),
                "malformed 2PC participant key",
            ),
            (
                "__2PC_PREPARE__/10/1_2",
                valid_json,
                "mismatched authoritative 2PC participant identity",
            ),
            (
                "__2PC_PREPARE__/10/1_1",
                serde_json::to_string(&ParticipantLogEntry {
                    state: "BOGUS".into(),
                    ..valid_entry
                })
                .unwrap(),
                "invalid 2PC participant state",
            ),
        ] {
            let (db, _dir) = test_db();
            let mut seed = WriteBatch::new();
            seed.set(bad_key, bad_val).unwrap();
            db.commit_batch_local(&seed).unwrap();
            let err = collect_prepared_reservations(&db)
                .expect_err(&format!("expected failure for key '{bad_key}'"));
            assert!(
                err.to_string().contains(expected_substr),
                "for key '{bad_key}' expected '{expected_substr}', got: {err}"
            );
        }
    }

    #[test]
    fn participant_rejects_writes_targeting_different_node_across_prepare_open_and_commit() {
        // 1. Prepare request with a DistWrite addressed to node 11 on participant 10 must abort.
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
        let participant = TwoPhaseParticipant::new(10, db.clone());
        let bad_writes = vec![DistWrite {
            node_id: 11,
            key: "customer:42".into(),
            value: Some("wrong_shard".into()),
            ttl: 0,
        }];
        let res = participant.prepare((1, 1), &bad_writes);
        assert!(
            matches!(&res.vote, Vote::Abort(reason) if reason.contains("targets participant node 11 instead of node 10")),
            "wrong-target prepare must abort, got: {:?}",
            res.vote
        );
        assert!(
            db.find_latest_internal(&participant_prepare_key(10, (1, 1)))
                .unwrap()
                .is_none(),
            "rejected wrong-target prepare must not persist a prepared record"
        );

        // 2. A persisted mismatched record must be rejected by collect_prepared_reservations,
        //    participant commit_outcome (without writing the key), AND OmniKV::open.
        let persisted_bad = ParticipantLogEntry {
            txn_id: (1, 2),
            node_id: 10,
            state: "PREPARED".into(),
            writes: bad_writes,
            prepare_seq: 1,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: false,
        };
        let mut seed = WriteBatch::new();
        seed.set(
            &participant_prepare_key(10, (1, 2)),
            serde_json::to_string(&persisted_bad).unwrap(),
        )
        .unwrap();
        db.commit_batch_local(&seed).unwrap();

        let collect_err = collect_prepared_reservations(&db)
            .expect_err("collect_prepared_reservations must reject mismatched write.node_id");
        assert!(
            collect_err
                .to_string()
                .contains("targets participant node 11 instead of node 10")
        );

        let commit_err = participant
            .commit_outcome((1, 2))
            .expect_err("commit_outcome must refuse to apply a write targeting another node");
        assert!(
            commit_err
                .to_string()
                .contains("targets participant node 11 instead of node 10")
        );
        assert_eq!(
            db.find_latest_internal("customer:42").unwrap(),
            None,
            "wrong-node write must never be applied locally"
        );

        drop(participant);
        drop(db);
        let reopen_res = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap());
        assert!(
            reopen_res.is_err(),
            "OmniKV::open must fail closed when a persisted 2PC record targets another participant"
        );
    }

    #[test]
    fn coordinator_cannot_abort_after_peer_completes_and_gc_runs() {
        let (db, _dir) = test_db();
        let participant = TwoPhaseParticipant::new(10, db.clone());
        let coord_a = TwoPhaseCoordinator::new(1, db.clone(), 0);
        let coord_b = TwoPhaseCoordinator::new(1, db.clone(), 0);

        // 1. Coordinator A prepares, collects COMMIT vote, and enters Committing.
        let txn_id = coord_a.begin().unwrap();
        coord_a
            .add_write(txn_id, 10, "acct:1".into(), Some("100".into()), 0)
            .unwrap();
        let parts = coord_a.prepare(txn_id).unwrap();
        assert_eq!(parts, vec![10]);
        let writes = coord_a.get_participant_writes(txn_id, 10).unwrap();
        let vote = participant.prepare(txn_id, &writes);
        assert_eq!(vote.vote, Vote::Commit);
        assert_eq!(
            coord_a.receive_vote(txn_id, vote).unwrap(),
            DistTxnState::Committing
        );

        // 2. Peer Coordinator B delivers COMMIT and writes COMPLETE; A retains its entry.
        participant.commit_outcome(txn_id).unwrap();
        coord_b.finalize_commit(txn_id).unwrap();
        assert_eq!(
            db.find_latest_internal("acct:1").unwrap(),
            Some("100".into())
        );

        // Backdate COMPLETE so max_age_secs=0 considers it old enough to GC.
        let complete_key = format!("__2PC_LOG__/{}_{}/COMPLETE", txn_id.0, txn_id.1);
        let mut entry: TwoPhaseLogEntry =
            serde_json::from_str(&db.find_latest_internal(&complete_key).unwrap().unwrap())
                .unwrap();
        entry.timestamp = entry.timestamp.saturating_sub(120);
        let mut backdate = WriteBatch::new();
        backdate
            .set(&complete_key, serde_json::to_string(&entry).unwrap())
            .unwrap();
        db.commit_2pc_batch(&backdate).unwrap();

        // GC MUST retain durable decision logs while Coordinator A still holds `txn_id`.
        assert_eq!(coord_b.gc_completed_logs(0).unwrap(), 0);
        assert_eq!(
            coord_a.check_timeouts().len(),
            0,
            "Committing txn must never be selected by check_timeouts"
        );
        assert!(
            coord_a.abort(txn_id).is_err(),
            "stale coordinator must not abort after peer COMMIT/COMPLETE"
        );
        let abort_key = format!("__2PC_LOG__/{}_{}/ABORT", txn_id.0, txn_id.1);
        assert_eq!(db.find_latest_internal(&abort_key).unwrap(), None);

        // Once Coordinator A has reconciled/dropped its stale entry, GC can purge.
        assert!(coord_b.gc_completed_logs(0).unwrap() >= 3);
    }

    #[test]
    fn coordinator_rejects_abort_when_complete_exists_or_logs_were_gced_but_allows_abandoned_prepare()
     {
        let (db, _dir) = test_db();
        let coord = TwoPhaseCoordinator::new(1, db.clone(), 0);

        // Case A: Transaction in Committing whose durable COMMIT/COMPLETE were
        // externally purged must STILL never write ABORT or time out.
        let txn_gc = coord.begin().unwrap();
        coord
            .add_write(txn_gc, 10, "k_gc".into(), Some("v".into()), 0)
            .unwrap();
        coord.prepare(txn_gc).unwrap();
        coord
            .receive_vote(
                txn_gc,
                PrepareResult {
                    txn_id: txn_gc,
                    node_id: 10,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                },
            )
            .unwrap();
        let mut purge = WriteBatch::new();
        for suffix in ["PREPARE", "COMMIT", "COMPLETE"] {
            purge
                .delete(&format!("__2PC_LOG__/{}_{}/{suffix}", txn_gc.0, txn_gc.1))
                .unwrap();
        }
        db.commit_2pc_batch(&purge).unwrap();
        assert_eq!(coord.check_timeouts().len(), 0);
        assert!(coord.abort(txn_gc).is_err());
        assert_eq!(
            db.find_latest_internal(&format!("__2PC_LOG__/{}_{}/ABORT", txn_gc.0, txn_gc.1))
                .unwrap(),
            None
        );

        // Case B: Transaction in WaitingForVotes where COMPLETE already landed
        // must treat COMPLETE as terminal and never write ABORT.
        let txn_done = coord.begin().unwrap();
        coord
            .add_write(txn_done, 10, "k_done".into(), Some("v".into()), 0)
            .unwrap();
        coord.prepare(txn_done).unwrap();
        coord.log_state(txn_done, "COMPLETE", &[10]).unwrap();
        assert_eq!(coord.check_timeouts().len(), 0);
        assert!(coord.abort(txn_done).is_err());
        assert_eq!(
            db.find_latest_internal(&format!("__2PC_LOG__/{}_{}/ABORT", txn_done.0, txn_done.1))
                .unwrap(),
            None
        );

        // Case C: Genuinely abandoned PREPARE with no decision must remain
        // eligible for timeout selection and presumed abort.
        let txn_abandoned = coord.begin().unwrap();
        coord
            .add_write(txn_abandoned, 10, "k_ab".into(), Some("v".into()), 0)
            .unwrap();
        coord.prepare(txn_abandoned).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_eq!(coord.check_timeouts(), vec![txn_abandoned]);
        assert_eq!(coord.abort(txn_abandoned).unwrap(), vec![10]);
        assert!(
            db.find_latest_internal(&format!(
                "__2PC_LOG__/{}_{}/ABORT",
                txn_abandoned.0, txn_abandoned.1
            ))
            .unwrap()
            .is_some()
        );
    }

    #[test]
    fn prepared_validation_rejects_snapshot_imported_unvalidated_and_stale_floor() {
        let dir = tempfile::TempDir::new().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().unwrap(),
            dir.path().join("wal.bin").to_str().unwrap(),
        )
        .unwrap();

        let txn_id: GlobalTxnId = (7, 42);
        let key = participant_prepare_key(1, txn_id);
        let write = DistWrite {
            node_id: 1,
            key: "acct:1".into(),
            value: Some("100".into()),
            ttl: 0,
        };
        let unval_entry = ParticipantLogEntry {
            txn_id,
            node_id: 1,
            state: "PREPARED".into(),
            writes: vec![write.clone()],
            prepare_seq: 0,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: true,
            validated_from_unvalidated: false,
        };
        let unval_json = serde_json::to_string(&unval_entry).unwrap();

        // 1. Snapshot import must sanitize `unvalidated: true` PREPARED records
        // by marking `snapshot_imported: true`.
        let sanitized = sanitize_2pc_entry_for_snapshot_install(&key, &unval_json)
            .expect("unvalidated PREPARED must be sanitized on snapshot install");
        let sanitized_entry: ParticipantLogEntry = serde_json::from_str(&sanitized).unwrap();
        assert!(sanitized_entry.snapshot_imported);
        assert!(sanitized_entry.unvalidated);

        // 2. Validating a missing unvalidated record (`validated_from_unvalidated: true`)
        // must be rejected deterministically.
        let validate_entry = ParticipantLogEntry {
            txn_id,
            node_id: 1,
            state: "PREPARED".into(),
            writes: vec![write],
            prepare_seq: 10,
            commit_seq: None,
            snapshot_imported: false,
            unvalidated: false,
            validated_from_unvalidated: true,
        };
        let mut validate_batch = WriteBatch::new();
        validate_batch
            .set(&key, serde_json::to_string(&validate_entry).unwrap())
            .unwrap();
        assert!(
            validate_2pc_decision_writes(&db, None, &validate_batch).is_err(),
            "validated_from_unvalidated must fail when prior unvalidated record is absent"
        );

        // 3. Validating a snapshot-imported unvalidated record must fail closed.
        let mut imported_batch = WriteBatch::new();
        imported_batch.set(&key, sanitized).unwrap();
        db.commit_2pc_batch(&imported_batch).unwrap();
        assert!(
            validate_2pc_decision_writes(&db, None, &validate_batch).is_err(),
            "snapshot-imported unvalidated PREPARED must never transition to validated"
        );

        // 4. A live non-snapshot-imported unvalidated record transitions cleanly.
        let live_txn: GlobalTxnId = (7, 43);
        let live_key = participant_prepare_key(1, live_txn);
        let mut live_unval = unval_entry;
        live_unval.txn_id = live_txn;
        live_unval.writes[0].key = "acct:2".into();
        let mut live_seed = WriteBatch::new();
        live_seed
            .set(&live_key, serde_json::to_string(&live_unval).unwrap())
            .unwrap();
        db.commit_2pc_batch(&live_seed).unwrap();
        let mut live_val = validate_entry;
        live_val.txn_id = live_txn;
        live_val.writes[0].key = "acct:2".into();
        let mut live_val_batch = WriteBatch::new();
        live_val_batch
            .set(&live_key, serde_json::to_string(&live_val).unwrap())
            .unwrap();
        validate_2pc_decision_writes(&db, None, &live_val_batch).unwrap();

        // 5. `check_2pc_prepare_conflicts` must reject `read_seq < read_seq_floor`.
        let mut raised = (**db.load_roots()).clone();
        raised.read_seq_floor = 50;
        db.roots.store(Arc::new(raised));
        let conflict = db
            .check_2pc_prepare_conflicts(49, &["acct:3".into()])
            .expect("stale read_seq below read_seq_floor must conflict");
        assert!(conflict.contains("read_seq_floor"), "conflict: {conflict}");
    }

    #[test]
    fn recover_with_rescan_fails_closed_when_commit_corrupts_before_decision_lock() {
        let (db, _dir) = test_db();
        let txn_id: GlobalTxnId = (1, 91);
        let prepare = TwoPhaseLogEntry {
            txn_id,
            state: "PREPARE".into(),
            participants: vec![10, 20],
            timestamp: 100,
        };
        let mut seed = WriteBatch::new();
        seed.set(
            &coordinator_log_key(txn_id, "PREPARE"),
            serde_json::to_string(&prepare).expect("serialize prepare"),
        )
        .expect("stage prepare");
        db.commit_2pc_batch(&seed).expect("commit prepare");

        let coord = TwoPhaseCoordinator::new(1, db.clone(), 5_000);
        let mut dispatched = Vec::new();
        let err = coord
            .recover_with_before_lock_hook(
                |pid, id, dec| {
                    dispatched.push((pid, id, dec.to_string()));
                    Ok(())
                },
                |id| {
                    if id == txn_id {
                        let mut corrupt = WriteBatch::new();
                        corrupt
                            .set(&coordinator_log_key(txn_id, "COMMIT"), "{corrupt".into())
                            .expect("stage corrupt commit");
                        db.commit_2pc_batch(&corrupt).expect("commit corrupt");
                    }
                },
            )
            .expect_err("rescan must fail closed on corrupt COMMIT before presumed abort");
        assert!(
            err.to_string()
                .contains("malformed authoritative 2PC coordinator log record"),
            "unexpected rescan error: {err}"
        );
        assert!(
            dispatched.is_empty(),
            "corrupt COMMIT during rescan must not dispatch any decision: {dispatched:?}"
        );
        assert_eq!(
            db.find_latest_internal(&coordinator_log_key(txn_id, "ABORT"))
                .expect("check abort log"),
            None,
            "corrupt COMMIT during rescan must never persist presumed ABORT"
        );
    }

    #[test]
    fn receive_vote_fails_closed_when_contradictory_commit_and_abort_exist() {
        let (db, _dir) = test_db();
        let coord = TwoPhaseCoordinator::new(1, db.clone(), 5_000);
        let txn_id = coord.begin().expect("begin");
        coord
            .add_write(txn_id, 10, "k:contra".into(), Some("v".into()), 0)
            .expect("add write");
        coord.prepare(txn_id).expect("prepare");

        // Bypass validate_2pc_decision_writes (simulating offline storage corruption
        // with both durable COMMIT and ABORT present).
        let mut corrupt = WriteBatch::new();
        corrupt
            .set(
                &coordinator_log_key(txn_id, "COMMIT"),
                serde_json::to_string(&TwoPhaseLogEntry {
                    txn_id,
                    state: "COMMIT".into(),
                    participants: vec![10],
                    timestamp: 100,
                })
                .expect("serialize commit"),
            )
            .expect("stage commit");
        corrupt
            .set(
                &coordinator_log_key(txn_id, "ABORT"),
                serde_json::to_string(&TwoPhaseLogEntry {
                    txn_id,
                    state: "ABORT".into(),
                    participants: vec![10],
                    timestamp: 101,
                })
                .expect("serialize abort"),
            )
            .expect("stage abort");
        db.commit_batch_local(&corrupt)
            .expect("inject contradictory logs");

        let err = coord
            .receive_vote(
                txn_id,
                PrepareResult {
                    node_id: 10,
                    txn_id,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                },
            )
            .expect_err("receive_vote must fail closed when both COMMIT and ABORT exist");
        assert!(
            err.to_string()
                .contains("contradictory durable 2PC coordinator decisions"),
            "unexpected receive_vote error: {err}"
        );
        let abort_err = coord
            .abort(txn_id)
            .expect_err("abort must fail closed when both COMMIT and ABORT exist");
        assert!(
            abort_err
                .to_string()
                .contains("contradictory durable 2PC coordinator decisions"),
            "unexpected abort error: {abort_err}"
        );
        assert_eq!(
            coord.get_state(txn_id),
            Some(DistTxnState::WaitingForVotes),
            "fail-closed contradictory check must not mutate txn state"
        );
    }

    #[test]
    fn live_coordinator_paths_fail_closed_on_corrupt_commit_and_decisionless_complete() {
        // 1. Corrupt durable COMMIT must fail closed across receive_vote,
        //    finalize_commit, finalize_abort, and abort without mutating state.
        let (db1, _d1) = test_db();
        let coord1 = TwoPhaseCoordinator::new(1, db1.clone(), 5_000);
        let t1 = coord1.begin().expect("begin t1");
        coord1
            .add_write(t1, 10, "k:live1".into(), Some("v".into()), 0)
            .expect("add write");
        coord1.prepare(t1).expect("prepare t1");
        let mut corrupt = WriteBatch::new();
        corrupt
            .set(&coordinator_log_key(t1, "COMMIT"), "{corrupt-commit".into())
            .expect("stage corrupt");
        db1.commit_batch_local(&corrupt).expect("inject corrupt");
        assert!(
            coord1
                .receive_vote(
                    t1,
                    PrepareResult {
                        node_id: 10,
                        txn_id: t1,
                        vote: Vote::Abort("conflict".into()),
                        prepare_seq: 0,
                    },
                )
                .is_err()
        );
        assert!(coord1.finalize_commit(t1).is_err());
        assert!(coord1.finalize_abort(t1).is_err());
        assert!(coord1.abort(t1).is_err());
        assert_eq!(coord1.get_state(t1), Some(DistTxnState::WaitingForVotes));

        // 2. Decisionless COMPLETE must fail closed in both receive_vote and finalize_commit.
        let (db2, _d2) = test_db();
        let coord2 = TwoPhaseCoordinator::new(1, db2.clone(), 5_000);
        let t2 = coord2.begin().expect("begin t2");
        coord2
            .add_write(t2, 10, "k:live2".into(), Some("v".into()), 0)
            .expect("add write");
        coord2.prepare(t2).expect("prepare t2");
        coord2
            .log_state(t2, "COMPLETE", &[10])
            .expect("log complete");
        let vote_err = coord2
            .receive_vote(
                t2,
                PrepareResult {
                    node_id: 10,
                    txn_id: t2,
                    vote: Vote::Abort("conflict".into()),
                    prepare_seq: 0,
                },
            )
            .expect_err("decisionless COMPLETE must fail closed in receive_vote");
        assert!(
            vote_err
                .to_string()
                .contains("COMPLETE without durable COMMIT or ABORT"),
            "unexpected receive_vote error: {vote_err}"
        );
        let finalize_err = coord2
            .finalize_commit(t2)
            .expect_err("decisionless COMPLETE must fail closed in finalize_commit");
        assert!(
            finalize_err
                .to_string()
                .contains("COMPLETE without durable COMMIT or ABORT"),
            "unexpected finalize_commit error: {finalize_err}"
        );
        assert_eq!(
            db2.find_latest_internal(&coordinator_log_key(t2, "COMMIT"))
                .expect("find commit"),
            None
        );
    }

    #[test]
    fn live_coordinator_purged_prepare_fails_closed_without_resurrection() {
        let (db3, _d3) = test_db();
        let coord3 = TwoPhaseCoordinator::new(1, db3.clone(), 5_000);
        for use_finalize in [false, true] {
            let tid = coord3.begin().expect("begin");
            coord3
                .add_write(tid, 10, "k:purge".into(), Some("v".into()), 0)
                .expect("add write");
            coord3.prepare(tid).expect("prepare");
            let mut purge = WriteBatch::new();
            purge
                .delete(&coordinator_log_key(tid, "PREPARE"))
                .expect("del prepare");
            db3.commit_batch_local(&purge).expect("purge prepare");
            let err = if use_finalize {
                coord3
                    .finalize_commit(tid)
                    .expect_err("finalize_commit must fail closed on purged PREPARE")
            } else {
                coord3
                    .receive_vote(
                        tid,
                        PrepareResult {
                            node_id: 10,
                            txn_id: tid,
                            vote: Vote::Commit,
                            prepare_seq: 1,
                        },
                    )
                    .expect_err("receive_vote must fail closed on purged PREPARE")
            };
            assert!(
                err.to_string().contains("garbage-collected"),
                "expected purged-PREPARE error (use_finalize={use_finalize}), got: {err}"
            );
            assert_eq!(
                coord3.get_state(tid),
                None,
                "stale handle must be evicted after purged-PREPARE rejection"
            );
            assert_eq!(
                db3.find_latest_internal(&coordinator_log_key(tid, "COMMIT"))
                    .expect("find commit"),
                None
            );
        }
    }

    #[test]
    fn participant_recover_and_prepare_fail_closed_on_noncanonical_and_mismatched_records() {
        let tid: GlobalTxnId = (1, 1);
        let mk = |entry_tid, state: &str, key: &str| {
            serde_json::to_string(&ParticipantLogEntry {
                txn_id: entry_tid,
                node_id: 10,
                state: state.into(),
                writes: vec![DistWrite {
                    node_id: 10,
                    key: key.into(),
                    value: Some("v".into()),
                    ttl: 0,
                }],
                prepare_seq: 1,
                commit_seq: None,
                snapshot_imported: false,
                unvalidated: false,
                validated_from_unvalidated: false,
            })
            .expect("serialize participant entry")
        };

        for (key, payload) in [
            ("__2PC_PREPARE__/10/1_1", mk((1, 99), "PREPARED", "p:b1")),
            ("__2PC_PREPARE__/10/1_1", mk(tid, "BOGUS", "p:b2")),
            ("__2PC_PREPARE__/10/\u{0080}", mk(tid, "PREPARED", "p:b3")),
        ] {
            let (db, _dir) = test_db();
            let mut seed = WriteBatch::new();
            seed.set(key, payload).expect("stage bad participant key");
            db.commit_batch_local(&seed)
                .expect("inject bad participant");

            let p = TwoPhaseParticipant::new(10, db);
            assert!(
                p.recover().is_err(),
                "participant recover() must fail closed for '{key}'"
            );
            let vote = p.prepare(
                tid,
                &[DistWrite {
                    node_id: 10,
                    key: "p:ok".into(),
                    value: Some("v".into()),
                    ttl: 0,
                }],
            );
            assert!(
                matches!(vote.vote, Vote::Abort(_)),
                "participant prepare() must vote Abort for invalid durable log '{key}': {:?}",
                vote.vote
            );
        }
    }

    #[test]
    fn begin_validates_coordinator_logs_even_if_corrupted_after_new() {
        let (db, _dir) = test_db();
        let coord = TwoPhaseCoordinator::new(1, db.clone(), 5_000);
        let prepare_json = serde_json::to_string(&TwoPhaseLogEntry {
            txn_id: (1, 1),
            state: "PREPARE".into(),
            participants: vec![10],
            timestamp: 1_700_000_001,
        })
        .expect("serialize prepare");
        let mut seed = WriteBatch::new();
        seed.set("__2PC_LOG__/NEXT_SEQ/1", "5".into())
            .expect("stage next_seq");
        seed.set("__2PC_LOG__/1_1x/PREPARE", prepare_json)
            .expect("stage malformed key");
        db.commit_batch_local(&seed)
            .expect("inject post-new corruption");

        let err = coord
            .begin()
            .expect_err("first begin() must fail closed on malformed coordinator log key");
        assert!(
            err.to_string()
                .contains("malformed authoritative 2PC coordinator log key"),
            "unexpected begin error: {err}"
        );
        assert_eq!(
            db.find_latest_internal("__2PC_LOG__/NEXT_SEQ/1")
                .expect("find next_seq"),
            Some("5".into()),
            "failed begin() must not advance NEXT_SEQ"
        );
    }
}
