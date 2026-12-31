//! The cluster write gateway — the single funnel every mutating client
//! request goes through in clustered mode.
//!
//! etcd's model, on openraft: a client write is serialized through ONE
//! in-flight proposal on the leader. Holding the flight lock across
//! propose → commit → local apply means the next write's validation (SSI
//! conflict checks, uniqueness, everything the single-node engine does)
//! always runs against fully-applied committed state — there is no
//! window where a proposal is accepted but not yet visible to the next
//! transaction's checks. The ack returned to the client therefore means
//! exactly what it means in single-node mode: the write is durable on a
//! quorum and applied locally. Followers can still be catching up.
//!
//! Followers do not accept client writes; the proposal error carries the
//! leader's identity so the client can reconnect there.

use crate::raft_command::RaftCommand;
use crate::raft_impl::OmniRaft;
#[cfg(feature = "raft-guarded-writes")]
use crate::raft_network::{GuardedCapability, GuardedProbe};
use std::sync::{Arc, Mutex, Weak};

#[path = "quorum_read.rs"]
pub mod quorum_read;

/// Result of a write restricted to one Raft log position.
#[cfg(feature = "raft-guarded-writes")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum GuardedWrite {
    /// The batch was applied at this log index.
    Applied(u64),
    /// The position was consumed. An earlier attempt may have succeeded.
    Conflict,
}

/// What a successful proposal tells the caller.
#[derive(Debug, Clone, Copy)]
pub struct WriteAck {
    /// The log index the command was replicated and applied at.
    pub index: u64,
    /// The storage commit marker the entry's local apply reported — the
    /// sequence at which the write became visible. Carried from the
    /// state-machine apply response so callers never reconstruct it from
    /// the mutable global counter afterwards (a concurrent purge or
    /// snapshot install can shift that counter in between).
    pub commit_seq: u64,
}

/// Why a clustered write did not complete.
///
/// `NotLeader` is a special case in the error taxonomy: it is
/// client-caused AND safe to hand back to the client, because the caller
/// needs the leader's identity to retry there and it exposes nothing
/// about internal state. Every other failure stays opaque — the message
/// is for the operator's logs, not the wire.
#[derive(Debug)]
pub enum RaftWriteError {
    /// This node is not the leader. The client may retry the write on
    /// `leader_id`; `None` means an election is still in progress.
    NotLeader { leader_id: Option<u64> },
    /// Any other failure. The message is operator-facing only.
    Other(String),
}

impl RaftWriteError {
    fn not_leader(leader_id: Option<u64>) -> Self {
        Self::NotLeader { leader_id }
    }

    fn other(msg: impl Into<String>) -> Self {
        Self::Other(msg.into())
    }

    /// The boundary into the engine's error type: `NotLeader` keeps its
    /// identity (so protocol layers can surface it safely to clients and
    /// map it to the right status code); anything else collapses into the
    /// opaque `IoError` grab-bag.
    fn into_omni_error(self) -> crate::OmniError {
        match self {
            Self::NotLeader { leader_id } => crate::OmniError::NotLeader { leader_id },
            Self::Other(msg) => crate::OmniError::IoError(msg),
        }
    }
}

impl std::fmt::Display for RaftWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader { leader_id } => match leader_id {
                Some(id) => write!(f, "not the leader; the leader is node {id}"),
                None => write!(f, "not the leader; no leader elected yet"),
            },
            Self::Other(msg) => write!(f, "{msg}"),
        }
    }
}

type MetricsReceiver =
    tokio::sync::watch::Receiver<openraft::metrics::RaftMetrics<u64, openraft::BasicNode>>;

struct Coordination {
    metrics: MetricsReceiver,
    #[cfg(feature = "raft-guarded-writes")]
    admission: Arc<tokio::sync::RwLock<()>>,
    flight: tokio::sync::Mutex<()>,
    read_slots: tokio::sync::Semaphore,
}

impl Coordination {
    fn for_node(metrics: MetricsReceiver) -> Arc<Self> {
        // OpenRaft clones share one metrics channel. Node IDs can repeat across clusters or restarts.
        static NODES: Mutex<Vec<Weak<Coordination>>> = Mutex::new(Vec::new());
        let mut nodes = NODES.lock().unwrap_or_else(|e| e.into_inner());
        nodes.retain(|node| node.strong_count() != 0);
        if let Some(node) = nodes
            .iter()
            .filter_map(Weak::upgrade)
            .find(|node| node.metrics.same_channel(&metrics))
        {
            return node;
        }
        let node = Arc::new(Self {
            metrics,
            #[cfg(feature = "raft-guarded-writes")]
            admission: Arc::default(),
            flight: tokio::sync::Mutex::new(()),
            read_slots: tokio::sync::Semaphore::new(32),
        });
        nodes.push(Arc::downgrade(&node));
        node
    }
}

/// The voter configuration and log position this replica knows to be committed.
pub struct CommittedState {
    pub membership: openraft::StoredMembership<u64, openraft::BasicNode>,
    pub log_id: Option<openraft::LogId<u64>>,
}

/// Shared handle for cluster writes and quorum reads.
pub struct ClusterGateway {
    raft: OmniRaft,
    peer_network: Option<crate::raft_network::OmniNetwork>,
    coordination: Arc<Coordination>,
    /// The DEDICATED consensus runtime. Every openraft task (heartbeats,
    /// elections, replication, the state-machine apply loop), the raft
    /// RPC listener, and every proposal run here — never on the
    /// client-facing server runtime. Async REST/QUIC handlers that call
    /// the blocking facades park their own runtime's workers on a channel
    /// while consensus proceeds on this separate runtime, so no number of
    /// concurrent client writes can starve the tasks that must complete
    /// their proposals.
    ///
    /// Carries the RPC listener and openraft's replication workers in
    /// addition to proposals.
    consensus_rt: tokio::runtime::Runtime,
    /// The consensus runtime's handle — how the server boots the openraft
    /// node (its internal tasks adopt the runtime context current during
    /// `Raft::new`) and spawns the raft listener onto the same runtime.
    pub consensus_handle: tokio::runtime::Handle,
}

impl ClusterGateway {
    /// Builds the shared consensus runtime — the same configuration
    /// [`Self::new`] bakes in. The server's cluster boot calls this, runs
    /// the openraft node construction ON the returned runtime (so
    /// openraft's internal tasks adopt it), and hands the runtime back
    /// via [`Self::with_runtime`]; the runtime is never dropped in
    /// between, so the tasks keep their home.
    pub fn consensus_runtime() -> tokio::runtime::Runtime {
        Self::build_consensus_rt()
    }

    /// Builds the consensus runtime. One place so every constructor
    /// path gets identical settings.
    fn build_consensus_rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("omnikv-consensus")
            .enable_all()
            .build()
            .expect("consensus runtime")
    }

    /// Adopts an ALREADY-RUNNING consensus runtime — the one the node
    /// was constructed on (see [`Self::consensus_runtime`]). This is how
    /// the boot sequence guarantees openraft's internal tasks, the raft
    /// RPC listener, and every proposal share one runtime that no
    /// client-facing server worker can starve.
    pub fn with_runtime(consensus_rt: tokio::runtime::Runtime, raft: OmniRaft) -> Self {
        let consensus_handle = consensus_rt.handle().clone();
        Self {
            coordination: Coordination::for_node(raft.metrics()),
            raft,
            peer_network: None,
            consensus_rt,
            consensus_handle,
        }
    }

    pub fn new(raft: OmniRaft) -> Self {
        Self::with_runtime(Self::build_consensus_rt(), raft)
    }

    /// Proposes one command, waits until it is applied locally, returns
    /// the log index. Errors when this node is not the leader (with the
    /// current leader's id in the message) or when the cluster rejects
    /// the proposal. Async callers (REST/QUIC handlers) use this.
    pub async fn propose(&self, cmd: RaftCommand) -> Result<WriteAck, String> {
        let _flight = self.coordination.flight.lock().await;
        self.propose_locked(cmd).await.map_err(|e| e.to_string())
    }

    /// The propose core — the caller already holds the flight lock.
    /// Everything between a caller's SSI validation and this proposal
    /// being committed+applied is hidden from other writers by that
    /// lock; this is what makes the leader's committed view gap-free.
    async fn propose_locked(&self, cmd: RaftCommand) -> Result<WriteAck, RaftWriteError> {
        cmd.protects_system_keys().map_err(RaftWriteError::other)?;
        self.apply_proposal_locked(cmd).await
    }

    async fn apply_proposal_locked(&self, cmd: RaftCommand) -> Result<WriteAck, RaftWriteError> {
        if cmd.is_empty() {
            // Nothing to replicate — nothing to ack either. Callers that
            // need read-only round-trip semantics use `probe()`.
            return Ok(WriteAck {
                index: 0,
                commit_seq: 0,
            });
        }
        let (index, data) = self.submit_locked(cmd.encode()).await?;
        Self::applied_ack(index, &data)
    }

    async fn submit_locked(&self, entry: String) -> Result<(u64, String), RaftWriteError> {
        let resp = self
            .raft
            .client_write(entry)
            .await
            .map_err(|e| match e.api_error() {
                Some(openraft::error::ClientWriteError::ForwardToLeader(fwd)) => {
                    RaftWriteError::not_leader(fwd.leader_id)
                }
                _ => RaftWriteError::other(format!("cluster write failed: {e}")),
            })?;
        let index = resp.log_id.index;
        if index > 0 {
            self.raft
                .wait(None)
                .applied_index_at_least(Some(index), "omnikv-cluster-write-apply")
                .await
                .map_err(|e| {
                    RaftWriteError::other(format!("cluster write applied but await failed: {e}"))
                })?;
        }
        Ok((index, resp.data))
    }

    fn applied_ack(index: u64, data: &str) -> Result<WriteAck, RaftWriteError> {
        // The state machine reports the commit marker it stamped for this
        // entry. Parsing it (rather than reading db.get_seq() now) is what
        // keeps the SSI commit record exact against concurrent bookkeeping
        // commits — see OmniRaftStorage::apply_to_state_machine.
        let commit_seq = data.parse::<u64>().map_err(|_| {
            RaftWriteError::other(format!(
                "apply at index {index} returned no commit marker (got {data:?}) — \
                 the entry was rejected or the response is malformed"
            ))
        })?;
        Ok(WriteAck { index, commit_seq })
    }

    /// A quorum round trip that confirms this node is the leader and its
    /// state machine is current — the clustered readiness check.
    pub async fn probe(&self) -> Result<(), String> {
        self.raft
            .ensure_linearizable()
            .await
            .map(|_| ())
            .map_err(|e| format!("leadership check failed: {e}"))
    }

    /// The node id this cluster currently believes is the leader, if any.
    pub async fn leader_id(&self) -> Option<u64> {
        self.raft.current_leader().await
    }

    /// The last log index this node has applied to its state machine.
    pub fn applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow()
            .last_applied
            .map(|l| l.index)
            .unwrap_or_default()
    }

    /// Read both fields from one local Raft state observation. This does not contact a quorum.
    pub async fn committed_state(&self) -> Result<CommittedState, String> {
        self.raft
            .with_raft_state(|state| {
                let config = state.membership_state.committed();
                CommittedState {
                    membership: openraft::StoredMembership::new(
                        *config.log_id(),
                        config.membership().clone(),
                    ),
                    log_id: state.committed,
                }
            })
            .await
            .map_err(|err| err.to_string())
    }

    /// Whether this node is the leader right now (quorum-checked).
    pub async fn is_leader(&self) -> bool {
        self.probe().await.is_ok()
    }

    /// Current openraft metrics — term, leader, applied index,
    /// membership — the shape monitoring and the failover tests watch.
    pub fn metrics(
        &self,
    ) -> tokio::sync::watch::Receiver<openraft::metrics::RaftMetrics<u64, openraft::BasicNode>>
    {
        self.raft.metrics()
    }

    /// Blocking facade over [`Self::propose`] for sync-thread callers
    /// (pgwire connection threads, the TCP debug server). Takes the
    /// flight lock, then runs the locked core.
    pub fn propose_blocking(&self, cmd: RaftCommand) -> Result<WriteAck, String> {
        let _flight = self.flight_blocking();
        self.block_on_ctx(async { self.propose_locked(cmd).await })
            .map_err(|e| e.to_string())
    }

    /// Blocking facade over [`Self::probe`].
    pub fn probe_blocking(&self) -> Result<(), String> {
        self.block_on_ctx(async { self.probe().await })
    }

    /// Blocking fence that waits for any in-flight consensus proposal to
    /// complete and apply locally.
    pub(crate) fn fence_blocking(&self) {
        let _flight = self.flight_blocking();
    }

    /// The `commit_batch` facade for sync-thread callers when clustered:
    /// serializes the batch into one [`RaftCommand`], proposes, waits for
    /// local apply. (`crate::OmniKV::commit_batch` calls
    /// [`Self::commit_batch_checked`] to also enforce 2PC prepared-key checks
    /// under the flight lock.)
    pub fn commit_batch(&self, batch: &crate::WriteBatch) -> Result<u64, crate::OmniError> {
        let _flight = self.flight_blocking();
        let cmd = RaftCommand::from_batch(batch)?;
        if cmd.is_empty() {
            return Ok(0);
        }
        let ack = self
            .block_on_ctx(async { self.propose_locked(cmd).await })
            .map_err(RaftWriteError::into_omni_error)?;
        Ok(ack.index)
    }

    /// Use the authenticated Raft transport for read indexes and capability checks.
    #[must_use]
    pub fn with_peer_network(mut self, network: crate::raft_network::OmniNetwork) -> Self {
        self.peer_network = Some(network);
        self
    }

    /// Start development tracing once on an idle network before starting snapshot traffic.
    #[cfg(all(feature = "raft-guarded-writes", feature = "snapshot-bench"))]
    pub fn benchmark_snapshot_sends(
        &self,
        slots: usize,
    ) -> Result<std::sync::mpsc::Receiver<crate::raft_network::SnapshotSend>, &'static str> {
        self.peer_network
            .as_ref()
            .ok_or("benchmark requires peer network")?
            .benchmark_snapshot_sends(slots)
    }

    #[cfg(feature = "raft-guarded-writes")]
    async fn check_protocol_peers(
        &self,
        peers: impl IntoIterator<Item = (u64, openraft::BasicNode)>,
    ) -> Result<(), crate::OmniError> {
        self.check_guarded_peers(peers, GuardedCapability::ProtocolRecord, |_| false)
            .await
            .map(|_| ())
    }

    #[cfg(feature = "raft-guarded-writes")]
    async fn check_guarded_peers(
        &self,
        peers: impl IntoIterator<Item = (u64, openraft::BasicNode)>,
        capability: GuardedCapability,
        is_learner: impl Fn(u64) -> bool,
    ) -> Result<Option<u64>, crate::OmniError> {
        let mut probes = tokio::task::JoinSet::new();
        for (id, node) in peers {
            let network = self.peer_network.clone().ok_or_else(|| {
                crate::OmniError::IoError("guarded writes require the Raft peer network".into())
            })?;
            probes.spawn(async move {
                (
                    id,
                    network.probe_guarded_entries(id, &node, capability).await,
                )
            });
        }
        let mut offline = None;
        while let Some(probe) = probes.join_next().await {
            let (id, result) = probe.map_err(|e| crate::OmniError::IoError(e.to_string()))?;
            match result {
                GuardedProbe::Supported => {}
                GuardedProbe::Unavailable if is_learner(id) => {
                    offline.get_or_insert(id);
                }
                GuardedProbe::Unavailable | GuardedProbe::Rejected => {
                    let required = match capability {
                        GuardedCapability::Writes => "guarded write support",
                        GuardedCapability::ProtocolRecord => {
                            "guarded writes and protocol record downgrade protection"
                        }
                    };
                    return Err(crate::OmniError::IoError(format!(
                        "cannot verify {required} on Raft node {id}"
                    )));
                }
            }
        }
        Ok(offline)
    }

    #[cfg(feature = "raft-guarded-writes")]
    async fn confirm_membership(
        &self,
        vote: openraft::Vote<u64>,
        id: Option<openraft::LogId<u64>>,
    ) -> Result<tokio::runtime::Handle, crate::OmniError> {
        self.raft
            .with_raft_state(move |state| {
                let membership = &state.membership_state;
                (state.vote_ref() == &vote
                    && membership.effective().log_id() == &id
                    && membership.committed().log_id() == &id)
                    .then(tokio::runtime::Handle::current)
            })
            .await
            .map_err(|e| crate::OmniError::IoError(e.to_string()))?
            .ok_or_else(|| {
                crate::OmniError::IoError(
                    "Raft leadership or membership changed during admission".into(),
                )
            })
    }

    #[cfg(feature = "raft-guarded-writes")]
    pub(crate) async fn update_membership(
        &self,
        change: crate::raft_init::MembershipChange,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use crate::raft_init::MembershipChange;
        let coordination = Arc::clone(&self.coordination);
        let admission = coordination
            .admission
            .clone()
            .try_write_owned()
            .map_err(|_| "guarded write or membership change in progress")?;
        let required = self.raft.ensure_linearizable().await?;
        let (config, vote) = {
            let metrics = self.coordination.metrics.borrow();
            (metrics.membership_config.clone(), metrics.vote)
        };
        let membership = config.membership();
        match &change {
            MembershipChange::Add(id, node) => {
                if membership
                    .get_node(id)
                    .is_some_and(|existing| existing != node)
                {
                    return Err("Raft node ID already has a different address".into());
                }
                self.check_protocol_peers([(*id, node.clone())]).await?;
            }
            MembershipChange::RemoveLearner(id, expected) => {
                if config.log_id().as_ref() != Some(expected) {
                    return Err("stale Raft membership for learner removal".into());
                }
                if membership.get_joint_config().len() != 1 {
                    return Err("finish the joint Raft configuration before learner removal".into());
                }
                if !membership.learner_ids().any(|learner| learner == *id) {
                    return Err(format!("Raft node {id} is not a learner").into());
                }
            }
            MembershipChange::Voters(ids) => {
                let mut promotions = Vec::new();
                for id in ids {
                    let node = membership
                        .get_node(id)
                        .ok_or("add the learner before promotion")?;
                    if !membership
                        .get_joint_config()
                        .iter()
                        .all(|voters| voters.contains(id))
                    {
                        promotions.push((*id, node.clone()));
                    }
                }
                self.check_protocol_peers(promotions).await?;
                // A capability response says nothing about how much of the log was replicated.
                let metrics = self.raft.metrics();
                let current = metrics.borrow();
                for id in membership.learner_ids().filter(|id| ids.contains(id)) {
                    let matched = current
                        .replication
                        .as_ref()
                        .and_then(|peers| peers.get(&id));
                    if !matches!((matched, required), (Some(Some(log)), Some(fence)) if log.index >= fence.index)
                    {
                        return Err(format!("Raft node {id} must catch up before promotion").into());
                    }
                }
            }
        }
        // A short-lived administration gateway may disappear while the change commits.
        let runtime = self.confirm_membership(vote, *config.log_id()).await?;
        let raft = self.raft.clone();
        runtime
            .spawn(async move {
                let _admission = (admission, coordination);
                let response = match change {
                    MembershipChange::Add(id, node) => raft.add_learner(id, node, false).await,
                    MembershipChange::RemoveLearner(id, _) => {
                        raft.change_membership(
                            openraft::ChangeMembers::RemoveNodes([id].into()),
                            false,
                        )
                        .await
                    }
                    MembershipChange::Voters(ids) => raft.change_membership(ids, false).await,
                }
                .map_err(|err| err.to_string())?;
                raft.wait(None)
                    .applied_index_at_least(Some(response.log_id.index), "membership applied")
                    .await
                    .map_err(|err| err.to_string())?;
                Ok::<_, String>(())
            })
            .await??;
        Ok(())
    }

    /// Record the current membership's guarded V1 support and return the applied log index.
    /// A matching observation lets guarded writes proceed when a learner is unavailable.
    #[cfg(feature = "raft-guarded-writes")]
    pub fn record_guarded_protocol(&self) -> Result<u64, crate::OmniError> {
        use crate::OmniError::IoError;
        let _admission = self
            .coordination
            .admission
            .try_read()
            .map_err(|_| IoError("Raft membership change in progress".into()))?;
        self.block_on_ctx(self.probe()).map_err(IoError)?;
        let metrics = self.raft.metrics().borrow().clone();
        let config = &metrics.membership_config;
        let id = config
            .log_id()
            .ok_or_else(|| IoError("missing Raft membership".into()))?;
        let membership = config.membership();
        if membership.get_joint_config().len() != 1
            || !membership.voter_ids().any(|v| v == metrics.id)
        {
            return Err(IoError(
                "protocol checks require a stable voter configuration".into(),
            ));
        }
        let peers = membership
            .nodes()
            .filter(|(id, _)| **id != metrics.id)
            .map(|(&id, node)| (id, node.clone()));
        self.block_on_ctx(self.check_protocol_peers(peers))?;
        let _flight = self.flight_blocking();
        self.block_on_ctx(self.confirm_membership(metrics.vote, Some(id)))?;
        let encoded = serde_json::to_string(&id).map_err(|e| IoError(e.to_string()))?;
        let entry = format!("{}{encoded}", crate::raft_command::PROTOCOL_V1);
        let (index, ack) = self
            .block_on_ctx(self.submit_locked(entry))
            .map_err(RaftWriteError::into_omni_error)?;
        if ack != crate::raft_command::PROTOCOL_RECORDED {
            return Err(IoError("Raft protocol record rejected".into()));
        }
        Ok(index)
    }

    #[cfg(feature = "raft-guarded-writes")]
    pub(crate) fn commit_after_index(
        &self,
        batch: &crate::WriteBatch,
        after: u64,
        db: &crate::OmniKV,
    ) -> Result<GuardedWrite, crate::OmniError> {
        let target = after
            .checked_add(1)
            .ok_or_else(|| crate::OmniError::IoError("Raft index exhausted".into()))?;
        let cmd = RaftCommand::from_batch(batch)?;
        cmd.protects_system_keys()
            .map_err(crate::OmniError::IoError)?;
        let entry = cmd.encode_at(target)?;
        let _admission =
            self.coordination.admission.try_read().map_err(|_| {
                crate::OmniError::IoError("Raft membership change in progress".into())
            })?;
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.last_applied.is_some_and(|log| log.index > after) {
            return Ok(GuardedWrite::Conflict);
        }
        if metrics.last_applied.map_or(0, |log| log.index) < after {
            return Err(crate::OmniError::IoError(
                "Raft index not yet applied".into(),
            ));
        }
        let membership = metrics.membership_config.membership();
        let peers = membership
            .nodes()
            .filter(|(id, _)| **id != metrics.id)
            .map(|(&id, node)| (id, node.clone()));
        let offline = self.block_on_ctx(self.check_guarded_peers(
            peers,
            GuardedCapability::Writes,
            |id| matches!(membership.get_joint_config().as_slice(), [voters] if !voters.contains(&id)),
        ))?;
        let _flight = self.flight_blocking();
        let current = self.raft.metrics().borrow().clone();
        if current.last_applied.is_some_and(|log| log.index > after) {
            return Ok(GuardedWrite::Conflict);
        }
        if current.membership_config != metrics.membership_config
            || current.last_applied != metrics.last_applied
        {
            return Err(crate::OmniError::IoError(
                "Raft state changed during guarded write checks".into(),
            ));
        }
        if let Some(id) = offline {
            if current.vote != metrics.vote
                || current.current_leader != Some(current.id)
                || !db.guarded_protocol_covers(&current.membership_config, current.last_applied)?
            {
                return Err(crate::OmniError::IoError(format!(
                    "cannot verify guarded write support on Raft node {id}"
                )));
            }
            self.block_on_ctx(
                self.confirm_membership(current.vote, *current.membership_config.log_id()),
            )?;
        }
        if let Some(conflict) = db.ssi_history.check_batch_prepared_conflicts(batch) {
            return Err(crate::OmniError::IoError(conflict));
        }
        let (index, data) = self
            .block_on_ctx(self.submit_locked(entry))
            .map_err(RaftWriteError::into_omni_error)?;
        if data == crate::raft_command::INDEX_CONFLICT {
            return Ok(GuardedWrite::Conflict);
        }
        let ack = Self::applied_ack(index, &data).map_err(RaftWriteError::into_omni_error)?;
        if ack.index != target || ack.commit_seq == 0 {
            return Err(crate::OmniError::IoError(
                "invalid guarded write acknowledgement".into(),
            ));
        }
        Ok(GuardedWrite::Applied(index))
    }

    pub(crate) fn commit_batch_checked(
        &self,
        batch: &crate::WriteBatch,
        ssi_history: &crate::transaction::SsiHistory,
    ) -> Result<u64, crate::OmniError> {
        let _flight = self.flight_blocking();
        if let Some(conflict) = ssi_history.check_batch_prepared_conflicts(batch) {
            return Err(crate::OmniError::IoError(conflict));
        }
        let cmd = RaftCommand::from_batch(batch)?;
        if cmd.is_empty() {
            return Ok(0);
        }
        let ack = self
            .block_on_ctx(async { self.propose_locked(cmd).await })
            .map_err(RaftWriteError::into_omni_error)?;
        Ok(ack.index)
    }

    /// Internal 2PC commit through consensus. Public APIs reject these namespaces.
    pub(crate) fn commit_2pc_batch(
        &self,
        batch: &crate::WriteBatch,
    ) -> Result<u64, crate::OmniError> {
        let _flight = self.flight_blocking();
        let command = RaftCommand::from_batch(batch)?;
        command
            .protects_raft_keys()
            .map_err(crate::OmniError::IoError)?;
        let ack = self
            .block_on_ctx(self.apply_proposal_locked(command))
            .map_err(RaftWriteError::into_omni_error)?;
        Ok(ack.commit_seq)
    }

    pub(crate) fn commit_2pc_prepare_checked<F>(
        &self,
        db: &crate::OmniKV,
        batch: &crate::WriteBatch,
        read_seq: u64,
        write_keys: &[String],
        build_validated: F,
    ) -> Result<u64, crate::dist_txn::PrepareCommitError>
    where
        F: FnOnce(u64) -> Result<crate::WriteBatch, crate::OmniError>,
    {
        use crate::dist_txn::PrepareCommitError;
        let _flight = self.flight_blocking();
        let epoch_before = {
            let _topology_guard = db.transition_guard.read().map_err(|_| {
                PrepareCommitError::PreProposal(crate::OmniError::LockPoisoned(
                    "transition_guard".into(),
                ))
            })?;
            let epoch = db.snapshot_install_epoch();
            crate::dist_txn::validate_2pc_decision_writes(db, None, batch)
                .map_err(PrepareCommitError::PreProposal)?;
            if let Some(conflict) = db.check_2pc_prepare_conflicts(read_seq, write_keys) {
                return Err(PrepareCommitError::PreProposal(crate::OmniError::IoError(
                    conflict,
                )));
            }
            epoch
        };
        let command = RaftCommand::from_batch(batch).map_err(PrepareCommitError::PreProposal)?;
        command
            .protects_raft_keys()
            .map_err(|e| PrepareCommitError::PreProposal(crate::OmniError::IoError(e)))?;
        let ack = self
            .block_on_ctx(self.apply_proposal_locked(command))
            .map_err(|e| PrepareCommitError::PostProposal(e.into_omni_error()))?;
        // Re-check under transition_guard after local Raft apply (still
        // holding `flight`) so any snapshot install or earlier-term Raft apply
        // that invalidated `read_seq` before our PREPARED record landed forces
        // Vote::Abort (and durable ABORTED cleanup) before proposing the
        // validated (`unvalidated: false`) transition.
        {
            let _topology_guard = db.transition_guard.read().map_err(|_| {
                PrepareCommitError::PostProposal(crate::OmniError::LockPoisoned(
                    "transition_guard".into(),
                ))
            })?;
            if db.snapshot_install_epoch() != epoch_before {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    "snapshot installed concurrently during 2PC prepare validation".into(),
                )));
            }
            if let Some(conflict) = db.check_2pc_prepare_conflicts(read_seq, write_keys) {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    conflict,
                )));
            }
        }
        // Propose the validated (`unvalidated: false`) transition under the
        // SAME `_flight` lock. The state machine's deterministic 2PC write
        // validator additionally rejects transitioning any `snapshot_imported`
        // or missing unvalidated record, closing the snapshot-install race.
        let validated_batch =
            build_validated(ack.commit_seq).map_err(PrepareCommitError::PostProposal)?;
        {
            let _topology_guard = db.transition_guard.read().map_err(|_| {
                PrepareCommitError::PostProposal(crate::OmniError::LockPoisoned(
                    "transition_guard".into(),
                ))
            })?;
            if db.snapshot_install_epoch() != epoch_before {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    "snapshot installed concurrently before 2PC validate commit".into(),
                )));
            }
            crate::dist_txn::validate_2pc_decision_writes(db, None, &validated_batch)
                .map_err(PrepareCommitError::PostProposal)?;
            if let Some(conflict) = db.check_2pc_prepare_conflicts(read_seq, write_keys) {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    conflict,
                )));
            }
        }
        let validated_cmd =
            RaftCommand::from_batch(&validated_batch).map_err(PrepareCommitError::PostProposal)?;
        validated_cmd
            .protects_raft_keys()
            .map_err(|e| PrepareCommitError::PostProposal(crate::OmniError::IoError(e)))?;
        self.block_on_ctx(self.apply_proposal_locked(validated_cmd))
            .map_err(|e| PrepareCommitError::PostProposal(e.into_omni_error()))?;
        // Final post-validate check under transition_guard before returning Ok
        // so even an intervening snapshot install forces Vote::Abort + cleanup.
        {
            let _topology_guard = db.transition_guard.read().map_err(|_| {
                PrepareCommitError::PostProposal(crate::OmniError::LockPoisoned(
                    "transition_guard".into(),
                ))
            })?;
            if db.snapshot_install_epoch() != epoch_before {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    "snapshot installed concurrently during 2PC validate commit".into(),
                )));
            }
            if let Some(conflict) = db.check_2pc_prepare_conflicts(read_seq, write_keys) {
                return Err(PrepareCommitError::PostProposal(crate::OmniError::IoError(
                    conflict,
                )));
            }
        }
        Ok(ack.commit_seq)
    }

    pub(crate) fn commit_2pc_batch_with_ssi(
        &self,
        batch: &crate::WriteBatch,
        ssi: crate::transaction::SsiCommitRecord,
    ) -> Result<u64, crate::OmniError> {
        let _flight = self.flight_blocking();
        let command = RaftCommand::from_batch_with_ssi(batch, ssi)?;
        command
            .protects_raft_keys()
            .map_err(crate::OmniError::IoError)?;
        let ack = self
            .block_on_ctx(self.apply_proposal_locked(command))
            .map_err(RaftWriteError::into_omni_error)?;
        Ok(ack.commit_seq)
    }

    /// The clustered SSI COMMIT: runs the transaction's validation
    /// under the flight lock (so no other proposal can land between
    /// its conflict checks and its consensus commit), then proposes the
    /// validated batch — with the SSI commit record riding inside the
    /// command — as ONE raft entry, the atomicity unit across the
    /// cluster. Returns the COMMIT MARKER the state machine reported for
    /// that entry: the caller's own number space (the SSI engine's
    /// storage seq — NOT the raft index), straight from the apply rather
    /// than the global counter, so a concurrent bookkeeping commit
    /// cannot shift it.
    ///
    /// The history record is NOT made here: the state machine's apply
    /// records it, on every node, when it stamps the marker — including
    /// on this leader, whose own apply `propose_locked` waits for before
    /// returning. So the record is in place before the flight lock
    /// releases, and the next transaction's validation sees it.
    pub fn commit_ssi_blocking<F>(
        &self,
        ssi: crate::transaction::SsiCommitRecord,
        validate: F,
    ) -> Result<u64, String>
    where
        F: FnOnce() -> Result<crate::WriteBatch, String>,
    {
        let _flight = self.flight_blocking();
        let batch = validate()?;
        // An empty batch carries no writes, so the SSI record has nothing
        // conflict-bearing to record either — and the apply path stamps a
        // record's commit_seq from the batch marker, which an empty batch
        // never produces. Short-circuit here rather than propose a
        // record-carrying command the state machine cannot stamp. (The
        // TransactionManager never reaches this path for a read-only txn —
        // it returns before the clustered branch — so this guards the
        // public API itself.)
        if batch.is_empty() {
            return Ok(0);
        }
        let cmd = RaftCommand::from_batch_with_ssi(&batch, ssi).map_err(|e| e.to_string())?;
        if cmd.is_empty() {
            return Ok(0);
        }
        let ack = self
            .block_on_ctx(async { self.propose_locked(cmd).await })
            .map_err(|e| e.to_string())?;
        Ok(ack.commit_seq)
    }

    /// Runs `fut` to completion for a blocking caller on the CONSENSUS
    /// runtime. On a plain thread (pgwire connection threads) this is a
    /// direct `Runtime::block_on`. Inside an async execution context
    /// (axum REST / QUIC handler tasks on the client-facing server
    /// runtime) `block_on` would panic — "cannot start a runtime from
    /// within a runtime" — so the future is handed to the consensus
    /// runtime on a helper thread and the caller parks on a channel
    /// until it finishes. Parking is safe no matter HOW many client
    /// workers do it at once: consensus (openraft tasks, the raft RPC
    /// listener, the proposal being awaited) runs on the dedicated
    /// consensus runtime, never on the caller's — the parked workers
    /// cannot starve the tasks that must finish to unpark them.
    /// (The flight lock does NOT bound parked workers: it is acquired
    /// inside the helper, after the caller is already parked.)
    fn block_on_ctx<F>(&self, fut: F) -> F::Output
    where
        F: std::future::Future + Send,
        F::Output: Send,
    {
        if tokio::runtime::Handle::try_current().is_err() {
            return self.consensus_rt.block_on(fut);
        }
        let handle = self.consensus_handle.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        // A scoped thread lets the future keep borrowing `self`.
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let out = handle.block_on(fut);
                let _ = tx.send(out);
            });
            rx.recv().expect("consensus runtime runner finished")
        })
    }

    /// Blocking flight-lock acquisition for sync-thread callers. Like
    /// the other facades this is async-context safe: the guard is
    /// produced inside the helper thread and released by the caller
    /// once consensus completes.
    fn flight_blocking(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.block_on_ctx(async { self.coordination.flight.lock().await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coordination_is_scoped_to_a_live_raft_instance() {
        let channel = || tokio::sync::watch::channel(openraft::RaftMetrics::new_initial(1)).1;
        let metrics = channel();
        let first = Coordination::for_node(metrics.clone());
        let other = Coordination::for_node(channel());
        let held = first.flight.try_lock().unwrap();
        let slots = first.read_slots.try_acquire_many(32).unwrap();
        assert!(other.read_slots.try_acquire().is_ok());
        assert!(other.flight.try_lock().is_ok());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let handle = Coordination::for_node(metrics.clone());
                    assert!(Arc::ptr_eq(&first, &handle));
                    assert!(handle.flight.try_lock().is_err());
                    assert!(handle.read_slots.try_acquire().is_err());
                });
            }
        });
        let weak = Arc::downgrade(&first);
        drop(held);
        drop(slots);
        assert_eq!(first.read_slots.available_permits(), 32);
        drop(first);
        assert!(weak.upgrade().is_none());
    }
}
