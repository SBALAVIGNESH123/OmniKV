use super::{ApiResponse, AppState, Extension, IntoResponse, MatchedPath, State, StatusCode};
use omni_engine::OmniKV;
use omni_engine::raft_gateway::{ClusterGateway, CommittedState};
use openraft::ServerState;
use serde::Serialize;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::timeout;

type Metrics = openraft::RaftMetrics<u64, openraft::BasicNode>;
type Check = Result<(), &'static str>;
const DEADLINE: Duration = Duration::from_secs(1);

pub struct Probes {
    slots: Arc<Semaphore>,
    sequence: Mutex<Option<u64>>,
}

impl Default for Probes {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(4)),
            sequence: Mutex::new(None),
        }
    }
}

#[derive(Default, Serialize)]
struct Checks {
    storage: bool,
    sequence_advancing: bool,
    write_fenced: bool,
    sstable_count: usize,
    compaction_backlog: usize,
    l0_write_stall_threshold: usize,
}

#[derive(Serialize)]
struct Status {
    ready: bool,
    reason: Option<&'static str>,
    checks: Checks,
}

fn identity(state: &CommittedState, m: &Metrics, id: u64, address: &str) -> Check {
    if m.running_state.is_err() || m.state == ServerState::Shutdown {
        return Err("raft_unavailable");
    }
    let config = state.membership.log_id().ok_or("membership_pending")?;
    let applied = m.last_applied.ok_or("membership_pending")?;
    let committed = state.log_id.ok_or("membership_pending")?;
    if committed.index < config.index
        || (committed.index == config.index && committed != config)
        || applied.index < config.index
        || (applied.index == config.index && applied != config)
        || m.membership_config.as_ref() != &state.membership
    {
        return Err("membership_pending");
    }
    let node = state
        .membership
        .membership()
        .get_node(&id)
        .ok_or("not_member")?;
    if id != m.id || address != node.addr {
        return Err("identity_mismatch");
    }
    Ok(())
}

fn routing(
    state: &CommittedState,
    m: &Metrics,
    id: u64,
    address: &str,
    write: bool,
    read_lag_entries: u64,
) -> Check {
    identity(state, m, id, address)?;
    let membership = state.membership.membership();
    if membership.get_joint_config().len() != 1 {
        return Err("membership_pending");
    }
    if !membership.voter_ids().any(|v| v == id) {
        return Err("learner");
    }
    let committed = state.log_id.ok_or("membership_pending")?;
    let applied = m.last_applied.ok_or("apply_lag")?;
    if applied.index == committed.index && applied != committed {
        return Err("apply_lag");
    }
    if !matches!(m.state, ServerState::Leader | ServerState::Follower)
        || !membership.voter_ids().any(|v| Some(v) == m.current_leader)
    {
        return Err("no_leader");
    }
    if write && (m.state != ServerState::Leader || m.current_leader != Some(id)) {
        return Err("not_leader");
    }
    if applied.index < committed.index
        && (write
            || m.state != ServerState::Follower
            || m.current_leader == Some(id)
            || m.last_log_index < Some(committed.index)
            || committed.index - applied.index > read_lag_entries)
    {
        return Err("apply_lag");
    }
    Ok(())
}

pub async fn check_replica(
    gateway: &ClusterGateway,
    id: u64,
    address: &str,
    write: bool,
    read_lag_entries: u64,
) -> Check {
    let state = gateway
        .committed_state()
        .await
        .map_err(|_| "raft_unavailable")?;
    routing(
        &state,
        &gateway.metrics().borrow(),
        id,
        address,
        write,
        read_lag_entries,
    )?;
    if write {
        gateway.probe().await.map_err(|_| "quorum_unconfirmed")?;
        let verified = gateway
            .committed_state()
            .await
            .map_err(|_| "raft_unavailable")?;
        if verified.membership != state.membership {
            return Err("membership_pending");
        }
        routing(&verified, &gateway.metrics().borrow(), id, address, true, 0)?;
    }
    Ok(())
}

impl Probes {
    async fn sample<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> T + Send + 'static,
    ) -> Result<(T, tokio::sync::OwnedSemaphorePermit), &'static str> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| "probe_busy")?;
        // A timed-out blocking read still owns its slot until it returns.
        tokio::task::spawn_blocking(move || (read(), slot))
            .await
            .map_err(|_| "storage_error")
    }

    fn storage(db: &OmniKV) -> Result<Checks, &'static str> {
        db.find_latest_internal("__sys__/raft/meta")
            .map_err(|_| "storage_error")?;
        let policy = db.compaction_policy().map_err(|_| "storage_error")?;
        let sstable_count = db.sstable_count();
        Ok(Checks {
            storage: true,
            sequence_advancing: false,
            write_fenced: db.is_write_fenced(),
            sstable_count,
            compaction_backlog: sstable_count + db.l1_sstable_count(),
            l0_write_stall_threshold: policy.l0_write_stall_threshold,
        })
    }
}

async fn evaluate(app: AppState, probes: Arc<Probes>, path: &str, checks: &mut Checks) -> Check {
    let db = app.db.clone();
    let (sample, _slot) = probes.sample(move || Probes::storage(&db)).await?;
    *checks = sample?;
    {
        let mut previous = probes.sequence.lock().map_err(|_| "storage_error")?;
        let seq = app.db.get_seq();
        checks.sequence_advancing = previous.replace(seq).is_some_and(|last| seq > last);
    }
    if path != "/ready/read" {
        if checks.write_fenced {
            return Err("write_fenced");
        }
        if checks.sstable_count >= checks.l0_write_stall_threshold {
            return Err("write_stall");
        }
    }
    if let Some(gateway) = app.cluster_gateway {
        check_replica(
            &gateway,
            app.cluster_node_id.ok_or("identity_mismatch")?,
            app.cluster_address.as_deref().ok_or("identity_mismatch")?,
            path == "/ready/write",
            app.read_lag_entries,
        )
        .await?;
    }
    Ok(())
}

pub async fn handler(
    State(app): State<AppState>,
    Extension(probes): Extension<Arc<Probes>>,
    path: MatchedPath,
) -> impl IntoResponse {
    let mut checks = Checks::default();
    let result = timeout(DEADLINE, evaluate(app, probes, path.as_str(), &mut checks))
        .await
        .unwrap_or(Err("probe_timeout"));
    let ready = result.is_ok();
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        code,
        ApiResponse::ok(Status {
            ready,
            reason: result.err(),
            checks,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::{BasicNode, CommittedLeaderId, LogId, Membership, StoredMembership};
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn readiness_requires_matching_applied_membership_and_a_known_leader() {
        let log = |index| LogId::new(CommittedLeaderId::new(1, 1), index);
        let voters = BTreeSet::from([1, 2]);
        let nodes = BTreeMap::from([(1, BasicNode::new("a:9090")), (2, BasicNode::new("b:9090"))]);
        let membership = Membership::new(vec![voters.clone()], nodes.clone());
        let mut state = CommittedState {
            membership: StoredMembership::new(Some(log(2)), membership.clone()),
            log_id: Some(log(3)),
        };
        let mut metrics = Metrics::new_initial(2);
        metrics.membership_config = Arc::new(state.membership.clone());
        metrics.current_leader = Some(1);
        metrics.state = ServerState::Follower;
        let check = |state: &CommittedState, m: &Metrics| routing(state, m, 2, "b:9090", false, 1);
        assert_eq!(check(&state, &metrics), Err("membership_pending"));
        metrics.last_applied = Some(log(2));
        assert_eq!(check(&state, &metrics), Err("apply_lag"));
        metrics.last_log_index = Some(3);
        assert_eq!(check(&state, &metrics), Ok(()));
        assert_eq!(
            routing(&state, &metrics, 2, "b:9090", false, 0),
            Err("apply_lag")
        );
        state.log_id = Some(log(4));
        metrics.last_log_index = Some(4);
        assert_eq!(check(&state, &metrics), Err("apply_lag"));
        state.log_id = Some(log(3));
        metrics.state = ServerState::Leader;
        metrics.current_leader = Some(2);
        assert_eq!(check(&state, &metrics), Err("apply_lag"));
        assert_eq!(
            routing(&state, &metrics, 2, "b:9090", true, 1),
            Err("apply_lag")
        );
        metrics.state = ServerState::Follower;
        metrics.current_leader = Some(1);
        metrics.last_applied = Some(LogId::new(CommittedLeaderId::new(2, 1), 3));
        assert_eq!(check(&state, &metrics), Err("apply_lag"));
        metrics.last_applied = Some(log(3));
        assert_eq!(check(&state, &metrics), Ok(()));
        assert_eq!(
            routing(&state, &metrics, 2, "a:9090", false, 1),
            Err("identity_mismatch")
        );
        metrics.current_leader = None;
        assert_eq!(check(&state, &metrics), Err("no_leader"));
        metrics.current_leader = Some(1);
        metrics.membership_config = Arc::new(StoredMembership::new(Some(log(4)), membership));
        assert_eq!(check(&state, &metrics), Err("membership_pending"));
        let joint = Membership::new(vec![voters, BTreeSet::from([2])], nodes);
        state.membership = StoredMembership::new(Some(log(3)), joint);
        metrics.membership_config = Arc::new(state.membership.clone());
        assert_eq!(check(&state, &metrics), Err("membership_pending"));
    }

    #[tokio::test]
    async fn cancelled_read_holds_its_slot_until_the_worker_finishes() {
        let probes = Arc::new(Probes {
            slots: Arc::new(Semaphore::new(1)),
            ..Probes::default()
        });
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let worker = probes.clone();
        let task = tokio::spawn(async move {
            worker
                .sample(move || {
                    let _ = started.send(());
                    let _ = wait.recv_timeout(Duration::from_secs(5));
                })
                .await
        });
        running.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(probes.sample(|| ()).await.unwrap_err(), "probe_busy");
        release.send(()).unwrap();
        let slot = timeout(DEADLINE, probes.slots.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(slot);
        assert!(probes.sample(|| ()).await.is_ok());
    }
}
