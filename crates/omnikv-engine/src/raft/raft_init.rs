//! Raft Cluster Initialization
//!
//! Bootstrap a new Raft cluster or join an existing one.

use crate::raft_impl::TypeConfig;
use crate::raft_network::OmniNetwork;
use crate::raft_storage::OmniRaftStorage;
use openraft::storage::{Adaptor, RaftStorage};
use openraft::{BasicNode, Config, Raft};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) const REPLICATION_PROBE: &str = "OMNI_REPLICATION_PROBE_V1";

/// Start a Raft node. A restored leader with peers and a fully purged log
/// can consume one log position to resume replication.
pub async fn start_node(
    id: u64,
    config: Arc<Config>,
    network: OmniNetwork,
    mut storage: OmniRaftStorage,
) -> Result<Raft<TypeConfig>, Box<openraft::error::Fatal<u64>>> {
    storage
        .claim_raft_store()
        .map_err(|err| openraft::error::Fatal::from(*err))?;
    let (log_store, state_machine) = Adaptor::new(storage.clone());
    let raft = Raft::new(id, config, network, log_store, state_machine).await?;
    let log = storage
        .get_log_state()
        .await
        .map_err(openraft::error::Fatal::from)?;
    // A restored leader can send empty heartbeats forever without discovering
    // a lagging peer. One no-op makes it check the last purged position.
    if let Some(last) = log.last_purged_log_id
        && log.last_log_id == Some(last)
        && raft
            .with_raft_state(move |state| {
                state.server_state == openraft::ServerState::Leader
                    && state.committed == Some(last)
                    && state
                        .membership_state
                        .effective()
                        .nodes()
                        .any(|(peer, _)| *peer != id)
            })
            .await?
    {
        let response = raft.client_write_ff(REPLICATION_PROBE.to_owned()).await?;
        tokio::spawn(async move {
            if let Ok(Err(error)) = response.await {
                tracing::warn!(%error, "Raft restart probe rejected");
            }
        });
    }
    Ok(raft)
}

#[cfg(feature = "raft-guarded-writes")]
pub(crate) enum MembershipChange {
    Add(u64, BasicNode),
    RemoveLearner(u64, openraft::LogId<u64>),
    Voters(std::collections::BTreeSet<u64>),
}

/// Initialize a new single-node Raft cluster.
pub async fn init_single_node(
    raft: &Raft<TypeConfig>,
    node_id: u64,
    addr: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut members = BTreeMap::new();
    members.insert(
        node_id,
        BasicNode {
            addr: addr.to_string(),
        },
    );

    raft.initialize(members).await?;
    tracing::info!("Raft cluster initialized with single node {}", node_id);
    Ok(())
}

/// Add a learner node to the cluster (called on the leader).
/// With guarded writes, use the database's gateway. Success means the leader
/// applied the membership entry. The learner catches up asynchronously.
pub async fn add_learner(
    #[cfg(not(feature = "raft-guarded-writes"))] raft: &Raft<TypeConfig>,
    #[cfg(feature = "raft-guarded-writes")] gateway: &crate::raft_gateway::ClusterGateway,
    node_id: u64,
    addr: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let node = BasicNode {
        addr: addr.to_string(),
    };
    #[cfg(feature = "raft-guarded-writes")]
    gateway
        .update_membership(MembershipChange::Add(node_id, node))
        .await?;
    #[cfg(not(feature = "raft-guarded-writes"))]
    raft.add_learner(node_id, node, true).await?;
    tracing::info!("Added learner node {} at {}", node_id, addr);
    Ok(())
}

/// Remove a non-voting learner using the membership log ID observed by the caller.
///
/// The gateway checks `expected_membership` before submission. OpenRaft applies
/// removal by node ID alone. Concurrent raw membership calls bypass the gateway
/// and could cause a re-added learner with the same ID to be removed.
/// Serialize all membership changes through the leader's gateway.
/// Reconcile membership after an uncertain result before attempting another removal.
#[cfg(feature = "raft-guarded-writes")]
pub async fn remove_learner(
    gateway: &crate::raft_gateway::ClusterGateway,
    node_id: u64,
    expected_membership: openraft::LogId<u64>,
) -> Result<(), Box<dyn std::error::Error>> {
    gateway
        .update_membership(MembershipChange::RemoveLearner(
            node_id,
            expected_membership,
        ))
        .await
}

/// Promote learners to full voting members.
/// With guarded writes, use the same gateway installed on the database.
/// Retry after replication catches up if the leader reports a lagging learner.
pub async fn change_membership(
    #[cfg(not(feature = "raft-guarded-writes"))] raft: &Raft<TypeConfig>,
    #[cfg(feature = "raft-guarded-writes")] gateway: &crate::raft_gateway::ClusterGateway,
    member_ids: Vec<u64>,
) -> Result<(), Box<dyn std::error::Error>> {
    let members: std::collections::BTreeSet<u64> = member_ids.into_iter().collect();
    #[cfg(feature = "raft-guarded-writes")]
    gateway
        .update_membership(MembershipChange::Voters(members))
        .await?;
    #[cfg(not(feature = "raft-guarded-writes"))]
    raft.change_membership(members, false).await?;
    tracing::info!("Membership changed successfully");
    Ok(())
}

/// Build the Raft configuration.
pub fn build_raft_config() -> Arc<Config> {
    let config = Config {
        heartbeat_interval: 500,
        election_timeout_min: 1500,
        election_timeout_max: 3000,
        // The first chunk is a JSON byte array and can expand fourfold.
        snapshot_max_chunk_size: crate::raft_network::snapshot_wire::CHUNK_BYTES as u64,
        install_snapshot_timeout: 5_000,
        ..Default::default()
    };
    Arc::new(config.validate().expect("Invalid Raft config"))
}
