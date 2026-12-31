//! A read index is valid for one request in one committed Raft configuration.

use super::{ClusterGateway, Coordination};
use crate::raft_impl::OmniRaft;
use openraft::{BasicNode, LogId, Vote};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::time::timeout;

pub const PATH: &str = "/raft/read-index/v1";
pub const HEADER: &str = "x-omnikv-read-index";
const DEADLINE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct View {
    vote: Vote<u64>,
    membership: LogId<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadRequest {
    reader: u64,
    view: View,
    nonce: u64,
}

async fn current(raft: &OmniRaft, reader: u64) -> Option<(View, BasicNode)> {
    let local = raft.metrics().borrow().id;
    raft.with_raft_state(move |state| {
        let vote = *state.vote_ref();
        let leader = vote.leader_id.node_id;
        let config = state.membership_state.committed();
        let membership = (*config.log_id())?;
        if !vote.committed || state.membership_state.effective().log_id() != &Some(membership) {
            return None;
        }
        let [voters] = config.membership().get_joint_config().as_slice() else {
            return None;
        };
        if ![local, leader, reader].iter().all(|id| voters.contains(id)) {
            return None;
        }
        let node = config.membership().get_node(&leader)?.clone();
        Some((View { vote, membership }, node))
    })
    .await
    .ok()?
}

async fn confirm(raft: &OmniRaft, request: &ReadRequest) -> Option<u64> {
    let leader = request.view.vote.leader_id;
    if raft.metrics().borrow().id != leader.node_id {
        return None;
    }
    let required = raft.ensure_linearizable().await.ok()??;
    if required.leader_id != leader
        || required.index < request.view.membership.index
        || current(raft, request.reader).await?.0 != request.view
    {
        return None;
    }
    Some(required.index)
}

impl ReadRequest {
    /// Only the leader can answer a peer. Never forward a forwarded request.
    pub async fn answer(&self, raft: &OmniRaft) -> Option<String> {
        let coordination = Coordination::for_node(raft.metrics());
        let _slot = coordination.read_slots.try_acquire().ok()?;
        let index = timeout(DEADLINE, confirm(raft, self)).await.ok()??;
        Some(format!("{}:{index}", self.nonce))
    }

    pub(crate) fn parse_reply(&self, reply: &str) -> Option<u64> {
        let (nonce, index) = reply.split_once(':')?;
        let index = index.parse::<u64>().ok()?;
        (nonce.parse::<u64>().ok()? == self.nonce
            && index >= self.view.membership.index
            && index > 0)
            .then_some(index)
    }
}

impl ClusterGateway {
    /// Confirm a fresh quorum and wait for this voter to apply its read index.
    /// Callers must acquire their storage snapshot after this returns.
    pub async fn quorum_read_index(&self) -> Option<u64> {
        let _slot = self.coordination.read_slots.try_acquire().ok()?;
        timeout(DEADLINE, self.read_index()).await.ok()?
    }

    async fn read_index(&self) -> Option<u64> {
        let raft = &self.raft;
        let reader = self.coordination.metrics.borrow().id;
        let (view, leader) = current(raft, reader).await?;
        let request = ReadRequest {
            reader,
            view,
            nonce: rand::random(),
        };
        let index = if reader == view.vote.leader_id.node_id {
            confirm(raft, &request).await?
        } else {
            self.peer_network
                .as_ref()?
                .read_index(&leader, &request)
                .await?
        };

        let applied = raft
            .wait(None)
            .applied_index_at_least(Some(index), "quorum read")
            .await
            .ok()?
            .last_applied?;
        // A matching index alone cannot identify the log after an election.
        if applied.leader_id != view.vote.leader_id || current(raft, reader).await?.0 != view {
            return None;
        }
        Some(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_stale_or_malformed_read_indexes() {
        let vote = Vote::new_committed(4, 2);
        let request = ReadRequest {
            reader: 3,
            view: View {
                vote,
                membership: LogId::new(vote.leader_id, 7),
            },
            nonce: 123,
        };
        assert_eq!(request.parse_reply("123:7"), Some(7));
        for reply in [
            "124:7",
            "123:6",
            "123:0",
            "123:",
            "123:7:8",
            "123:7,123:8",
            "7",
        ] {
            assert_eq!(request.parse_reply(reply), None, "{reply}");
        }
    }
}
