# Raft failover runbook

Use this runbook for multi-node evaluation and failure drills.

## Current status

Use a disposable cluster for drills. The current tests exercise specific
failures on loopback. Network-level faults, extended failover under load
and operational membership changes still need validation.

## What is currently tested

Run the storage and server suites from the repository root.

```bash
cargo test -p omnikv-engine --test raft_cluster --locked -- --test-threads=1
cargo test -p omnikv-server --test cluster_multiprocess --locked -- --test-threads=1
```

The engine suite checks log replication, ordering, membership and snapshots
in one process. The server suite uses separate processes for leader death,
isolation and lost replies. See [distributed correctness](../distributed-correctness.md)
for the one-worker command and coverage limits.

## Operator expectations

Query `GET /cluster/status` on each reachable node with a `cluster` or
`admin` JWT. Compare `data.term`, `data.leader_id`, `data.members`,
`data.effective_voter_sets` and `data.last_applied_index`. Check each
voter set separately during a joint configuration. The local view can
include an uncommitted change. Nodes may disagree during an election or
partition. A leader ID is a routing hint. A green `/ready` can include
followers applying a [bounded number of locally committed entries](../cluster.md#traffic-readiness).
Probe `/ready/write` with a cluster or admin token to confirm
leadership and quorum. Use a dedicated drill key to verify a real commit.

## Leader failure drill

1. Start three voters and record their terms and leader IDs.
2. Write a unique marker through the leader. Record the index in the
   clustered TCP reply `OK: seq=<n>`. Wait for each voter's
   `last_applied_index` to reach at least `n` and read the marker locally.
3. Stop the leader and leave both other voters running.
4. Check both survivors for a new term and leader. During the election,
   `ERROR: NOT_LEADER no leader elected yet` means the responding node
   has no routing hint. Back off and query the survivors again.
5. Write a second marker under a different key through the new leader.
   Verify both values on both survivors.
6. Restart the old leader with its original identity and storage. With
   writes paused, compare applied indexes and verify both values locally
   before routing reads to it.

If a write times out or the connection closes before the reply, record
the outcome as unknown. Preserve the key and expected value for
reconciliation. See [TCP write outcomes](../cluster.md#tcp-write-outcomes)
before retrying.

## Network partition drill

1. Start a cluster with an odd number of nodes.
2. Isolate a minority partition.
3. Confirm the majority side elects or retains a leader.
4. Check that the minority cannot acknowledge a new write. Use a bounded
   client wait because an isolated former leader can keep a write pending.
5. Heal the partition.
6. Pause writes and compare applied indexes. Verify every acknowledged
   marker on every voter and reconcile writes with missing replies.

CI [isolates a live leader](../distributed-correctness.md#isolating-a-live-leader)
by returning HTTP 503 for peer RPCs. A separate test withholds replies
after replication. Neither exercises kernel-level packet loss.

## Incident response

When leadership is unknown, work through these checks.

1. Stop client writes.
2. Capture logs from all nodes.
3. Capture each node's cluster status, `/health`, `/ready` and
   `/metrics` (admin JWT required for metrics).
4. Check network connectivity between nodes.
5. Check clock and resource pressure.
6. Restart only one node at a time.
7. If a majority cannot be restored, recover from backup rather than forcing
   unsafe writes.

Keep Raft log keys under `__sys__/raft/` intact. Never copy one node's
data directory over another live node or force writes through a minority
partition. Preserve replica retention pins while peers catch up.

## Required future metrics

The status endpoint provides point-in-time observations. For monitoring
and alerts, collect time series for leader ID, term and applied index,
and add visibility into the following signals.

- Commit index
- Replication lag per peer
- Unreachable peers
- Snapshot install count and failures
- Membership change status

See [SLOs and alerts](slo-alerts.md) for alert examples.
