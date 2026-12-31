# Distributed correctness

OmniKV tests Raft with a deterministic single-process harness and with
three server processes exchanging peer RPCs over loopback.

## Current guarantee boundary

The current automated evidence supports these lower-level properties:

- committed Raft log entries can be replicated and applied consistently across
  multiple `OmniRaftStorage` instances;
- stale minority-partition entries are not treated as committed data in the
  tested partition scenarios;
- majority-side entries converge to lagging replicas after a partition heals;
- committed data and Raft metadata survive node reopen/restart scenarios;
- membership add/remove/re-add flows catch nodes up in the current harness;
- snapshot install can recover a lagging node after leader log compaction, then
  survive restart and continue applying post-snapshot logs.

The multi-process suite covers leader election, consensus-gated TCP writes,
leader death, isolation of a live leader and lost replication replies.
The partition tests use development HTTP on loopback. They exercise
individual writes, local reads and quorum reads. They do not establish serializability
for transactions spanning a leadership change. See [the write path](cluster.md#the-write-path)
for how SSI history is replicated.

## Consistency semantics currently expected

For the tested Raft path:

- a successful TCP write reply requires commitment and local application
  on the leader. [A missing reply](cluster.md#tcp-write-outcomes) leaves
  the outcome unknown to the client;
- minority-only writes are treated as uncommitted and must not be surfaced as
  durable committed data after reconciliation;
- lagging nodes must either catch up from retained logs or install a snapshot;
- after reconciliation, all reachable nodes should agree on the committed
  key/value state for the tested key ranges.

Default TCP and REST key reads and scans can be stale on a partitioned
node, including a former leader. Use [quorum reads](cluster.md#quorum-reads)
to require fresh confirmation and local application.

## Automated evidence

Run the same Raft suites as CI. The final command limits the server's
client runtime to one worker. The proxies run on their own runtime.

```bash
cargo test -p omnikv-engine --test raft_cluster --locked -- --test-threads=1
cargo test -p omnikv-server --test cluster_multiprocess --locked -- --test-threads=1
TOKIO_WORKER_THREADS=1 cargo test -p omnikv-server --test cluster_multiprocess --locked -- partition:: --test-threads=1
```

### Isolating a live leader

The partition test advertises a local HTTP proxy for each Raft peer.
After a write reaches all three nodes, the proxies reject RPCs to and
from the leader with HTTP 503. Client TCP connections stay open. The
test observes an attempted replication of the minority write and traffic
in the opposite direction. With a pending `SET` and 15 pending `DELETE`
commands, the isolated leader must reject excess writes with `BUSY`
and still serve local reads. The other two nodes elect a leader and commit
a different write. The isolated node can still serve its earlier value,
but cannot see the new majority write or its own pending proposal.
For that write, a local lookup on the isolated node returns `NOT_FOUND`.
`QGET` returns `ERROR: QUORUM_UNAVAILABLE` there and the committed value
on the new leader.

After reconnection, all 16 pending writes must return `NOT_LEADER` within
10 seconds. Once all nodes apply a fresh write, each must
contain the earlier acknowledged values and lack the minority key.
This schedule exercises explicit RPC failures in development mode.
It leaves silent packet drops, asymmetric links, clock faults and
general history checking open.

### Quorum reads across repeated elections

The three-process test runs three elections after startup. In each round
the proxy holds a successful read-index reply to a follower. It isolates
the leader, waits for the majority to acknowledge a new version and then
releases the reply. The pending read must return `QUORUM_UNAVAILABLE`,
whether the old confirmation was rejected or the request timed out.
The isolated leader must also refuse a fresh `QGET`.

After reconnection the test holds another follower reply while two TCP
clients update the same key. The proxies pause replication of the first
proposal until the second client has sent its write. The first reply must
name the log index observed by the proxy. The second index must be higher.
The healthy leader reads the latest value before the proxy releases the
follower reply. This time the follower read must succeed.

Each write uses a distinct value. The checker maps values to acknowledged
Raft log indexes and records client invocation and completion order with
one logical clock. It rejects duplicate indexes, unknown values, reads
that finish before their write starts and any operation that goes behind
an already completed operation. Overlapping reads may finish out of order.
All three voters must return the final value after each round.

This schedule covers overlapping client requests after each election.
The gateway still serializes proposals. The test uses one key without TTL
and requires both write acknowledgements.

### Overlapping writes across a leader change

Two three-voter tests start with an acknowledged value of `one`. A client
sends `SET partition:unanswered two` to the leader. While that request is
still pending, the other two voters elect a leader. Both voters must
return the expected value from `QGET` before the next write.

| Where the proxy intervenes | Expected value |
| --- | --- |
| It isolates the leader before the write and observes the blocked proposal. | `one` |
| Both followers accept the same entry and a retry. The proxy withholds their replies, then isolates the leader. | `two` |

The new leader must acknowledge `three` at a higher log index while the
first client is still waiting. Both majority voters must read `three`
and the isolated leader must refuse a quorum read. The test disconnects
the first client without a reply and restores the links. All three voters
must return `three` on quorum reads, then retain it locally and on quorum
reads after applying a later write to a different key.

The proxy distinguishes the two outcomes. The first client sees the
same missing reply in both cases. Neither test retries the client write.

### Losing replication replies

The proxies forward the leader's AppendEntries requests but withhold
the replies, including responses to retries and heartbeats. The test
requires each follower to return Raft `Success` for the target `SET`
and a retry. The log ID and full command payload must match across
both followers and their retries. Waiting for retries distinguishes a
lost reply from killing the leader while replies are still in transit.

Before the leader dies, the key must still be absent from local reads
on all three nodes. The test kills the leader and checks that the TCP
client disconnects without receiving a write reply. Both survivors
must expose the write before the client submits any further writes.
They must then apply a fresh write and retain both earlier values.

This exercises an ambiguous client outcome at the RPC layer on loopback.
It does not simulate packet loss at the kernel or test retry deduplication.

### Restarting both followers before recovery

A separate test uses the same lost-reply sequence. The proxies block
peer traffic before the leader dies. The test then kills both followers
before restarting either one, so no server retains an in-memory copy.

With the servers stopped, the test copies each follower's base, heap,
active WAL and SSTables into a separate temporary directory. It redirects
the copied manifest to those files and runs normal engine recovery there.
The Raft log reader must return the exact entry accepted by the followers,
including the command payload. Opening a database can repair a WAL tail,
so the test leaves the original files untouched for the server restarts.

Each follower reopens its original data directory with the same node ID.
While the proxies still block all peer traffic, they inspect vote
requests from each restarted node. Each candidate must report the same
last log ID that both followers accepted for the unanswered write. Local
reads must still show the earlier acknowledged key and omit the pending
key. After reconnecting, the two voters must expose the unanswered write
without a client retry, then replicate another write.

The offline check covers the persisted entry. The vote check covers the
log ID reported by each restarted server. The client observes the value
after election.
Killing the processes leaves the OS page cache intact, so this test does
not establish power-loss durability.

CI repeats the partition tests with one worker on each server's client
runtime. The dedicated Raft runtime still has four workers per server
and the shared proxy runtime has two.

### Coverage summary

| Area | Evidence |
| --- | --- |
| Log replication | 3-node replication and log consistency checks |
| Leader failover | leader crash/recovery and leader-under-load scenarios |
| Partitions | Live leader isolation and lost AppendEntries replies in separate processes. The single-process harness also covers asymmetric and cascading cuts. |
| Snapshot catch-up | simulated snapshot catch-up plus real snapshot install after partition, compaction, and restart |
| Membership | add, remove, re-add, scale-out, and data-integrity scenarios |
| Restarts | rolling restart, full cluster restart, and post-restart writes |
| Ordering | logical Raft index ordering despite local sequence skew |
| Quorum reads | A voter reads an acknowledged write and delete through the Rust client. TCP reads cover leader death, isolation and a single-key history across three elections. |

## Non-goals for the current release

The multi-process suite kills the leader after an acknowledged write
and, in a separate test, [while a client awaits a reply](#losing-replication-replies).
The following areas still need validation.

- Recovery across repeated crashes, real packet loss, asymmetric network
  delays, disk stalls and combinations of these faults.
- Jepsen-grade linearizability under process and network faults.
- Leader leases and randomized multi-key histories with ambiguous writes.
- Long-running split-brain resistance under continuous client traffic.
- Snapshot transfer over real network streams.
- Monitoring for commit index, peer lag and snapshot failures.
  The [status endpoint](cluster.md#read-semantics) already exposes the
  local leader ID, term and last applied index.

## Production-readiness requirements before stronger claims

Before OmniKV is marketed as production HA, collect additional evidence:

1. Extend partition testing to packet loss, asymmetric links and repeated cuts.
2. Linearizable read/write checks against a generated history.
3. Long-running failover soak under continuous write and read traffic.
4. Snapshot transfer tests over real transport with interrupted transfer and
   retry.
5. Membership change tests while writes continue.
6. Native Raft health metrics and alerts.
7. A documented client routing policy for leader-only writes and safe reads.

Until those are complete, describe OmniKV's distributed mode as an active
hardening area with meaningful lower-level Raft evidence, not as a fully proven
production HA database.
