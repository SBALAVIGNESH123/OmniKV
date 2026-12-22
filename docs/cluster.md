# Cluster mode (Raft consensus)

OmniKV ships a real 3-node (or more) replicated mode: every client write
goes through Raft consensus before it is acknowledged, a leader is
elected among the nodes, and killing the leader triggers a failover
that keeps committed data. This page is the operating documentation.

The evidence that this works as described runs in CI:

- `cargo test -p omnikv-server --test cluster_multiprocess` runs three
  server processes. Separate tests kill the leader and [isolate a live
  leader](distributed-correctness.md#isolating-a-live-leader) from its peers.
- `scripts/cluster-compose-smoke.sh` — the same story with Docker
  containers (kill the leader container).
- `docker compose up` — the 3-node demo with Prometheus/Grafana.

## Enabling cluster mode

Two environment variables make a server a cluster member; both must be
set together (the config validator refuses a half-configured cluster):

```bash
OMNIKV_NODE_ID=1          # this node's Raft id (1, 2, 3, …)
OMNIKV_RAFT_ADDR=0.0.0.0:9090  # the BIND address for the peer listener
# When the bind address is a wildcard, peers also need the routable
# address to DIAL — see "Bind vs advertised address" below.
OMNIKV_RAFT_ADVERTISE_ADDR=node-1.example:9090
OMNIKV_RAFT_AUTH_TOKEN="a-random-32-byte-or-longer-shared-secret"
OMNIKV_RAFT_TLS=true
OMNIKV_RAFT_TLS_CA_PATH=/etc/omnikv/raft-ca.pem
```

Optional tuning (defaults suit tests and LANs):

```bash
OMNIKV_RAFT_HEARTBEAT_MS=500
OMNIKV_RAFT_ELECTION_MIN_MS=1500
OMNIKV_RAFT_ELECTION_MAX_MS=3000
```

A server started **without** these variables is a fully independent
single-node engine — no consensus machinery runs at all.

Every cluster member must use the same `OMNIKV_RAFT_AUTH_TOKEN`. Peer RPCs
without this credential are rejected before request deserialization or Raft
execution. Production mode also requires `OMNIKV_RAFT_TLS=true` and a CA
bundle in `OMNIKV_RAFT_TLS_CA_PATH`; the server certificate presented by each
node must contain the advertised hostname/IP in its SAN and permit both
server and client authentication. Nodes present their configured TLS identity
as a client certificate, and the peer listener requires a certificate issued
by the configured CA. Development mode may
use the explicit `OMNIKV_TLS_INSECURE_SKIP=true` opt-in with generated
self-signed certificates. Never use the development token or insecure TLS
verification in production.

## Bootstrap

Node 1 of a fresh cluster carries the complete initial membership in
`OMNIKV_RAFT_PEERS` (peer ids are assigned 2, 3, … in declaration
order):

```bash
OMNIKV_RAFT_PEERS="node-2.example:9090,node-3.example:9090"
```

Node 1 calls openraft's `initialize` with itself plus every peer as
voters, so nodes 2 and 3 are voters from the outset — they never pass
through openraft's learner path. They start with an empty log and become
live members as the leader's replication reaches them (the membership
entry first, then the log behind it). A node that restarts with
persisted membership re-joins automatically.

The `docker-compose.yml` demo wires exactly this: all nodes use the
same internal raft port (9090) on the private compose network, node 1
lists the other two, and each node advertises its compose hostname
(`omni-node-N:9090`) so peers can dial it. The consensus ports are NOT
published to the host — nothing off the compose network needs them
(Prometheus scrapes the client HTTPS port); keeping them private adds a
network boundary around consensus traffic (see "Known limitations").

### Docker Compose TLS / mTLS certificate mounts

Each `omni-node-N` service in `docker-compose.yml` mounts the host directory
`${OMNIKV_TLS_CERT_DIR:-./certs}` read-only into `/etc/omnikv/certs:ro`.
For production Compose deployments (`OMNIKV_MODE=production`), place the CA
bundle and node certificates/keys in that host directory and configure the
container-visible paths under `/etc/omnikv/certs`:

```bash
export OMNIKV_TLS_CERT_DIR=/etc/omnikv-host/certs
export OMNIKV_MODE=production
export OMNIKV_TLS_INSECURE_SKIP=false
export OMNIKV_RAFT_TLS=true
export OMNIKV_RAFT_TLS_CA_PATH=/etc/omnikv/certs/ca.crt
# Per-node certificates (SANs matching omni-node-1, omni-node-2, omni-node-3):
export OMNIKV_NODE1_TLS_CERT_PATH=/etc/omnikv/certs/node1.crt
export OMNIKV_NODE1_TLS_KEY_PATH=/etc/omnikv/certs/node1.key
export OMNIKV_NODE2_TLS_CERT_PATH=/etc/omnikv/certs/node2.crt
export OMNIKV_NODE2_TLS_KEY_PATH=/etc/omnikv/certs/node2.key
export OMNIKV_NODE3_TLS_CERT_PATH=/etc/omnikv/certs/node3.crt
export OMNIKV_NODE3_TLS_KEY_PATH=/etc/omnikv/certs/node3.key
# Or use a shared multi-SAN certificate via OMNIKV_TLS_CERT_PATH / OMNIKV_TLS_KEY_PATH.
```

Because the validator checks that `OMNIKV_TLS_CERT_PATH`, `OMNIKV_TLS_KEY_PATH`,
and `OMNIKV_RAFT_TLS_CA_PATH` exist inside each container at startup, always set
them to `/etc/omnikv/certs/...` paths (never unmounted host paths).

## Bind vs advertised address

`OMNIKV_RAFT_ADDR` is what the listener **binds** to; a wildcard
(`0.0.0.0:9090`) is correct inside a container. The address that goes
into cluster membership — what peers **dial** to reach this node — is
`OMNIKV_RAFT_ADVERTISE_ADDR`, falling back to the bind address when
unset. A wildcard must never be advertised: peers dialing `0.0.0.0:9090`
reach *themselves*, silently breaking votes, replication, and catch-up
toward this node after any failover or restart. The config validator
fails closed on a wildcard advertised address (explicit override or
inferred from the bind), naming the variable to set. A specific IP or
loopback bind needs no override; the container pattern (bind wide,
advertise the hostname) is exactly why the split exists.

## The write path

Every mutating client request — REST, QUIC, TCP, pgwire SQL, the
embedded API — lands in `OmniKV::commit_batch`, which (in cluster mode)
routes through the **cluster gateway**:

1. The gateway's single **flight lock** serializes proposals on the
   leader: at most one client write is in the air at a time.
2. SSI transactions re-run their full conflict validation **under that
   lock**, against the live committed history.
3. The write is proposed as ONE Raft log entry — atomic cluster-wide —
   with the transaction's **SSI commit record riding inside the command**.
4. The gateway waits until the entry is applied by the local state
   machine. The apply records the commit in the node's history — on the
   leader and on every follower, **still under the flight lock** on the
   leader, so the next writer's validation can never miss it. Because
   every node's apply records the same entry, the committed history
   converges cluster-wide: a node promoted after a failover already holds
   every pre-failover commit when it first leads, so a transaction that
   began before the failover still conflicts correctly with one committed
   by the previous leader. Each node stamps the record with its OWN apply
   marker — the sequence at which the write became visible there, the same
   number space its own transactions snapshot. A node that catches up by
   **snapshot install** instead of log apply never applies those entries,
   so the snapshot envelope carries the committed history too, stamped with
   the sender's markers (all ≤ the envelope's `max_seq`, which the installer
   bumps its own counter past, keeping the carried records ordered below its
   own future commits).
5. Only then is the client acknowledged. The ack means: **durable on a
   quorum and applied on this node (the leader)**. It does NOT mean every
   follower has applied it yet — followers apply asynchronously and their
   reads can lag by one replication round (see Read semantics). The
   entry's atomicity is never in question (one Raft log entry, applied in
   order everywhere), only the *timing* on followers.

Followers reject TCP writes with `ERROR: NOT_LEADER`. If the node knows
a leader, the reply includes its ID. Treat that ID as a routing hint
because leadership can change again.

The flight lock serializes proposals, but it does not bound how many
client requests are *waiting* on one: REST/QUIC handlers are async and
park their own runtime's worker while a proposal runs. Consensus
(openraft's internal tasks — heartbeats, elections, replication, the
apply loop — and the peer RPC listener) therefore runs on a **dedicated
consensus runtime**, never the client-facing server runtime. Any number
of concurrent writers can park server workers without starving the tasks
that must finish their proposals to unpark them; the failover test drives
16 concurrent writers through the leader as part of its evidence.

## Read semantics

Local reads use the node's applied state. The leader applies a write
before acknowledging it. Followers can lag, and an isolated former leader
can miss writes committed by the new majority. A successful TCP `GET`
does not confirm that the node still has quorum.

Each clustered TCP listener admits up to 16 concurrent `SET` and `DELETE`
commands combined. At capacity it returns `ERROR: BUSY` before submitting
another write to Raft. Retry with backoff. Admitted writes can still wait
for quorum without a proposal timeout. Tokio can serve other sessions
during that wait. Reads and standalone writes use no write slots.

For topology (not data), `GET /cluster/status` requires a `cluster` or `admin`
JWT and reports `mode`, `node_id`, `leader_id`, `term`, `last_applied_index`,
and the member list. `/health` and `/ready` remain public liveness endpoints;
topology is protected because member addresses and leadership state are
operationally sensitive.

## Failover

When the leader dies (process crash, `docker kill`, host loss), the
remaining nodes elect a new leader after the election timeout (default
1.5–3 s; the smoke tests override to 150–600 ms). Committed data is
never lost: a write is only acknowledged after a quorum stored it, so
any electable leader holds everything the old leader acknowledged.

If the connection drops or a client times out while waiting for a write
reply, the outcome is **unknown**. A write can reach a quorum before the
leader learns that replication succeeded. It can then become visible
[after failover](distributed-correctness.md#losing-replication-replies)
without a client retry. A local `GET` can miss that write while a node
catches up. Reconcile the application state before replaying a write
that could overwrite a newer value.

## Known limitations

- **Peer identity is CA-scoped.** Production uses mutual TLS 1.3 and the
  shared bearer token. Certificates are checked against the peer CA, rather
  than mapped individually to Raft node IDs. Use a dedicated cluster CA and
  keep the consensus port private.
- **One write in flight cluster-wide.** The flight lock trades write
  throughput for a gap-free serialization point. Pipelined proposals
  are not implemented yet.
- **Follower reads lag.** See Read semantics above. Read-index
  (linearizable follower reads) is follow-up work.
- **Membership changes are restart-scoped.** Initial membership comes
  from node 1's env; adding/removing nodes at runtime needs the
  operator flow (add-learner / change-membership), which is follow-up
  work (the engine-side helpers exist in `raft_init.rs`).
- Jepsen testing, silent network loss, clock skew and long soaks remain open.
