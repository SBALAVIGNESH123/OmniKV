# Cluster mode (Raft consensus)

In a three-voter OmniKV cluster, a leader must replicate a new entry
to at least one other voter to commit it. If the leader fails, the other
two nodes can elect a replacement while they can communicate. A lone node
may still serve local reads. See [TCP write outcomes](#tcp-write-outcomes) for how to
handle a missing reply.

CI exercises two setups.

- The [multi-process suite](distributed-correctness.md#automated-evidence)
  covers leader death, live isolation and lost replication replies.
- `scripts/cluster-compose-smoke.sh` uses `docker-compose.cluster-smoke.yml`
  to check replication and failover after killing the leader container.
  The separate `docker-compose.yml` includes Prometheus and Grafana.

## Upgrading from OpenRaft 0.9.24

OpenRaft 0.9.26 includes the
[quorum and snapshot fixes from 0.9.25](https://github.com/databendlabs/openraft/releases/tag/v0.9.25).
An older leader could commit an entry before a quorum had accepted it.
An older follower could keep using a membership change after
a snapshot removed the log entry that contained it.

The upgrade cannot repair earlier divergence. Snapshot catch-up can
overwrite the only copy of an acknowledged write. A successful install
can also remove the rollback directory.

1. **Pause client writes and stop replication.** Keep disconnected
   replicas offline. Before upgrading, restarting or reconnecting any
   replica, preserve every voter and learner separately. For filesystem
   copies, shut down every replica process cleanly before copying any
   data directory and WAL. Alternatively, take a
   [verified backup with the WAL](runbooks/backup-restore.md) of each
   replica. Label each copy with its node ID and store it outside the
   live data directories.
2. Keep Raft peer traffic blocked throughout the upgrade. Do not use a
   rolling restart that lets patched and unpatched replicas communicate.
   Verify that every voter and learner is running the patched build
   before restoring peer connectivity. Then let replication catch up
   with client writes still paused.
3. Query `GET /cluster/status` directly on every replica with a `cluster`
   or `admin` token. Compare `data.effective_voter_sets` with the intended
   configuration. For a stable three-voter cluster, expect `[[1,2,3]]`
   if the voter IDs are 1, 2 and 3. A missing field, an empty list or
   an unexpected joint configuration requires investigation.
4. Check each replica's data against the application's record of
   acknowledged writes. Matching voter sets and applied indexes alone
   cannot establish that the data agrees. Keep writes paused until all
   checks pass. Investigate discrepancies using the pre-upgrade copies.

## Enabling cluster mode

Set `OMNIKV_NODE_ID` and `OMNIKV_RAFT_ADDR` together to enable Raft.
Each voter needs a distinct ID and its own data directory. With both
settings absent from the effective configuration, the server runs in
standalone mode. This example shows node 1's peer settings. Also set
the [initial membership](#bootstrap) on a fresh cluster and supply the
[server credentials](configuration.md) required by your deployment.

```bash
export OMNIKV_NODE_ID=1
export OMNIKV_RAFT_ADDR=0.0.0.0:9090
export OMNIKV_RAFT_ADVERTISE_ADDR=node-1.example:9090
export OMNIKV_RAFT_AUTH_TOKEN="${OMNIKV_RAFT_AUTH_TOKEN:?set the shared peer secret}"
export OMNIKV_RAFT_TLS=true
export OMNIKV_RAFT_TLS_CA_PATH=/etc/omnikv/raft-ca.pem
export OMNIKV_TLS_CERT_PATH=/etc/omnikv/node-1.crt
export OMNIKV_TLS_KEY_PATH=/etc/omnikv/node-1.key
```

The server uses these defaults in milliseconds.

```bash
export OMNIKV_RAFT_HEARTBEAT_MS=500
export OMNIKV_RAFT_ELECTION_MIN_MS=1500
export OMNIKV_RAFT_ELECTION_MAX_MS=3000
export OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS=5000
export OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB=256
```

Every cluster member must use the same `OMNIKV_RAFT_AUTH_TOKEN`. The peer
listener checks it before deserializing the request. Production requires
a non-default secret of at least 32 bytes, `OMNIKV_RAFT_TLS=true` and a
CA bundle in `OMNIKV_RAFT_TLS_CA_PATH`. Each node presents its configured
TLS identity to peers as both server and client. Its certificate must
support both uses and include the hostname or IP that peers dial in its
SAN. The listener verifies client certificates against the configured CA.
Production clusters reject `OMNIKV_TLS_INSECURE_SKIP=true`.

## Bootstrap

Give each node a dedicated directory. Before a node with no Raft records
starts, OmniKV persists a local ownership marker. This prevents embedded
opens after shutdown, even before the first vote. It creates no vote or
membership. A snapshot install replaces the marker with Raft metadata
that also blocks embedded opens.

Give every initial voter the same ordered list of advertised addresses.
Fresh voters require this list in development and production, including
node 1 in a one-voter Raft cluster. Standalone servers without Raft are unaffected.
Position 1 belongs to node 1, position 2 to node 2, and so on.

```bash
export OMNIKV_RAFT_BOOTSTRAP_VOTERS="node-1.example:9090,node-2.example:9090,node-3.example:9090"
```

On a fresh store, each voter checks its ID and requires an exact match
between its advertised address and the entry at that position. Use the
same spelling on every node. Only node 1 initializes membership. Other
voters wait for replication. These checks cannot detect different lists
on other hosts or verify reachability.

For a new learner joining an existing cluster, assign an unused ID above
1, set `OMNIKV_RAFT_JOIN_AS_LEARNER=true`, and omit both bootstrap lists.
Set its advertised address to the endpoint you pass to `add_learner`.
The flag leaves a fresh process waiting for admission. Only the leader
can add it to the cluster. Keep it out of client routing during recovery.
The flag does not demote an existing voter or prevent later promotion.

On upgrade, replicas with persisted membership use that state. Editing a
bootstrap list does not change membership. A node above ID 1
with a saved vote but no membership still needs a voter list or an explicit
learner role. [Node 1 stops in this state](#node-1-without-membership).

To migrate a development setup that used only `OMNIKV_RAFT_PEERS`, set
`OMNIKV_RAFT_BOOTSTRAP_VOTERS` on each fresh voter before starting it.
Include the local address at its ID position. For a one-voter cluster,
use that voter's advertised address as the entire list. You can omit
`OMNIKV_RAFT_PEERS`. If nonempty it must match the voter list with the
local entry removed. Keep existing stores intact.

Both Compose files supply the full voter list and per-node peers. The Raft
ports stay on the private network. Prometheus targets the client HTTPS port.
The bundled scrape configuration does not supply the admin bearer token
required by `/metrics`. Configure authenticated scraping before relying
on dashboards.

### Node 1 without membership

Node 1 exits with status 1 if Raft has a saved vote or log entries but no
membership. It cannot initialize that store, and the other fresh voters
wait for replication. Changing the voter list cannot repair this state.

1. Stop automatic restarts. Preserve the directory, including the manifest
   and WAL. Never clear a vote, edit Raft keys or copy a peer's store.
2. Check the node ID, volume mount, manifest and WAL paths. If the wrong
   volume was mounted, reconnect node 1's original intact storage with
   membership. Ensure no other process is using that identity before
   restarting. Verify membership and replication before routing traffic.
3. If the original state is unavailable or the cluster history is uncertain,
   keep node 1 offline and follow the [incident runbook](runbooks/raft-failover.md#incident-response).
   Never bootstrap an empty node 1 to recover an existing cluster.
4. Only for a confirmed new deployment with no prior cluster or accepted
   writes, stop all participants and retry bootstrap with separate, unused
   data directories for every voter. Keep the previous directories intact.

### Docker Compose TLS / mTLS certificate mounts

Each `omni-node-N` service in `docker-compose.yml` mounts the host directory
`${OMNIKV_TLS_CERT_DIR:-./certs}` read-only into `/etc/omnikv/certs:ro`.
Compose also requires `OMNIKV_JWT_SECRET`, `OMNIKV_BOOTSTRAP_ADMIN_KEY`
and `OMNIKV_RAFT_AUTH_TOKEN`. For production mode, place the CA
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

`OMNIKV_RAFT_ADDR` binds the local listener to an IP and port.
`OMNIKV_RAFT_ADVERTISE_ADDR` defaults to that address. The validator
rejects wildcard advertised addresses. For a bind like `0.0.0.0:9090`,
set a reachable hostname or IP and port explicitly. Loopback only works
when the peers share a network namespace.

### Listener failures

OmniKV binds HTTP, QUIC, PgWire and TCP before starting Raft. A bind
failure or an unexpected exit of any listener, including the Raft
listener, ends the process with a nonzero status. A supervisor can
restart it on failure. Check the named listener and address before
retrying a persistent bind error. `All listeners bound` confirms socket
setup only. Check for a leader and replication progress separately.

PgWire retries interrupted accepts and dropped connections. A fatal
accept error, including file descriptor exhaustion, stops the server.
If this recurs, check the process descriptor limit and open connections
before restarting.

## The write path

In cluster mode, key-value writes over REST, QUIC and TCP use the
same Raft gateway as PgWire SQL writes and embedded API writes on
the clustered engine. The reply formats and timeout behavior below
describe the TCP command interface.

A clustered TCP `SET` or `DELETE` creates a batch and calls
`OmniKV::commit_batch`. The cluster gateway serializes proposals on
**that node** with a lock held through local apply. An isolated former
leader can still have a pending proposal while a new leader commits
writes on the majority side.

1. The gateway proposes a nonempty batch as one Raft log entry.
2. The leader waits for commitment and local application. Followers
   apply committed entries independently and may lag.
3. In clustered mode the `seq` in a successful TCP write reply is the
   Raft log index. Compare it with a voter's `last_applied_index` to
   check apply progress. The storage engine tracks local sequences separately.

For SSI transactions, the gateway validates conflicts under the same
lock and includes the commit record in the replicated command. Each
node records the transaction in its history with its local apply marker.
Snapshots also carry committed history for nodes that catch up by
installing a snapshot.

Raft runs on a dedicated Tokio runtime. The TCP server marks synchronous
clustered writes as blocking work so other sessions can run while a
write waits for quorum. Each listener admits up to 16 concurrent `SET`
and `DELETE` commands combined. The server checks authorization and
the per-identity rate limit before acquiring a write slot. A write
refused for lack of a slot still consumes a rate-limit token. Reads
and standalone writes use no write slots.

## TCP write outcomes

| What the client sees | Meaning and next step |
| --- | --- |
| `OK: seq=<n>` or `DELETED: seq=<n>` | The leader committed and applied the write. A follower may still serve an older value. |
| `ERROR: NOT_LEADER the leader is node <id>` | Use the ID as a routing hint. Leadership can change before the next attempt. |
| `ERROR: NOT_LEADER no leader elected yet` | This node has no leader ID to offer. Back off and check another reachable voter. |
| `ERROR: BUSY` | A full TCP write budget rejects the command before it reaches Raft. A storage write stall also uses this reply. Back off before retrying. |
| `ERR RATE_LIMITED retry_after_ms=<n>` | The identity exceeded its rate limit. Wait for the indicated interval. |
| Connection lost or client deadline expired while awaiting a reply | The outcome is **unknown**. Reconcile the operation before replaying it. |

A timeout does not cancel an admitted write. A write may reach a quorum
before the leader learns that replication succeeded. The new leader can
then [apply it after failover](distributed-correctness.md#losing-replication-replies)
without a client retry. A local `GET` can miss that value. Replaying
a `SET` or `DELETE` blindly could overwrite or remove a newer value.
Use `QGET` to check the current value. Once another writer has
[overwritten the key](distributed-correctness.md#overlapping-writes-across-a-leader-change),
that value alone cannot tell you whether the earlier write took effect.

## Guarded batches in the embedded engine

The optional `raft-guarded-writes` feature adds
`OmniKV::commit_batch_after_raft_index(&batch, after)`. It restricts a
nonempty batch to one position in the cluster log. The client-facing
network APIs keep their existing behaviour.

Raft encodes keys as JSON strings. Both ordinary and guarded Raft writes
reject a batch before proposal if any set or delete key is invalid UTF-8.
The rejection leaves the saved position available unless another entry
consumes it.

**Upgrade all voters and learners before recording support or issuing
guarded writes.** All builds of this version can apply both `OMNI_AT_V1`
and `OMNI_PROTOCOL_V1`. Older binaries may skip entries they do not
understand and silently diverge. Use a compatible build for recovery tools
as well as servers.

In a multi-node deployment, pass a clone of the authenticated `OmniNetwork`
used by OpenRaft to `ClusterGateway::with_peer_network`. The server does this
when built with the feature. Before submitting a guarded batch, the gateway
probes every other voter and learner in parallel. Every voter must respond
with its expected ID and guarded write support, even when a quorum is
reachable. An unavailable learner blocks the write unless the leader has
[recorded support](#recording-guarded-write-support) for this membership.
A membership change during the checks invalidates admission.

Allow authenticated `GET /raft/guarded-v1/capability`,
`POST /raft/guarded-v1/append` and `POST /raft/guarded-v1/protocol/append`
on the Raft listener. Replication uses the protocol route for batches
containing a protocol record, including batches that also contain guarded
writes. Other batches with guarded writes use the guarded append route.
The same rules apply during catch-up. There is no fallback to the legacy
route. Mixed versions are unsupported for both operations.

### Recording guarded write support

After upgrading all replicas, an embedded operator can ask the leader
to record which membership passed the compatibility check. Run this
with `raft-guarded-writes` enabled and a stable voter configuration.

```rust
let index = gateway.record_guarded_protocol()?;
let record = db.guarded_protocol_record()?;
```

The leader checks every other voter and learner for its expected node ID
and support for both guarded writes and protected protocol records.
The capability endpoint must return `x-omnikv-protocol-record: 2`.
Version 1 peers understand the record but lack storage downgrade protection.
A successful call returns the locally applied index of an
`OMNI_PROTOCOL_V1` entry.
The entry consumes a log position when the leader appends it. Checks that
fail before submission consume no position. If the reply is lost after
submission, the entry may still commit. A retry checks peers again and
can append a second observation. Reconcile outstanding guarded writes
before recording support.

All builds can apply and read the record. The local read returns the
observed version, the membership log ID and the log ID of the observation.
It briefly excludes local writes to read both metadata keys consistently.
Reserve it for occasional operator checks.
A follower can lag. Every membership entry clears the observation, even
if the same node IDs rejoin.

Installing a snapshot without a protocol record clears any local observation.
The installer rejects a record that disagrees with the snapshot version,
membership or applied position.

#### When a learner is offline

Record support while all peers are reachable. If one or more learners
later become unavailable, the leader can still submit a guarded batch.
It checks the local record against the applied Raft state and requires
the same stable membership to be both effective and committed. After an
election the new leader can use its own applied copy of the record.
When all peers pass their live checks, no record is required.

Each guarded write can wait up to two seconds for a learner's probe.
The leader can use the record if a probe times out, the connection is
refused, reset or aborted, or the network or host is unreachable. It
also accepts HTTP 503 without capability headers as an outage. Failed
authentication, a wrong node ID or an unsupported endpoint still blocks
the write.

The record describes support at probe time. It does not show that the
learner received the record or any later writes. Keep a returning learner
out of client routing until it catches up. Recording support again and
promoting a learner still require live checks.

If the leader has purged entries that a learner needs, it sends a
snapshot before resuming log replication. If logs have been purged,
OpenRaft rebuilds the snapshot from the applied state during startup.

When a leader resumes with peers and no log entries left after the
purge, the server proposes one no-op. This lets it discover which peers
need a snapshot even if clients send no writes. The no-op requires a
quorum and consumes a log position. Retry outstanding guarded writes
with their original indexes. Embedded callers can use
`raft_init::start_node` for the same startup behavior.

#### Snapshot transfers and memory

Each replica keeps its latest built or installed snapshot in memory.
Senders reading the same snapshot share one serialized buffer. Each
`OmniNetwork` and its clones share two outbound transfer slots. Additional
sends wait in arrival order. Slow peers and retries can delay other
transfers. Votes, log replication and capability probes use no slots.

The server and `raft_init::build_raft_config()` default to 256 KiB chunks
and five seconds per chunk. The final request includes installation of
the entire snapshot on the receiver. A timeout can restart the transfer
even if the receiver finished installing it. On high-latency links,
smaller chunks cost more round trips.

Set `install_snapshot_timeout_ms` under `[raft]` or override it with
`OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS` on every potential leader.
Older servers reject unknown TOML fields. Upgrade them before adding the
key to a shared file. The valid range is 1 to 4,294,967,295 milliseconds.
Allow time for a round trip and a full install under peak disk load.
Longer timeouts can tie up transfer slots when a peer stops responding.

Embedded callers can set OpenRaft's `install_snapshot_timeout` in
milliseconds. This is the hard limit per attempt. Both snapshot routes
use OpenRaft's earlier soft deadline for HTTP so the sender can report
a timeout and retry the same chunk. In OpenRaft 0.9.26 the default
five-second budget gives HTTP 3.75 seconds. A 20-second budget gives
HTTP 15 seconds. The connection limit is still five seconds within
that budget. Check peer proxy timeouts when raising the deadline.

Set `snapshot_chunk_size_kib` under `[raft]` or override it with
`OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB` (64 to 4096 KiB). The default is
256 KiB. Larger chunks reduce the number of round trips and increase
per-request memory, serialization time and transfer time. The leader's
setting controls the OpenRaft chunk size. Receivers accept raw payloads
up to their own setting or 256 KiB, whichever is larger.

Rust callers listing every field of `omni_engine::config::RaftConfig`
should add `install_snapshot_timeout_ms: None` and
`snapshot_chunk_size_kib: None` to keep the defaults.

The first request uses JSON on `POST /raft/snapshot`. Each JSON
request carries at most 256 KiB of snapshot data before encoding.
A receiver can opt in to raw continuations with one `x-omnikv-snapshot: raw-v1`
response header. Each continuation on `POST /raft/snapshot/v1` carries
a JSON header line with the vote, metadata, offset, completion flag and
byte count, followed by the raw bytes. The raw route allows a 64 KiB
header, one newline and a bounded payload. Larger payloads require
one valid `x-omnikv-snapshot-max-bytes` response header. Absent,
ambiguous or invalid limits leave the 256 KiB raw limit in effect.
The sender splits each OpenRaft chunk to fit the peer's limit. If the
header is too large it uses JSON. Both routes require peer authentication.

All requests for one OpenRaft chunk share a single attempt deadline.
For example, a 1 MiB chunk needs four requests to a 256 KiB peer.
Budget for all four round trips and the final install. On slow links,
reduce the chunk size or increase the deadline. After a transient
failure the sender resumes at the first unacknowledged frame.

If the final reply is lost, a receiver that has closed the stream can
acknowledge a retried continuation within its raw payload limit. It checks the
current vote, committed position, snapshot metadata and exact bytes
from the requested offset to the end of the installed snapshot.

If the receiver has lost the stream and cannot verify an installed
tail, it returns HTTP 409 with `x-omnikv-snapshot: restart-v1`.
On a continuation, the sender clears its saved offset and renegotiates
from byte zero. It allows one immediate restart per full transfer.
Further mismatches use the bounded Raft retry policy. A generic HTTP
409 or 500 cannot trigger an immediate restart.

Allow both paths through peer proxies. If a raw payload above 256 KiB
gets HTTP 413, the sender retries from the same offset with at most
256 KiB of raw data per request for the rest of that transfer. The
retry shares the original attempt deadline. Allow room for the raw
header and newline as well as the payload.

If the raw route returns HTTP 404 or 405, the sender retries from the
same offset in bounded JSON requests and stays on JSON for that transfer.
Other errors, including HTTP 413 at or below 256 KiB, follow the normal
Raft retry policy. Peers without raw support keep using JSON.
Negotiation starts over at offset zero. The sending node
controls the chunk size and timeout, so an old leader retains its
previous limits until upgraded.

Budget for a full buffer on the receiving replica, plus working memory
to build or install a snapshot. A queued or active sender can keep an
older snapshot alive after the replica builds a new one. Each active
sender also needs space for chunks and their HTTP request bodies.

The Prometheus gauges below cover the whole process.

| Gauge | What it measures |
| --- | --- |
| `omnikv_raft_snapshot_buffer_bytes` | Allocated capacity of live snapshot buffers, counting shared buffers once. Excludes build and install working memory, chunks and HTTP bodies. |
| `omnikv_raft_snapshot_sends_active` | Outbound transfers holding a slot, including retries within a transfer. |
| `omnikv_raft_snapshot_sends_waiting` | Outbound transfers waiting for a slot. |

Embedded Rust callers constructing OpenRaft snapshots should use
`Box::new(omni_engine::raft_impl::SnapshotData::new(bytes))` in place of
the boxed `Cursor<Vec<u8>>`. Clones have independent positions. Writes
detach a shared buffer and must start at or before the end of the data.
Use `get_ref()` to borrow the bytes or `into_inner()` to take a vector,
which copies the bytes if another reader still holds them.

#### Snapshot versions and key expiry

| Captured keys | Without a protocol record | With a protocol record |
| --- | --- | --- |
| Manifest 1–3, no live key has an expiry | 3 | 4 |
| Manifest 1–3, at least one live key has an expiry | 5 | 6 |
| Manifest 4, with or without expiring keys | 7 | 8 |

Versions 5 through 8 store the absolute Unix deadline in seconds alongside
each key and value. Zero means the key never expires. A deadline that
passes during transfer stays expired on the receiving replica.

Snapshots 7 and 8 carry the embedded namespace reader requirement.
Installing either raises the receiving manifest to at least version 4,
even on fresh storage. The receiver never lowers its existing requirement.
Upgrade every replica before using storage with a version 4 manifest.
Older replicas reject snapshots 7 and 8 and cannot catch up through them.
Run the embedded namespace migration only on standalone embedded stores.

Upgrade all replicas before relying on snapshot catch-up with expiring
keys. Older readers reject versions 5 and 6. Older writers could omit
deadlines from version 3 and 4 snapshots. An upgrade cannot recover
missing deadlines. If a replica installed an affected snapshot, verify
its expiring keys against a known-good source before serving traffic.

#### Downgrades and recovery

**Recording support rules out an in-place downgrade.** Before storing
the first protocol entry, each replica publishes storage manifest version
3. Binaries that support only manifest versions 1 and 2 refuse to open the
database before WAL replay. A failed or uncommitted proposal can already
have raised the version. Never lower it by editing the manifest.

This change is local to each replica. A capability response advertises
support for the upgrade. It does not mean the peer has received a record.
Ordinary writes and guarded data writes alone do not raise the version.
Clearing the observation, pruning the log, compacting data or installing
a snapshot without a record does not lower an existing version 3 manifest.
Backups of protected databases retain the requirement. Restoring a backup
over a protected database also preserves the minimum manifest version.
If the target manifest is unreadable or from a newer release, restore
into a fresh directory.

When opening version 1 or 2 storage, OmniKV checks for a saved observation
or a retained protocol entry, including one still waiting to be applied.
If either exists, opening the database upgrades its manifest. Open older
backups with the upgraded binary first. The snapshot format version is
independent of the storage manifest version.

Before recording support, keep a verified backup if you need a rollback
point. Restoring it into a fresh directory returns you to that point in
time. It cannot recover writes that happened after the backup.

On version 1 or 2 storage, the next Raft metadata write records that the
log passed the check. Recovery skips reading log values when that metadata
is newer than every recovered log record. It compares storage sequences
because a replica can overwrite an existing Raft index. An older writer
can drop the flag or leave newer log entries after a crash. In either
case, startup streams the retained log once, stopping at the first
protocol entry. A replica without the flag repeats the scan until Raft
writes metadata.
If MVCC sequences are exhausted, startup can still raise the manifest
version before opening the database for reads only.

If an older binary applied a membership change, it may have left a stale
record on disk. Reinstalling the newer binary leaves that record in place.
Both the local read and snapshot builder reject a record that disagrees
with the current membership.

After upgrading every replica, call `record_guarded_protocol()` on the
leader with quorum and all peers reachable. Wait for each affected replica
to apply the returned index. Check that `guarded_protocol_record()` matches
the current membership and that snapshot creation succeeds. A fresh
observation cannot reconstruct a skipped one.

### Membership changes

Pass the leader's database gateway to the `raft_init` membership helpers
when building with `raft-guarded-writes`. Gateways built from clones of
the same OpenRaft handle share the write and membership locks. These
locks coordinate one live Raft instance within a process. They do not
extend across nodes, restarts or independent instances with the same
node ID. Reuse the installed gateway so the peer transport and credentials
also match.
The default build keeps the Raft handle parameter for `add_learner` and
`change_membership`.

With guarded writes enabled, `add_learner` returns once the leader has
applied the membership entry. Replication to the learner continues in the
background without holding the membership lock. Adding a learner clears
the previous observation. Record support for the new membership before
relying on guarded writes during learner outages.
The gateway checks learner identity and support for both entry formats
and downgrade protection on admission and again before promotion.
Upgrade the learner before adding it, even if the current membership has
no saved record. To promote a learner, call `change_membership`
separately. The leader checks that the learner has
replicated through the committed position observed at the start of that
request. If the learner is behind, let it catch up and retry promotion.

Membership changes and guarded writes exclude each other on the same node.
If either reports an operation in progress, wait for it to finish. A
cancelled administration request can still commit. Check membership
before resubmitting it.

Do not use raw OpenRaft membership calls alongside guarded writes. Raw
handles bypass this local coordination. If
external tooling manages membership, stop guarded writes across the cluster,
drain pending proposals, verify every incoming peer before joining or
promoting it, and resume only after the new membership has committed.

### Removing an offline learner

For a temporary outage, restore connectivity. If a learner must leave
the cluster, the embedded leader can remove it explicitly with
`raft-guarded-writes` enabled. The voters still need a quorum.

1. Inspect the leader's membership and verify the learner ID and address.
   Keep the log ID from that same membership snapshot.
2. Call `raft_init::remove_learner` with the inspected ID and version.
   The gateway rejects voters, unknown IDs, stale membership versions
   and joint configurations. It waits for local application without
   requiring a response from the learner.
3. On a timeout, cancellation or leader change, check the current
   membership before taking another action.

The gateway checks the membership version before submission. OpenRaft
receives only the node ID for removal. If a raw OpenRaft call removes and
re-adds that ID between the check and execution, the pending request can
remove the new learner. Use the gateway for all membership changes and
serialize administrative operations across leadership changes.

```rust
let membership = gateway.metrics().borrow().membership_config.clone();
let version = membership.log_id().ok_or("missing membership log ID")?;
let node = membership.membership().get_node(&learner_id).ok_or("unknown node")?;
if node.addr != expected_addr {
    return Err("learner address changed".into());
}
raft_init::remove_learner(gateway, learner_id, version).await?;
```

Removal consumes a log position. Reconcile outstanding guarded writes
using their original indexes. Removal clears the observation, so all
remaining peers must pass live checks until support is recorded again.
Removal leaves the learner's local data intact.
Keep it out of client routing until it has rejoined via `add_learner`
and caught up. Never reuse its ID for a different live process.

### Retrying a guarded batch

1. Obtain the leader's applied index from `ClusterGateway::applied_index()`.
   Persist it with the exact batch before the first attempt. Do not use a
   local storage sequence number as a Raft index.
2. Call the method with that index. For example, `after = 41` permits the
   batch to take effect only at log index 42.
3. If the reply is lost, retry with the **same** batch and index in the same
   cluster history. Refreshing the index authorizes another write. Discard
   outstanding retries after restoring or recreating a cluster.

`GuardedWrite::Applied(42)` confirms application. `GuardedWrite::Conflict`
means that position was consumed. The first attempt, an unrelated write,
an election or a membership change could have taken it. Reconcile the
outcome before deciding whether to issue a new operation. A conflict
does not recover the original acknowledgement.

If the node returns `Raft index not yet applied`, it has not reached the
saved index. Wait for it to catch up or retry on the current leader with
the same batch and index. For `NotLeader`, use the leader hint or wait
for an election. For `Raft state changed during guarded write checks`,
retry once the cluster stabilizes. Always reuse the original batch and
index. A new index authorizes a new operation.

The leader can reject an already consumed position before proposing.
Every replica also compares the target with the committed entry's index.
A mismatch advances the applied index without changing user data. This
gives at-most-once application for one saved position without retaining
per-request records. Competing writes to unrelated keys can cause conflicts,
so use this guard where the caller can tolerate contention across the log.

## Read semantics

Use a quorum read when a lookup must include a previously acknowledged
write, even when a load balancer routes the lookup to a different voter.
Use a local read when a stale result is acceptable. A lagging follower or
an isolated former leader can return stale data on a local read.

| Interface | Local read | Quorum read |
| --- | --- | --- |
| REST | `GET /kv/:key`, `GET /scan` | `GET /quorum/kv/:key`, `GET /quorum/scan` |
| TCP | `GET`, `SCAN` | `QGET`, `QSCAN` |
| Rust REST client | `get`, `scan` | `quorum_get`, `quorum_scan` |

Both modes use the same read permissions, key encoding, scan limits and
response formats. QUIC GET remains local. These commands do not change
SQL transaction isolation.

```sh
curl -i -H "Authorization: Bearer $TOKEN" "$BASE/quorum/kv/order-42"
curl -i -H "Authorization: Bearer $TOKEN" "$BASE/quorum/scan?start=order-40&end=order-49&limit=10"
```

### Quorum reads

The leader confirms its authority with a fresh OpenRaft quorum check.
A follower uses the authenticated peer route `POST /raft/read-index/v1`
to request the index from that leader. Only Raft metadata crosses this
route. The serving voter waits for local application through the confirmed
index and rechecks the vote and membership before reading a local snapshot.
No log entry is appended. A concurrent write can appear in the snapshot.
TTL visibility still depends on the serving node's clock. Each scan page
has its own snapshot.

The index check has a two-second deadline and shares 32 slots per node
across local and forwarded checks. Storage access and delivery follow
the check. A standalone server, learner, pending or joint membership,
leadership change, incompatible peer, full pool or timeout can produce
HTTP 503 or TCP `ERROR: QUORUM_UNAVAILABLE`. Retry a quorum read on a
voter. If the [point read slots](protocol-limits.md#concurrent-point-reads)
are full after the check, REST returns HTTP 503 and TCP returns
`ERROR: BUSY`. Retry in quorum mode. Falling back to a local read can
return stale data.

Malformed scan queries and excessive row limits return HTTP 400 before
quorum confirmation. A standalone server rejects a valid quorum scan with
HTTP 503 (`quorum read unavailable`) or TCP `ERROR: QUORUM_UNAVAILABLE`
even when all scan slots are busy. Direct the request to a Raft voter.

On a cluster member, [scan capacity](protocol-limits.md#concurrent-scans)
can run out before or after confirmation. Both cases return HTTP 503
or TCP `ERROR: BUSY`. Only a capacity error after confirmation carries
a read index on REST. Retry the entire request in quorum mode.

Upgrade the serving voter and leader and allow the peer route through
any Raft proxy. For REST, require a positive `x-omnikv-read-index` on
successful responses and on a key-missing 404. An older server may return
404 for the route itself. The Rust quorum methods check this header
and refuse redirects. The index is a lower bound on applied Raft progress,
distinct from the engine's MVCC sequence. Never reuse it to authorize a
later read. Keep intermediary caching disabled for these routes.

For HTTP 400 and 503 without a read index, the Rust client can include
the server's error message in the unconfirmed-read error. After receiving
the headers, it allows up to one second and 4096 bytes for the entire
diagnostic body, including chunked responses. An earlier request deadline
still applies. If either limit is reached before the body is complete,
or the body is malformed, the client keeps the generic HTTP error.

### Cluster status

`GET /cluster/status` requires a `cluster` or `admin` JWT. The response's
`data` object contains `mode`, `node_id`, `leader_id`, `term`,
`last_applied_index`, `members` and `effective_voter_sets`. The member list
includes learners. The voter sets exclude learners and preserve each
side of a joint configuration, for example `[[1,2,3],[1,2,4]]`.
Single-node mode reports `[]`. A Raft node can also report `[]` before
it knows its membership. This is the responding node's local view and
can include an uncommitted membership change. It does not confirm quorum.

## Traffic readiness

Use `/health` for process liveness. Route requests using the appropriate
readiness endpoint. A completed probe returns HTTP 200 or 503 with
`data.ready`, `data.reason` and `data.checks`. Probes have a one-second
deadline. A timeout or a full pool of four probes returns 503.

| Endpoint | Access | Conditions |
| --- | --- | --- |
| `/ready/read` | Public | A local lookup succeeds. In Raft mode the node must also meet the voter checks below. |
| `/ready` | Public | Read checks pass, writes are unfenced and L0 is below the configured write stall threshold. Followers can pass. |
| `/ready/write` | Cluster or admin JWT | In addition to the general checks, a Raft node must be leader and confirm quorum. Standalone servers skip Raft checks. |

A Raft voter must match its ID and advertised address in locally committed,
applied membership. Its effective configuration must match that membership,
with a single voter set and a known leader. Learners and nodes with a
pending membership change stay out of rotation.

For `/ready/read` and `/ready`, a follower that has logged all locally
committed entries can keep serving reads while it applies them. The
default allowance is one maximum replication payload (300 log entries).
Set `OMNIKV_RAFT_READ_LAG_ENTRIES=0` to require full local catch-up, or
choose a smaller positive limit to suit the workload. Leaders and
`/ready/write` always require full local catch-up.

The limit counts log entries. One entry can contain a batch of writes,
and an isolated follower may know an old commit position. Even a limit
of zero cannot bound staleness in seconds or guarantee linearizable
reads. A successful write probe cannot guarantee the next commit.
Clients that bypass routing can still reach the bound listeners.

`checks.sstable_count` counts L0 files. `checks.compaction_backlog` includes
L0 and L1. `checks.sequence_advancing` reports an increase since the last
successful storage sample across all three endpoints. It is false on the
first sample and during idle periods. Neither backlog nor sequence movement
alone determines readiness. Ignore counters when `checks.storage` is false.

## Failover

A replacement leader needs a majority of voters. The server's default
election timeout range is 1.5–3 seconds. Recovery can take longer.
The Docker cluster smoke test uses 300–600 ms.
The Rust tests set timers separately for each scenario.

During an election, a follower without a known leader returns
`ERROR: NOT_LEADER no leader elected yet` for a write that reaches
Raft. Another voter may already know the leader. An isolated former
leader can instead keep an admitted write pending indefinitely. Use
the [write outcome table](#tcp-write-outcomes) and the
[failover runbook](runbooks/raft-failover.md) to decide how to proceed.

## Known limitations

- **Peer identity is CA-scoped.** Production uses mutual TLS and the
  shared bearer token. Certificates are checked against the peer CA
  without binding each certificate to a Raft node ID. Use a dedicated
  cluster CA and keep the consensus port private.
- **Write admission.** The TCP limit bounds pending writes per listener.
  It does not set a proposal deadline or reserve capacity on other protocols.
- **Read consistency.** Local reads have no quorum check. Use
  [quorum reads](#quorum-reads) for fresh voter reads. Leader leases
  are unsupported.
- **Membership.** The engine has learner and membership helpers in
  `raft_init.rs`. The server lacks an operator workflow for changing voters.
- **Failure coverage.** See the [remaining distributed tests](distributed-correctness.md#non-goals-for-the-current-release).
