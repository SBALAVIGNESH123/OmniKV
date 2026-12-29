# OmniKV Configuration

OmniKV loads one authoritative server runtime configuration. The precedence is:

1. Built-in defaults
2. Config file
3. Environment-variable overrides

The server accepts `--config <path>` or `--config=<path>` to select a config
file. Without CLI selection, `OMNIKV_CONFIG` is used first, then legacy
`OMNI_CONFIG`, then `./omnikv.toml` if it exists. Explicit config paths fail
startup if they cannot be read or parsed.

Two modes are supported: **development** (default, permissive) and
**production** (fail-closed).

---

## Quick start — development

```bash
cargo run -p omnikv-server
# Uses all defaults: 127.0.0.1:7070, dev JWT secret, no TLS required
```

---

## Quick start — production

```bash
export OMNIKV_MODE=production
export OMNIKV_JWT_SECRET="$(openssl rand -hex 32)"
export OMNIKV_BOOTSTRAP_ADMIN_KEY="$(openssl rand -hex 32)"
export OMNIKV_TLS_CERT_PATH=/etc/omnikv/tls/cert.pem
export OMNIKV_TLS_KEY_PATH=/etc/omnikv/tls/key.pem
export OMNIKV_DATA_DIR=/var/lib/omnikv/data
export OMNIKV_BACKUP_DIR=/var/lib/omnikv/backups
cargo run -p omnikv-server -- --config /etc/omnikv/omnikv.toml
```

---

## Environment variables reference

| Variable | Default | Description |
|---|---|---|
| `OMNIKV_CONFIG` | _(none)_ | Path to the server TOML config file |
| `OMNI_CONFIG` | _(none)_ | Legacy alias for `OMNIKV_CONFIG` |
| `OMNIKV_MODE` | `development` | `development` or `production` |
| `OMNIKV_HTTP_ADDR` | `127.0.0.1:7070` | HTTP/1.1 + HTTP/2 bind address |
| `OMNIKV_QUIC_ADDR` | `127.0.0.1:7071` | QUIC/HTTP3 bind address |
| `OMNIKV_PGWIRE_ADDR` | `127.0.0.1:5432` | PostgreSQL wire protocol address |
| `OMNIKV_TCP_ADDR` | `127.0.0.1:7072` | TCP command interface address |
| `OMNIKV_TCP_BIND_PUBLIC` | `false` | Required to set a non-loopback `OMNIKV_TCP_ADDR` |
| `OMNIKV_TCP_TLS` | `true` | TLS 1.3 on the TCP command interface; plaintext is only safe on loopback |
| `OMNIKV_PGWIRE_TLS` | `true` | Upgrades a PgWire session to TLS when the client sends an SSLRequest |
| `OMNI_PGWIRE_PASSWORD` | Unset | Required for PgWire sessions. Without it the listener binds but rejects connections before TLS negotiation. For Compose, explicitly supply it in the service environment if you need PgWire. |
| `OMNIKV_JWT_SECRET` | dev default | JWT signing secret (≥ 32 chars required in production) |
| `OMNIKV_BOOTSTRAP_ADMIN_KEY` | dev default | Bootstrap key for `POST /auth/token` (≥ 32 chars required in production) |
| `OMNIKV_TLS_CERT_PATH` | _(none)_ | Path to TLS certificate (PEM) |
| `OMNIKV_TLS_KEY_PATH` | _(none)_ | Path to TLS private key (PEM) |
| `OMNIKV_TLS_INSECURE_SKIP` | `false` | Skip TLS checks — prints a warning; not recommended |
| `OMNIKV_NODE_ID` | _(none)_ | Raft node ID. Set together with `OMNIKV_RAFT_ADDR`. Node 1 bootstraps a fresh cluster. |
| `OMNIKV_RAFT_ADDR` | _(none)_ | Peer listener bind IP and port |
| `OMNIKV_RAFT_ADVERTISE_ADDR` | Bind address | Reachable peer address. Required for a wildcard bind. |
| `OMNIKV_RAFT_BOOTSTRAP_VOTERS` | Unset | Required for fresh Raft voters in every mode. Same comma-separated list on every [initial voter](cluster.md#bootstrap), starting with node 1 and including this node. In TOML use `bootstrap_voters` under `[raft]` and set `peers = []` when using just the full list. |
| `OMNIKV_RAFT_JOIN_AS_LEARNER` | `false` | Set to `true` on a new learner with an ID above 1 and no voter or peer lists. In TOML set `join_as_learner = true` and `peers = []` under `[raft]`. The leader still needs to admit it. |
| `OMNIKV_RAFT_PEERS` | Empty | Other initial voters in ID order. Leave empty for a new learner. When a fresh node has both lists, the nonempty peer list must match `OMNIKV_RAFT_BOOTSTRAP_VOTERS` with this node omitted. |
| `OMNIKV_RAFT_HEARTBEAT_MS` | `500` | Server heartbeat interval in milliseconds |
| `OMNIKV_RAFT_READ_LAG_ENTRIES` | One maximum replication payload (300 entries) | Maximum gap between a follower's local commit and apply indexes for [read and general readiness](cluster.md#traffic-readiness). Set to `0` for strict local catch-up. TOML uses `read_lag_entries` under `[raft]`. |
| `OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB` | `256` | Outbound snapshot chunk size in KiB (64–4096). Values above 256 also raise this node's advertised raw receive limit. |
| `OMNIKV_RAFT_ELECTION_MIN_MS` | `1500` | Lower election timeout bound in milliseconds |
| `OMNIKV_RAFT_ELECTION_MAX_MS` | `3000` | Upper election timeout bound in milliseconds |
| `OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS` | `5000` | Hard Raft deadline per chunk in milliseconds (1–4,294,967,295). HTTP uses the [soft deadline](cluster.md#snapshot-transfers-and-memory), 3,750 ms by default, including installation on the final chunk. |
| `OMNIKV_RAFT_AUTH_TOKEN` | dev default | Shared peer RPC credential. Production requires a non-default value of at least 32 bytes. |
| `OMNIKV_RAFT_TLS` | `false` | TLS 1.3 for consensus; required in production cluster mode |
| `OMNIKV_RAFT_TLS_CA_PATH` | _(none)_ | PEM CA bundle for mutual peer certificate verification |
| `OMNIKV_LOG_LEVEL` | `info` | `trace`, `debug`, `info`, `warn`, `error` |
| `OMNIKV_DATA_DIR` | _(none)_ | Convenience base directory; derives manifest, WAL, and backup paths unless those are overridden |
| `OMNIKV_WAL_PATH` | `wal.bin` | WAL file path |
| `OMNIKV_MANIFEST_PATH` | `manifest.json` | Manifest file path |
| `OMNIKV_BACKUP_DIR` | `./data/backups` | Backup directory |
| `OMNIKV_MAX_OPEN_FILES` | `512` | Max open file descriptors |
| `OMNIKV_WRITE_BUFFER_MB` | `64` | Write buffer size (MB) |
| `OMNIKV_COMPACTION_WORKERS` | `2` | Compaction worker threads |
| `OMNIKV_MEMTABLE_FLUSH_THRESHOLD` | `10000` | Memtable entry count that triggers a background flush to L0 |
| `OMNIKV_L0_COMPACTION_TRIGGER` | `4` | L0 SSTable count that triggers L0-to-L1 compaction |
| `OMNIKV_L1_COMPACTION_TRIGGER` | `4` | L1 SSTable count that triggers L1-to-base compaction |
| `OMNIKV_L0_WRITE_STALL_THRESHOLD` | `12` | L0 SSTable count that stalls/rejects writes until compaction catches up |
| `OMNIKV_WRITE_STALL_WAIT_ATTEMPTS` | `50` | Number of wait attempts before a stalled write returns `WriteStall` |
| `OMNIKV_WRITE_STALL_WAIT_MS` | `100` | Milliseconds to wait between write-stall attempts |
| `OMNIKV_COMPACTION_CHECK_INTERVAL_MS` | `500` | Background compaction worker polling interval |
| `OMNIKV_RATE_LIMIT_PER_SEC` | `1000` | Sustained requests per second per user/IP across REST, PgWire, and QUIC |
| `OMNIKV_RATE_LIMIT_BURST` | `100` | Maximum burst tokens per user/IP |
| `OMNIKV_RATE_LIMIT_MAX_USERS` | `10000` | Maximum tracked rate-limit identities before oldest-bucket eviction |

---

## Production mode constraints

`OMNIKV_MODE=production` enforces the following at startup:

- **Config files** are parsed strictly. Invalid TOML or unknown keys fail
  startup instead of being ignored.
- **Environment overrides** are parsed strictly. Invalid numeric or boolean
  values fail startup instead of falling back to defaults.
- **JWT secret** must not be the development default.
- **JWT secret** must be ≥ 32 characters.
- **Bootstrap admin key** must not be the development default.
- **Bootstrap admin key** must be ≥ 32 characters and different from the JWT
  secret.
- **TLS** must be configured via `OMNIKV_TLS_CERT_PATH` + `OMNIKV_TLS_KEY_PATH`,
  or `OMNIKV_TLS_INSECURE_SKIP=true` must be set explicitly
  (a warning is printed to stderr when this override is active).
- **Missing TLS files** cause a hard startup failure with a clear error message.
- **Cluster transport** requires `OMNIKV_RAFT_TLS=true`, a peer CA bundle,
  and operator certificate/key paths. Peer certificates must support both
  server and client authentication and include the advertised address in
  their SAN. `OMNIKV_TLS_INSECURE_SKIP` is rejected for production clusters.
- **Rate-limit settings** must be positive so production cannot accidentally
  start with disabled or nonsensical throttling.
- **Compaction policy** must be internally consistent: L0/L1 compaction
  triggers and the compaction check interval must be positive, and
  `l0_write_stall_threshold` must be greater than `l0_compaction_trigger`.

---

## Compaction and write-stall observability

The server starts a background compaction worker at startup. The worker flushes
the memtable to L0, compacts L0 into L1, compacts L1 into the immutable base
table, and periodically runs heap garbage collection.

L0-to-L1 and L1-to-base merges take the writer mutex twice. They capture
the inputs, release the mutex while building and syncing the output, then
reacquire it to publish the manifest and swap the live tables. Tables added
to either level during a build stay there for the next merge. A queued
snapshot cannot block publication through the transition lock.

A base merge also records the oldest pending write per key so it can keep
deletes and expired values that still hide older writes. A sequence rewind
or a backdated replica write during the build invalidates the staged base.
The original tables stay live and the merge can be retried.

Manifest sync and L0 backpressure can still delay commits. Backups, heap
GC, Raft snapshot installation and new replica retention pins hold the
exclusive transition lock while waiting for both merges. New commits wait
during those operations. The background worker processes levels in order,
so a long base merge can still delay its next L0 pass.

Cleanup normally waits five seconds before removing obsolete files.
If the manifest is unreadable, the worker keeps the pending batches and
retries after 1, 2, 4 and then every 5 seconds. If a deletion fails, the
worker retries only the failed paths after 1, 2, 4, 5 and 5 seconds.
Each attempt checks the current manifest and skips live files. Missing
files count as already removed. Persistent failures leave files on disk
and produce a warning. The failure metric counts each failed attempt.

If the cleanup thread cannot start, the caller checks the manifest and
tries to remove retired files immediately. While files remain pending,
it retries worker startup after 10, 50 and 200 ms, releasing the storage
locks before waiting. Each caller retries only the batches it took
at startup. New requests get their own retries. A recovered worker takes
over all pending batches in deadline order. If all four starts fail,
the caller makes a final inline attempt and logs any failure. Files
that could not be removed stay on disk.

Raft snapshot installation and database close make one final attempt
on pending files, including those waiting for a retry. They cancel all
remaining requests before filenames can be reused. Retries are in memory
and do not survive a restart.

Prometheus metrics expose maintenance health:

- `omnikv_compaction_latency_seconds{stage=...}`
- `omnikv_compaction_bytes_rewritten_total{stage=...}` counts stored payload
  bytes referenced by the output records. Merging pointers can count a value
  without copying it. This legacy counter cannot measure disk writes.
- `omnikv_compaction_output_bytes_total{stage,file}` counts published file
  lengths. The file label is `sstable` (including index and footer), `bloom`
  (serialized sidecar) or `heap` (copied values during GC). Excludes WAL,
  manifests, failed publications, temporary files and filesystem overhead.
  A published GC result counts even if subsequent WAL rotation fails.
- `omnikv_committed_logical_bytes_total` counts key and uncompressed value
  bytes in successful local batches, including internal writes. Deletes
  contribute their key. Count only one node when estimating local cost.
- `omnikv_compaction_write_lock_seconds{stage}` samples each maintenance
  acquisition of the write mutex from acquisition through release. One
  flush can acquire it several times. This excludes waiting to acquire it
  and does not measure the exclusive topology guard.
- `omnikv_compaction_tombstones_total{stage=...}`
- `omnikv_compaction_expired_records_dropped_total{stage=...}`
- `omnikv_compaction_backlog_sstables`
- `omnikv_compaction_backlog_bytes` sums live L0 and L1 SSTable lengths at
  scrape time. Excludes the base table, heap and Bloom filters. This gauges
  inventory, which can differ from the work needed to clear it.
- `omnikv_replica_retention_floor` (`0` means no replica retention pin is active)
- `omnikv_write_stalls_total` counts local batches rejected by L0 backpressure.
- `omnikv_write_stall_wait_seconds` samples time in the pressure check for
  batches that reach the threshold, including those that resume or fail.
- `omnikv_commit_batch_seconds{outcome}` times the public Rust `commit_batch`
  call including validation, lock waits and any replication. Outcomes are
  `ok`, `stall` and `error`. Other commit paths and client network time are outside this measurement.

The Prometheus registry is process-wide. The admin metrics endpoint samples
the serving database's backlog. Embedded callers can use
`metrics_prometheus::render_metrics_for(&db)` for the same refresh. Counters
and histograms combine all instances in that process. Use an isolated process
for comparisons. See the [measurement queries](runbooks/slo-alerts.md#compaction-accounting).

---

## Security notes

- Never commit `omnikv.toml` containing real secrets to version control.
- Rotate `OMNIKV_JWT_SECRET` and `OMNIKV_BOOTSTRAP_ADMIN_KEY` on a regular
  schedule in production.
- Use a secrets manager (Vault, AWS Secrets Manager, K8s Secrets) rather than
  plain environment variables in production deployments.
- Use scoped, short-lived REST tokens for read, write, backup, and admin
  automation. See [Security model](security.md).
- The TCP command interface (`OMNIKV_TCP_ADDR`) is authenticated: every
  command except `AUTH` and `QUIT` is refused with `ERR AUTH_REQUIRED`
  until the session presents a valid JWT — the same token REST and QUIC
  accept, minted via `POST /auth/token`. It defaults to loopback; binding
  it on a non-loopback address requires `OMNIKV_TCP_BIND_PUBLIC=true`,
  and the server refuses to boot otherwise. A public bind still exposes
  an unrestricted read/write path to every host that can reach the port,
  so prefer REST (TLS, scoped roles) or PgWire for off-node access. The
  interface encrypts the transport with TLS 1.3 (`OMNIKV_TCP_TLS=true`,
  the default), so `AUTH` never puts the token on the wire in cleartext.
  The certificate is the operator-supplied pair from `OMNIKV_TLS_CERT_PATH`
  / `OMNIKV_TLS_KEY_PATH` when both are set, and otherwise self-signed and
  freshly generated for this interface on every boot — in the fallback case
  a new key pair is minted on each restart, so a client that pins it must
  re-pin after every restart or trust it out of band.
  Setting `OMNIKV_TCP_TLS=false` is refused for a public bind
  and only makes sense on loopback, where a plaintext session is
  convenient for telnet debugging — the token is then visible to any
  process on the host.
- Prefer the PostgreSQL wire protocol for off-node access. It encrypts the
  transport the same way (`OMNIKV_PGWIRE_TLS=true`, the default): a client's
  SSLRequest is answered with 'S' and the entire session, including the
  `OMNI_PGWIRE_PASSWORD`, runs inside TLS. Plaintext startup is allowed on
  loopback only; on any other bind it is rejected with SQLSTATE `28000`
  before the password is requested. A non-loopback bind with TLS off is
  refused at startup. TLS 1.2 is accepted here, not just 1.3, so older
  libpq builds still connect.
- Tune rate limits for your workload and alert on
  `omnikv_rate_limit_rejections_total{protocol=...}`.
- Alert on `omnikv_cleanup_delete_failures_total{context=...,error_kind=...}`;
  non-zero values usually mean obsolete compaction or GC files could not be
  deleted due to permissions, file locks, or storage problems.
- Alert on sustained `omnikv_compaction_backlog_sstables` growth or any
  increase in `omnikv_write_stalls_total`; both indicate compaction is not
  keeping up with writes.
