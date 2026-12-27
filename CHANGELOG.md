# Changelog

## Unreleased

### Added

- `GET /cluster/status` now returns `data.effective_voter_sets` so
  operators can compare voting configurations across replicas. Each
  side of a joint configuration appears separately.

- Configure snapshot chunks with `OMNIKV_RAFT_SNAPSHOT_CHUNK_SIZE_KIB`
  (64–4096 KiB, default 256). Raw payloads above 256 KiB require peer
  agreement. Rust callers listing all `RaftConfig` fields can set
  `snapshot_chunk_size_kib: None` to retain the default.

- Raft snapshot transfers default to 256 KiB chunks and a five-second
  Raft deadline per attempt. HTTP uses OpenRaft's soft deadline
  (3.75 seconds by default). Set `OMNIKV_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS`
  to allow for slower installation. Rust callers listing every field of
  `RaftConfig` need to add `install_snapshot_timeout_ms: None` to retain
  the default. Upgraded peers can send raw bytes after the
  first JSON chunk. Allow [both snapshot routes](docs/cluster.md#snapshot-transfers-and-memory)
  through peer proxies before upgrading.

- Raft now shares serialized snapshots across readers and limits each
  network to two concurrent outbound transfers. [Snapshot gauges](docs/cluster.md#snapshot-transfers-and-memory)
  report buffer capacity, active sends and queued sends. Embedded Rust
  callers that construct snapshots must replace `Cursor<Vec<u8>>` with
  `omni_engine::raft_impl::SnapshotData`. The stored snapshot format is unchanged.

- Guarded Raft writes can continue while learners are offline if the
  leader has [recorded support for the current membership](docs/cluster.md#when-a-learner-is-offline).
  Every voter must still pass a live check. Membership changes clear the record.

- Raft replicas keep the latest snapshot in memory so a learner can catch
  up after log purging without the leader failing with `snapshot not found`.
  A restarted leader with peers and a fully purged log proposes a no-op
  so catch-up can begin before the next client write.
  Snapshots containing expiring keys preserve their absolute deadlines.
  Upgrade all replicas to read [snapshot versions 5 and 6](docs/cluster.md#snapshot-versions-and-key-expiry).

- Replicas now persist manifest version 3 before storing a guarded Raft
  protocol record. Older binaries refuse to open protected storage.
  Opening an existing database with a saved record or a retained protocol
  entry also upgrades it. [Review the upgrade requirements](docs/cluster.md#downgrades-and-recovery)
  before recording support or adding learners.

- With `raft-guarded-writes`, the leader can [record guarded write support](docs/cluster.md#recording-guarded-write-support)
  for the current membership. The observation survives restart and snapshot
  transfer. Membership changes clear it. Upgrade every replica before
  recording support. Learners must also support the record format before
  admission or promotion. Snapshots without expiring keys use version 4
  with a record and version 3 without one.
  Once the log may contain a record, recovery requires a compatible
  binary even before the first guarded data write.

- With `raft-guarded-writes`, the leader can [remove an offline learner](docs/cluster.md#removing-an-offline-learner)
  without changing the voters. Gateways for the same live Raft instance
  now share write serialization and membership admission.

- Embedded Raft callers can opt into `commit_batch_after_raft_index` to
  prevent a retry from overwriting a later write. Upgrade every replica
  before using the `raft-guarded-writes` feature. Older binaries skip these
  entries and can diverge. With this feature, pass the database's
  `ClusterGateway` to `raft_init::add_learner` and `raft_init::change_membership`
  in place of the raw Raft handle. Learner registration returns after local
  membership application. Promotion checks replication progress separately.
  See [guarded batches](docs/cluster.md#guarded-batches-in-the-embedded-engine).

- Cluster mode is real (issue #113): `OMNIKV_NODE_ID` + `OMNIKV_RAFT_ADDR`
  boot an actual openraft node, serve consensus RPCs on a dedicated
  plaintext listener, and route EVERY client write (REST, QUIC, TCP,
  pgwire SQL, embedded) through Raft consensus before acknowledging it.
  Previously the banner said "Distributed" while `main.rs` never
  constructed a Raft node. The cluster gateway serializes each client
  write behind a single flight lock (validate → propose → local apply →
  SSI commit record, all gap-free), SSI transactions re-run their full
  conflict validation under that lock against the live committed
  history, and the commit record uses a storage sequence number so
  conflict checks stay in one number space. Writes on followers fail
  with the current leader's identity in the error. TCP and REST key
  reads and scans use local state and can return stale data, including
  on an isolated former leader. The `cluster_multiprocess` test
  starts three server processes,
  elects a leader, replicates a write to all three nodes, hard-kills
  the leader, and asserts a new leader is elected with zero data loss;
  `scripts/cluster-compose-smoke.sh` does the same with containers.
  `docker-compose.yml` starts a three-node Raft cluster. The `cluster`
  and `admin` roles can inspect topology at `/cluster/status`. The startup
  banner reports the operating mode and node ID in cluster mode.
  Cluster TTL writes replicate as absolute expiries (no per-hop drift).
  Operating documentation: `docs/cluster.md` (bootstrap, write path,
  read semantics, failover, known limitations — leader-local SSI
  history, plaintext peer port, one write in flight, follower read
  lag).

- Cluster hardening from the PR #127 review (all four findings fixed
  and regression-tested): consensus now runs on a **dedicated runtime**
  so concurrent client writes can never starve the openraft tasks that
  must finish their proposals (the failover test drives 16 concurrent
  writers through the leader); the **bind/advertise address split**
  (`OMNIKV_RAFT_ADVERTISE_ADDR`) keeps a wildcard bind from poisoning
  cluster membership, and the config validator fails closed on an
  unroutable advertised address; the consensus port is no longer
  published to the host in either compose file (peer traffic stays on
  the private network — mTLS remains #125); and the raft storage
  adapter now **commits in ≤10k-op chunks**, so follower catch-up, log
  purge, and snapshot install can no longer trip `BatchTooLarge` and
  stall replication (regression tests drive each path past the cap).

- PgWire now implements the extended query protocol (issue #119): `Parse`,
  `Bind`, `Describe`, `Execute`, `Close`, `Flush`, and `Sync` are answered
  per the PostgreSQL v3 wire contract. DBAPI drivers drive `commit()` and
  `rollback()` and parameterized statements through these frames —
  previously every one failed with `XX000 Unsupported message type` — and
  now work end to end: live-verified with pg8000 in non-autocommit mode
  (implicit `begin transaction`, INSERT with `$1`/`$2` bindings,
  `conn.commit()`, `conn.rollback()`, committed data visible on a fresh
  connection). The implementation stores named and unnamed statements and
  portals with PostgreSQL's replacement semantics, binds parameters as
  text (binary format is rejected with `08P01`), derives `Describe` row
  shapes side-effect-free from the parsed statement, reports statement
  syntax errors at Parse time (42601, like PostgreSQL), answers
  Describe(statement) with a `ParameterDescription` frame reporting the
  parameters the statement needs, and follows the
  skip-until-`Sync` error rule: an extended-protocol error sends the
  ErrorResponse, fails the open transaction, and skips every message until
  the next `Sync` answers `ReadyForQuery`. Bound parameters are substituted
  into the parsed statement AS DATA (a `SqlValue::Placeholder` AST node),
  never re-parsed as SQL text — a value like `x OR 1=1` binds as one inert
  text value and cannot alter statement structure. A nonzero Execute
  max-rows bound streams at most that many rows, ends the round with
  `PortalSuspended`, and resumes from retained rows on the next Execute
  without re-running the statement (the JDBC fetch-size /
  server-side-cursor contract). Execute itself never sends
  `RowDescription` (clients Describe first, per PostgreSQL), and a fresh
  execution consumes a rate-limit permit like a simple-protocol Query
  while resuming a suspended portal is free. Closing a prepared statement
  implicitly closes the portals constructed from it, and named statements
  and portals are capped per connection (1,000 distinct names each,
  `54000` on breach). Binary Bind result formats are rejected with
  `08P01` at Bind time instead of being accepted and answered with
  text frames. Benign warnings travel as `NoticeResponse` ('N') frames on
  both protocols — never `ErrorResponse`, which DBAPI drivers treat as a
  hard failure. Both wire protocols run one shared execution core, so
  transaction semantics cannot drift between the simple and extended
  paths. (Write buffering inside explicit transactions remains a separate
  gap, #121.)

### Fixed

- Upgrade OpenRaft to 0.9.26 for fixes to quorum tracking and membership
  recovery during snapshot installation. [Preserve each replica before
  upgrading](docs/cluster.md#upgrading-from-openraft-0924). See the
  [upstream release notes](https://github.com/databendlabs/openraft/releases/tag/v0.9.25).

- Raft rejects an entire batch if a set or delete key contains invalid
  UTF-8. This prevents malformed byte keys from overwriting a different
  key. Rust callers of `RaftCommand::from_batch` and
  `RaftCommand::from_batch_with_ssi` must now handle a `Result` in all builds.

- REST batches reject invalid operations before committing any changes.
  Supply a string value for every `set`, including an explicit `""` for an
  empty value. The Rust client now returns errors for unconfirmed writes.
  Configure the server's base URL at its final destination. The client
  appends `/kv` or `/batch`. Pass raw keys to `get` and `delete` so reserved
  URL characters stay part of the key.

- Group commit now actually coalesces, and fsync failures can no longer be
  acknowledged as durable (issues #139, #166, #145): the engine promoted
  *every* concurrent writer to leader, so N writers performed N sequential
  fsyncs instead of one per group — the headline throughput feature did not
  work, and each of those N fsync outcomes was discarded with `let _`, so a
  failed fsync still acknowledged the write as durable. Writers that arrive
  while a sync is in flight now queue as followers of the next epoch (the
  sync guaranteed to start after their append) and are covered by one
  leader fsync; the leader's fsync result is published to the whole group,
  so a failed fsync fails the leader and every follower and the batch is
  never inserted into the memtable or acknowledged. Per-epoch waiter
  accounting replaced the per-group counter that decremented once per group
  regardless of joiners (#145).
- A failed leader fsync now fails every follower it covered, not just the
  first one to notice (issue #139): the per-epoch failure was consumed by
  the first released waiter, letting the rest return `Ok` and acknowledge
  un-durable writes. It is now cloned to each waiter of the epoch and
  discarded only when the last one withdraws.
- A rejected write can no longer reappear after restart (issue #168):
  the first fsync failure poisons the group-commit engine for the rest of
  the process, the commit path refuses to append a WAL batch once poisoned,
  and the WAL truncates back to its last durable offset and re-fsyncs the
  truncation, so the batch's bytes are physically gone rather than merely
  un-fsynced — kernel background writeback could otherwise flush them and
  `replay()` would restore the write the client was told had failed. The
  heap lock is also held across the WAL fsync, so no writer can interleave
  a heap append between the two and end up with a durable commit marker
  over un-durable heap bytes.
- The TCP command interface no longer puts the JWT on the wire in
  cleartext: TLS 1.3 is now the default transport (`OMNIKV_TCP_TLS=true`),
  with ALPN `omnikv/1`. The certificate is the operator-supplied pair from
  `OMNIKV_TLS_CERT_PATH` / `OMNIKV_TLS_KEY_PATH` when both are set — the
  same material HTTP and QUIC present — and otherwise freshly generated for
  the interface on every boot (a new key pair each restart, not the QUIC
  endpoint's certificate). The interface is JWT-gated, so without
  encryption `AUTH` handed the credential to anyone on the path to capture
  and replay; the config validator now refuses a public bind with TLS off,
  and `OMNIKV_TCP_TLS=false` is only meaningful on loopback, for telnet
  debugging. A plaintext command sent to a TLS-enabled port gets no
  protocol reply — only the alert refusing bytes that are not a
  ClientHello. The TLS handshake is bounded by the auth deadline: a peer
  that connects and never sends a ClientHello would otherwise hold a
  session permit until the idle timeout, and 256 such peers exhaust the
  session pool while the accept loop blocks real clients.
- The PostgreSQL wire protocol no longer puts `OMNI_PGWIRE_PASSWORD` on the
  wire in cleartext either. A client's SSLRequest is answered with 'S' and
  the session upgrades to TLS (`OMNIKV_PGWIRE_TLS=true`, the default), so
  `sslmode=require` clients get the encrypted transport they asked for and
  the password stays off the wire. TLS 1.2 as well as 1.3 is accepted —
  PgWire exists for client compatibility and older libpq builds negotiate
  1.2 only. Plaintext startup is allowed on loopback only; on any other bind
  it is answered with a `28000` error and closed, private networks included
  (a private network is a shared segment too). A non-loopback bind with TLS
  off is refused at startup, the same rule the TCP command interface
  enforces for the JWT. The handshake runs under one total deadline rather
  than a per-read timeout, so a peer that trickles a byte every few seconds
  cannot hold a connection-thread permit the way it could under a bound that
  resets with every packet.
- The WAL's durable-offset accounting can no longer report durability it
  does not have. A successful fsync advances the offset by the byte count
  it flushed instead of by a `metadata()` length that a filesystem error
  would collapse to zero — the zero path let a later
  `discard_undurable()` truncate away batches that were already on stable
  storage, discarding writes the client had been told succeeded. Both
  fsync entry points (`append_batch` and the group-commit `sync()`) now
  advance the same counter, and a WAL that cannot report its own length at
  open fails rather than assuming it is empty. `discard_undurable()` also
  seeks the reopened writer to the end of the retained bytes, so the next
  append extends them — the write-mode reopen Windows requires left the
  cursor at zero, and an append then overwrote the batches the truncation
  had just preserved.

- DML inside a `BEGIN` block is now transactional (issue #121):
  `INSERT`/`UPDATE`/`DELETE` (and legacy KV writes) previously committed
  immediately even inside an explicit transaction, so `ROLLBACK` could
  never undo them — phantom-committed rows, a correctness violation for
  every DBAPI client in the default non-autocommit mode. Writes are now
  staged in the open transaction's write set and applied atomically by the
  SSI transaction engine at `COMMIT` (after conflict validation),
  discarded untouched by `ROLLBACK`. Later statements in the block see
  earlier statements' uncommitted writes — read-your-own-writes now holds
  through the optimizer plan path too, whose scans read at the
  transaction's snapshot with staged writes overlaid — and other
  connections see nothing until `COMMIT`. DDL is transactional too:
  `CREATE`/`DROP TABLE` inside a block stage their catalog entry (and the
  dropped table's row deletes) in the same write set, so they commit and
  roll back with the transaction like PostgreSQL's transactional DDL —
  no more silent autocommit through the block. Both wire protocols share
  the one execution core, so the semantics are identical on each.
  Conflict detection is serializable across connections: every
  statement's reads (point lookups, scans, catalog lookups, KV ranges)
  become SSI read dependencies with range reads acting as predicate
  locks, a shared server-wide transaction manager records the committed
  history all connections validate against, and a `COMMIT` whose reads
  were invalidated by a concurrent commit aborts with `40001` — closing
  the write-skew and DROP-vs-INSERT phantom races.

- SQL keywords and transaction statements now behave identically in any case
  or spacing combination (issue #109). DBAPI drivers (psycopg2, pg8000) with
  autocommit off implicitly send lowercase `begin transaction` at session
  start, which previously failed with SQLSTATE `42601`; the PgWire command
  dispatcher now accepts the full PostgreSQL variant set — `BEGIN
  [WORK|TRANSACTION]`, `START TRANSACTION`, `COMMIT [WORK|TRANSACTION]`,
  `END [WORK|TRANSACTION]`, `ROLLBACK [WORK|TRANSACTION]`,
  `ABORT [WORK|TRANSACTION]`, with the optional `AND [NO] CHAIN` suffix
  on the termination commands (COMMIT, END, ROLLBACK, ABORT) only, plus `SET` and the `SELECT 1` health shortcut, in any
  case/spacing, via whitespace-normalized dispatch. `AND CHAIN` opens a new
  transaction immediately after the commit or rollback and errors with
  `25P01` when no transaction is open, matching PostgreSQL. The legacy KV
  query parser's `key` filter column is also case-insensitive now, matching
  the prepared-statement parser. Verified live end to end with pg8000 in
  non-autocommit mode: implicit `begin transaction`, lowercase DML, and
  mixed-case statements all work. (Extended-protocol `commit()` is a
  separate gap, tracked in #119.)

- PgWire connections now handle the PostgreSQL SSLRequest and GSSENCRequest
  negotiation packets that libpq-based clients (psql, JDBC, psycopg2, pg8000,
  node-postgres) send by default before the StartupMessage. The server
  previously misparsed the 8-byte SSLRequest as a StartupMessage and
  desynchronized the protocol, so every default-configured client failed at
  connection time with `sslmode=prefer` (issue #108). The listener now answers
  negotiation with a single-byte `'N'` and completes the handshake on the same
  plaintext connection, matching PostgreSQL's fallback behavior. (Superseded
  for SSLRequest by the TLS entry below: GSSENCRequest is still answered `'N'`,
  but SSLRequest is answered `'S'` and the session upgrades to TLS.)
- Startup messages with unknown protocol codes are now rejected with SQLSTATE
  `08P01` instead of producing a framing-dependent failure, and cancel-request
  connections for unknown backend keys are drained and closed.
- The pre-auth negotiation window is bounded (8 packets); hostile clients can
  no longer spin the listener in an unbounded SSLRequest loop, the bound counts
  only negotiation packets so a client that sends eight of them can still
  complete the handshake, and the ninth negotiation packet is answered with
  SQLSTATE `08P01` before the connection is closed.
- PgWire cleartext authentication is no longer served on externally reachable
  binds in production mode: the server fails closed at startup with
  `PermissionDenied` unless the PgWire address is loopback or a private (RFC
  1918 / ULA) address, matching the trusted-network guidance. Development mode
  is unchanged.
- CI regressions fixed on the new Rust stable (1.98) toolchain: documented
  `#[expect]` suppressions for `unused_async_trait_impl` in the openraft
  storage/network adapters (async is required by the trait signatures) and
  `result_large_err` on the axum RBAC middleware signatures.
- `cargo audit` failures resolved: `h2` 0.4.14 → 0.4.19
  (RUSTSEC-2026-0258), `rust_decimal` 1.41 → 1.43 (drops the vulnerable
  `rkyv` 0.7.46 dependency, RUSTSEC-2026-0235), plus `chacha20` and `validit`
  yanked-version bumps.

### Added

- `PgWireServer::serve(listener)` accept-loop API and
  `PgWireServer::with_password(...)` constructor so protocol tests can drive
  the production accept path on an OS-assigned port without mutating the
  process environment.
- `PgWireSecurityPolicy` (`AllowCleartextAnywhere` / `RequirePrivateBind`) with
  `PgWireServer::with_security_policy(...)` and
  `PgWireServer::validate_security_policy()`, enforcing the production
  cleartext-auth bind policy described above.
- `pgwire_compat` release-gate test suite: real-socket libpq handshake
  conformance covering SSLRequest/GSSENCRequest refusal, plaintext fallback,
  dual-negotiation sequences, the eight-packet negotiation boundary
  (StartupMessage still accepted; ninth packet rejected with `08P01`),
  protocol-violation rejection, wrong-password rejection, the pre-auth
  negotiation loop bound, and the production cleartext bind policy. Registered
  in CI and in the test suite taxonomy as a release gate.
- Connection negotiation rules documented in `docs/protocol-limits.md`,
  including the production cleartext-auth bind policy and the
  trusted-network guidance for cleartext passwords until PgWire TLS support
  lands.

## OmniKV v0.4.0 - 2026-07-15

OmniKV v0.4.0 is an evidence and integration release. It keeps OmniKV in beta,
but gives SketchLog and other Rust applications a stable embedded facade instead
of requiring direct use of storage internals.

### Added

- Stable `omni_engine::embedded` API:
  - directory-based open config;
  - key-value namespaces for SketchLog and tenant isolation;
  - put, put-with-TTL, get, delete, atomic batch, range scan, prefix scan, and scan-all helpers;
  - RAII snapshot reads;
  - compaction and sync helpers;
  - plain and encrypted backup/restore helpers;
  - SQL execution wrapper;
  - lightweight embedded stats.
- Embedded API contract tests covering namespace isolation, reopen durability,
  backup/restore, encrypted backup/restore, and SQL execution.
- Documentation for SketchLog-oriented embedded usage in `docs/embedded-api.md`.

### Production-readiness evidence included since v0.3.0

- Full CI gates across build, formatting, clippy, security audit, storage,
  transactions, SQL/ops, API contracts, Raft, benchmarks, Docker, and fuzz/property smoke.
- Real engine crash-consistency and durability evidence.
- Backup/restore hardening with restore-time validation and path traversal rejection.
- Production config fail-closed behavior for secrets, TLS posture, and runtime settings.
- REST, PgWire, and QUIC authentication/rate-limit hardening.
- Stable API/client compatibility tests and sanitized public errors.
- Docker/Compose/Kubernetes release smoke path.
- Reproducible benchmark workflow and benchmark documentation.
- Raft/distributed correctness tests for partition-style scenarios and failover.
- Seeded fuzz/property testing for SQL, API JSON, WAL, backup restore, Raft log operations,
  and storage visibility.

### Compatibility

- Manifest format: unchanged (`1`).
- WAL format: unchanged.
- SSTable format: unchanged.
- Backup format: unchanged (`1`).
- Rust API: new embedded facade is additive. Existing low-level engine exports remain available.

### Known caveats

- OmniKV remains beta and is not yet recommended as the default storage engine
  for critical production data.
- Distributed behavior is tested with deterministic in-process scenarios, not Jepsen-grade
  external fault injection.
- Long-duration fuzzing, 24-hour soak, and repeated restore drills are still future release gates.
- SQL is a focused embedded-database subset, not full PostgreSQL compatibility.

## OmniKV v0.3.0 - 2026-06-04

- SQL engine overhaul.
- Query/parser/planner improvements.
- Earlier beta release before the July production-readiness hardening track.

## OmniKV v0.2.0 - 2026-06-04

- Group commit v2.
- Bug fixes.
- Zero-warning cleanup at that point in the project history.

## OmniKV v0.1.0 - 2026-06-04

- Initial durability evidence release.
