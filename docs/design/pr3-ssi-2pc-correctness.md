# PR 3 Design Spec: Strict-SSI Serializability, 2PC Crash Matrix & Elle DSG Oracle

## 1. Mathematical Foundation & Resolution of Issue #132

### Why Strict-SSI Beats Pure Cahill-Röhm-Fekete (CRF) for OmniKV
GitHub issue **#132** noted that OmniKV removed a dead CRF pivot check and asked whether 3-cycle `rw` anomalies can escape commit validation.

**Theorem (Single-Node Strict Serializability of Strict-SSI / FoundationDB-style BOCC):**
Define each committed transaction's effective serialization sequence on a single node (clustered linearizable reads via ReadIndex / leader leases are deferred to PR 5):
- For any read-write transaction $T$ ($W(T) \neq \emptyset$): $\mathrm{eff}(T) = T.\mathrm{commit\_seq}$.
- For any read-only transaction $R$ ($W(R) = \emptyset$): $\mathrm{eff}(R) = R.\mathrm{read\_seq}$.

Suppose every read-write transaction $T$ aborts at commit whenever **any** concurrent write $C$ (whether SSI, plain `commit_batch`, 2PC commit, or Raft snapshot) with $C.\mathrm{commit\_seq} > T.\mathrm{read\_seq}$ satisfies:
1. **WW (First-Committer-Wins):** $W(T) \cap W(C) \neq \emptyset$, or
2. **Out-RW (Point & Predicate Anti-Dependency):** $(R(T) \cup P(T)) \cap W(C) \neq \emptyset$,
and fails closed whenever $T.\mathrm{read\_seq}$ predates any evicted history floor (`evicted_max_seq`, `plain_evicted_max_seq`, or `read_seq_floor`), and aborts if any key in $W(T) \cup R(T) \cup P(T)$ is reserved by an in-flight `PREPARED` 2PC transaction.

Then for every edge $U \to V$ in Adya's Direct Serialization Graph ($\mathrm{DSG} = \mathrm{ww} \cup \mathrm{wr} \cup \mathrm{rw} \cup \mathrm{predicate\text{-}rw}$):
1. $U \xrightarrow{\mathrm{ww}} V \implies \mathrm{eff}(U) < \mathrm{eff}(V)$ (strictly increasing).
2. $U \xrightarrow{\mathrm{wr}} V$ ($V$ RW) $\implies U.\mathrm{commit\_seq} \le V.\mathrm{read\_seq} < V.\mathrm{commit\_seq} \implies \mathrm{eff}(U) < \mathrm{eff}(V)$.
3. $U \xrightarrow{\mathrm{wr}} V$ ($V$ RO) $\implies U.\mathrm{commit\_seq} \le V.\mathrm{read\_seq} = \mathrm{eff}(V)$; since $V$ is RO, its next outgoing edge in any cycle must be $V \xrightarrow{\mathrm{rw}} W$ with $W$ RW and $\mathrm{eff}(V) = V.\mathrm{read\_seq} < W.\mathrm{commit\_seq} = \mathrm{eff}(W)$.
4. $U \xrightarrow{\mathrm{rw}} V$ ($U$ RO) $\implies \mathrm{eff}(U) = U.\mathrm{read\_seq} < V.\mathrm{commit\_seq} = \mathrm{eff}(V)$.
5. $U \xrightarrow{\mathrm{rw}} V$ ($U$ RW): if $U.\mathrm{commit\_seq} > V.\mathrm{commit\_seq}$, then $V$ was already committed when $U$ validated with $V.\mathrm{commit\_seq} > U.\mathrm{read\_seq}$, so Rule (2) aborts $U$ — contradiction. Hence $\mathrm{eff}(U) < \mathrm{eff}(V)$.

Therefore every directed cycle in $\mathrm{DSG}$ yields $\mathrm{eff}(C_0) < \mathrm{eff}(C_0)$, a contradiction.

**Consequences:**
- **Zero cycles of any length**: 2-cycles (`G2-item`), 3-cycles (`#132`), $N$-cycles, predicate phantoms (`G2`), and **Fekete's Read-Only Anomaly** are all mathematically impossible.
- **Zero serialization-conflict aborts for read-only transactions**: RO transactions linearize at `read_seq` and never abort due to SSI conflicts (they may still fail on transaction timeout or `StaleSnapshot`).
- **Single-Node Strict Serializability (External Consistency)**: On a single node, RW transactions linearize at `commit_seq` in real-time commit order (strictly stronger than PostgreSQL's CRF-SSI). Clustered linearizable reads via Raft ReadIndex / leader leases and apply-time SSI re-validation are scoped to PR 5.
- **Sound for tracked SSI reads**: unlike pure CRF (which permits a single `T_ssi --rw--> T_2pc` or `T_ssi --rw--> plain` edge and therefore permits silent write skew when the remote 2PC shard or plain batch had external reads), Strict-SSI aborts `T_ssi` whenever any write after `T_ssi.read_seq` invalidates `T_ssi`'s read set or ranges. This does not cover external reads performed by a plain `commit_batch` that commits after `T_ssi` (plain `commit_batch` does not track or validate caller-side reads), nor does it cover untracked coordinator-side reads in distributed 2PC (`DistTransaction` currently tracks distributed writes across participants, not distributed point/range reads).

Trade-off: A concurrent blind write to a key read by an RW transaction aborts the RW reader even without a return edge (same trade-off as FoundationDB / Silo OCC).

---

## 2. Verified Correctness Gaps Fixed in PR 3

1. **Plain/autocommit writes invisible to SSI & commit race window (`core.rs`, `transaction.rs`):**
   - Previously `SsiHistory::detect_conflicts` / `detect_conflicts_locked` never checked `plain_write_seqs` or `plain_evicted_max_seq`, allowing silent Lost Updates (`P4`), `G2-item`, and `G2` when explicit SSI transactions raced plain `db.commit_batch` writes.
   - Fix: Pass `record_as_plain: bool` to `commit_batch_local_locked_inner` (`false` for `TransactionManager::commit`, `true` for plain batches), register a rollback-safe `PlainWriteGuard` (`pending -> committed`) during Phase 2 so in-flight plain writes block concurrent SSI validation yet roll back cleanly on Phase 3 I/O failure without phantom conflicts, index pending and committed plain writes in ordered `BTreeMap` / `BTreeSet` structures (`O(log N + k)` point/range checks under `write_mutex` and `O(k log N)` amortized `prune()` / cap eviction), check `plain_write_seqs` + `plain_evicted_max_seq` in `detect_conflicts` / `detect_conflicts_locked`, and re-verify `plain_write_seqs` + `plain_evicted_max_seq` + `prepared_keys` inside `write_mutex` via `commit_ssi_batch_local_locked` so no plain write or 2PC prepare can sneak in between `detect_conflicts_locked` and `write_mutex`.
   - Lock order remains a strict DAG everywhere:
     `sql_table_lock -> transition_guard -> commit_stripes -> committed_txns -> write_mutex -> {prepared_keys, plain_write_seqs}`.
2. **Savepoint rollback & release semantics (`transaction.rs`):**
   - `rollback_to_savepoint` previously restored `read_set` and `read_ranges`, allowing write skew (`G2-item`) and phantoms (`G2`) after rolling back a savepoint, and truncated the target savepoint itself (`truncate(pos)`), while `release_savepoint` removed only the named entry rather than nested savepoints.
   - Fix: Restore `write_set` only, preserve all accumulated `read_set` and `read_ranges` (PostgreSQL SSI invariant), retain the target savepoint on `rollback_to_savepoint` (`truncate(pos + 1)`), and discard the named savepoint plus any nested savepoints created after it on `release_savepoint` (`truncate(pos)`).
3. **Inclusive `OmniKV::scan` vs half-open `[start, end)` SSI range check (`transaction.rs`, `pgwire.rs`):**
   - `OmniKV::scan(start, end, seq)` is inclusive `[start, end]`, while `SsiHistory` checks `[start, end)`. Writes to exact `end_key` escaped predicate conflict detection (`G2`), and `pgwire::overlay_kv_scan` swallowed `db.scan(...)` errors via `.unwrap_or_default()`.
   - Fix: Because `'\0'` is the exact UTF-8 lexicographical successor of any `String`, `[start, end]` is mathematically identical to half-open `[start, format!("{end}\0"))` with zero wire-format breakage to `SsiCommitRecord::read_ranges`. Add `TransactionManager::record_read_range_inclusive` and first-class `TransactionManager::scan(&self, txn, start, end)` (inclusive with RYOW overlay), and fix `pgwire::overlay_kv_scan` to overlay `<= end_key`, record the inclusive range, and propagate `StaleSnapshot` / storage errors (marking transactional sessions failed with SQLSTATE `40001` / `XX000`).
4. **2PC ↔ Local SSI bidirectional isolation (`transaction.rs`):**
   - `check_prepared_txn_conflicts` now checks `txn.write_set`, `txn.read_set`, AND `txn.read_ranges` against `prepared_keys` (preventing local SSI commits from reading a `PREPARED` 2PC key and skewing before 2PC commits).
   - `check_write_conflicts_locked` (2PC prepare) now checks `committed.read_keys` and `committed.read_ranges` in addition to `committed.write_keys`.
5. **Transaction lifecycle & timeout leaks (`transaction.rs`):**
   - Add `TxnCleanupGuard` (`Drop`) inside `Transaction` so dropping an active `Transaction` without `commit`/`abort` automatically unregisters its snapshot from `OmniKV::active_snapshots` and removes it from `active_txns`, preventing permanent MVCC GC / `SsiHistory::prune` stalls.
   - Store `Instant` in `active_txns` so `TransactionManager::check_timeouts()` returns only genuinely expired `TxnId`s.
6. **`WriteBatch` same-key ordering & 2PC coordinator/participant hardening (`core.rs`, `dist_txn.rs`):**
   - `WriteBatch::set*` clears prior same-key entries in `buffered_deletes`; `WriteBatch::delete` clears prior same-key entries in `buffered_writes` (fixing silent data loss on `DELETE k` → `SET k = v`), using lazily activated key-position indexes so write-only and delete-only batches allocate zero maps and mixed `set`/`delete` batches stay $O(1)$ amortized.
   - `TwoPhaseCoordinator::prepare` rejects empty transactions (zero participants).
   - `TwoPhaseCoordinator::receive_vote` rejects mismatched `result.txn_id` and stray unknown `result.node_id`, and short-circuits immediately to durable `ABORT` on the first `Vote::Abort` rather than blocking on crashed participants.
   - `TwoPhaseCoordinator::check_timeouts` uses monotonic `Instant` (`started_at`) rather than wall-clock `SystemTime`. (API note: `DistTransaction` gained private `started_at: Instant` — breaking external struct literals; external callers should use `DistTransaction::new(...)` and `DistTransaction::started_at()`.)
   - `TwoPhaseCoordinator` log validation: `load_next_seq` (run on startup, on the first `begin()` of every coordinator handle, and whenever `NEXT_SEQ/{node_id}` is absent) scans the full `__2PC_LOG__/` prefix and fails closed on malformed/non-canonical keys, corrupt `NEXT_SEQ` watermarks, malformed JSON payloads, key/payload identity mismatches, contradictory `COMMIT` + `ABORT`, and decisionless `COMPLETE` (steady-state subsequent `begin()` calls validate `NEXT_SEQ/{node_id}` under `coord_lock` in $O(1)$). `recover` and `recover_with` validate every coordinator log record against key-encoded `(txn_id, state)` and fail closed on malformed/non-canonical keys, corrupt payloads, identity mismatches, contradictory `COMMIT` + `ABORT`, and decisionless `COMPLETE` (skipping canonical `NEXT_SEQ/{node}` values so existing in-doubt transactions can still drain while `begin()` and `gc_completed_logs()` fail closed until repaired). Live decision paths (`receive_vote`, `finalize_commit`, `finalize_abort`, `abort`, `check_timeouts`) validate durable state entries via `parse_coordinator_log_entry` and fail closed on corrupt/contradictory records, decisionless `COMPLETE`, and purged `PREPARE`. `gc_completed_logs` fails safe (retaining remaining logs and returning the actual count purged so far) on any malformed/non-canonical key, corrupt `NEXT_SEQ`, contradictory `COMMIT` + `ABORT`, or decisionless `COMPLETE`, and atomically advances `__2PC_LOG__/NEXT_SEQ/{coord}` in the same `WriteBatch` as deletions under strict lock order `coord_lock -> decision_lock` so restarted coordinators never reuse `GlobalTxnId`s.
   - `TwoPhaseParticipant` validates canonical key/identity/state/writes on `load_participant_log` and `recover_locked` (using `scan_prefix`), and derives strictly injective high-bit (`1 << 63`) `ssi_txn_id` values (`coord < 2^24`, `seq < 2^39`) for fresh transactions so they never collide with local `TransactionManager` IDs, while preserving lossless `(participant_node_id, GlobalTxnId)` (`two_phase_owner: Option<(u64, (u64, u64))>`) on `CommittedTxn` for upgrade compatibility of pre-existing `PREPARED` records (disjoint `1 << 62` wire sentinel + atomic `commit_seq` stamping) and pre-upgrade `COMMITTED` retries (exact `(node_id, GlobalTxnId)` lookup with error-propagating durable `commit_seq` backfill when retained, and `CommitOutcome::AlreadyCommittedLegacyWithoutSeq` on cold restarts where volatile history is absent).

---

## 3. Automated Oracles Added to CI

1. **`crates/omnikv-engine/tests/elle_ssi_oracle.rs`** (runs in `test-transactions` and `test-all-integration`):
   - Real Adya DSG (`ww`, `wr`, `rw`, predicate-`rw`) builder + Tarjan SCC / cycle witness detector.
   - Deterministic anomaly tests: 2-txn write skew (`G2-item`), 3-txn & 4-txn write-skew rings (`#132`), Fekete 2005 Read-Only Anomaly (both commit orderings, verifying 0 RO aborts), predicate/inclusive-`end_key` phantom (`G2`), savepoint rollback write skew, mixed SSI + plain `commit_batch` lost update & write skew, 2PC + local SSI write skew, eviction fail-closed, dropped-`Transaction` non-leak, and `check_timeouts`.
   - Randomized multi-threaded Elle append-list & rw-register workloads verifying **0 DSG cycles** across hundreds of concurrent transactions.
2. **`crates/omnikv-engine/tests/dist_txn_crash_matrix.rs`** (runs in `test-transactions`, `test-all-integration`, and `test-failure-injection --features failpoints`):
   - Systematic 2PC crash matrix across coordinator & participant cold restarts, partial commit/abort delivery, late `PREPARE` after `ABORT`, stray/mismatched votes, early-abort short-circuit, empty `prepare` rejection, same-key `DELETE -> SET`, 2PC+SSI prepared/restart isolation, and `wal::sync` failpoints across coordinator `PREPARE`/`COMMIT`/`ABORT` and participant `PREPARE`/`COMMIT`.

---

## 4. Explicit Scope Boundary (Deferred to Subsequent PRs)

- **PR 4**: PgWire `#110`/`#111`/`#112` (on preserved branch `fix/pgwire-p1-110-111-112`) + SQLancer + `postgres:16` differential CI.
- **PR 5**: Clustered Raft apply-time SSI re-validation, ReadIndex / leader leases (`#158`/`#160`/`#164`), clustered 2PC failover, distributed 2PC read/predicate-set tracking, and Porcupine multi-process partition linearizability.

---

## 5. Operational & Pre-1.0 API Notes

- **Plain-write history eviction**: When heavy autocommit/`commit_batch` traffic pushes plain-write history past `max_entries` (`100_000`), older entries are evicted and `plain_evicted_max_seq` advances. Any open RW SSI transaction whose `read_seq < plain_evicted_max_seq` now fails closed with an SSI conflict rather than risking silent lost updates or write skew.
- **Malformed 2PC coordinator logs**: Any malformed, non-canonical, identity-mismatched, contradictory (`COMMIT` + `ABORT`), or decisionless-`COMPLETE` record under `__2PC_LOG__/` causes coordinator startup / first `begin()` (and any `begin()` without a persisted `NEXT_SEQ/{node_id}`), `recover`, and `recover_with` to fail closed (with `recover` intentionally ignoring corrupt canonical `NEXT_SEQ/{node}` values so in-doubt transactions can still finish) and `gc_completed_logs` to retain remaining logs (logging a warning) until the corrupt key/watermark is inspected and repaired. Steady-state subsequent `begin()` calls on an already-initialized coordinator validate `NEXT_SEQ/{node_id}` under `coord_lock` in $O(1)$.
- **2PC coordinator node ID bound**: Fresh distributed transactions require `coord_node_id < 2^24` and `local_seq < 2^39` for injective high-bit SSI tagging (`1 << 63`). `TwoPhaseCoordinator::new` logs an error immediately if `node_id >= 2^24`, and `begin()` returns an explicit bounds error.
- **Pre-1.0 (`0.4.0`) API changes**:
  - `DistTransaction` gained private `started_at: Instant` (use `DistTransaction::new(...)` and `started_at()`).
  - `WriteBatch` fields `buffered_writes` / `buffered_deletes` are now crate-internal to protect the lazy key-position indexes against out-of-band mutations; use `WriteBatch::new()`, `set*()`, `delete()`, `writes()`, `deletes()`, and `into_parts()`.
  - `CommitOutcome` gained `AlreadyCommittedLegacyWithoutSeq`.
  - `TransactionManager::check_timeouts()` now returns only genuinely expired `TxnId`s rather than all active transactions.
