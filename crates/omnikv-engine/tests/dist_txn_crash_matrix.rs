//! Systematic 2PC Crash Matrix & State-Machine Correctness Oracle
//!
//! Exercises coordinator and participant state transitions across:
//! - Empty prepare rejection, stray participant votes, mismatched `txn_id` votes
//! - Early-abort short-circuit when another participant is crashed/unreachable
//! - Monotonic timeout + presumed-abort recovery across cold `OmniKV::open` restarts
//! - Same-key `DELETE -> SET` and `SET -> DELETE` ordering in `WriteBatch` & 2PC
//! - Idempotent `PREPARE`/`COMMIT`/`ABORT` and late `PREPARE` after `ABORT` across restarts
//! - Partial commit delivery after coordinator crash + convergence via `recover_participants`
//! - 2PC prepared reservations blocking local SSI reads, ranges, and writes across restart
//! - Deterministic `wal::sync` failpoint injection (under `--features failpoints`)

use omni_engine::dist_txn::{
    CommitOutcome, DistTransaction, DistTxnState, DistWrite, PrepareResult, TwoPhaseCoordinator,
    TwoPhaseParticipant, Vote,
};
use omni_engine::raft_command::RaftCommand;
use omni_engine::raft_impl::OmniTypeConfig;
use omni_engine::raft_storage::OmniRaftStorage;
use omni_engine::transaction::{SsiCommitRecord, TransactionManager};
use omni_engine::wal::WriteAheadLog;
use omni_engine::{OmniKV, OmniRecord, WriteBatch, string_to_key};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftStorage};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

#[cfg(feature = "failpoints")]
static FAILPOINT_TEST_LOCK: std::sync::RwLock<()> = std::sync::RwLock::new(());

#[cfg(feature = "failpoints")]
struct SharedFailpointGuard {
    _guard: std::sync::RwLockReadGuard<'static, ()>,
}

#[cfg(not(feature = "failpoints"))]
struct SharedFailpointGuard;

#[cfg(feature = "failpoints")]
fn shared_failpoint_guard() -> SharedFailpointGuard {
    SharedFailpointGuard {
        _guard: FAILPOINT_TEST_LOCK
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    }
}

#[cfg(not(feature = "failpoints"))]
const fn shared_failpoint_guard() -> SharedFailpointGuard {
    SharedFailpointGuard
}

fn open_db(dir: &Path) -> Arc<OmniKV> {
    let manifest = dir.join("manifest.json");
    let wal = dir.join("wal.bin");
    OmniKV::open(
        manifest.to_str().expect("manifest path"),
        wal.to_str().expect("wal path"),
    )
    .expect("open db")
}

#[test]
fn coordinator_rejects_empty_prepare_stray_participant_and_mismatched_txn_id() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let coord = TwoPhaseCoordinator::new(1, db, 5_000);

    // 1. Empty prepare (no participant writes) must be rejected cleanly.
    let empty_txn = coord.begin().expect("begin empty");
    let err = coord
        .prepare(empty_txn)
        .expect_err("prepare with zero participants must fail");
    assert!(
        err.to_string().contains("no participants"),
        "unexpected empty prepare error: {err}"
    );

    // 2. Stray participant node_id and mismatched txn_id must be rejected without wedging.
    let txn = coord.begin().expect("begin");
    coord
        .add_write(txn, 10, "k1".into(), Some("v1".into()), 0)
        .expect("add p10");
    coord
        .add_write(txn, 20, "k2".into(), Some("v2".into()), 0)
        .expect("add p20");
    coord.prepare(txn).expect("prepare");

    let stray_err = coord
        .receive_vote(
            txn,
            PrepareResult {
                node_id: 999,
                txn_id: txn,
                vote: Vote::Commit,
                prepare_seq: 1,
            },
        )
        .expect_err("unknown participant node must be rejected");
    assert!(
        stray_err.to_string().contains("unknown participant"),
        "unexpected stray vote error: {stray_err}"
    );

    let wrong_tid_err = coord
        .receive_vote(
            txn,
            PrepareResult {
                node_id: 10,
                txn_id: (1, txn.1 + 99),
                vote: Vote::Commit,
                prepare_seq: 1,
            },
        )
        .expect_err("mismatched vote txn_id must be rejected");
    assert!(
        wrong_tid_err.to_string().contains("does not match"),
        "unexpected mismatched txn_id error: {wrong_tid_err}"
    );

    // Valid votes from the two actual participants still complete commit normally!
    assert_eq!(
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id: 10,
                    txn_id: txn,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                }
            )
            .expect("vote 10"),
        DistTxnState::WaitingForVotes
    );
    assert_eq!(
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id: 20,
                    txn_id: txn,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                }
            )
            .expect("vote 20"),
        DistTxnState::Committing
    );
}

#[test]
fn coordinator_rejects_mismatched_and_unknown_votes_after_durable_commit() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let coord = TwoPhaseCoordinator::new(1, db, 5_000);

    let txn = coord.begin().expect("begin");
    coord
        .add_write(txn, 10, "k:p10".into(), Some("v1".into()), 0)
        .expect("add p10");
    coord
        .add_write(txn, 20, "k:p20".into(), Some("v2".into()), 0)
        .expect("add p20");
    coord.prepare(txn).expect("prepare");
    for node_id in [10, 20] {
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id,
                    txn_id: txn,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                },
            )
            .expect("valid commit vote");
    }

    assert!(
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id: 10,
                    txn_id: (1, txn.1 + 99),
                    vote: Vote::Commit,
                    prepare_seq: 1,
                }
            )
            .is_err(),
        "mismatched txn_id must be rejected even after durable COMMIT"
    );
    assert!(
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id: 99,
                    txn_id: txn,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                }
            )
            .is_err(),
        "unknown participant must be rejected even after durable COMMIT"
    );
    assert_eq!(
        coord
            .receive_vote(
                txn,
                PrepareResult {
                    node_id: 10,
                    txn_id: txn,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                }
            )
            .expect("valid replay after durable COMMIT"),
        DistTxnState::Committing
    );
}

#[test]
fn coordinator_early_abort_short_circuits_without_waiting_for_crashed_participant() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5_000);

    let txn = coord.begin().expect("begin");
    coord
        .add_write(txn, 10, "a".into(), Some("1".into()), 0)
        .expect("add p10");
    coord
        .add_write(txn, 20, "b".into(), Some("2".into()), 0)
        .expect("add p20");
    coord
        .add_write(txn, 30, "c".into(), Some("3".into()), 0)
        .expect("add p30");
    coord.prepare(txn).expect("prepare");

    // Node 10 votes Abort while nodes 20 and 30 never respond (simulated crash/partition).
    let abort_err = coord
        .receive_vote(
            txn,
            PrepareResult {
                node_id: 10,
                txn_id: txn,
                vote: Vote::Abort("local lock conflict".into()),
                prepare_seq: 0,
            },
        )
        .expect_err("first Abort vote must immediately short-circuit to ABORT");
    assert!(
        abort_err.to_string().contains("local lock conflict"),
        "unexpected abort error: {abort_err}"
    );
    assert_eq!(coord.get_state(txn), Some(DistTxnState::Aborted));

    // Late Commit vote from node 20 must observe durable ABORT and never downgrade/commit.
    let late_err = coord
        .receive_vote(
            txn,
            PrepareResult {
                node_id: 20,
                txn_id: txn,
                vote: Vote::Commit,
                prepare_seq: 7,
            },
        )
        .expect_err("late commit vote after early abort must fail");
    assert!(late_err.to_string().contains("already aborted"));

    // Cold restart must recover ABORT for all 3 participants.
    drop(coord);
    drop(db);
    let reopened = open_db(dir.path());
    let coord2 = TwoPhaseCoordinator::new(1, reopened, 5_000);
    let recovered = coord2.recover().expect("recover");
    let entry = recovered
        .iter()
        .find(|(id, _, _)| *id == txn)
        .expect("unacknowledged ABORT must be recovered");
    assert_eq!(entry.1, "ABORT");
    let mut parts = entry.2.clone();
    parts.sort_unstable();
    assert_eq!(parts, vec![10, 20, 30]);
}

#[test]
fn write_batch_same_key_delete_then_set_and_set_then_delete_across_2pc_and_restart() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());

    // Seed keys
    let mut seed = WriteBatch::new();
    seed.set("k_del_then_set", "old".into()).expect("seed 1");
    seed.set("k_set_then_del", "old".into()).expect("seed 2");
    db.commit_batch(&seed).expect("commit seed");

    // 1. Direct WriteBatch: DELETE then SET must leave key PRESENT with new value!
    let mut wb = WriteBatch::new();
    wb.delete("k_del_then_set").expect("del");
    wb.set("k_del_then_set", "resurrected".into())
        .expect("set after del");
    wb.set("k_set_then_del", "transient".into()).expect("set");
    wb.delete("k_set_then_del").expect("del after set");
    db.commit_batch(&wb).expect("commit mixed batch");

    assert_eq!(
        db.find("k_del_then_set", db.get_seq())
            .expect("find 1")
            .as_deref(),
        Some("resurrected"),
        "WriteBatch DELETE -> SET must preserve the later SET"
    );
    assert_eq!(
        db.find("k_set_then_del", db.get_seq()).expect("find 2"),
        None,
        "WriteBatch SET -> DELETE must leave key deleted"
    );

    // 2. Same sequence inside a 2PC participant across cold restart!
    let p = TwoPhaseParticipant::new(10, db.clone());
    let tid = (1, 42);
    let writes = vec![
        DistWrite {
            node_id: 10,
            key: "k_del_then_set".into(),
            value: None,
            ttl: 0,
        },
        DistWrite {
            node_id: 10,
            key: "k_del_then_set".into(),
            value: Some("from_2pc_after_del".into()),
            ttl: 0,
        },
    ];
    assert_eq!(p.prepare(tid, &writes).vote, Vote::Commit);

    // Crash participant before COMMIT, reopen DB, recover, commit.
    drop(p);
    drop(db);
    let reopened = open_db(dir.path());
    let p2 = TwoPhaseParticipant::new(10, reopened.clone());
    assert_eq!(p2.recover().expect("recover"), 1);
    p2.commit(tid).expect("commit after restart");
    assert_eq!(
        reopened
            .find("k_del_then_set", reopened.get_seq())
            .expect("find after 2pc")
            .as_deref(),
        Some("from_2pc_after_del")
    );
}

#[test]
fn participant_idempotent_lifecycle_and_late_prepare_after_abort_across_cold_restarts() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let p = TwoPhaseParticipant::new(10, db.clone());

    let tid_abort = (7, 1);
    let writes_abort = vec![DistWrite {
        node_id: 10,
        key: "late_prep_k".into(),
        value: Some("must_not_land".into()),
        ttl: 0,
    }];
    // Coordinator decides ABORT before participant ever sees PREPARE (presumed abort).
    p.abort(tid_abort).expect("abort unseen txn");
    p.abort(tid_abort).expect("idempotent second abort");

    // Crash and reopen: late PREPARE for already-aborted txn MUST vote Abort!
    drop(p);
    drop(db);
    let db2 = open_db(dir.path());
    let p2 = TwoPhaseParticipant::new(10, db2.clone());
    assert_eq!(p2.recover().expect("recover"), 0);
    let late = p2.prepare(tid_abort, &writes_abort);
    assert!(
        matches!(late.vote, Vote::Abort(_)),
        "late PREPARE after durable ABORT must vote Abort, got: {:?}",
        late.vote
    );
    assert_eq!(db2.find("late_prep_k", db2.get_seq()).expect("find"), None);

    // Committed transaction idempotency across cold restart.
    let tid_commit = (7, 2);
    let writes_commit = vec![DistWrite {
        node_id: 10,
        key: "idem_commit_k".into(),
        value: Some("committed_v".into()),
        ttl: 0,
    }];
    assert_eq!(p2.prepare(tid_commit, &writes_commit).vote, Vote::Commit);
    let seq1 = p2.commit(tid_commit).expect("first commit");
    assert_eq!(
        p2.commit_outcome(tid_commit).expect("second commit"),
        CommitOutcome::CommittedAt(seq1)
    );
    assert!(
        p2.abort(tid_commit).is_err(),
        "ABORT after COMMIT must fail closed"
    );

    drop(p2);
    drop(db2);
    let db3 = open_db(dir.path());
    let p3 = TwoPhaseParticipant::new(10, db3.clone());
    assert_eq!(p3.recover().expect("recover after commit"), 0);
    assert_eq!(
        p3.commit_outcome(tid_commit)
            .expect("post-restart commit retry"),
        CommitOutcome::CommittedAt(seq1)
    );
    assert_eq!(
        db3.find("idem_commit_k", db3.get_seq())
            .expect("find")
            .as_deref(),
        Some("committed_v")
    );
}

#[test]
fn two_phase_prepared_reservation_blocks_local_ssi_and_survives_cold_restart() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let mut seed = WriteBatch::new();
    seed.set("res:a", "0".into()).expect("seed a");
    seed.set("res:b", "0".into()).expect("seed b");
    db.commit_batch(&seed).expect("commit seed");

    let p = TwoPhaseParticipant::new(10, db.clone());
    let tid = (3, 1);
    let writes = vec![DistWrite {
        node_id: 10,
        key: "res:a".into(),
        value: Some("2pc_val".into()),
        ttl: 0,
    }];
    assert_eq!(p.prepare(tid, &writes).vote, Vote::Commit);

    // Cold restart while transaction is PREPARED (in-doubt).
    drop(p);
    drop(db);
    let db2 = open_db(dir.path());
    let tm = TransactionManager::new(db2.clone());

    // Local SSI reading res:a and writing res:b MUST be blocked by durable PREPARED reservation!
    let mut ssi_read = tm.begin();
    assert_eq!(
        tm.get(&mut ssi_read, "res:a").expect("get").as_deref(),
        Some("0")
    );
    tm.set(&mut ssi_read, "res:b", "skew".into())
        .expect("set b");
    let err_read = tm
        .commit(&mut ssi_read)
        .expect_err("local SSI reading restarted PREPARED key must abort");
    assert!(err_read.to_string().contains("SSI CONFLICT (2PC)"));

    // Local SSI scanning inclusive [res:a, res:a] MUST also be blocked!
    let mut ssi_scan = tm.begin();
    let _ = tm.scan(&mut ssi_scan, "res:a", "res:a").expect("scan");
    tm.set(&mut ssi_scan, "res:b", "skew2".into())
        .expect("set b");
    let err_scan = tm
        .commit(&mut ssi_scan)
        .expect_err("local SSI scanning restarted PREPARED key must abort");
    assert!(err_scan.to_string().contains("SSI CONFLICT (2PC)"));

    // After participant commits, reservation clears and subsequent SSI transactions succeed.
    let p2 = TwoPhaseParticipant::new(10, db2);
    assert_eq!(p2.recover().expect("recover"), 1);
    p2.commit(tid).expect("commit");

    let mut ssi_after = tm.begin();
    assert_eq!(
        tm.get(&mut ssi_after, "res:a").expect("get").as_deref(),
        Some("2pc_val")
    );
    tm.set(&mut ssi_after, "res:b", "clean".into())
        .expect("set b");
    tm.commit(&mut ssi_after).expect("commit after 2PC clears");
}

#[test]
fn coordinator_crash_after_commit_and_timeout_presumed_abort_converge_across_restarts() {
    let _fp_guard = shared_failpoint_guard();
    let cdir = tempfile::tempdir().expect("cdir");
    let p1dir = tempfile::tempdir().expect("p1dir");
    let p2dir = tempfile::tempdir().expect("p2dir");

    let cdb = open_db(cdir.path());
    let p1db = open_db(p1dir.path());
    let p2db = open_db(p2dir.path());

    let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 40);
    let p1 = TwoPhaseParticipant::new(10, p1db.clone());
    let p2 = TwoPhaseParticipant::new(20, p2db.clone());

    // Txn A: both vote Commit, coordinator logs COMMIT, delivers to p1 ONLY, then crashes!
    let tid_a = coord.begin().expect("begin A");
    coord
        .add_write(tid_a, 10, "a:1".into(), Some("yes".into()), 0)
        .expect("add a1");
    coord
        .add_write(tid_a, 20, "a:2".into(), Some("yes".into()), 0)
        .expect("add a2");
    coord.prepare(tid_a).expect("prepare A");
    let v1 = p1.prepare(tid_a, &coord.get_participant_writes(tid_a, 10).expect("w1"));
    let v2 = p2.prepare(tid_a, &coord.get_participant_writes(tid_a, 20).expect("w2"));
    assert_eq!(
        coord.receive_vote(tid_a, v1).expect("v1"),
        DistTxnState::WaitingForVotes
    );
    assert_eq!(
        coord.receive_vote(tid_a, v2).expect("v2"),
        DistTxnState::Committing
    );
    p1.commit(tid_a).expect("p1 commits before crash");

    // Txn B: p1 prepares, coordinator times out waiting on p2, then crashes before logging ABORT!
    let tid_b = coord.begin().expect("begin B");
    coord
        .add_write(tid_b, 10, "b:1".into(), Some("no".into()), 0)
        .expect("add b1");
    coord
        .add_write(tid_b, 20, "b:2".into(), Some("no".into()), 0)
        .expect("add b2");
    coord.prepare(tid_b).expect("prepare B");
    let vb1 = p1.prepare(
        tid_b,
        &coord.get_participant_writes(tid_b, 10).expect("wb1"),
    );
    assert_eq!(
        coord.receive_vote(tid_b, vb1).expect("vb1"),
        DistTxnState::WaitingForVotes
    );
    thread::sleep(Duration::from_millis(60));
    assert!(
        coord.check_timeouts().contains(&tid_b),
        "monotonic timeout must detect stuck tid_b"
    );

    // Cold crash & restart of coordinator AND both participants!
    drop((coord, p1, p2, cdb, p1db, p2db));
    let cdb2 = open_db(cdir.path());
    let p1db2 = open_db(p1dir.path());
    let p2db2 = open_db(p2dir.path());
    let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
    let p1_2 = TwoPhaseParticipant::new(10, p1db2.clone());
    let p2_2 = TwoPhaseParticipant::new(20, p2db2.clone());
    p1_2.recover().expect("p1 recover");
    p2_2.recover().expect("p2 recover");

    let report = coord2
        .recover_participants(&[&p1_2, &p2_2])
        .expect("recover_participants");
    assert!(
        report.pending.is_empty(),
        "all txns must converge: {report:?}"
    );

    // Txn A must be committed on BOTH p1 and p2; Txn B must be aborted on BOTH!
    assert_eq!(
        p1db2.find("a:1", p1db2.get_seq()).expect("a1").as_deref(),
        Some("yes")
    );
    assert_eq!(
        p2db2.find("a:2", p2db2.get_seq()).expect("a2").as_deref(),
        Some("yes")
    );
    assert_eq!(p1db2.find("b:1", p1db2.get_seq()).expect("b1"), None);
    assert_eq!(p2db2.find("b:2", p2db2.get_seq()).expect("b2"), None);
}

#[test]
fn two_phase_ssi_txn_id_never_collides_with_local_transaction_manager_ids() {
    let _fp_guard = shared_failpoint_guard();
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open_db(dir.path());
    let tm = TransactionManager::new(db.clone());
    let p = TwoPhaseParticipant::new(1, db.clone());

    // Pin an active snapshot across both commits so SsiHistory::prune retains both
    // the local and 2PC committed records for non-vacuous ID comparison.
    let _pin = tm.begin();

    // Local txn_id = 2 commits first (pin took txn_id = 1).
    let mut local = tm.begin();
    let local_id = local.id;
    tm.set(&mut local, "local_k", "lv".into()).expect("set");
    tm.commit(&mut local).expect("commit local");

    // 2PC txn (0, local_id) previously computed 0 * 1_000_000 + local_id == local_id!
    let tid = (0, local_id);
    let writes = vec![DistWrite {
        node_id: 1,
        key: "dist_k".into(),
        value: Some("dv".into()),
        ttl: 0,
    }];
    assert_eq!(p.prepare(tid, &writes).vote, Vote::Commit);
    let seq = p.commit(tid).expect("commit 2pc");
    assert_eq!(
        p.commit_outcome(tid).expect("idempotent"),
        CommitOutcome::CommittedAt(seq)
    );
    let snapshot = db.ssi_history().snapshot_entries();
    assert_eq!(
        snapshot.len(),
        2,
        "both local and 2PC records must remain retained while snapshot is pinned: {snapshot:?}"
    );
    assert!(
        snapshot
            .iter()
            .any(|(_, _, rec)| rec.write_keys.iter().any(|k| k == "local_k")),
        "local commit record must be retained: {snapshot:?}"
    );
    assert!(
        snapshot
            .iter()
            .any(|(_, _, rec)| rec.write_keys.iter().any(|k| k == "dist_k")),
        "2PC commit record must be retained: {snapshot:?}"
    );
    let distinct_ids: std::collections::HashSet<u64> =
        snapshot.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(
        distinct_ids.len(),
        2,
        "2PC ssi_txn_id must not collide with local TransactionManager IDs: {snapshot:?}"
    );

    // Out-of-range 2PC IDs outside the strictly injective packed space must fail closed.
    for bad_tid in [(1u64 << 24, 1), (1, 1u64 << 39)] {
        let bad_writes = vec![DistWrite {
            node_id: 1,
            key: "out_of_range_k".into(),
            value: Some("no".into()),
            ttl: 0,
        }];
        let prep = p.prepare(bad_tid, &bad_writes);
        assert!(
            matches!(&prep.vote, Vote::Abort(reason) if reason.contains("injective SSI identity bounds")),
            "out-of-range 2PC ID {bad_tid:?} must fail closed on prepare, got: {:?}",
            prep.vote
        );
    }

    // External callers can construct `DistTransaction` via its supported constructor.
    let constructed = DistTransaction::new(
        (1, 42),
        DistTxnState::Preparing,
        HashMap::new(),
        HashMap::new(),
        1_700_000_000_000,
        5_000,
    );
    assert_eq!(constructed.id, (1, 42));
    assert!(constructed.started_at().elapsed() < Duration::from_secs(10));
}

/// Appends raw pre-upgrade records directly to `heap.bin` + `wal.bin` on a
/// closed database directory, bypassing newer commit-time stamping so reopen
/// exercises genuine legacy on-disk recovery.
fn append_legacy_wal_batch(dir: &Path, base_seq: u64, kvs: &[(&str, String)]) -> u64 {
    const UNCOMPRESSED_FLAG: u64 = 1u64 << 63;
    let mut heap = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("manifest.json_heap.bin"))
        .expect("open manifest.json_heap.bin");
    let mut offset = heap.metadata().expect("heap meta").len();
    let mut seq = base_seq;
    let mut records = Vec::with_capacity(kvs.len() + 1);
    for (key, value) in kvs {
        let bytes = value.as_bytes();
        heap.write_all(bytes).expect("write heap");
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(bytes);
        let crc = hasher.finalize();
        records.push((
            OmniRecord::new(
                seq,
                string_to_key(key),
                offset,
                (bytes.len() as u64) | UNCOMPRESSED_FLAG,
                crc,
                0,
            ),
            None,
        ));
        offset += bytes.len() as u64;
        seq += 1;
    }
    heap.sync_all().expect("sync heap");
    drop(heap);

    records.push((
        OmniRecord::new(
            seq,
            string_to_key("__COMMIT_MARKER__"),
            kvs.len() as u64,
            0,
            0,
            0,
        ),
        None,
    ));
    let mut wal =
        WriteAheadLog::new(dir.join("wal.bin").to_str().expect("wal path")).expect("open wal");
    wal.append_batch(&records).expect("append legacy wal batch");
    seq
}

#[test]
fn upgrade_recovery_executes_preexisting_out_of_range_prepared_commit_and_releases_locks() {
    let _fp_guard = shared_failpoint_guard();
    let cdir = tempfile::tempdir().expect("cdir");
    let pdir = tempfile::tempdir().expect("pdir");
    drop(open_db(cdir.path()));
    drop(open_db(pdir.path()));

    let legacy_coord = 1u64 << 24;
    let legacy_tid = (legacy_coord, 1);

    // Seed old-format durable coordinator PREPARE + COMMIT on cdir.
    let coord_prepare = serde_json::json!({
        "txn_id": [legacy_coord, 1],
        "state": "PREPARE",
        "participants": [10],
        "timestamp": 1_700_000_000u64
    })
    .to_string();
    let coord_commit = serde_json::json!({
        "txn_id": [legacy_coord, 1],
        "state": "COMMIT",
        "participants": [10],
        "timestamp": 1_700_000_001u64
    })
    .to_string();
    append_legacy_wal_batch(
        cdir.path(),
        1,
        &[
            ("__2PC_LOG__/16777216_1/PREPARE", coord_prepare),
            ("__2PC_LOG__/16777216_1/COMMIT", coord_commit),
        ],
    );

    // Seed old-format durable participant PREPARED record on pdir.
    let participant_prepare = serde_json::json!({
        "txn_id": [legacy_coord, 1],
        "node_id": 10,
        "state": "PREPARED",
        "writes": [{"node_id": 10, "key": "legacy:upgraded_k", "value": "from_pre_upgrade", "ttl": 0}],
        "prepare_seq": 1,
        "commit_seq": null
    })
    .to_string();
    append_legacy_wal_batch(
        pdir.path(),
        1,
        &[("__2PC_PREPARE__/10/16777216_1", participant_prepare)],
    );

    // Reopen under the new code: fresh out-of-range transactions are still rejected,
    // while the already-prepared key stays reserved until COMMIT recovery executes.
    let cdb = open_db(cdir.path());
    let pdb = open_db(pdir.path());
    let coord = TwoPhaseCoordinator::new(legacy_coord, cdb.clone(), 5_000);
    let participant = TwoPhaseParticipant::new(10, pdb.clone());

    assert!(
        coord.begin().is_err(),
        "fresh coordinator transaction outside injective bounds must still fail closed"
    );
    let mut blocked = WriteBatch::new();
    blocked
        .set("legacy:upgraded_k", "blocked".into())
        .expect("set blocked");
    assert!(
        pdb.commit_batch(&blocked).is_err(),
        "pre-upgrade prepared reservation must block concurrent writes before recovery"
    );

    assert_eq!(participant.recover().expect("participant recover"), 1);
    let report = coord
        .recover_participants(&[&participant])
        .expect("recover_participants");
    assert!(
        report.pending.is_empty(),
        "pre-upgrade durable COMMIT must converge cleanly: {report:?}"
    );
    assert_eq!(
        pdb.find("legacy:upgraded_k", pdb.get_seq())
            .expect("find upgraded key")
            .as_deref(),
        Some("from_pre_upgrade")
    );

    // Prepared lock must be released and retry must stay idempotent across restart.
    let mut after = WriteBatch::new();
    after
        .set("legacy:upgraded_k", "post_upgrade".into())
        .expect("set post_upgrade");
    pdb.commit_batch(&after)
        .expect("prepared reservation must be released after legacy COMMIT recovery");
    let first_retry = participant
        .commit_outcome(legacy_tid)
        .expect("idempotent retry after legacy COMMIT");
    assert!(matches!(first_retry, CommitOutcome::CommittedAt(_)));

    drop(coord);
    drop(participant);
    drop(cdb);
    drop(pdb);

    let pdb2 = open_db(pdir.path());
    let participant2 = TwoPhaseParticipant::new(10, pdb2);
    assert_eq!(
        participant2
            .commit_outcome(legacy_tid)
            .expect("idempotent retry after second reopen"),
        first_retry
    );
}

fn legacy_participant_json_with_prepare_seq(
    tid: (u64, u64),
    node_id: u64,
    state: &str,
    key: &str,
    value: &str,
    prepare_seq: u64,
    commit_seq: Option<u64>,
) -> String {
    serde_json::json!({
        "txn_id": [tid.0, tid.1],
        "node_id": node_id,
        "state": state,
        "writes": [{"node_id": node_id, "key": key, "value": value, "ttl": 0}],
        "prepare_seq": prepare_seq,
        "commit_seq": commit_seq
    })
    .to_string()
}

fn seed_legacy_committed_records(dir: &Path) {
    append_legacy_wal_batch(
        dir,
        1,
        &[
            (
                "__2PC_PREPARE__/10/0_1",
                legacy_participant_json_with_prepare_seq(
                    (0, 1),
                    10,
                    "COMMITTED",
                    "leg:colliding",
                    "v1",
                    500, // leader prepare_seq > follower local commit_seq (25)
                    None,
                ),
            ),
            (
                "__2PC_PREPARE__/10/16777216_1",
                legacy_participant_json_with_prepare_seq(
                    (1u64 << 24, 1),
                    10,
                    "COMMITTED",
                    "leg:oor_none",
                    "v2",
                    500,
                    None,
                ),
            ),
            (
                "__2PC_PREPARE__/10/16777216_2",
                legacy_participant_json_with_prepare_seq(
                    (1u64 << 24, 2),
                    10,
                    "COMMITTED",
                    "leg:oor_some",
                    "v3",
                    1,
                    Some(77),
                ),
            ),
        ],
    );
}

fn apply_clustered_blind_write_ssi(db: &Arc<OmniKV>, txn_id: u64, key: &str, value: &str) {
    let mut batch = WriteBatch::new();
    batch.set(key, value.into()).expect("set clustered blind");
    let cmd = RaftCommand::from_batch_with_ssi(
        &batch,
        SsiCommitRecord::new(txn_id, vec![key.into()], vec![], vec![]),
    )
    .unwrap();
    let mut storage = OmniRaftStorage::new(db.clone());
    let entry: Entry<OmniTypeConfig> = Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
        payload: EntryPayload::Normal(cmd.encode()),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    rt.block_on(async {
        storage
            .apply_to_state_machine(std::slice::from_ref(&entry))
            .await
            .expect("apply clustered blind write");
    });
}

fn legacy_coord_log_json(tid: (u64, u64), state: &str, participants: &[u64], ts: u64) -> String {
    serde_json::json!({
        "txn_id": [tid.0, tid.1],
        "state": state,
        "participants": participants,
        "timestamp": ts
    })
    .to_string()
}

fn seed_cold_legacy_committed_pair(cdir: &Path, pdir: &Path) {
    let colliding_tid = (0u64, 1u64);
    let oor_tid = (1u64 << 24, 1u64);
    append_legacy_wal_batch(
        cdir,
        1,
        &[
            (
                "__2PC_LOG__/0_1/PREPARE",
                legacy_coord_log_json(colliding_tid, "PREPARE", &[10], 1_700_000_000),
            ),
            (
                "__2PC_LOG__/0_1/COMMIT",
                legacy_coord_log_json(colliding_tid, "COMMIT", &[10], 1_700_000_001),
            ),
            (
                "__2PC_LOG__/16777216_1/PREPARE",
                legacy_coord_log_json(oor_tid, "PREPARE", &[10], 1_700_000_002),
            ),
            (
                "__2PC_LOG__/16777216_1/COMMIT",
                legacy_coord_log_json(oor_tid, "COMMIT", &[10], 1_700_000_003),
            ),
        ],
    );
    append_legacy_wal_batch(
        pdir,
        1,
        &[
            ("leg:cold_1", "committed_v1".into()),
            (
                "__2PC_PREPARE__/10/0_1",
                legacy_participant_json_with_prepare_seq(
                    colliding_tid,
                    10,
                    "COMMITTED",
                    "leg:cold_1",
                    "committed_v1",
                    1,
                    None,
                ),
            ),
            ("leg:cold_2", "committed_v2".into()),
            (
                "__2PC_PREPARE__/10/16777216_1",
                legacy_participant_json_with_prepare_seq(
                    oor_tid,
                    10,
                    "COMMITTED",
                    "leg:cold_2",
                    "committed_v2",
                    1,
                    None,
                ),
            ),
        ],
    );
}

#[test]
fn upgrade_cold_restart_recovers_legacy_committed_without_volatile_ssi_history() {
    let _fp_guard = shared_failpoint_guard();
    let cdir = tempfile::tempdir().expect("cdir");
    let pdir = tempfile::tempdir().expect("pdir");
    drop(open_db(cdir.path()));
    drop(open_db(pdir.path()));

    let colliding_tid = (0u64, 1u64);
    let oor_tid = (1u64 << 24, 1u64);
    seed_cold_legacy_committed_pair(cdir.path(), pdir.path());

    // Cold reopen under new code WITHOUT manually inserting any SsiHistory record.
    // Even if colliding local/clustered/non-2PC commits with txn_id == 1 exist,
    // first retry must NOT fabricate their commit_seq and must converge cleanly.
    let cdb = open_db(cdir.path());
    let pdb = open_db(pdir.path());
    let coord = TwoPhaseCoordinator::new(1, cdb, 5_000);
    let tm = TransactionManager::new(pdb.clone());
    let p = TwoPhaseParticipant::new(10, pdb.clone());

    let mut local = tm.begin();
    assert_eq!(local.id, 1);
    let pin = tm.begin();
    tm.set(&mut local, "leg:cold_1", "local_val".into())
        .expect("set local");
    assert!(tm.commit(&mut local).expect("commit local") > 1);
    apply_clustered_blind_write_ssi(&pdb, 1, "leg:cold_1", "clustered_local_val");
    pdb.ssi_history().record_committed(
        1,
        99,
        &SsiCommitRecord::new(1, vec!["leg:cold_1".into()], vec![], vec![]),
    );

    assert_eq!(
        p.commit_outcome(colliding_tid)
            .expect("cold-restart legacy colliding retry"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
    assert_eq!(
        p.commit_outcome(oor_tid)
            .expect("cold-restart legacy out-of-range retry"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
    let err = p
        .commit(colliding_tid)
        .expect_err("commit() must not fabricate a sequence when legacy commit_seq is absent");
    assert!(
        err.to_string().contains("persisted commit_seq"),
        "unexpected commit() error: {err}"
    );

    let report = coord
        .recover_participants(&[&p])
        .expect("recover_participants");
    assert!(
        report.pending.is_empty(),
        "coordinator recovery must converge on cold-restarted legacy COMMITTED records: {report:?}"
    );
    assert!(
        coord.recover().expect("post-recovery scan").is_empty(),
        "both legacy COMMITTED txns must be marked COMPLETE"
    );

    // A subsequent cold reopen remains idempotent.
    drop(pin);
    drop(tm);
    drop(p);
    drop(pdb);
    let pdb2 = open_db(pdir.path());
    let p2 = TwoPhaseParticipant::new(10, pdb2);
    assert_eq!(
        p2.commit_outcome(colliding_tid)
            .expect("repeated cold retry"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
    assert_eq!(
        p2.commit_outcome(oor_tid).expect("repeated cold oor retry"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
}

#[test]
fn upgrade_retry_recovers_legacy_committed_2pc_seq_without_local_txn_collision() {
    let _fp_guard = shared_failpoint_guard();
    let pdir = tempfile::tempdir().expect("pdir");
    drop(open_db(pdir.path()));

    let colliding_tid = (0u64, 1u64); // legacy ID = 0 * 1_000_000 + 1 == 1
    let oor_none_tid = (1u64 << 24, 1u64);
    let oor_some_tid = (1u64 << 24, 2u64);
    seed_legacy_committed_records(pdir.path());

    // Reopen database: commit BOTH a single-node local TransactionManager txn AND
    // a clustered Raft-applied blind-write TransactionManager command with txn_id == 1
    // writing the exact same key `"leg:colliding"`, plus a generic non-2PC record.
    let pdb = open_db(pdir.path());
    let tm = TransactionManager::new(pdb.clone());
    let p = TwoPhaseParticipant::new(10, pdb.clone());
    let mut local = tm.begin();
    assert_eq!(local.id, 1);
    let pin = tm.begin();
    tm.set(&mut local, "leg:colliding", "local_val".into())
        .expect("set local");
    assert!(tm.commit(&mut local).expect("commit local") > 1);
    apply_clustered_blind_write_ssi(&pdb, 1, "leg:colliding", "clustered_local_val");
    pdb.ssi_history().record_committed(
        1,
        99,
        &SsiCommitRecord::new(1, vec!["leg:colliding".into()], vec![], vec![]),
    );

    // None of those non-2PC commits may satisfy legacy 2PC commit_seq recovery;
    // without a genuine 2PC SSI entry, retry falls back to AlreadyCommittedLegacyWithoutSeq.
    assert_eq!(
        p.commit_outcome(colliding_tid)
            .expect("non-2PC commits must be excluded from commit_seq recovery"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );

    // When genuine pre-upgrade 2PC SSI history IS retained (e.g. Raft replay where
    // follower commit_seq 25/35 <= leader prepare_seq 500), retry recovers and
    // durably backfills the exact original commit_seq.
    let history = pdb.ssi_history();
    history.record_2pc_committed(
        1,
        10,
        colliding_tid,
        25,
        &SsiCommitRecord::new(1, vec!["leg:colliding".into()], vec![], vec![]),
    );
    let legacy_oor_id = (1u64 << 24).wrapping_mul(1_000_000).wrapping_add(1);
    history.record_2pc_committed(
        legacy_oor_id,
        10,
        oor_none_tid,
        35,
        &SsiCommitRecord::new(legacy_oor_id, vec!["leg:oor_none".into()], vec![], vec![]),
    );

    assert_eq!(
        p.commit_outcome(colliding_tid)
            .expect("legacy colliding retry"),
        CommitOutcome::CommittedAt(25)
    );
    assert_eq!(
        p.commit_outcome(oor_none_tid)
            .expect("legacy out-of-range None retry"),
        CommitOutcome::CommittedAt(35)
    );
    assert_eq!(
        p.commit_outcome(oor_some_tid)
            .expect("legacy out-of-range Some retry"),
        CommitOutcome::CommittedAt(77)
    );

    // Cold restart with empty SsiHistory: backfilled commit_seq persists on disk.
    drop(pin);
    drop(tm);
    drop(p);
    drop(pdb);
    let pdb2 = open_db(pdir.path());
    let p2 = TwoPhaseParticipant::new(10, pdb2);
    assert_eq!(
        p2.commit_outcome(colliding_tid)
            .expect("post-restart backfilled colliding retry"),
        CommitOutcome::CommittedAt(25)
    );
    assert_eq!(
        p2.commit_outcome(oor_none_tid)
            .expect("post-restart backfilled oor retry"),
        CommitOutcome::CommittedAt(35)
    );
}

fn seed_colliding_legacy_pair(dir: &std::path::Path, tid_a: (u64, u64), tid_b: (u64, u64)) {
    drop(open_db(dir));
    append_legacy_wal_batch(
        dir,
        1,
        &[
            (
                &format!("__2PC_PREPARE__/10/{}_{}", tid_a.0, tid_a.1),
                legacy_participant_json_with_prepare_seq(
                    tid_a,
                    10,
                    "COMMITTED",
                    "leg:same_key",
                    "val_a",
                    1,
                    None,
                ),
            ),
            (
                &format!("__2PC_PREPARE__/10/{}_{}", tid_b.0, tid_b.1),
                legacy_participant_json_with_prepare_seq(
                    tid_b,
                    10,
                    "COMMITTED",
                    "leg:same_key",
                    "val_b",
                    1,
                    None,
                ),
            ),
        ],
    );
}

#[test]
fn upgrade_legacy_colliding_migration_ids_never_cross_match_after_pruning() {
    let _fp_guard = shared_failpoint_guard();
    // Two distinct out-of-range legacy GlobalTxnIds that collided under the
    // earlier 62-bit migration hash (both mapped to 0x61c2_4604_c9e7_ae1b),
    // with identical write-key sets and different commit sequences.
    let tid_a = (16_777_216u64, 0u64);
    let tid_b = (16_777_217u64, 9_316_395_212_811_636_297u64);
    let colliding_wire_id = 0x61c2_4604_c9e7_ae1bu64;
    let rec = SsiCommitRecord::new(
        colliding_wire_id,
        vec!["leg:same_key".into()],
        vec![],
        vec![],
    );

    // Subcase 1: while both colliding entries are retained in SsiHistory (plus
    // an entry for a different participant node 20 owning tid_a), lossless
    // `(node_id, GlobalTxnId)` lookup disambiguates each exact sequence cleanly.
    let live_dir = tempfile::tempdir().expect("live_dir");
    seed_colliding_legacy_pair(live_dir.path(), tid_a, tid_b);
    let live_db = open_db(live_dir.path());
    let live_p = TwoPhaseParticipant::new(10, live_db.clone());
    live_db
        .ssi_history()
        .record_2pc_committed(colliding_wire_id, 20, tid_a, 99, &rec);
    live_db
        .ssi_history()
        .record_2pc_committed(colliding_wire_id, 10, tid_a, 15, &rec);
    live_db
        .ssi_history()
        .record_2pc_committed(colliding_wire_id, 10, tid_b, 40, &rec);
    assert_eq!(
        live_p.commit_outcome(tid_a).expect("live tid_a outcome"),
        CommitOutcome::CommittedAt(15)
    );
    assert_eq!(
        live_p.commit_outcome(tid_b).expect("live tid_b outcome"),
        CommitOutcome::CommittedAt(40)
    );
    drop(live_p);
    drop(live_db);

    // Subcase 2: after real `SsiHistory::prune` evicts tid_a (seq 15) while
    // retaining tid_b (seq > trigger.read_seq) and participant 20's tid_a,
    // retrying tid_a MUST NEVER cross-match tid_b or node 20's sequence.
    let pdir = tempfile::tempdir().expect("pdir");
    seed_colliding_legacy_pair(pdir.path(), tid_a, tid_b);
    let pdb = open_db(pdir.path());
    let p = TwoPhaseParticipant::new(10, pdb.clone());
    for idx in 0..30u64 {
        let mut b = WriteBatch::new();
        b.set(&format!("pad:{idx}"), "x".into()).expect("set pad");
        pdb.commit_batch(&b).expect("commit pad");
    }
    let tm = TransactionManager::new(pdb.clone());
    let mut trigger = tm.begin();
    assert!(
        trigger.read_seq > 25,
        "expected snapshot above tid_a seq 15, got {}",
        trigger.read_seq
    );
    let tid_b_seq = trigger.read_seq + 50;
    let other_node_seq = trigger.read_seq + 60;
    let history = pdb.ssi_history();
    history.record_2pc_committed(colliding_wire_id, 10, tid_a, 15, &rec);
    history.record_2pc_committed(colliding_wire_id, 10, tid_b, tid_b_seq, &rec);
    history.record_2pc_committed(colliding_wire_id, 20, tid_a, other_node_seq, &rec);
    tm.set(&mut trigger, "pad:prune", "1".into())
        .expect("stage prune");
    tm.commit(&mut trigger).expect("commit prune trigger");

    assert_eq!(
        p.commit_outcome(tid_a)
            .expect("pruned tid_a must never receive tid_b's or node 20's commit_seq"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
    assert_eq!(
        p.commit_outcome(tid_b)
            .expect("surviving tid_b must recover its exact commit_seq"),
        CommitOutcome::CommittedAt(tid_b_seq)
    );

    drop(tm);
    drop(p);
    drop(pdb);
    let pdb2 = open_db(pdir.path());
    let p2 = TwoPhaseParticipant::new(10, pdb2);
    assert_eq!(
        p2.commit_outcome(tid_a)
            .expect("tid_a remains unbackfilled after reopen"),
        CommitOutcome::AlreadyCommittedLegacyWithoutSeq
    );
    assert_eq!(
        p2.commit_outcome(tid_b)
            .expect("tid_b backfilled seq persists after reopen"),
        CommitOutcome::CommittedAt(tid_b_seq)
    );
}

fn assert_recovery_fails_closed(
    records: &[(&str, String)],
    expected_err_substr: &str,
    check_no_abort_key: Option<&str>,
) {
    let cdir = tempfile::tempdir().expect("cdir");
    drop(open_db(cdir.path()));
    append_legacy_wal_batch(cdir.path(), 1, records);
    let cdb = open_db(cdir.path());
    let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);

    let err = coord
        .recover()
        .expect_err("recover() must fail closed on malformed/contradictory coordinator log");
    assert!(
        err.to_string().contains(expected_err_substr),
        "expected recover() error containing '{expected_err_substr}', got: {err}"
    );

    let mut dispatched = Vec::new();
    let rw_err = coord
        .recover_with(|pid, id, dec| {
            dispatched.push((pid, id, dec.to_string()));
            Ok(())
        })
        .expect_err("recover_with() must fail closed on malformed/contradictory coordinator log");
    assert!(
        rw_err.to_string().contains(expected_err_substr),
        "expected recover_with() error containing '{expected_err_substr}', got: {rw_err}"
    );
    assert!(
        dispatched.is_empty(),
        "failed-closed recovery must not dispatch any decision: {dispatched:?}"
    );
    if let Some(abort_key) = check_no_abort_key {
        assert_eq!(
            cdb.find(abort_key, cdb.get_seq()).expect("find abort key"),
            None,
            "failed-closed recovery must never write presumed ABORT '{abort_key}'"
        );
    }
    assert_eq!(
        coord.gc_completed_logs(0).expect("gc_completed_logs"),
        0,
        "gc_completed_logs must retain malformed or contradictory coordinator records"
    );
}

#[test]
fn coordinator_recovery_fails_closed_on_malformed_commit_prepare_abort_and_complete() {
    let _fp_guard = shared_failpoint_guard();
    let tid = (1u64, 1u64);
    let prep = legacy_coord_log_json(tid, "PREPARE", &[10, 20], 1_700_000_000);
    let commit = legacy_coord_log_json(tid, "COMMIT", &[10, 20], 1_700_000_001);

    // 1. Valid PREPARE + unreadable COMMIT: MUST fail closed, MUST NOT write
    //    or dispatch presumed ABORT.
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep.clone()),
            ("__2PC_LOG__/1_1/COMMIT", "{corrupt-commit".into()),
        ],
        "malformed authoritative 2PC coordinator log record",
        Some("__2PC_LOG__/1_1/ABORT"),
    );

    // 2. Malformed PREPARE.
    assert_recovery_fails_closed(
        &[("__2PC_LOG__/1_1/PREPARE", "{corrupt-prepare".into())],
        "malformed authoritative 2PC coordinator log record",
        Some("__2PC_LOG__/1_1/ABORT"),
    );

    // 3. Valid PREPARE + malformed ABORT.
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep.clone()),
            ("__2PC_LOG__/1_1/ABORT", "{corrupt-abort".into()),
        ],
        "malformed authoritative 2PC coordinator log record",
        None,
    );

    // 4. Valid PREPARE + COMMIT + malformed COMPLETE.
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep),
            ("__2PC_LOG__/1_1/COMMIT", commit.clone()),
            ("__2PC_LOG__/1_1/COMPLETE", "{corrupt-complete".into()),
        ],
        "malformed authoritative 2PC coordinator log record",
        Some("__2PC_LOG__/1_1/ABORT"),
    );

    // 5. Unknown state suffix and non-canonical coordinator log key.
    assert_recovery_fails_closed(
        &[("__2PC_LOG__/1_1/UNKNOWN", commit.clone())],
        "malformed authoritative 2PC coordinator log key",
        Some("__2PC_LOG__/1_1/ABORT"),
    );
    assert_recovery_fails_closed(
        &[("__2PC_LOG__/01_1/COMMIT", commit)],
        "malformed authoritative 2PC coordinator log key",
        Some("__2PC_LOG__/1_1/ABORT"),
    );
}

#[test]
fn coordinator_recovery_fails_closed_on_key_payload_mismatch_and_contradictory_decisions() {
    let _fp_guard = shared_failpoint_guard();
    let tid = (1u64, 1u64);
    let prep = legacy_coord_log_json(tid, "PREPARE", &[10, 20], 1_700_000_000);
    let commit = legacy_coord_log_json(tid, "COMMIT", &[10, 20], 1_700_000_001);
    let abort = legacy_coord_log_json(tid, "ABORT", &[10, 20], 1_700_000_002);
    let complete = legacy_coord_log_json(tid, "COMPLETE", &[10, 20], 1_700_000_003);

    // 1. Payload txn_id differs from key txn_id.
    let wrong_txn_payload = legacy_coord_log_json((1, 99), "COMMIT", &[10, 20], 1_700_000_001);
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep.clone()),
            ("__2PC_LOG__/1_1/COMMIT", wrong_txn_payload),
        ],
        "mismatched authoritative 2PC coordinator log identity",
        Some("__2PC_LOG__/1_1/ABORT"),
    );

    // 2. Payload state differs from key state.
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep.clone()),
            ("__2PC_LOG__/1_1/COMMIT", abort.clone()),
        ],
        "mismatched authoritative 2PC coordinator log identity",
        Some("__2PC_LOG__/1_1/ABORT"),
    );

    // 3. Contradictory durable COMMIT and ABORT decisions (without COMPLETE).
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep.clone()),
            ("__2PC_LOG__/1_1/COMMIT", commit.clone()),
            ("__2PC_LOG__/1_1/ABORT", abort.clone()),
        ],
        "contradictory durable 2PC coordinator decisions",
        None,
    );

    // 4. Contradictory durable COMMIT and ABORT decisions even when COMPLETE exists.
    assert_recovery_fails_closed(
        &[
            ("__2PC_LOG__/1_1/PREPARE", prep),
            ("__2PC_LOG__/1_1/COMMIT", commit),
            ("__2PC_LOG__/1_1/ABORT", abort),
            ("__2PC_LOG__/1_1/COMPLETE", complete),
        ],
        "contradictory durable 2PC coordinator decisions",
        None,
    );
}

#[test]
fn coordinator_gc_retains_valid_commit_and_complete_when_malformed_or_noncanonical_key_exists() {
    let _fp_guard = shared_failpoint_guard();
    let tid = (1u64, 1u64);
    let commit = legacy_coord_log_json(tid, "COMMIT", &[10, 20], 1_700_000_001);
    let abort = legacy_coord_log_json(tid, "ABORT", &[10, 20], 1_700_000_002);
    let complete = legacy_coord_log_json(tid, "COMPLETE", &[10, 20], 1_700_000_003);

    // Mixed valid aged COMMIT + COMPLETE alongside a non-canonical alias key
    // (`__2PC_LOG__/01_1/ABORT` carrying payload `(1, 1)`), a cross-key payload
    // mismatch (`__2PC_LOG__/1_99/COMMIT` carrying payload `(1, 1)`), or an
    // unreadable non-canonical entry: GC must retain the valid COMMIT and
    // COMPLETE records.
    for (extra_key, extra_val) in [
        ("__2PC_LOG__/01_1/ABORT", abort),
        ("__2PC_LOG__/1_99/COMMIT", commit.clone()),
        ("__2PC_LOG__/01_1/ABORT", "{corrupt".into()),
        ("__2PC_LOG__/NEXT_SEQ/1", "not-a-u64".into()),
    ] {
        let cdir = tempfile::tempdir().expect("cdir");
        drop(open_db(cdir.path()));
        append_legacy_wal_batch(
            cdir.path(),
            1,
            &[
                ("__2PC_LOG__/1_1/COMMIT", commit.clone()),
                ("__2PC_LOG__/1_1/COMPLETE", complete.clone()),
                (extra_key, extra_val),
            ],
        );
        let cdb = open_db(cdir.path());
        let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);
        assert_eq!(
            coord.gc_completed_logs(0).expect("gc_completed_logs"),
            0,
            "GC must not purge valid COMMIT/COMPLETE when malformed key '{extra_key}' exists"
        );
        let seq = cdb.get_seq();
        assert!(
            cdb.find("__2PC_LOG__/1_1/COMMIT", seq)
                .expect("find COMMIT")
                .is_some(),
            "valid COMMIT record must remain intact after GC alongside '{extra_key}'"
        );
        assert!(
            cdb.find("__2PC_LOG__/1_1/COMPLETE", seq)
                .expect("find COMPLETE")
                .is_some(),
            "valid COMPLETE record must remain intact after GC alongside '{extra_key}'"
        );
        if !extra_key.starts_with("__2PC_LOG__/NEXT_SEQ/") {
            assert!(
                coord.recover().is_err(),
                "recover() must still fail closed alongside '{extra_key}'"
            );
        }
    }
}

#[test]
fn coordinator_finalize_rejects_empty_and_mismatched_durable_logs() {
    let _fp_guard = shared_failpoint_guard();

    // 1. finalize_commit must reject unprepared zero-participant transactions.
    let empty_dir = tempfile::tempdir().expect("empty_dir");
    let empty_db = open_db(empty_dir.path());
    let empty_coord = TwoPhaseCoordinator::new(1, empty_db.clone(), 5_000);
    let empty_txn = empty_coord.begin().expect("begin");
    assert!(
        empty_coord.finalize_commit(empty_txn).is_err(),
        "finalize_commit must reject unprepared zero-participant txn"
    );
    let seq = empty_db.get_seq();
    assert_eq!(
        empty_db
            .find(
                &format!("__2PC_LOG__/{}_{}/COMMIT", empty_txn.0, empty_txn.1),
                seq
            )
            .expect("find commit"),
        None
    );
    assert_eq!(
        empty_db
            .find(
                &format!("__2PC_LOG__/{}_{}/COMPLETE", empty_txn.0, empty_txn.1),
                seq
            )
            .expect("find complete"),
        None
    );

    // 2. Restarted finalize_commit / finalize_abort must validate key<->payload identity.
    let mismatch_dir = tempfile::tempdir().expect("mismatch_dir");
    drop(open_db(mismatch_dir.path()));
    let wrong_commit = legacy_coord_log_json((1, 99), "ABORT", &[10], 1_700_000_001);
    let wrong_abort = legacy_coord_log_json((1, 99), "COMMIT", &[10], 1_700_000_002);
    append_legacy_wal_batch(
        mismatch_dir.path(),
        1,
        &[
            ("__2PC_LOG__/1_1/COMMIT", wrong_commit),
            ("__2PC_LOG__/1_2/ABORT", wrong_abort),
        ],
    );
    let mismatch_db = open_db(mismatch_dir.path());
    let mismatch_coord = TwoPhaseCoordinator::new(1, mismatch_db.clone(), 5_000);
    let commit_err = mismatch_coord
        .finalize_commit((1, 1))
        .expect_err("finalize_commit must reject mismatched durable COMMIT");
    assert!(
        commit_err
            .to_string()
            .contains("mismatched authoritative 2PC coordinator log identity"),
        "unexpected finalize_commit error: {commit_err}"
    );
    let abort_err = mismatch_coord
        .finalize_abort((1, 2))
        .expect_err("finalize_abort must reject mismatched durable ABORT");
    assert!(
        abort_err
            .to_string()
            .contains("mismatched authoritative 2PC coordinator log identity"),
        "unexpected finalize_abort error: {abort_err}"
    );
    let mseq = mismatch_db.get_seq();
    assert_eq!(
        mismatch_db
            .find("__2PC_LOG__/1_1/COMPLETE", mseq)
            .expect("find 1_1 complete"),
        None
    );
    assert_eq!(
        mismatch_db
            .find("__2PC_LOG__/1_2/COMPLETE", mseq)
            .expect("find 1_2 complete"),
        None
    );
}

#[test]
fn coordinator_gc_advances_next_seq_watermark_and_prevents_txn_id_reuse_after_restart() {
    let _fp_guard = shared_failpoint_guard();
    let cdir = tempfile::tempdir().expect("cdir");
    drop(open_db(cdir.path()));

    // Pre-NEXT_SEQ database with aged completed (1, 42) AND in-doubt (1, 100),
    // with no `__2PC_LOG__/NEXT_SEQ/1` watermark persisted yet.
    append_legacy_wal_batch(
        cdir.path(),
        1,
        &[
            (
                "__2PC_LOG__/1_42/PREPARE",
                legacy_coord_log_json((1, 42), "PREPARE", &[10], 1_700_000_000),
            ),
            (
                "__2PC_LOG__/1_42/COMMIT",
                legacy_coord_log_json((1, 42), "COMMIT", &[10], 1_700_000_001),
            ),
            (
                "__2PC_LOG__/1_42/COMPLETE",
                legacy_coord_log_json((1, 42), "COMPLETE", &[10], 1_700_000_002),
            ),
            (
                "__2PC_LOG__/1_100/PREPARE",
                legacy_coord_log_json((1, 100), "PREPARE", &[10], 1_700_000_010),
            ),
        ],
    );

    let cdb = open_db(cdir.path());
    let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);
    assert_eq!(
        coord.gc_completed_logs(0).expect("gc_completed_logs"),
        3,
        "only completed (1, 42)'s 3 records should be purged"
    );
    assert_eq!(
        cdb.find("__2PC_LOG__/NEXT_SEQ/1", cdb.get_seq())
            .expect("find NEXT_SEQ")
            .as_deref(),
        Some("100"),
        "GC must advance NEXT_SEQ/1 to at least max seen seq (100) atomically"
    );

    // Complete and purge (1, 100) too so zero log entries remain, then restart.
    drop(coord);
    let next_seq_before = cdb.get_seq();
    drop(cdb);
    append_legacy_wal_batch(
        cdir.path(),
        next_seq_before + 10,
        &[
            (
                "__2PC_LOG__/1_100/ABORT",
                legacy_coord_log_json((1, 100), "ABORT", &[10], 1_700_000_011),
            ),
            (
                "__2PC_LOG__/1_100/COMPLETE",
                legacy_coord_log_json((1, 100), "COMPLETE", &[10], 1_700_000_012),
            ),
        ],
    );
    let cdb_mid = open_db(cdir.path());
    let coord_mid = TwoPhaseCoordinator::new(1, cdb_mid.clone(), 5_000);
    assert_eq!(coord_mid.gc_completed_logs(0).expect("gc 1_100"), 3);
    drop(coord_mid);
    drop(cdb_mid);

    let cdb2 = open_db(cdir.path());
    let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
    assert_eq!(
        coord2.begin().expect("post-GC restart begin"),
        (1, 101),
        "restart after GC must never reuse already-completed GlobalTxnIds"
    );
}

#[test]
fn coordinator_begin_fails_closed_on_malformed_or_noncanonical_logs_and_next_seq_keys() {
    let _fp_guard = shared_failpoint_guard();
    let prepare_1_1 = legacy_coord_log_json((1, 1), "PREPARE", &[10], 1_700_000_001);
    let prepare_1_99 = legacy_coord_log_json((1, 99), "PREPARE", &[10], 1_700_000_001);

    // 1. No persisted NEXT_SEQ watermark: malformed/non-canonical log keys,
    //    non-canonical/corrupt NEXT_SEQ keys, malformed JSON, and identity
    //    mismatches must all make new() + begin() fail closed without
    //    allocating (1, 1) or persisting NEXT_SEQ/1.
    let single_cases: [(&str, String, &str); 10] = [
        (
            "__2PC_LOG__/1_1x/PREPARE",
            prepare_1_1.clone(),
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/01_1/PREPARE",
            prepare_1_1.clone(),
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/1_1\u{0080}/PREPARE",
            prepare_1_1,
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/NEXT_SEQ/01",
            "5".into(),
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/NEXT_SEQ/1x",
            "5".into(),
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/NEXT_SEQ/",
            "5".into(),
            "malformed authoritative 2PC coordinator log key",
        ),
        (
            "__2PC_LOG__/NEXT_SEQ/1",
            "not-a-u64".into(),
            "invalid 2PC NEXT_SEQ watermark",
        ),
        (
            "__2PC_LOG__/NEXT_SEQ/2",
            "not-a-u64".into(),
            "invalid 2PC NEXT_SEQ watermark",
        ),
        (
            "__2PC_LOG__/1_5/PREPARE",
            "{corrupt".into(),
            "malformed authoritative 2PC coordinator log record",
        ),
        (
            "__2PC_LOG__/1_5/PREPARE",
            prepare_1_99,
            "mismatched authoritative 2PC coordinator log identity",
        ),
    ];
    for (bad_key, bad_val, expected_err) in single_cases {
        let cdir = tempfile::tempdir().expect("cdir");
        drop(open_db(cdir.path()));
        append_legacy_wal_batch(cdir.path(), 1, &[(bad_key, bad_val)]);
        let cdb = open_db(cdir.path());
        let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);
        let err = coord
            .begin()
            .expect_err(&format!("begin() must fail closed for '{bad_key}'"));
        assert!(
            err.to_string().contains(expected_err),
            "expected '{expected_err}' for '{bad_key}', got: {err}"
        );
        if bad_key != "__2PC_LOG__/NEXT_SEQ/1" {
            assert_eq!(
                cdb.find("__2PC_LOG__/NEXT_SEQ/1", cdb.get_seq())
                    .expect("find NEXT_SEQ"),
                None,
                "failed begin() must not persist NEXT_SEQ/1 for '{bad_key}'"
            );
        }
    }
}

#[test]
fn coordinator_begin_fails_closed_even_when_valid_next_seq_coexists_with_corrupt_logs() {
    let _fp_guard = shared_failpoint_guard();
    let prepare_1_1 = legacy_coord_log_json((1, 1), "PREPARE", &[10], 1_700_000_001);
    let commit_1_1 = legacy_coord_log_json((1, 1), "COMMIT", &[10], 1_700_000_002);
    let abort_1_1 = legacy_coord_log_json((1, 1), "ABORT", &[10], 1_700_000_003);
    let complete_1_1 = legacy_coord_log_json((1, 1), "COMPLETE", &[10], 1_700_000_004);

    for extra in [
        vec![("__2PC_LOG__/1_1x/PREPARE", prepare_1_1.clone())],
        vec![
            ("__2PC_LOG__/1_1/COMMIT", commit_1_1),
            ("__2PC_LOG__/1_1/ABORT", abort_1_1),
        ],
        vec![
            ("__2PC_LOG__/1_1/PREPARE", prepare_1_1),
            ("__2PC_LOG__/1_1/COMPLETE", complete_1_1),
        ],
    ] {
        let cdir = tempfile::tempdir().expect("cdir");
        drop(open_db(cdir.path()));
        let mut records = vec![("__2PC_LOG__/NEXT_SEQ/1", "5".to_string())];
        records.extend(extra);
        append_legacy_wal_batch(cdir.path(), 1, &records);
        let cdb = open_db(cdir.path());
        let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);
        assert!(
            coord.begin().is_err(),
            "begin() must fail closed even when canonical NEXT_SEQ/1 is present"
        );
        assert_eq!(
            cdb.find("__2PC_LOG__/NEXT_SEQ/1", cdb.get_seq())
                .expect("find NEXT_SEQ"),
            Some("5".into()),
            "failed begin() must leave existing NEXT_SEQ/1 untouched"
        );
    }
}

// Decisionless COMPLETE (PREPARE + COMPLETE without COMMIT or ABORT) must
// fail closed across begin(), recover(), and recover_with(), and be
// retained by GC.
#[test]
fn coordinator_decisionless_complete_fails_closed_across_begin_recover_and_gc() {
    let _fp_guard = shared_failpoint_guard();
    let prepare_1_1 = legacy_coord_log_json((1, 1), "PREPARE", &[10], 1_700_000_001);
    let complete_1_1 = legacy_coord_log_json((1, 1), "COMPLETE", &[10], 1_700_000_004);
    let cdir = tempfile::tempdir().expect("cdir");
    drop(open_db(cdir.path()));
    append_legacy_wal_batch(
        cdir.path(),
        1,
        &[
            ("__2PC_LOG__/1_1/PREPARE", prepare_1_1),
            ("__2PC_LOG__/1_1/COMPLETE", complete_1_1),
        ],
    );
    let cdb = open_db(cdir.path());
    let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);
    let err = coord
        .begin()
        .expect_err("decisionless COMPLETE must fail closed in begin()");
    assert!(
        err.to_string()
            .contains("COMPLETE without durable COMMIT or ABORT"),
        "unexpected error: {err}"
    );
    let rec_err = coord
        .recover()
        .expect_err("decisionless COMPLETE must fail closed in recover()");
    assert!(
        rec_err
            .to_string()
            .contains("COMPLETE without durable COMMIT or ABORT"),
        "unexpected recover error: {rec_err}"
    );
    let rw_err = coord
        .recover_with(|_, _, _| {
            panic!("recover_with must not dispatch on decisionless COMPLETE");
        })
        .expect_err("decisionless COMPLETE must fail closed in recover_with()");
    assert!(
        rw_err
            .to_string()
            .contains("COMPLETE without durable COMMIT or ABORT"),
        "unexpected recover_with error: {rw_err}"
    );
    assert_eq!(
        coord.gc_completed_logs(0).expect("gc_completed_logs"),
        0,
        "GC must retain decisionless COMPLETE records"
    );
    assert!(
        cdb.find("__2PC_LOG__/1_1/PREPARE", cdb.get_seq())
            .expect("find PREPARE")
            .is_some()
            && cdb
                .find("__2PC_LOG__/1_1/COMPLETE", cdb.get_seq())
                .expect("find COMPLETE")
                .is_some(),
        "decisionless COMPLETE and PREPARE must remain intact after GC"
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// Failpoint-Driven 2PC Crash Matrix (`--features failpoints`)
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(feature = "failpoints")]
mod failpoint_crash_matrix {
    use super::{
        CommitOutcome, DistTxnState, DistWrite, FAILPOINT_TEST_LOCK, PrepareResult,
        SsiCommitRecord, TransactionManager, TwoPhaseCoordinator, TwoPhaseParticipant, Vote,
        WriteBatch, append_legacy_wal_batch, legacy_coord_log_json,
        legacy_participant_json_with_prepare_seq, open_db,
    };
    use omni_engine::failpoints::FailRegistry;

    struct FailpointResetGuard(FailRegistry);
    impl Drop for FailpointResetGuard {
        fn drop(&mut self) {
            self.0.reset();
        }
    }

    fn with_failpoint_lock(f: impl FnOnce(&FailRegistry)) {
        let _lock = FAILPOINT_TEST_LOCK
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let reg = FailRegistry::new();
        reg.reset();
        let _reset = FailpointResetGuard(reg.clone());
        f(&reg);
    }

    #[test]
    fn failpoint_coordinator_wal_sync_failure_on_prepare_recovers_cleanly() {
        with_failpoint_lock(|reg| {
            let cdir = tempfile::tempdir().expect("cdir");
            let cdb = open_db(cdir.path());
            let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);

            let txn = coord.begin().expect("begin");
            coord
                .add_write(txn, 10, "fp:k".into(), Some("v".into()), 0)
                .expect("add write");

            reg.arm("wal::sync");
            assert!(
                coord.prepare(txn).is_err(),
                "prepare must fail when coordinator WAL sync fails"
            );
            reg.reset();
            assert_eq!(
                coord.get_state(txn),
                Some(DistTxnState::Preparing),
                "rolled-back PREPARE must leave live coordinator in Preparing"
            );

            drop(coord);
            drop(cdb);
            let cdb2 = open_db(cdir.path());
            let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
            assert!(
                coord2.recover().expect("recover").is_empty(),
                "rolled-back PREPARE WAL sync must leave zero in-doubt records after restart"
            );
        });
    }

    #[test]
    fn failpoint_coordinator_wal_sync_failure_on_early_abort_recovers_presumed_abort() {
        with_failpoint_lock(|reg| {
            let cdir = tempfile::tempdir().expect("cdir");
            let cdb = open_db(cdir.path());
            let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);

            let txn = coord.begin().expect("begin");
            coord
                .add_write(txn, 10, "fp:ea1".into(), Some("v1".into()), 0)
                .expect("add p10");
            coord
                .add_write(txn, 20, "fp:ea2".into(), Some("v2".into()), 0)
                .expect("add p20");
            coord.prepare(txn).expect("prepare");

            // Fail WAL sync while coordinator writes ABORT on early-abort short-circuit.
            reg.arm("wal::sync");
            let err = coord
                .receive_vote(
                    txn,
                    PrepareResult {
                        node_id: 10,
                        txn_id: txn,
                        vote: Vote::Abort("conflict".into()),
                        prepare_seq: 0,
                    },
                )
                .expect_err("early abort must return Err when WAL sync fails");
            reg.reset();
            assert!(
                err.to_string().contains("WAL failure point"),
                "first abort vote must fail with injected wal::sync fault, got: {err}"
            );
            assert_eq!(
                coord.get_state(txn),
                Some(DistTxnState::InDoubt),
                "coordinator must remain InDoubt when ABORT WAL sync fails"
            );

            // Cold restart without retrying: WAL rollback preserved `PREPARE`
            // (presumed-abort), never `COMMIT`. Recovery must dispatch `ABORT`
            // to both participants and mark the txn `COMPLETE`.
            drop(coord);
            drop(cdb);
            let cdb2 = open_db(cdir.path());
            let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
            let recovered = coord2.recover().expect("recover");
            let entry = recovered
                .iter()
                .find(|(id, _, _)| *id == txn)
                .expect("in-doubt txn must be recovered after failed ABORT sync");
            assert_eq!(
                entry.1, "PREPARE",
                "rolled-back early-abort WAL sync must recover via presumed-abort PREPARE"
            );
            let mut dispatched = Vec::new();
            let report = coord2
                .recover_with(|participant_id, id, decision| {
                    dispatched.push((id, decision.to_string(), participant_id));
                    Ok(())
                })
                .expect("recover_with");
            assert!(
                report.pending.is_empty(),
                "recovery must complete: {report:?}"
            );
            assert!(
                dispatched
                    .iter()
                    .any(|(id, d, pid)| *id == txn && d == "ABORT" && *pid == 10)
                    && dispatched
                        .iter()
                        .any(|(id, d, pid)| *id == txn && d == "ABORT" && *pid == 20),
                "presumed-abort must dispatch ABORT to both participants: {dispatched:?}"
            );
        });
    }

    #[test]
    fn failpoint_coordinator_early_abort_unfenced_retry_persists_abort_without_flipping() {
        with_failpoint_lock(|reg| {
            let cdir = tempfile::tempdir().expect("cdir");
            let cdb = open_db(cdir.path());
            let coord = TwoPhaseCoordinator::new(1, cdb.clone(), 5_000);

            let txn = coord.begin().expect("begin");
            coord
                .add_write(txn, 10, "fp:ear1".into(), Some("v1".into()), 0)
                .expect("add p10");
            coord
                .add_write(txn, 20, "fp:ear2".into(), Some("v2".into()), 0)
                .expect("add p20");
            coord.prepare(txn).expect("prepare");

            // Fail WAL append with clean rollback (store stays unfenced).
            reg.arm("wal::append_batch");
            let err = coord
                .receive_vote(
                    txn,
                    PrepareResult {
                        node_id: 10,
                        txn_id: txn,
                        vote: Vote::Abort("conflict".into()),
                        prepare_seq: 0,
                    },
                )
                .expect_err("early abort must fail when WAL append fails");
            reg.reset();
            assert!(
                err.to_string().contains("WAL append failure point"),
                "expected injected wal::append_batch error, got: {err}"
            );
            assert_eq!(
                coord.get_state(txn),
                Some(DistTxnState::InDoubt),
                "coordinator must stay InDoubt after rolled-back ABORT write"
            );

            // Retrying node 10 with Vote::Commit after the fault clears must NOT
            // overwrite the recorded Vote::Abort; it must durably persist ABORT
            // and transition the live coordinator to Aborted before drop.
            let retry_err = coord
                .receive_vote(
                    txn,
                    PrepareResult {
                        node_id: 10,
                        txn_id: txn,
                        vote: Vote::Commit,
                        prepare_seq: 1,
                    },
                )
                .expect_err("retried Commit vote must never overwrite a prior Abort vote");
            assert!(
                retry_err
                    .to_string()
                    .contains("Distributed transaction aborted: conflict"),
                "retry must persist the prior Abort vote, got: {retry_err}"
            );
            assert_eq!(
                coord.get_state(txn),
                Some(DistTxnState::Aborted),
                "live coordinator must transition to Aborted after retry persists ABORT"
            );
            let abort_key = format!("__2PC_LOG__/{}_{}/ABORT", txn.0, txn.1);
            assert!(
                cdb.find(&abort_key, cdb.get_seq())
                    .expect("find durable ABORT")
                    .is_some(),
                "retry must durably write coordinator ABORT log record before drop"
            );

            drop(coord);
            drop(cdb);
            let cdb2 = open_db(cdir.path());
            let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
            let recovered = coord2.recover().expect("recover");
            let entry = recovered
                .iter()
                .find(|(id, _, _)| *id == txn)
                .expect("persisted ABORT txn must be recovered");
            assert_eq!(entry.1, "ABORT");
        });
    }

    #[test]
    fn failpoint_participant_wal_sync_failure_on_prepare_leaves_no_committed_data() {
        with_failpoint_lock(|reg| {
            let pdir = tempfile::tempdir().expect("pdir");
            let pdb = open_db(pdir.path());
            let p = TwoPhaseParticipant::new(10, pdb.clone());

            let tid = (2, 1);
            let writes = vec![DistWrite {
                node_id: 10,
                key: "fp:prep_k".into(),
                value: Some("must_abort".into()),
                ttl: 0,
            }];

            reg.arm("wal::sync");
            let vote = p.prepare(tid, &writes);
            reg.reset();
            assert!(
                matches!(vote.vote, Vote::Abort(_)),
                "participant must vote Abort on WAL sync failure, got: {:?}",
                vote.vote
            );

            drop(p);
            drop(pdb);
            let pdb2 = open_db(pdir.path());
            let p2 = TwoPhaseParticipant::new(10, pdb2.clone());
            assert_eq!(
                p2.recover().expect("recover"),
                0,
                "rolled-back PREPARE WAL sync must leave zero prepared transactions on disk"
            );
            assert_eq!(pdb2.find("fp:prep_k", pdb2.get_seq()).expect("find"), None);

            // Key must already be writable without even needing explicit abort,
            // and subsequent idempotent abort remains clean.
            let mut plain = WriteBatch::new();
            plain.set("fp:prep_k", "after_abort".into()).expect("set");
            pdb2.commit_batch(&plain)
                .expect("key must be writable after rolled-back prepare");
            p2.abort(tid).expect("idempotent abort reconciled txn");
        });
    }

    #[test]
    fn failpoint_participant_wal_sync_failure_on_commit_recovers_and_commits_on_retry() {
        with_failpoint_lock(|reg| {
            let pdir = tempfile::tempdir().expect("pdir");
            let pdb = open_db(pdir.path());
            let p = TwoPhaseParticipant::new(10, pdb.clone());

            let tid = (2, 2);
            let writes = vec![DistWrite {
                node_id: 10,
                key: "fp:commit_k".into(),
                value: Some("must_commit".into()),
                ttl: 0,
            }];
            assert_eq!(p.prepare(tid, &writes).vote, Vote::Commit);

            reg.arm("wal::sync");
            assert!(
                p.commit(tid).is_err(),
                "participant commit must return Err when WAL sync fails"
            );
            reg.reset();

            drop(p);
            drop(pdb);
            let pdb2 = open_db(pdir.path());
            let p2 = TwoPhaseParticipant::new(10, pdb2.clone());
            assert_eq!(
                p2.recover().expect("recover"),
                1,
                "rolled-back COMMIT WAL sync must leave the txn PREPARED for recovery"
            );
            assert_eq!(
                pdb2.find("fp:commit_k", pdb2.get_seq())
                    .expect("find pre-retry"),
                None,
                "unsynced failed commit must not leak committed data before retry"
            );
            p2.commit(tid)
                .expect("post-restart commit retry must succeed atomically");
            assert_eq!(
                pdb2.find("fp:commit_k", pdb2.get_seq())
                    .expect("find")
                    .as_deref(),
                Some("must_commit")
            );
        });
    }

    fn setup_failed_coordinator_commit_sync(
        reg: &FailRegistry,
        cdir: &std::path::Path,
        p1dir: &std::path::Path,
        p2dir: &std::path::Path,
        arm_truncate_failure: bool,
    ) -> (u64, u64) {
        let cdb = open_db(cdir);
        let p1db = open_db(p1dir);
        let p2db = open_db(p2dir);
        let coord = TwoPhaseCoordinator::new(1, cdb, 5_000);
        let p1 = TwoPhaseParticipant::new(10, p1db);
        let p2 = TwoPhaseParticipant::new(20, p2db);

        let txn = coord.begin().expect("begin");
        coord
            .add_write(txn, 10, "fp:c1".into(), Some("committed_1".into()), 0)
            .expect("add p10");
        coord
            .add_write(txn, 20, "fp:c2".into(), Some("committed_2".into()), 0)
            .expect("add p20");
        coord.prepare(txn).expect("prepare");

        let w1 = vec![DistWrite {
            node_id: 10,
            key: "fp:c1".into(),
            value: Some("committed_1".into()),
            ttl: 0,
        }];
        let w2 = vec![DistWrite {
            node_id: 20,
            key: "fp:c2".into(),
            value: Some("committed_2".into()),
            ttl: 0,
        }];
        let v1 = p1.prepare(txn, &w1);
        let v2 = p2.prepare(txn, &w2);
        assert_eq!(v1.vote, Vote::Commit);
        assert_eq!(v2.vote, Vote::Commit);
        assert_eq!(
            coord.receive_vote(txn, v1).expect("first vote"),
            DistTxnState::WaitingForVotes
        );

        // Inject WAL sync failure on the final vote that writes coordinator `COMMIT`.
        // When `arm_truncate_failure` is true, rollback truncation is also blocked so
        // the already-flushed COMMIT record survives on disk despite the Err return.
        reg.arm("wal::sync");
        if arm_truncate_failure {
            reg.arm("wal::truncate_open");
        }
        let err = coord
            .receive_vote(txn, v2)
            .expect_err("coordinator COMMIT WAL sync failure must return Err");
        reg.reset();
        assert_ne!(err.to_string(), "");
        txn
    }

    fn run_coordinator_commit_wal_sync_failure(arm_truncate_failure: bool) {
        with_failpoint_lock(|reg| {
            let cdir = tempfile::tempdir().expect("cdir");
            let p1dir = tempfile::tempdir().expect("p1dir");
            let p2dir = tempfile::tempdir().expect("p2dir");
            let txn = setup_failed_coordinator_commit_sync(
                reg,
                cdir.path(),
                p1dir.path(),
                p2dir.path(),
                arm_truncate_failure,
            );

            // Cold restart coordinator and both participants.
            let cdb2 = open_db(cdir.path());
            let p1db2 = open_db(p1dir.path());
            let p2db2 = open_db(p2dir.path());
            let coord2 = TwoPhaseCoordinator::new(1, cdb2.clone(), 5_000);
            let p1_2 = TwoPhaseParticipant::new(10, p1db2.clone());
            let p2_2 = TwoPhaseParticipant::new(20, p2db2.clone());

            let commit_key = format!("__2PC_LOG__/{}_{}/COMMIT", txn.0, txn.1);
            let commit_survived = cdb2
                .find(&commit_key, cdb2.get_seq())
                .expect("find COMMIT record")
                .is_some();
            assert_eq!(commit_survived, arm_truncate_failure);

            let recovered = coord2.recover().expect("coord recover");
            let entry = recovered
                .iter()
                .find(|(id, _, _)| *id == txn)
                .expect("in-doubt txn must be recovered");
            assert_eq!(entry.1, if commit_survived { "COMMIT" } else { "PREPARE" });

            let _ = p1_2.recover().expect("p1 recover");
            let _ = p2_2.recover().expect("p2 recover");

            let mut dispatched = Vec::new();
            let report = coord2
                .recover_with(|participant_id, id, decision| {
                    dispatched.push((participant_id, id, decision.to_string()));
                    let participant = match participant_id {
                        10 => &p1_2,
                        20 => &p2_2,
                        other => panic!("unexpected participant id {other}"),
                    };
                    match decision {
                        "COMMIT" => participant.commit(id).map(|_| ()),
                        "ABORT" => participant.abort(id),
                        other => panic!("unexpected recovery decision {other}"),
                    }
                })
                .expect("recover_with");
            assert!(report.pending.is_empty(), "pending: {report:?}");

            let expected = if commit_survived { "COMMIT" } else { "ABORT" };
            assert_eq!(dispatched.len(), 2, "dispatched: {dispatched:?}");
            assert!(
                dispatched
                    .iter()
                    .all(|(_, id, d)| *id == txn && d == expected)
                    && dispatched.iter().any(|(pid, _, _)| *pid == 10)
                    && dispatched.iter().any(|(pid, _, _)| *pid == 20),
                "no participant may receive a contradictory decision: {dispatched:?}"
            );

            if commit_survived {
                assert_eq!(
                    p1db2
                        .find("fp:c1", p1db2.get_seq())
                        .expect("find c1")
                        .as_deref(),
                    Some("committed_1")
                );
                assert_eq!(
                    p2db2
                        .find("fp:c2", p2db2.get_seq())
                        .expect("find c2")
                        .as_deref(),
                    Some("committed_2")
                );
            } else {
                for (db, key, val) in [
                    (&p1db2, "fp:c1", "post_abort_1"),
                    (&p2db2, "fp:c2", "post_abort_2"),
                ] {
                    assert_eq!(db.find(key, db.get_seq()).expect("find key"), None);
                    let mut batch = WriteBatch::new();
                    batch.set(key, val.into()).expect("set post-abort");
                    db.commit_batch(&batch)
                        .expect("prepared lock must be released after presumed-abort");
                }
            }

            let remaining = coord2.recover().expect("post-recovery scan");
            assert!(
                remaining.is_empty(),
                "completed 2PC txn must be marked COMPLETE: {remaining:?}"
            );
        });
    }

    #[test]
    fn failpoint_coordinator_wal_sync_failure_on_commit_recovers_atomically() {
        run_coordinator_commit_wal_sync_failure(false);
        run_coordinator_commit_wal_sync_failure(true);
    }

    #[test]
    fn failpoint_failed_plain_batch_wal_append_rollback_leaves_no_phantom_ssi_conflict() {
        with_failpoint_lock(|reg| {
            let dir = tempfile::tempdir().expect("dir");
            let db = open_db(dir.path());
            let tm = TransactionManager::new(db.clone());

            let mut seed = WriteBatch::new();
            seed.set("fp:point", "init".into()).expect("seed point");
            seed.set("fp:range:2", "init".into()).expect("seed range");
            db.commit_batch(&seed).expect("commit seed");

            // Snapshot two SSI transactions before the doomed plain batch.
            let mut t_rw = tm.begin();
            assert_eq!(
                tm.get(&mut t_rw, "fp:point").expect("get point").as_deref(),
                Some("init")
            );
            tm.set(&mut t_rw, "fp:out_rw", "committed".into())
                .expect("stage rw");

            let mut t_range = tm.begin();
            let rows = tm
                .scan(&mut t_range, "fp:range:1", "fp:range:3")
                .expect("scan range");
            assert_eq!(rows, vec![("fp:range:2".into(), "init".into())]);
            tm.set(&mut t_range, "fp:out_range", "committed".into())
                .expect("stage range");

            // Fail plain batch WAL append after sequence reservation; WAL rollback truncates
            // cleanly without fencing the engine, and PlainWriteGuard must roll back pending history.
            let mut doomed = WriteBatch::new();
            doomed
                .set("fp:point", "never_committed".into())
                .expect("set doomed point");
            doomed
                .set("fp:range:2", "never_committed".into())
                .expect("set doomed range");
            reg.arm("wal::append_batch");
            let err = db
                .commit_batch(&doomed)
                .expect_err("plain batch must fail when wal::append_batch is armed");
            reg.reset();
            assert!(
                err.to_string().contains("WAL append failure point"),
                "unexpected error: {err}"
            );

            assert_eq!(
                db.find("fp:point", db.get_seq())
                    .expect("find point")
                    .as_deref(),
                Some("init")
            );
            assert_eq!(
                db.find("fp:range:2", db.get_seq())
                    .expect("find range")
                    .as_deref(),
                Some("init")
            );

            // Both older-snapshot SSI transactions must commit with zero phantom RW/RANGE conflict.
            tm.commit(&mut t_rw)
                .expect("failed plain batch must not cause phantom SSI CONFLICT (RW)");
            tm.commit(&mut t_range)
                .expect("failed plain batch must not cause phantom SSI CONFLICT (RANGE)");

            drop(tm);
            drop(db);
            let db2 = open_db(dir.path());
            assert_eq!(
                db2.find("fp:point", db2.get_seq())
                    .expect("reopen point")
                    .as_deref(),
                Some("init")
            );
            assert_eq!(
                db2.find("fp:range:2", db2.get_seq())
                    .expect("reopen range")
                    .as_deref(),
                Some("init")
            );
            assert_eq!(
                db2.find("fp:out_rw", db2.get_seq())
                    .expect("reopen out_rw")
                    .as_deref(),
                Some("committed")
            );
            assert_eq!(
                db2.find("fp:out_range", db2.get_seq())
                    .expect("reopen out_range")
                    .as_deref(),
                Some("committed")
            );
        });
    }

    #[test]
    fn failpoint_legacy_committed_backfill_append_failure_propagates_and_retries() {
        with_failpoint_lock(|reg| {
            let pdir = tempfile::tempdir().expect("pdir");
            drop(open_db(pdir.path()));
            let tid = (0u64, 1u64);
            append_legacy_wal_batch(
                pdir.path(),
                1,
                &[(
                    "__2PC_PREPARE__/10/0_1",
                    legacy_participant_json_with_prepare_seq(
                        tid,
                        10,
                        "COMMITTED",
                        "fp:bf1",
                        "v1",
                        1,
                        None,
                    ),
                )],
            );

            let pdb = open_db(pdir.path());
            let p = TwoPhaseParticipant::new(10, pdb.clone());
            pdb.ssi_history().record_2pc_committed(
                1,
                10,
                tid,
                25,
                &SsiCommitRecord::new(1, vec!["fp:bf1".into()], vec![], vec![]),
            );

            // Unfenced WAL append failure during durable backfill must propagate Err
            // rather than silently acknowledging `CommittedAt(25)`.
            reg.arm("wal::append_batch");
            let err = p
                .commit_outcome(tid)
                .expect_err("backfill WAL append failure must propagate instead of returning Ok");
            reg.reset();
            assert!(
                err.to_string().contains("WAL append failure point"),
                "unexpected backfill error: {err}"
            );

            // Once the fault clears, retry persists `commit_seq: Some(25)` durably.
            assert_eq!(
                p.commit_outcome(tid)
                    .expect("retry after unfenced fault clears"),
                CommitOutcome::CommittedAt(25)
            );
            drop(p);
            drop(pdb);
            let pdb2 = open_db(pdir.path());
            let p2 = TwoPhaseParticipant::new(10, pdb2);
            assert_eq!(
                p2.commit_outcome(tid)
                    .expect("backfilled seq persists after reopen"),
                CommitOutcome::CommittedAt(25)
            );
        });
    }

    #[test]
    fn failpoint_legacy_committed_backfill_sync_failure_propagates_and_recovers_after_restart() {
        with_failpoint_lock(|reg| {
            let cdir = tempfile::tempdir().expect("cdir");
            let pdir = tempfile::tempdir().expect("pdir");
            drop(open_db(cdir.path()));
            drop(open_db(pdir.path()));
            let tid = (1u64 << 24, 1u64);
            append_legacy_wal_batch(
                cdir.path(),
                1,
                &[
                    (
                        "__2PC_LOG__/16777216_1/PREPARE",
                        legacy_coord_log_json(tid, "PREPARE", &[10], 1_700_000_000),
                    ),
                    (
                        "__2PC_LOG__/16777216_1/COMMIT",
                        legacy_coord_log_json(tid, "COMMIT", &[10], 1_700_000_001),
                    ),
                ],
            );
            append_legacy_wal_batch(
                pdir.path(),
                1,
                &[(
                    "__2PC_PREPARE__/10/16777216_1",
                    legacy_participant_json_with_prepare_seq(
                        tid,
                        10,
                        "COMMITTED",
                        "fp:bf2",
                        "v2",
                        1,
                        None,
                    ),
                )],
            );

            let pdb = open_db(pdir.path());
            let p = TwoPhaseParticipant::new(10, pdb.clone());
            let legacy_id = (1u64 << 24).wrapping_mul(1_000_000).wrapping_add(1);
            pdb.ssi_history().record_2pc_committed(
                legacy_id,
                10,
                tid,
                35,
                &SsiCommitRecord::new(legacy_id, vec!["fp:bf2".into()], vec![], vec![]),
            );
            reg.arm("wal::sync");
            let err = p
                .commit_outcome(tid)
                .expect_err("backfill WAL sync failure must propagate");
            reg.reset();
            assert!(
                err.to_string().contains("WAL failure point"),
                "unexpected backfill sync error: {err}"
            );
            drop(p);
            drop(pdb);

            // Cold restart with empty SsiHistory and unbackfilled commit_seq = null:
            // recovery remains safe, idempotent, and converges cleanly.
            let cdb2 = open_db(cdir.path());
            let pdb2 = open_db(pdir.path());
            let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
            let p2 = TwoPhaseParticipant::new(10, pdb2);
            assert_eq!(
                p2.commit_outcome(tid)
                    .expect("post-restart recovery after failed backfill"),
                CommitOutcome::AlreadyCommittedLegacyWithoutSeq
            );
            let report = coord2
                .recover_participants(&[&p2])
                .expect("coordinator recovery after failed backfill");
            assert!(report.pending.is_empty(), "pending: {report:?}");
        });
    }
}
