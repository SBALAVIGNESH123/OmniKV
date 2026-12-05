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
    CommitOutcome, DistTxnState, DistWrite, PrepareResult, TwoPhaseCoordinator,
    TwoPhaseParticipant, Vote,
};
use omni_engine::transaction::TransactionManager;
use omni_engine::{OmniKV, WriteBatch};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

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
fn coordinator_early_abort_short_circuits_without_waiting_for_crashed_participant() {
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
}

// ═══════════════════════════════════════════════════════════════════════════
// Failpoint-Driven 2PC Crash Matrix (`--features failpoints`)
// ═══════════════════════════════════════════════════════════════════════════

#[cfg(feature = "failpoints")]
mod failpoint_crash_matrix {
    use super::{
        DistWrite, PrepareResult, TwoPhaseCoordinator, TwoPhaseParticipant, Vote, WriteBatch,
        open_db,
    };
    use omni_engine::failpoints::FailRegistry;

    struct FailpointResetGuard(FailRegistry);
    impl Drop for FailpointResetGuard {
        fn drop(&mut self) {
            self.0.reset();
        }
    }

    #[test]
    fn failpoint_coordinator_wal_sync_failure_on_prepare_recovers_cleanly() {
        let reg = FailRegistry::new();
        let _reset = FailpointResetGuard(reg.clone());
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

        drop(coord);
        drop(cdb);
        let cdb2 = open_db(cdir.path());
        let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
        for (id, decision, _) in coord2.recover().expect("recover") {
            if id == txn {
                assert_eq!(
                    decision, "ABORT",
                    "failed PREPARE must never recover as COMMIT"
                );
            }
        }
    }

    #[test]
    fn failpoint_coordinator_wal_sync_failure_on_early_abort_recovers_presumed_abort() {
        let reg = FailRegistry::new();
        let _reset = FailpointResetGuard(reg.clone());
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
        assert_ne!(err.to_string(), "");

        // Even if node 10 subsequently retries with Vote::Commit, the coordinator
        // must NEVER overwrite the recorded Vote::Abort or flip to COMMIT.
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
        assert_ne!(retry_err.to_string(), "");

        // Cold restart: either WAL rollback preserved `PREPARE` (presumed-abort)
        // or the `ABORT` record survived; never `COMMIT`. Driving recovery must
        // dispatch `ABORT` to both participants and mark the txn `COMPLETE`.
        drop(coord);
        drop(cdb);
        let cdb2 = open_db(cdir.path());
        let coord2 = TwoPhaseCoordinator::new(1, cdb2, 5_000);
        let recovered = coord2.recover().expect("recover");
        let entry = recovered
            .iter()
            .find(|(id, _, _)| *id == txn)
            .expect("in-doubt txn must be recovered after failed ABORT sync");
        assert!(
            matches!(entry.1.as_str(), "PREPARE" | "ABORT"),
            "failed early-abort WAL sync must recover as PREPARE or ABORT, got: {}",
            entry.1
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
    }

    #[test]
    fn failpoint_participant_wal_sync_failure_on_prepare_leaves_no_committed_data() {
        let reg = FailRegistry::new();
        let _reset = FailpointResetGuard(reg.clone());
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
        let _ = p2.recover().expect("recover");
        p2.abort(tid).expect("abort reconciled txn");
        assert_eq!(pdb2.find("fp:prep_k", pdb2.get_seq()).expect("find"), None);

        let mut plain = WriteBatch::new();
        plain.set("fp:prep_k", "after_abort".into()).expect("set");
        pdb2.commit_batch(&plain)
            .expect("key must be writable after abort reconciliation");
    }

    #[test]
    fn failpoint_participant_wal_sync_failure_on_commit_recovers_and_commits_on_retry() {
        let reg = FailRegistry::new();
        let _reset = FailpointResetGuard(reg.clone());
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
        let _ = p2.recover().expect("recover");
        p2.commit(tid)
            .expect("post-restart commit retry must succeed atomically");
        assert_eq!(
            pdb2.find("fp:commit_k", pdb2.get_seq())
                .expect("find")
                .as_deref(),
            Some("must_commit")
        );
    }
}
