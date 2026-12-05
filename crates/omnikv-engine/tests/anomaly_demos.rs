//! SSI Anomaly Prevention Demos
//!
//! These tests PROVE that `OmniKV`'s SSI prevents real database anomalies.
//! Each test sets up a scenario that would cause data corruption under
//! weaker isolation levels, and verifies `OmniKV` detects and aborts it.

use omni_engine::transaction::TransactionManager;
use omni_engine::{OmniKV, WriteBatch};
use std::sync::Arc;

fn create_test_db() -> (Arc<OmniKV>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.json");
    let wal = dir.path().join("wal.bin");
    let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
    (db, dir)
}

/// DEMO 1: Write Skew — The Classic SSI Anomaly
///
/// Scenario: Hospital has 2 doctors on-call. Policy: at least 1 must remain.
///   - Doctor A reads: "2 on-call" → decides to go off-call
///   - Doctor B reads: "2 on-call" → decides to go off-call  
///   - Both commit → 0 doctors on-call! VIOLATION!
///
/// Under Read Committed or Snapshot Isolation: BOTH commits succeed → BUG
/// Under SSI: Second commit is ABORTED → Policy enforced ✓
#[test]
fn demo_write_skew_prevention() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup: 2 doctors on-call
    let mut setup = WriteBatch::new();
    setup
        .set("doctor:alice:oncall", "true".to_string())
        .unwrap();
    setup.set("doctor:bob:oncall", "true".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // Doctor Alice's transaction: read both, remove herself
    let mut t_alice = tm.begin();
    let alice_status = tm.get(&mut t_alice, "doctor:alice:oncall").unwrap();
    let bob_status = tm.get(&mut t_alice, "doctor:bob:oncall").unwrap();
    assert_eq!(alice_status, Some("true".to_string()));
    assert_eq!(bob_status, Some("true".to_string()));
    tm.set(&mut t_alice, "doctor:alice:oncall", "false".to_string())
        .unwrap();

    // Doctor Bob's transaction: read both, remove himself
    let mut t_bob = tm.begin();
    let alice_status2 = tm.get(&mut t_bob, "doctor:alice:oncall").unwrap();
    let bob_status2 = tm.get(&mut t_bob, "doctor:bob:oncall").unwrap();
    assert_eq!(alice_status2, Some("true".to_string())); // snapshot: Alice still on-call
    assert_eq!(bob_status2, Some("true".to_string()));
    tm.set(&mut t_bob, "doctor:bob:oncall", "false".to_string())
        .unwrap();

    // Alice commits first — succeeds
    let alice_result = tm.commit(&mut t_alice);
    assert!(alice_result.is_ok(), "Alice's commit should succeed");

    // Bob tries to commit — SSI MUST detect the write skew and abort
    let bob_result = tm.commit(&mut t_bob);
    assert!(
        bob_result.is_err(),
        "WRITE SKEW DETECTED: Bob's commit must be aborted because he read \
         doctor:alice:oncall which Alice modified after Bob's snapshot"
    );

    // Verify: at least 1 doctor remains on-call
    let seq = db.get_seq();
    let alice_final = db.find("doctor:alice:oncall", seq).unwrap().unwrap();
    let bob_final = db.find("doctor:bob:oncall", seq).unwrap().unwrap();
    let on_call_count = [&alice_final, &bob_final]
        .iter()
        .filter(|v| **v == "true")
        .count();
    assert!(
        on_call_count >= 1,
        "SAFETY VIOLATION: {on_call_count} doctors on-call (alice={alice_final}, bob={bob_final})"
    );

    println!("✅ WRITE SKEW PREVENTED: {on_call_count} doctor(s) remain on-call");
}

/// DEMO 2: Lost Update Prevention
///
/// Scenario: Bank account with $1000. Two transactions both add $100.
///   - T1 reads balance: $1000, writes $1100
///   - T2 reads balance: $1000, writes $1100
///   - Both commit → balance is $1100 instead of $1200! LOST UPDATE!
///
/// Under Read Committed: BOTH commits succeed → $100 lost
/// Under SSI: Second commit ABORTED → Must retry → Correct $1200
#[test]
fn demo_lost_update_prevention() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup: account with $1000
    let mut setup = WriteBatch::new();
    setup.set("account:checking", "1000".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // T1: read balance, add $100
    let mut t1 = tm.begin();
    let bal1 = tm.get(&mut t1, "account:checking").unwrap().unwrap();
    let new_bal1 = bal1.parse::<i64>().unwrap() + 100;
    tm.set(&mut t1, "account:checking", new_bal1.to_string())
        .unwrap();

    // T2: read balance, add $100 (sees same snapshot)
    let mut t2 = tm.begin();
    let bal2 = tm.get(&mut t2, "account:checking").unwrap().unwrap();
    let new_bal2 = bal2.parse::<i64>().unwrap() + 100;
    tm.set(&mut t2, "account:checking", new_bal2.to_string())
        .unwrap();

    // T1 commits first — succeeds
    assert!(tm.commit(&mut t1).is_ok(), "T1 should commit");

    // T2 must be aborted — it read AND wrote the same key that T1 modified
    let t2_result = tm.commit(&mut t2);
    assert!(
        t2_result.is_err(),
        "LOST UPDATE DETECTED: T2 must abort because account:checking was modified by T1"
    );

    // Only T1 committed, so its $1100 write is what survives.
    let seq = db.get_seq();
    let final_bal = db.find("account:checking", seq).unwrap().unwrap();
    assert_eq!(final_bal, "1100", "Balance should be 1100 after T1 only");

    // T2 retries with fresh snapshot → sees $1100, writes $1200
    let mut t2_retry = tm.begin();
    let bal_retry = tm.get(&mut t2_retry, "account:checking").unwrap().unwrap();
    let new_bal_retry = bal_retry.parse::<i64>().unwrap() + 100;
    tm.set(&mut t2_retry, "account:checking", new_bal_retry.to_string())
        .unwrap();
    assert!(tm.commit(&mut t2_retry).is_ok(), "T2 retry should succeed");

    let final_bal2 = db.find("account:checking", db.get_seq()).unwrap().unwrap();
    assert_eq!(final_bal2, "1200", "Final balance must be $1200");

    println!("✅ LOST UPDATE PREVENTED: Final balance = ${final_bal2}");
}

/// DEMO 3: Read-Only Transaction Anomaly Prevention
///
/// Scenario: T1 (read-only) should see a consistent snapshot even if
/// concurrent writers are modifying data.
///   - Setup: x=10, y=20 (constraint: x + y = 30)
///   - T1 (read-only): reads x=10
///   - T2 (writer): sets x=0, y=30 (maintains constraint)
///   - T2 commits
///   - T1 reads y → must see y=20 (snapshot), NOT y=30
///
/// This verifies snapshot isolation is real.
#[test]
fn demo_snapshot_consistency() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup: x + y = 30
    let mut setup = WriteBatch::new();
    setup.set("var:x", "10".to_string()).unwrap();
    setup.set("var:y", "20".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // T1 starts, reads x
    let mut t1 = tm.begin();
    let x = tm.get(&mut t1, "var:x").unwrap().unwrap();
    assert_eq!(x, "10");

    // T2 modifies both x and y, commits
    let mut t2 = tm.begin();
    tm.set(&mut t2, "var:x", "0".to_string()).unwrap();
    tm.set(&mut t2, "var:y", "30".to_string()).unwrap();
    assert!(tm.commit(&mut t2).is_ok());

    // T1 reads y — must see snapshot value (20), never T2's committed 30
    let y = tm.get(&mut t1, "var:y").unwrap().unwrap();
    let y_val: i64 = y.parse().unwrap();
    let x_val: i64 = x.parse().unwrap();
    let sum = x_val + y_val;

    assert_eq!(
        y_val, 20,
        "MVCC snapshot isolation violation (read skew): T1 saw y={y_val} after reading x={x_val}"
    );
    assert_eq!(
        sum, 30,
        "Reads must preserve x + y = 30 invariant, got x={x_val}, y={y_val}, sum={sum}"
    );
    assert!(
        tm.commit(&mut t1).is_ok(),
        "Read-only snapshot transaction must commit cleanly"
    );

    println!("✅ SNAPSHOT READ: T1 saw exact snapshot x={x_val}, y={y_val}, sum={sum}");
}

/// DEMO 4: Fekete et al. (TODS 2005) Read-Only Transaction Anomaly Prevention
///
/// Classic 3-transaction non-serializable Snapshot Isolation schedule:
///   - Initial: x = 0, y = 0
///   - T2 (RW) starts at s0, reads x = 0, y = 0, buffers y = 20
///   - T1 (RW) starts at s0, reads x = 0, writes x = -11, COMMITS at s1
///   - T3 (RO) starts at s1, reads x = -11 (sees T1), reads y = 0 (misses T2), COMMITS
///   - T2 tries to COMMIT → under SI it commits, producing cycle T1 -wr-> T3 -rw-> T2 -rw-> T1!
///   - Under `OmniKV` Strict-SSI: T3 (RO) commits without aborting, and T2 MUST abort!
#[test]
fn demo_fekete_read_only_anomaly_prevention() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut setup = WriteBatch::new();
    setup.set("acct:x", "0".into()).unwrap();
    setup.set("acct:y", "0".into()).unwrap();
    db.commit_batch(&setup).unwrap();

    // T2 begins before T1 commits and reads both accounts.
    let mut t2 = tm.begin();
    assert_eq!(tm.get(&mut t2, "acct:x").unwrap().as_deref(), Some("0"));
    assert_eq!(tm.get(&mut t2, "acct:y").unwrap().as_deref(), Some("0"));
    tm.set(&mut t2, "acct:y", "20".into()).unwrap();

    // T1 begins concurrently, updates x, and commits first.
    let mut t1 = tm.begin();
    assert_eq!(tm.get(&mut t1, "acct:x").unwrap().as_deref(), Some("0"));
    tm.set(&mut t1, "acct:x", "-11".into()).unwrap();
    assert!(tm.commit(&mut t1).is_ok(), "T1 should commit");

    // T3 (read-only) begins after T1 commits: sees T1's x=-11 and pre-T2 y=0.
    let mut t3 = tm.begin();
    assert_eq!(tm.get(&mut t3, "acct:x").unwrap().as_deref(), Some("-11"));
    assert_eq!(tm.get(&mut t3, "acct:y").unwrap().as_deref(), Some("0"));
    assert!(
        tm.commit(&mut t3).is_ok(),
        "Read-only T3 must commit cleanly under Strict-SSI"
    );

    // T2 MUST abort because T1 modified acct:x after T2's snapshot, breaking the
    // Fekete cycle T1 -wr-> T3 -rw-> T2 -rw-> T1.
    let t2_err = tm
        .commit(&mut t2)
        .expect_err("T2 must abort to prevent Fekete's Read-Only Anomaly");
    assert!(
        t2_err.to_string().contains("SSI CONFLICT"),
        "expected SSI CONFLICT, got: {t2_err}"
    );
    assert_eq!(
        db.find("acct:y", db.get_seq()).unwrap().as_deref(),
        Some("0"),
        "Aborted T2 write must not be visible"
    );
}

/// DEMO 5: Concurrent Counter Correctness
///
/// Multiple threads each increment a counter using SSI transactions with
/// proper serialization. Final counter value MUST be exactly correct.
/// Any lost updates = SSI failure.
#[test]
fn demo_concurrent_counter() {
    let (db, _dir) = create_test_db();
    let tm = Arc::new(TransactionManager::new(db.clone()));

    // Setup: counter = 0
    let mut setup = WriteBatch::new();
    setup.set("counter", "0".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    let threads = 4i64;
    let increments_per_thread = 50i64;
    let total_increments = threads * increments_per_thread;
    let retry_count = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let tm = tm.clone();
            let retry_count = retry_count.clone();
            std::thread::spawn(move || {
                for _ in 0..increments_per_thread {
                    loop {
                        let mut txn = tm.begin();
                        let val = tm
                            .get(&mut txn, "counter")
                            .unwrap()
                            .unwrap_or_else(|| "0".into());
                        let current: i64 = val.parse().unwrap();
                        let new_val = current + 1;
                        tm.set(&mut txn, "counter", new_val.to_string()).unwrap();
                        match tm.commit(&mut txn) {
                            Ok(_) => break,
                            Err(_) => {
                                retry_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            }
                        }
                    }
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().unwrap();
    }

    let final_val_str = db.find("counter", db.get_seq()).unwrap().unwrap();
    let final_val: i64 = final_val_str.parse().unwrap();
    let retries = retry_count.load(std::sync::atomic::Ordering::SeqCst);

    assert_eq!(
        final_val, total_increments,
        "COUNTER MISMATCH: expected {total_increments}, got {final_val} ({retries} retries)"
    );

    println!(
        "✅ CONCURRENT COUNTER CORRECT ({threads} threads): {final_val} == {total_increments} ({retries} SSI retries)"
    );
}
