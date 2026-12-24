#![cfg(feature = "failpoints")]
//! Process-isolated failpoint crash oracle for `OmniKV`.
//!
//! Kept in its own integration-test binary so process-global `FailRegistry`
//! hooks cannot race concurrent tests in `storage_oracle.rs` even when run
//! without `--test-threads=1`.

mod common;

use common::{
    BatchItem, apply_multi_batch, compressed_val, normalize_model, open_db, read_db_state,
};
use omni_engine::failpoints::FailRegistry;
use omni_engine::metrics_prometheus::{
    COMMITTED_LOGICAL_BYTES_TOTAL, COMPACTION_OUTPUT_BYTES_TOTAL,
};
use omni_engine::{OmniKV, WriteBatch};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

/// Serializes failpoint tests inside this binary because `FailRegistry` is
/// process-global.
static FAILPOINT_TEST_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn raft_protocol_manifest_failure_prevents_log_append() {
    use omni_engine::raft_storage::OmniRaftStorage;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftStorage};

    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for (point, fenced, version) in [
        ("manifest::before_rename", false, 1),
        ("manifest::sync_dir_after_rename", true, 3),
        ("wal::sync", true, 3),
    ] {
        let dir = TempDir::new().unwrap();
        let db = open_db(dir.path());
        let mut storage = OmniRaftStorage::new(db.clone());
        let id = |i| LogId::new(CommittedLeaderId::new(1, 1), i);
        let entry = Entry {
            log_id: id(2),
            payload: EntryPayload::Normal(format!(
                "OMNI_PROTOCOL_V1 {}",
                serde_json::to_string(&id(1)).unwrap()
            )),
        };
        registry.arm(point);
        let result = rt.block_on(storage.append_to_log(vec![entry.clone()]));
        registry.reset();
        assert!(result.is_err(), "{point}");
        assert_eq!(db.is_write_fenced(), fenced, "{point}");
        assert!(storage.read_log(2).is_none());
        drop(storage);
        drop(db);
        let reopened = open_db(dir.path());
        let mut storage = OmniRaftStorage::new(reopened.clone());
        assert_eq!(
            reopened.load_roots().manifest.format_version,
            version,
            "{point}"
        );
        if point != "wal::sync" {
            assert!(storage.read_log(2).is_none());
        }
        rt.block_on(storage.append_to_log(vec![entry])).unwrap();
        assert!(storage.read_log(2).is_some());
        assert_eq!(reopened.load_roots().manifest.format_version, 3);
    }
}

#[test]
fn raft_protocol_recovery_fails_closed_if_exhausted_manifest_upgrade_fails() {
    use omni_engine::Manifest;
    use omni_engine::raft_storage::OmniRaftStorage;

    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    for (point, version) in [
        ("manifest::before_rename", 1),
        ("manifest::sync_dir_after_rename", 3),
    ] {
        let dir = TempDir::new().unwrap();
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let path = manifest.to_str().unwrap();
        let storage = OmniRaftStorage::new(open_db(dir.path()));
        storage.append_log(2, "OMNI_PROTOCOL_V1 pending").unwrap();
        drop(storage);
        let mut legacy = Manifest::load(path).unwrap();
        legacy.format_version = 1;
        legacy.max_seq = u64::MAX;
        legacy.read_seq_floor = u64::MAX;
        legacy.save(path).unwrap();

        registry.arm(point);
        let result = OmniKV::open(path, wal.to_str().unwrap());
        registry.reset();
        assert!(result.is_err(), "{point}");
        assert_eq!(
            Manifest::load(path).unwrap().format_version,
            version,
            "{point}"
        );
        let reopened = open_db(dir.path());
        assert!(reopened.is_write_fenced());
        assert_eq!(Manifest::load(path).unwrap().format_version, 3);
        assert_eq!(
            OmniRaftStorage::new(reopened).read_log(2).as_deref(),
            Some("OMNI_PROTOCOL_V1 pending")
        );
    }
}

fn seed_failpoint_state(db: &OmniKV) -> BTreeMap<String, Option<String>> {
    let mut committed = BTreeMap::new();
    let seed_batches = [
        vec![
            BatchItem::SetSmall { key: 0, tag: 1 },
            BatchItem::SetCompressed {
                key: 1,
                tag: 2,
                repeat: 12,
            },
        ],
        vec![
            BatchItem::SetSmall { key: 2, tag: 3 },
            BatchItem::Delete { key: 0 },
        ],
        vec![
            BatchItem::SetCompressed {
                key: 3,
                tag: 4,
                repeat: 10,
            },
            BatchItem::SetSmall { key: 4, tag: 5 },
        ],
    ];
    for (i, items) in seed_batches.iter().enumerate() {
        apply_multi_batch(db, &mut committed, items, i + 1);
        if i == 0 {
            db.compact_sstables().expect("seed L0");
            db.compact_l0_to_l1().expect("seed L1");
        } else if i == 1 {
            db.compact_sstables().expect("seed second L0");
        }
    }
    normalize_model(&committed)
}

fn published_bytes() -> [[u64; 3]; 4] {
    ["memtable_to_l0", "l0_to_l1", "l1_to_base", "heap_gc"].map(|stage| {
        ["sstable", "bloom", "heap"].map(|file| {
            COMPACTION_OUTPUT_BYTES_TOTAL
                .with_label_values(&[stage, file])
                .get()
        })
    })
}

#[test]
fn failpoint_injected_crashes_preserve_durability_and_atomicity() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    let failpoints = [
        ("wal::sync", "commit"),
        ("heap::sync_data", "commit"),
        ("manifest::before_rename", "flush"),
        ("manifest::before_rename", "l1"),
        ("manifest::before_rename", "l2"),
        ("manifest::before_rename", "gc"),
        ("manifest::sync_dir_after_rename", "flush"),
        ("manifest::sync_dir_after_rename", "l1"),
        ("manifest::sync_dir_after_rename", "l2"),
        ("manifest::sync_dir_after_rename", "gc"),
    ];

    for (fp, phase) in failpoints {
        let dir = TempDir::new().expect("failpoint dir");
        let db = open_db(dir.path());
        let expected_before = seed_failpoint_state(&db);

        let before_output = published_bytes();
        let before_logical = COMMITTED_LOGICAL_BYTES_TOTAL.get();
        registry.arm(fp);
        let outcome = match phase {
            "commit" => {
                let mut failing = WriteBatch::new();
                failing
                    .set("k07", compressed_val(9, 14, 99))
                    .expect("stage fail commit");
                failing.delete("k02").expect("stage fail delete");
                db.commit_batch(&failing).map(|_| ())
            }
            "flush" => db.compact_sstables(),
            "l1" => db.compact_l0_to_l1(),
            "l2" => db.compact_l1_to_l2(),
            "gc" => db.run_garbage_collection(),
            _ => unreachable!(),
        };
        registry.reset();

        assert!(
            outcome.is_err(),
            "failpoint {fp} during {phase} must return an error"
        );
        assert_eq!(published_bytes(), before_output, "{fp} during {phase}");
        assert_eq!(
            COMMITTED_LOGICAL_BYTES_TOTAL.get(),
            before_logical,
            "{fp} during {phase}"
        );
        // Live in-memory state must remain untouched on failed commit/compaction.
        assert_eq!(
            read_db_state(&db),
            expected_before,
            "in-memory state mutated after failpoint {fp} during {phase}"
        );
        let expect_fenced = matches!(
            fp,
            "wal::sync" | "heap::sync_data" | "manifest::sync_dir_after_rename"
        );
        assert_eq!(
            db.is_write_fenced(),
            expect_fenced,
            "unexpected write-fence state for {fp} during {phase}"
        );
        if fp == "manifest::before_rename" && phase == "flush" {
            // Pre-rename L0 flush failure must restore the frozen memtable back
            // into the active memtable so records are never orphaned from
            // subsequent flushes or backups.
            assert!(
                db.load_roots().frozen_memtables.is_empty(),
                "pre-rename flush failure must not leave an orphaned frozen memtable"
            );
            db.compact_sstables()
                .expect("retry flush after pre-rename failure must succeed");
        }

        // Simulate crash + restart: committed state must be 100% intact.
        drop(db);
        let reopened = open_db(dir.path());
        assert_eq!(
            read_db_state(&reopened),
            expected_before,
            "state corrupted after failpoint {fp} during {phase}"
        );

        // Post-recovery writes must succeed cleanly and survive a subsequent restart.
        let mut post = WriteBatch::new();
        post.set("k08", format!("ok_{phase}"))
            .expect("stage post-failpoint write");
        reopened
            .commit_batch(&post)
            .expect("commit after failpoint recovery");
        drop(reopened);

        let reopened2 = open_db(dir.path());
        let mut expected_after = expected_before;
        expected_after.insert("k08".into(), Some(format!("ok_{phase}")));
        assert_eq!(
            read_db_state(&reopened2),
            expected_after,
            "post-recovery commit lost on restart after failpoint {fp} during {phase}"
        );
    }
}

fn assert_all_mutators_fenced(db: &OmniKV, context: &str) {
    assert!(
        db.is_write_fenced(),
        "{context}: engine write fence must be tripped"
    );
    let mut blocked = WriteBatch::new();
    blocked.set("k09", "blocked".into()).expect("stage blocked");
    assert!(
        db.commit_batch(&blocked).is_err(),
        "{context}: commit_batch must reject writes when fenced"
    );
    assert!(
        db.compact_sstables().is_err(),
        "{context}: compact_sstables must reject when fenced"
    );
    assert!(
        db.compact_l0_to_l1().is_err(),
        "{context}: compact_l0_to_l1 must reject when fenced"
    );
    assert!(
        db.compact_l1_to_l2().is_err(),
        "{context}: compact_l1_to_l2 must reject when fenced"
    );
    assert!(
        db.run_garbage_collection().is_err(),
        "{context}: run_garbage_collection must reject when fenced"
    );
    assert!(
        db.sync_all().is_err(),
        "{context}: sync_all must reject when fenced (fsyncgate)"
    );
    assert!(
        db.append_to_heap(b"blocked_heap").is_err(),
        "{context}: append_to_heap must reject when fenced"
    );
    let seq_before = db.get_seq();
    db.insert_replica_record(b"k09".to_vec(), seq_before + 10, 0, 1u64 << 63, 0, 0);
    assert_eq!(
        db.get_seq(),
        seq_before,
        "{context}: insert_replica_record must not advance global_seq when fenced"
    );
    assert_eq!(
        db.find("k09", seq_before + 20)
            .expect("find k09 on fenced db"),
        None,
        "{context}: insert_replica_record must not mutate memtable when fenced"
    );
}

#[test]
fn wal_rollback_failure_after_fsync_trips_engine_write_fence() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    for sync_fp in ["wal::sync", "heap::sync_data"] {
        let dir = TempDir::new().expect("rollback fence dir");
        let db = open_db(dir.path());
        let expected_before = seed_failpoint_state(&db);

        // Fail BOTH fsync and the subsequent `discard_undurable()` rollback so
        // the WAL enters `Fenced` state and must trip the engine-wide fence.
        registry.arm(sync_fp);
        registry.arm("wal::truncate_open");
        let mut failing = WriteBatch::new();
        failing
            .set("k06", "uncertain_a".into())
            .expect("stage failing write a");
        failing
            .set("k07", "uncertain_b".into())
            .expect("stage failing write b");
        let err = db
            .commit_batch(&failing)
            .expect_err("commit with failed fsync + rollback must fail");
        registry.reset();
        let message = err.to_string();
        assert!(message.contains(sync_fp), "{message}");
        assert!(message.contains("wal::truncate_open"), "{message}");
        assert!(message.contains("commit outcome unknown"), "{message}");

        // Before reopening, prove that `discard_undurable()` actually reached
        // the injected `wal::truncate_open` failure and recorded that rollback
        // error in the engine write fence (not merely the fsync failure).
        let mut fenced_probe = WriteBatch::new();
        fenced_probe
            .set("k09", "fenced_probe".into())
            .expect("stage fenced probe");
        let fenced_err = db
            .commit_batch(&fenced_probe)
            .expect_err("fenced engine must reject subsequent commit");
        let fenced_msg = fenced_err.to_string();
        assert!(
            fenced_msg.contains("WAL rollback after fsync failure")
                && fenced_msg.contains("wal::truncate_open"),
            "{sync_fp}: fenced mutation must report injected wal::truncate_open rollback failure, got: {fenced_msg}"
        );

        assert_all_mutators_fenced(&db, sync_fp);
        drop(db);

        // Reopen must recover atomically (either the exact pre-failure state
        // or the complete atomic failing batch since rollback truncation was
        // blocked on the live OS page cache) and allow durable writes again.
        let reopened = open_db(dir.path());
        let mut recovered = read_db_state(&reopened);
        let mut expected_with_batch = expected_before.clone();
        expected_with_batch.insert("k06".into(), Some("uncertain_a".into()));
        expected_with_batch.insert("k07".into(), Some("uncertain_b".into()));
        assert!(
            recovered == expected_before || recovered == expected_with_batch,
            "{sync_fp}: post-fence reopen must recover an exact atomic prefix; got {recovered:?}"
        );
        let mut post = WriteBatch::new();
        post.set("k08", "recovered_ok".into())
            .expect("stage post write");
        reopened
            .commit_batch(&post)
            .expect("post-reopen commit succeeds");
        recovered.insert("k08".into(), Some("recovered_ok".into()));
        drop(reopened);

        let reopened2 = open_db(dir.path());
        assert_eq!(
            read_db_state(&reopened2),
            recovered,
            "{sync_fp}: post-recovery commit must survive a second restart"
        );
    }
}

#[cfg(feature = "commit-timing")]
#[test]
fn timed_commit_stops_at_the_failed_sync() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();
    for point in ["heap::sync_data", "wal::sync"] {
        check_failed_sync(&registry, point, false);
        check_failed_sync(&registry, point, true);
    }
}

#[cfg(feature = "commit-timing")]
fn check_failed_sync(registry: &FailRegistry, point: &str, timeline: bool) {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    let mut batch = WriteBatch::new();
    batch.set("pending", "value".into()).unwrap();
    registry.arm(point);
    let result = if timeline {
        let (result, group, timeline) =
            db.commit_batch_with_timeline(&batch, std::time::Instant::now());
        registry.reset();
        assert!(group.unwrap().leader);
        let windows = timeline.windows;
        let events = timeline.events;
        assert!(events.queued_ns.is_none() && events.queued_for.is_none());
        assert!(events.opened_ns.unwrap() <= events.closed_ns.unwrap());
        let reserve = windows.reserve.unwrap();
        assert!(windows.reserve_lock.unwrap().end_ns <= reserve.start_ns);
        assert!(reserve.start_ns <= reserve.end_ns);
        assert!(reserve.end_ns <= windows.heap_write_lock.unwrap().start_ns);
        assert!(windows.heap_write.is_some());
        assert!(windows.wal_append.is_some());
        assert!(windows.sync_heap_lock.is_some());
        assert!(windows.sync_wal_lock.is_some());
        assert_eq!(windows.heap_sync.is_some(), point == "wal::sync");
        assert_eq!(windows.wal_sync.is_some(), point == "wal::sync");
        assert!(windows.publish_lock.is_none());
        assert!(windows.publish.is_none());
        result
    } else {
        let (result, times) = db.commit_batch_timed(&batch);
        registry.reset();
        assert!(times.reserve_lock.is_some());
        assert!(times.group_join.is_some());
        // The heap hook precedes sync_data. The WAL hook runs inside wal.sync().
        assert_eq!(times.heap_sync.is_some(), point == "wal::sync");
        assert_eq!(times.wal_sync.is_some(), point == "wal::sync");
        assert!(times.publish_lock.is_none());
        result
    };
    assert!(result.unwrap_err().to_string().contains(point));
    drop(db);
    let db = open_db(dir.path());
    assert_eq!(db.find("pending", db.get_seq()).unwrap(), None);
}

#[test]
fn fsync_failure_with_successful_wal_rollback_fences_engine_and_stops_phantom_seq_advances() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    for sync_fp in ["wal::sync", "heap::sync_data"] {
        let dir = TempDir::new().expect("fsync fence dir");
        let db = open_db(dir.path());
        let expected_before = seed_failpoint_state(&db);

        // Fail fsync while letting `wal.discard_undurable()` SUCCEED.
        // Because `group_commit` is permanently poisoned until reopen, the
        // engine write fence must ALSO be tripped immediately so subsequent
        // commits cannot advance `global_seq`, write to heap, or pollute SSI.
        registry.arm(sync_fp);
        let mut failing = WriteBatch::new();
        failing
            .set("k07", "discarded_write".into())
            .expect("stage discarded write");
        let err = db
            .commit_batch(&failing)
            .expect_err("commit with failed fsync must fail");
        registry.reset();
        assert!(
            err.to_string().contains(sync_fp),
            "{sync_fp}: expected fsync failpoint error, got: {err}"
        );

        let seq_after_failure = db.get_seq();
        assert_all_mutators_fenced(&db, sync_fp);
        assert_eq!(
            db.get_seq(),
            seq_after_failure,
            "{sync_fp}: fenced commits must reject before Phase 2 without advancing global_seq"
        );
        drop(db);

        let reopened = open_db(dir.path());
        assert_eq!(read_db_state(&reopened), expected_before);
    }
}

#[test]
fn direct_wal_append_batch_rolls_back_when_sync_fails() {
    use omni_engine::OmniRecord;
    use omni_engine::wal::WriteAheadLog;

    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    let dir = TempDir::new().expect("direct wal dir");
    let wal_path = dir.path().join("direct.wal");
    let wal_str = wal_path.to_string_lossy().to_string();
    let batch = |k: &str, seq: u64| {
        vec![
            (
                OmniRecord::new(seq, k.as_bytes().to_vec(), 0, 0, 0, 0),
                None,
            ),
            (
                OmniRecord::new(seq + 1, b"__COMMIT_MARKER__".to_vec(), 1, 0, 0, 0),
                None,
            ),
        ]
    };

    let mut wal = WriteAheadLog::new(&wal_str).expect("open wal");
    wal.append_batch(&batch("durable_1", 1))
        .expect("append durable batch");

    registry.arm("wal::sync");
    assert!(
        wal.append_batch(&batch("rejected_2", 3)).is_err(),
        "append_batch must fail when wal::sync fails"
    );
    registry.reset();

    wal.append_batch(&batch("durable_3", 5))
        .expect("subsequent append_batch after clean rollback succeeds");

    // Failing BOTH `wal::sync` and `wal::truncate_open` on direct `append_batch`
    // must report the rollback error and fence the WAL against further writes.
    registry.arm("wal::sync");
    registry.arm("wal::truncate_open");
    let rb_err = wal
        .append_batch(&batch("fenced_4", 7))
        .expect_err("append_batch with failed sync + rollback must error");
    registry.reset();
    let rb_msg = rb_err.to_string();
    assert!(
        rb_msg.contains("wal::sync") && rb_msg.contains("wal::truncate_open"),
        "expected combined sync + rollback error, got: {rb_msg}"
    );
    assert!(wal.is_fenced(), "WAL must be fenced after failed rollback");
    assert!(
        wal.append_batch(&batch("after_fence_5", 9)).is_err(),
        "fenced WAL must reject all subsequent append_batch calls"
    );
    drop(wal);

    let keys: Vec<String> = WriteAheadLog::replay(&wal_str, "")
        .expect("replay wal")
        .into_iter()
        .map(|r| String::from_utf8_lossy(&r.key).to_string())
        .collect();
    assert!(
        keys == vec!["durable_1", "durable_3"]
            || keys == vec!["durable_1", "durable_3", "fenced_4"],
        "rejected_2 must be absent and after_fence_5 must never be written; got {keys:?}"
    );
}

#[test]
fn wal_rotate_sync_failure_after_truncation_fences_wal_and_engine() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    for op in ["compact_sstables", "run_garbage_collection"] {
        let dir = TempDir::new().expect("rotate fence dir");
        let db = open_db(dir.path());
        let expected_before = seed_failpoint_state(&db);
        let wal_path = dir.path().join("wal.bin");
        let wal_len_before = std::fs::metadata(&wal_path)
            .expect("wal metadata before rotate")
            .len();
        assert!(
            wal_len_before > 0,
            "{op}: WAL must be nonempty before rotation so truncation is actually exercised"
        );

        registry.arm("wal::rotate_sync");
        let res = match op {
            "compact_sstables" => db.compact_sstables(),
            "run_garbage_collection" => db.run_garbage_collection(),
            _ => unreachable!(),
        };
        registry.reset();

        let Err(err) = res else {
            panic!("{op}: WAL rotation sync failure must not be silently swallowed");
        };
        assert!(
            err.to_string().contains("wal::rotate_sync"),
            "{op}: error must identify injected wal::rotate_sync failure, got: {err}"
        );
        let wal_len_after = std::fs::metadata(&wal_path)
            .expect("wal metadata after rotate failure")
            .len();
        assert_eq!(
            wal_len_after, 0,
            "{op}: WAL must already have been truncated to 0 bytes before wal::rotate_sync failed"
        );
        assert_all_mutators_fenced(&db, op);
        drop(db);

        let reopened = open_db(dir.path());
        assert_eq!(
            read_db_state(&reopened),
            expected_before,
            "{op}: committed state must survive post-truncation WAL rotate sync failure"
        );
        let mut post = WriteBatch::new();
        post.set("k08", format!("after_{op}"))
            .expect("stage post rotate write");
        reopened
            .commit_batch(&post)
            .expect("post-reopen commit after rotate fence succeeds");
        drop(reopened);

        let reopened2 = open_db(dir.path());
        let mut expected_after = expected_before;
        expected_after.insert("k08".into(), Some(format!("after_{op}")));
        assert_eq!(
            read_db_state(&reopened2),
            expected_after,
            "{op}: post-recovery commit must survive a second restart"
        );
    }
}

#[test]
fn sync_all_and_append_to_heap_trip_write_fence_on_fsync_failure() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    for (label, fp) in [
        ("sync_all", "heap::sync_all"),
        ("append_to_heap", "heap::sync_data"),
    ] {
        let dir = TempDir::new().expect("fsyncgate dir");
        let db = open_db(dir.path());
        let expected_before = seed_failpoint_state(&db);

        registry.arm(fp);
        let res = match label {
            "sync_all" => db.sync_all(),
            "append_to_heap" => db.append_to_heap(b"unsynced_payload").map(|_| ()),
            _ => unreachable!(),
        };
        registry.reset();

        assert!(res.is_err(), "{label}: armed {fp} must fail");
        assert_all_mutators_fenced(&db, label);
        drop(db);

        let reopened = open_db(dir.path());
        assert_eq!(
            read_db_state(&reopened),
            expected_before,
            "{label}: committed state must survive fsyncgate failure and reopen"
        );
    }
}

#[test]
fn restore_before_manifest_promote_failpoint_leaves_no_live_manifest() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    let src_dir = TempDir::new().expect("restore fp src");
    let db = open_db(src_dir.path());
    let expected = seed_failpoint_state(&db);
    let archive = src_dir.path().join("snap.tar.gz");
    omni_engine::backup::create_backup_with_wal(
        &db,
        src_dir.path().join("manifest.json").to_str().unwrap(),
        src_dir.path().join("wal.bin").to_str().unwrap(),
        archive.to_str().unwrap(),
    )
    .expect("create backup");
    drop(db);

    let dst_dir = TempDir::new().expect("restore fp dst");
    registry.arm("backup::restore_before_manifest_promote");
    let err = omni_engine::backup::restore_backup(
        archive.to_str().unwrap(),
        dst_dir.path().to_str().unwrap(),
    )
    .expect_err("restore must fail at manifest promote failpoint");
    registry.reset();
    assert!(
        err.contains("backup::restore_before_manifest_promote"),
        "unexpected restore failpoint error: {err}"
    );
    assert!(
        !dst_dir.path().join("manifest.json").exists(),
        "manifest.json must not be exposed before final promotion"
    );
    let staging_leftovers: Vec<String> = std::fs::read_dir(dst_dir.path())
        .expect("read dst dir")
        .filter_map(|e| {
            let name = e.ok()?.file_name().to_string_lossy().to_string();
            name.starts_with(".omnikv_restore_staging.").then_some(name)
        })
        .collect();
    assert_eq!(
        staging_leftovers,
        Vec::<String>::new(),
        "staging directory must be cleaned up on promote failure"
    );

    // Retry after disarming succeeds and recovers all keys intact.
    omni_engine::backup::restore_backup(
        archive.to_str().unwrap(),
        dst_dir.path().to_str().unwrap(),
    )
    .expect("retry restore after disarming succeeds");
    let restored = open_db(dst_dir.path());
    assert_eq!(read_db_state(&restored), expected);
}

#[test]
fn restore_before_manifest_promote_preserves_existing_closed_database_until_publish() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    // Build source database B and create both with-WAL and WAL-less backups.
    let src_dir = TempDir::new().expect("restore overwrite src");
    let src_db = open_db(src_dir.path());
    let expected_b = seed_failpoint_state(&src_db);
    let archive_with_wal = src_dir.path().join("with_wal.tar.gz");
    omni_engine::backup::create_backup_with_wal(
        &src_db,
        src_dir.path().join("manifest.json").to_str().unwrap(),
        src_dir.path().join("wal.bin").to_str().unwrap(),
        archive_with_wal.to_str().unwrap(),
    )
    .expect("create with-wal backup");
    let archive_wal_less = src_dir.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(
        &src_db,
        src_dir.path().join("manifest.json").to_str().unwrap(),
        archive_wal_less.to_str().unwrap(),
    )
    .expect("create wal-less backup");
    drop(src_db);

    for (label, archive) in [
        ("with_wal", &archive_with_wal),
        ("wal_less", &archive_wal_less),
    ] {
        // Populate closed target database A with completely different committed
        // keys (both flushed SSTable and live unflushed WAL entries).
        let target_dir = TempDir::new().expect("restore overwrite target");
        let target_db = open_db(target_dir.path());
        let mut b1 = WriteBatch::new();
        b1.set("k00", format!("target_flushed_{label}"))
            .expect("stage flushed");
        target_db.commit_batch(&b1).expect("commit flushed");
        target_db.compact_sstables().expect("flush target A");
        let mut b2 = WriteBatch::new();
        b2.set("k07", format!("target_wal_only_{label}"))
            .expect("stage wal-only");
        target_db.commit_batch(&b2).expect("commit wal-only");
        let expected_a = read_db_state(&target_db);
        drop(target_db);

        // Arm the pre-manifest-promote failpoint and attempt overwrite restore.
        registry.arm("backup::restore_before_manifest_promote");
        let err = omni_engine::backup::restore_backup(
            archive.to_str().unwrap(),
            target_dir.path().to_str().unwrap(),
        )
        .expect_err("overwrite restore must fail at pre-manifest-promote failpoint");
        registry.reset();
        assert!(
            err.contains("backup::restore_before_manifest_promote"),
            "{label}: unexpected restore failpoint error: {err}"
        );
        assert!(
            !target_dir
                .path()
                .join(".omnikv_restore_generations.json")
                .exists(),
            "{label}: rolled-back overwrite restore on a clean DB must not leave a stale generation ledger"
        );

        // CRITICAL: Reopen the previous closed database A BEFORE retrying — its
        // manifest, SSTables, heap, and WAL must remain 100% intact and openable!
        let reopened_a = open_db(target_dir.path());
        assert_eq!(
            read_db_state(&reopened_a),
            expected_a,
            "{label}: failed restore before manifest publish must leave existing closed DB A intact and openable"
        );
        drop(reopened_a);

        // Now retry restore with failpoint disarmed: must atomically publish B
        // and retire A (including A's stale WAL on WAL-less restore).
        omni_engine::backup::restore_backup(
            archive.to_str().unwrap(),
            target_dir.path().to_str().unwrap(),
        )
        .expect("retry overwrite restore after disarming succeeds");
        let reopened_b = open_db(target_dir.path());
        assert_eq!(
            read_db_state(&reopened_b),
            expected_b,
            "{label}: retried restore must recover source DB B cleanly without A's keys"
        );
    }
}

#[test]
fn dir_sync_pending_marker_creation_failure_leaves_no_markerless_dir_on_retry() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();

    let root = TempDir::new().expect("marker fail root");
    let parent = root.path().join("data");
    std::fs::create_dir(&parent).expect("create parent");
    let target_dir = parent.join("new_db");
    let manifest = target_dir.join("manifest.json");
    let wal = target_dir.join("wal.bin");
    let m_str = manifest.to_str().expect("utf8 manifest");
    let w_str = wal.to_str().expect("utf8 wal");

    // 1. Failing `.omnikv_dir_sync_pending` creation MUST NEVER expose `new_db`
    //    without a marker (staged dir is cleaned up before any rename).
    registry.arm("dir_sync::write_pending_marker");
    let err = OmniKV::open(m_str, w_str)
        .err()
        .expect("marker creation failure must fail OmniKV::open");
    registry.reset();
    assert!(
        err.to_string().contains("dir_sync::write_pending_marker"),
        "unexpected marker failure error: {err}"
    );
    assert!(
        !target_dir.exists(),
        "failed marker creation must not expose a markerless target directory"
    );
    let leftovers: Vec<String> = std::fs::read_dir(&parent)
        .expect("read parent")
        .filter_map(|e| {
            let name = e.ok()?.file_name().to_string_lossy().to_string();
            name.starts_with(".omnikv_dir_init.").then_some(name)
        })
        .collect();
    assert_eq!(leftovers, Vec::<String>::new());

    // 2. On Unix with an unreadable `0o300` parent, failing marker creation
    //    followed by a retry still cannot bypass parent durability.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        struct ModeRestore(std::path::PathBuf);
        impl Drop for ModeRestore {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
            }
        }
        let _restore = ModeRestore(parent.clone());
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o300))
            .expect("chmod 0o300 parent");
        if std::fs::File::open(&parent).is_err() {
            registry.arm("dir_sync::write_pending_marker");
            let err_0300 = OmniKV::open(m_str, w_str)
                .err()
                .expect("marker fail under 0o300 must fail");
            registry.reset();
            assert!(
                err_0300
                    .to_string()
                    .contains("dir_sync::write_pending_marker")
            );
            assert!(
                !target_dir.exists(),
                "marker failure under 0o300 parent must not leave markerless target_dir"
            );

            // Next retry under 0o300 parent MUST still fail closed (parent fsync).
            assert!(
                OmniKV::open(m_str, w_str).is_err(),
                "subsequent open under 0o300 parent must fail closed"
            );
            assert!(target_dir.join(".omnikv_dir_sync_pending").exists());
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700))
                .expect("restore 0o700 parent");
        }
    }

    // 3. With failpoint cleared and parent syncable, open succeeds cleanly.
    let db = OmniKV::open(m_str, w_str).expect("open after clearing marker failpoint succeeds");
    assert!(!target_dir.join(".omnikv_dir_sync_pending").exists());
    drop(db);
}

#[test]
fn both_merges_publish_during_a_foreground_commit() {
    use std::sync::mpsc;
    use std::time::Duration;

    struct HeapSyncHook<'a>(&'a FailRegistry);
    impl Drop for HeapSyncHook<'_> {
        fn drop(&mut self) {
            self.0.clear_hook("heap::sync_data");
        }
    }

    struct ResumeWriter(mpsc::Sender<()>);
    impl Drop for ResumeWriter {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    let mut seed = WriteBatch::new();
    seed.set("seed", "merged".into()).unwrap();
    db.commit_batch(&seed).unwrap();
    db.compact_sstables().unwrap();
    assert_eq!(db.sstable_count(), 1);
    let original_base = db.load_roots().manifest.base_path.clone();

    // Hold the commit between WAL append and publication while both merges run.
    std::thread::scope(|scope| {
        let (arrived, paused) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let timeout = Duration::from_secs(30);
        // Release the writer before the scope joins it, even on panic.
        let resume = ResumeWriter(resume);
        registry.set_hook("heap::sync_data", move || {
            let _ = arrived.send(());
            wait.lock()
                .unwrap()
                .recv_timeout(timeout)
                .expect("merges did not finish");
        });
        let hook = HeapSyncHook(&registry);
        let writer = scope.spawn(|| {
            let mut batch = WriteBatch::new();
            batch.set("foreground", "committed".into()).unwrap();
            db.commit_batch(&batch).unwrap();
        });
        paused
            .recv_timeout(timeout)
            .expect("commit did not reach heap sync");
        drop(hook);
        db.compact_l0_to_l1().unwrap();
        assert_eq!((db.sstable_count(), db.l1_sstable_count()), (0, 1));
        db.compact_l1_to_l2().unwrap();
        assert_eq!(db.l1_sstable_count(), 0);
        assert_ne!(db.load_roots().manifest.base_path, original_base);
        drop(resume);
        writer.join().unwrap();
    });

    drop(db);
    let db = open_db(dir.path());
    for (key, value) in [("seed", "merged"), ("foreground", "committed")] {
        assert_eq!(db.find(key, db.get_seq()).unwrap().as_deref(), Some(value));
    }
}

#[test]
fn cleanup_retries_a_failed_delete_without_another_retirement() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    let mut batch = WriteBatch::new();
    batch.set("key", "value".into()).unwrap();
    db.commit_batch(&batch).unwrap();
    db.compact_sstables().unwrap();
    let table = std::path::PathBuf::from(&db.load_roots().manifest.sstables[0]);
    let bloom = table.with_extension("bloom");
    let saved = dir.path().join("saved.bloom");
    let attempts = Arc::new(AtomicUsize::new(0));
    registry.arm("cleanup::spawn");
    registry.set_hook("cleanup::spawn", {
        let attempts = attempts.clone();
        let bloom = bloom.clone();
        move || match attempts.fetch_add(1, Ordering::SeqCst) {
            0 => {
                std::fs::rename(&bloom, &saved).unwrap();
                std::fs::create_dir(&bloom).unwrap();
            }
            1 => {
                std::fs::remove_dir(&bloom).unwrap();
                std::fs::rename(&saved, &bloom).unwrap();
            }
            _ => panic!("unexpected extra worker attempt"),
        }
    });
    db.compact_l0_to_l1().unwrap();
    registry.reset();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(!table.try_exists().unwrap());
    assert!(!bloom.try_exists().unwrap());
    drop(db);
    let db = open_db(dir.path());
    assert_eq!(
        db.find("key", db.get_seq()).unwrap().as_deref(),
        Some("value")
    );
}

#[test]
fn cleanup_bounds_worker_retries_and_forgets_unverified_paths() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    let manifest = dir.path().join("manifest.json");
    let saved = dir.path().join("offline");
    let old = db.load_roots().manifest.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    registry.arm("cleanup::spawn");
    registry.set_hook("cleanup::spawn", {
        let attempts = attempts.clone();
        let manifest = manifest.clone();
        let saved = saved.clone();
        move || {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                std::fs::rename(&manifest, &saved).unwrap();
            }
        }
    });
    db.run_garbage_collection().unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    std::fs::rename(saved, manifest).unwrap();
    let previous = db.load_roots().manifest.clone();
    db.run_garbage_collection().unwrap();
    registry.reset();
    assert_eq!(attempts.load(Ordering::SeqCst), 5);
    assert!(
        !std::path::Path::new(&previous.heap_path)
            .try_exists()
            .unwrap()
    );
    drop(db);
    assert!(std::path::Path::new(&old.heap_path).try_exists().unwrap());
    assert!(std::path::Path::new(&old.base_path).try_exists().unwrap());
}

#[test]
fn cleanup_hands_pending_files_to_a_recovered_worker() {
    let _serial = FAILPOINT_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registry = FailRegistry::new();
    registry.reset();
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    let manifest = dir.path().join("manifest.json");
    let saved = dir.path().join("offline");
    let old = db.load_roots().manifest.clone();
    registry.arm("cleanup::spawn");
    registry.set_hook("cleanup::spawn", move || {
        if saved.exists() {
            std::fs::rename(&saved, &manifest).unwrap();
            FailRegistry::new().disarm("cleanup::spawn");
        } else {
            std::fs::rename(&manifest, &saved).unwrap();
        }
    });
    db.run_garbage_collection().unwrap();
    assert!(!registry.is_armed("cleanup::spawn"));
    registry.reset();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::path::Path::new(&old.heap_path).try_exists().unwrap() {
        assert!(
            std::time::Instant::now() < deadline,
            "worker left retired heap behind"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(
        std::path::Path::new(&db.load_roots().manifest.heap_path)
            .try_exists()
            .unwrap()
    );
}
