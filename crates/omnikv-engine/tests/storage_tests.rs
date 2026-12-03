//! Integration tests for the `OmniKV` storage engine.
//! These test the full write path, read path, compaction, TTL, MVCC, and crash recovery.

use omni_engine::{
    CompactionPolicy, OmniError, OmniKV, OmniRecord, SSTableReader, SSTableWriter, WriteBatch,
};
use std::sync::Arc;
use tempfile::TempDir;

/// Helper: creates a fresh `OmniKV` instance in a temp directory.
fn create_test_db() -> (Arc<OmniKV>, TempDir) {
    let dir = TempDir::new().expect("tempdir");
    let manifest = dir
        .path()
        .join("test_manifest")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("test_wal").to_string_lossy().to_string();
    let db = OmniKV::open(&manifest, &wal).expect("open");
    (db, dir)
}

#[test]
fn test_basic_set_get() {
    let (db, _dir) = create_test_db();
    let mut batch = WriteBatch::new();
    batch.set("hello", "world".to_string()).unwrap();
    db.commit_batch(&batch).unwrap();

    let seq = db.get_seq();
    let val = db.find("hello", seq).unwrap();
    assert_eq!(val, Some("world".to_string()));
}

#[test]
fn test_exact_snapshot_sequence_is_consistent_before_and_after_flush() {
    let (db, _dir) = create_test_db();
    let mut batch = WriteBatch::new();
    batch.set("exact_snapshot_key", "value".into()).unwrap();
    db.commit_batch(&batch).unwrap();

    let exact_seq = db.get_seq_for_key("exact_snapshot_key", db.get_seq());
    assert_eq!(
        db.find("exact_snapshot_key", exact_seq).unwrap(),
        Some("value".into()),
        "the active memtable must include a record at the read boundary"
    );

    db.compact_sstables().unwrap();
    assert_eq!(
        db.find("exact_snapshot_key", exact_seq).unwrap(),
        Some("value".into()),
        "the SSTable path must use the same inclusive boundary"
    );
}

#[test]
fn test_database_lock_rejects_second_open_until_drop() {
    let dir = TempDir::new().expect("tempdir");
    let manifest = dir
        .path()
        .join("test_manifest")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("test_wal").to_string_lossy().to_string();

    let first = OmniKV::open(&manifest, &wal).expect("first open should acquire LOCK");
    let second = OmniKV::open(&manifest, &wal);

    assert!(
        matches!(second, Err(OmniError::DatabaseAlreadyOpen { .. })),
        "second open should fail with DatabaseAlreadyOpen"
    );

    drop(first);

    let reopened = OmniKV::open(&manifest, &wal);
    assert!(
        reopened.is_ok(),
        "database LOCK should be released after final handle is dropped"
    );
}

#[test]
fn test_truncated_sstable_reader_fails_closed_without_panic() {
    let record = OmniRecord::new(1, b"safe-key".to_vec(), 0, 10, 123, 0);
    let mut encoded = record.try_encode().expect("encode record");
    encoded.truncate(encoded.len() - 3);

    let reader = SSTableReader::new(&encoded);

    assert_eq!(reader.find(b"safe-key", 10), None);
    assert_eq!(reader.iter_from(b"").count(), 0);
}

#[test]
fn test_existing_mmap_reader_survives_compaction_root_swap() {
    let (db, _dir) = create_test_db();

    for i in 0..24 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("held-map-{i:03}"), format!("value-{i:03}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }
    db.compact_sstables().unwrap();

    let held_l0_mmap = {
        let roots = db.load_roots();
        assert_eq!(roots.sstables.len(), 1);
        roots.sstables[0].0.clone()
    };

    db.compact_l0_to_l1().unwrap();
    assert_eq!(db.sstable_count(), 0);
    assert_eq!(db.l1_sstable_count(), 1);

    let held_reader = SSTableReader::from_mmap(held_l0_mmap);
    let rec = held_reader
        .find(b"held-map-007", db.get_seq())
        .expect("held mmap should remain readable after root swap");
    let uncompressed_flag = 1_u64 << 63;
    assert_eq!(rec.1 & !uncompressed_flag, "value-007".len() as u64);
}

#[test]
fn test_sstable_iterator_owns_backing_data() {
    let mut iter = {
        let record = OmniRecord::new(1, b"owned-key".to_vec(), 0, 5, 99, 0);
        let encoded = record.try_encode().expect("encode record");
        let reader = SSTableReader::new(&encoded);
        reader.iter_from(b"owned")
    };

    let rec = iter
        .next()
        .expect("iterator should keep table bytes alive after reader drops");
    assert_eq!(rec.key, b"owned-key".to_vec());
    assert!(iter.next().is_none());
}

#[test]
fn test_scan_iter_reuses_pooled_heap_buffer() {
    let (db, _dir) = create_test_db();

    for i in 0..16 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("scan_pool_{i:03}"), format!("value-{i:03}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    assert_eq!(db.scan_buffer_pool_available(), 0);

    let first_count = db
        .scan_iter("scan_pool_000", "scan_pool_999", db.get_seq())
        .unwrap()
        .count();
    assert_eq!(first_count, 16);
    assert_eq!(db.scan_buffer_pool_available(), 1);

    let second_count = db
        .scan_iter("scan_pool_000", "scan_pool_999", db.get_seq())
        .unwrap()
        .count();
    assert_eq!(second_count, 16);
    assert_eq!(
        db.scan_buffer_pool_available(),
        1,
        "second scan should reuse and return the same pooled buffer"
    );
}

#[test]
fn test_sstable_reader_handles_truncated_v2_index_trailer_without_panic() {
    let dir = TempDir::new().expect("tempdir");
    let table_path = dir.path().join("truncated-index.sst");
    let file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .read(true)
        .open(&table_path)
        .expect("create table");

    let mut writer = SSTableWriter::new(&file);
    writer
        .append(&OmniRecord::new(1, b"v2-key".to_vec(), 0, 5, 99, 0))
        .unwrap();
    writer.finish().unwrap();
    file.sync_all().unwrap();

    let mut bytes = std::fs::read(&table_path).unwrap();
    bytes.truncate(bytes.len() - 6);
    let reader = SSTableReader::new(&bytes);

    assert_eq!(reader.find(b"v2-key", 10), Some((0, 5, 99, 0)));
    assert_eq!(reader.iter_from(b"").count(), 1);
}

#[test]
fn test_overwrite() {
    let (db, _dir) = create_test_db();

    let mut b1 = WriteBatch::new();
    b1.set("key1", "v1".to_string()).unwrap();
    db.commit_batch(&b1).unwrap();

    let mut b2 = WriteBatch::new();
    b2.set("key1", "v2".to_string()).unwrap();
    db.commit_batch(&b2).unwrap();

    let seq = db.get_seq();
    let val = db.find("key1", seq).unwrap();
    assert_eq!(val, Some("v2".to_string()));
}

#[test]
fn test_delete() {
    let (db, _dir) = create_test_db();

    let mut b1 = WriteBatch::new();
    b1.set("delme", "exists".to_string()).unwrap();
    db.commit_batch(&b1).unwrap();

    let mut b2 = WriteBatch::new();
    b2.delete("delme").unwrap();
    db.commit_batch(&b2).unwrap();

    let seq = db.get_seq();
    let val = db.find("delme", seq).unwrap();
    assert_eq!(val, None);
}

#[test]
fn test_mvcc_snapshot_isolation() {
    let (db, _dir) = create_test_db();

    let mut b1 = WriteBatch::new();
    b1.set("mvcc_key", "version1".to_string()).unwrap();
    let seq_after_v1 = db.commit_batch(&b1).unwrap();

    // commit_batch returns the commit-marker seq, which sees v1 but not v2.
    let snap = seq_after_v1;

    let mut b2 = WriteBatch::new();
    b2.set("mvcc_key", "version2".to_string()).unwrap();
    db.commit_batch(&b2).unwrap();

    // Read at snapshot should see version1 (v2's seq > snap)
    let old_val = db.find("mvcc_key", snap).unwrap();
    assert_eq!(old_val, Some("version1".to_string()));

    // Read at latest should see version2
    let new_val = db.find("mvcc_key", db.get_seq()).unwrap();
    assert_eq!(new_val, Some("version2".to_string()));
}

#[test]
fn test_batch_atomicity() {
    let (db, _dir) = create_test_db();

    let mut batch = WriteBatch::new();
    batch.set("atom_a", "val_a".to_string()).unwrap();
    batch.set("atom_b", "val_b".to_string()).unwrap();
    batch.set("atom_c", "val_c".to_string()).unwrap();
    db.commit_batch(&batch).unwrap();

    let seq = db.get_seq();
    assert_eq!(db.find("atom_a", seq).unwrap(), Some("val_a".to_string()));
    assert_eq!(db.find("atom_b", seq).unwrap(), Some("val_b".to_string()));
    assert_eq!(db.find("atom_c", seq).unwrap(), Some("val_c".to_string()));
}

#[test]
fn test_scan_range() {
    let (db, _dir) = create_test_db();

    for i in 0..10 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("scan_{i:03}"), format!("val_{i}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    let seq = db.get_seq();
    let results: Vec<_> = db.scan_iter("scan_003", "scan_007", seq).unwrap().collect();

    assert_eq!(results.len(), 5);
    assert_eq!(results[0].0, "scan_003");
    assert_eq!(results[4].0, "scan_007");
}

#[test]
fn test_large_values_compression() {
    let (db, _dir) = create_test_db();

    // Value > 64 bytes triggers LZ4 compression
    let large_val = "A".repeat(10000);
    let mut batch = WriteBatch::new();
    batch.set("large_key", large_val.clone()).unwrap();
    db.commit_batch(&batch).unwrap();

    let seq = db.get_seq();
    let val = db.find("large_key", seq).unwrap();
    assert_eq!(val, Some(large_val));
}

#[test]
fn test_small_values_no_compression() {
    let (db, _dir) = create_test_db();

    // Value < 64 bytes should bypass LZ4
    let small_val = "tiny";
    let mut batch = WriteBatch::new();
    batch.set("small_key", small_val.to_string()).unwrap();
    db.commit_batch(&batch).unwrap();

    let seq = db.get_seq();
    let val = db.find("small_key", seq).unwrap();
    assert_eq!(val, Some(small_val.to_string()));
}

#[test]
fn test_nonexistent_key() {
    let (db, _dir) = create_test_db();
    let seq = db.get_seq();
    let val = db.find("does_not_exist", seq).unwrap();
    assert_eq!(val, None);
}

#[test]
fn test_many_keys_stress() {
    let (db, _dir) = create_test_db();

    let count = 1000;
    for i in 0..count {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("stress_{i:06}"), format!("payload_{i}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    let seq = db.get_seq();
    for i in 0..count {
        let val = db.find(&format!("stress_{i:06}"), seq).unwrap();
        assert_eq!(val, Some(format!("payload_{i}")));
    }
}

#[test]
fn test_compaction_l0() {
    let (db, _dir) = create_test_db();

    // Write enough data to create a meaningful memtable
    for i in 0..100 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("compact_{i:04}"), format!("v{i}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Flush memtable to L0 SSTable
    db.compact_sstables().unwrap();

    // Verify data is still readable after compaction
    let seq = db.get_seq();
    for i in 0..100 {
        let val = db.find(&format!("compact_{i:04}"), seq).unwrap();
        assert_eq!(val, Some(format!("v{i}")));
    }
}

#[test]
fn test_compaction_preserves_latest_version() {
    let (db, _dir) = create_test_db();

    let mut b1 = WriteBatch::new();
    b1.set("versioned", "old".to_string()).unwrap();
    db.commit_batch(&b1).unwrap();

    let mut b2 = WriteBatch::new();
    b2.set("versioned", "new".to_string()).unwrap();
    db.commit_batch(&b2).unwrap();

    db.compact_sstables().unwrap();

    let seq = db.get_seq();
    let val = db.find("versioned", seq).unwrap();
    assert_eq!(val, Some("new".to_string()));
}

#[test]
fn test_write_stall_backpressure() {
    let (db, _dir) = create_test_db();
    db.set_compaction_policy(CompactionPolicy {
        l0_compaction_trigger: 1,
        l1_compaction_trigger: 4,
        l0_write_stall_threshold: 2,
        write_stall_wait_attempts: 0,
        write_stall_wait_ms: 0,
    })
    .expect("valid test compaction policy");

    for idx in 0..2 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("stall-key-{idx}"), format!("value-{idx}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
    }

    assert_eq!(
        db.sstable_count(),
        2,
        "test setup should create two L0 SSTables"
    );

    let mut stalled_batch = WriteBatch::new();
    stalled_batch
        .set("stall-key-final", "value-final".to_string())
        .unwrap();
    let err = db.commit_batch(&stalled_batch).unwrap_err();
    assert!(
        matches!(err, OmniError::WriteStall),
        "expected WriteStall, got {err:?}"
    );

    let metrics = omni_engine::metrics_prometheus::render_metrics();
    assert!(metrics.contains("omnikv_write_stalls_total"));
    assert!(metrics.contains("omnikv_compaction_backlog_sstables"));
}

#[test]
fn test_occ_seq_tracking() {
    let (db, _dir) = create_test_db();

    let mut b1 = WriteBatch::new();
    b1.set("occ_key", "v1".to_string()).unwrap();
    db.commit_batch(&b1).unwrap();

    let seq = db.get_seq();
    let key_seq = db.get_seq_for_key("occ_key", seq);
    assert!(key_seq > 0, "Seq should be > 0 after write");

    let mut b2 = WriteBatch::new();
    b2.set("occ_key", "v2".to_string()).unwrap();
    db.commit_batch(&b2).unwrap();

    let new_seq = db.get_seq();
    let new_key_seq = db.get_seq_for_key("occ_key", new_seq);
    assert!(new_key_seq > key_seq, "Seq should increase after overwrite");
}

#[test]
fn test_concurrent_writes() {
    let (db, _dir) = create_test_db();
    let db_clone = db.clone();

    let handles: Vec<_> = (0..4)
        .map(|t| {
            let db = db_clone.clone();
            std::thread::spawn(move || {
                for i in 0..100 {
                    let mut batch = WriteBatch::new();
                    batch
                        .set(&format!("thread{t}_{i:04}"), format!("val_{t}_{i}"))
                        .unwrap();
                    db.commit_batch(&batch).unwrap();
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let seq = db.get_seq();
    let mut found = 0;
    for t in 0..4 {
        for i in 0..100 {
            let val = db
                .find(&format!("thread{t}_{i:04}"), seq)
                .unwrap_or_else(|e| panic!("Read error for thread{t}_{i:04}: {e:?}"));
            assert_eq!(val, Some(format!("val_{t}_{i}")));
            found += 1;
        }
    }
    // With positional heap writes, all concurrent writes must be readable
    assert_eq!(found, 400, "All 400 concurrent writes must be readable");
}

#[test]
fn test_scan_after_overwrite() {
    let (db, _dir) = create_test_db();

    // Write initial
    let mut b1 = WriteBatch::new();
    b1.set("range_001", "old".to_string()).unwrap();
    b1.set("range_002", "old".to_string()).unwrap();
    db.commit_batch(&b1).unwrap();

    // Overwrite one key
    let mut b2 = WriteBatch::new();
    b2.set("range_001", "new".to_string()).unwrap();
    db.commit_batch(&b2).unwrap();

    let seq = db.get_seq();
    let results: Vec<_> = db
        .scan_iter("range_001", "range_002", seq)
        .unwrap()
        .collect();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0], ("range_001".to_string(), "new".to_string()));
    assert_eq!(results[1], ("range_002".to_string(), "old".to_string()));
}

// ═══════════════════════════════════════════════════════════════════════
// SSI Transaction Tests
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::transaction::TransactionManager;

#[test]
fn test_txn_basic_commit() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut txn = tm.begin();
    tm.set(&mut txn, "tx_key1", "tx_val1".to_string()).unwrap();
    tm.set(&mut txn, "tx_key2", "tx_val2".to_string()).unwrap();
    tm.commit(&mut txn).unwrap();

    let seq = db.get_seq();
    assert_eq!(
        db.find("tx_key1", seq).unwrap(),
        Some("tx_val1".to_string())
    );
    assert_eq!(
        db.find("tx_key2", seq).unwrap(),
        Some("tx_val2".to_string())
    );
}

#[test]
fn test_txn_read_your_own_writes() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db);

    let mut txn = tm.begin();
    tm.set(&mut txn, "ryw_key", "written_in_txn".to_string())
        .unwrap();

    // Should see our own buffered write
    let val = tm.get(&mut txn, "ryw_key").unwrap();
    assert_eq!(val, Some("written_in_txn".to_string()));

    tm.commit(&mut txn).unwrap();
}

#[test]
fn test_txn_write_write_conflict() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup: write initial value
    let mut setup = WriteBatch::new();
    setup.set("conflict_key", "initial".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // T1 starts (takes snapshot)
    let mut t1 = tm.begin();

    // T2 starts, writes, and commits BEFORE T1
    let mut t2 = tm.begin();
    tm.set(&mut t2, "conflict_key", "t2_wins".to_string())
        .unwrap();
    tm.commit(&mut t2).unwrap();

    // T1 tries to write the same key — should CONFLICT
    tm.set(&mut t1, "conflict_key", "t1_loses".to_string())
        .unwrap();
    let result = tm.commit(&mut t1);

    assert!(result.is_err(), "Should detect write-write conflict");
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("SSI CONFLICT"),
        "Error should mention SSI CONFLICT: {err}"
    );

    // T2's write should be the final value
    let seq = db.get_seq();
    assert_eq!(
        db.find("conflict_key", seq).unwrap(),
        Some("t2_wins".to_string())
    );
}

#[test]
fn test_txn_read_write_conflict() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup
    let mut setup = WriteBatch::new();
    setup.set("rw_key", "initial".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // T1 reads the key
    let mut t1 = tm.begin();
    let _val = tm.get(&mut t1, "rw_key").unwrap();

    // T2 writes and commits
    let mut t2 = tm.begin();
    tm.set(&mut t2, "rw_key", "t2_wrote".to_string()).unwrap();
    tm.commit(&mut t2).unwrap();

    // T1 tries to write something else — but it READ a key that T2 modified
    tm.set(&mut t1, "other_key", "whatever".to_string())
        .unwrap();
    let result = tm.commit(&mut t1);

    assert!(result.is_err(), "Should detect read-write anti-dependency");
}

#[test]
fn test_txn_no_conflict_different_keys() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // T1 and T2 write to DIFFERENT keys — no conflict
    let mut t1 = tm.begin();
    let mut t2 = tm.begin();

    tm.set(&mut t1, "key_a", "val_a".to_string()).unwrap();
    tm.set(&mut t2, "key_b", "val_b".to_string()).unwrap();

    tm.commit(&mut t1).unwrap();
    tm.commit(&mut t2).unwrap();

    let seq = db.get_seq();
    assert_eq!(db.find("key_a", seq).unwrap(), Some("val_a".to_string()));
    assert_eq!(db.find("key_b", seq).unwrap(), Some("val_b".to_string()));
}

#[test]
fn test_txn_abort() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut txn = tm.begin();
    tm.set(&mut txn, "abort_key", "should_not_exist".to_string())
        .unwrap();
    tm.abort(&mut txn);

    let seq = db.get_seq();
    assert_eq!(db.find("abort_key", seq).unwrap(), None);
}

#[test]
fn test_txn_delete_in_transaction() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // Setup
    let mut setup = WriteBatch::new();
    setup.set("del_key", "exists".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // Delete inside transaction
    let mut txn = tm.begin();
    tm.delete(&mut txn, "del_key").unwrap();
    tm.commit(&mut txn).unwrap();

    let seq = db.get_seq();
    assert_eq!(db.find("del_key", seq).unwrap(), None);
}

#[test]
fn test_txn_read_only_no_conflict() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut setup = WriteBatch::new();
    setup.set("ro_key", "value".to_string()).unwrap();
    db.commit_batch(&setup).unwrap();

    // Read-only transaction should always succeed
    let mut txn = tm.begin();
    let val = tm.get(&mut txn, "ro_key").unwrap();
    assert_eq!(val, Some("value".to_string()));
    let result = tm.commit(&mut txn);
    assert!(result.is_ok());
}

// ═══════════════════════════════════════════════════════════════════════
// Secondary Index Tests
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::secondary_index::{IndexFieldType, IndexManager};

#[test]
fn test_index_create_and_lookup() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    // Create an index on "users" collection, field "email"
    let idx_id = im
        .create_index(
            "users_email_idx",
            "users",
            vec![("email".to_string(), IndexFieldType::String)],
            false,
        )
        .unwrap();
    assert!(idx_id > 0);

    // Insert a document and index it
    let doc = serde_json::json!({"name": "Alice", "email": "alice@example.com"});
    let mut batch = WriteBatch::new();
    batch
        .set("users:alice", serde_json::to_string(&doc).unwrap())
        .unwrap();
    im.index_document("users", "alice", &doc, &mut batch)
        .unwrap();
    db.commit_batch(&batch).unwrap();

    // Lookup by email
    let results = im
        .lookup("users_email_idx", &[serde_json::json!("alice@example.com")])
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], "alice");
}

#[test]
fn test_index_exact_lookup_does_not_match_longer_prefix() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    im.create_index(
        "users_email_exact_idx",
        "users",
        vec![("email".to_string(), IndexFieldType::String)],
        true,
    )
    .unwrap();

    for (pk, email) in [("user1", "ab"), ("user2", "abc")] {
        let doc = serde_json::json!({"email": email});
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("users:{pk}"), serde_json::to_string(&doc).unwrap())
            .unwrap();
        im.index_document("users", pk, &doc, &mut batch).unwrap();
        db.commit_batch(&batch).unwrap();
    }

    let results = im
        .lookup("users_email_exact_idx", &[serde_json::json!("ab")])
        .unwrap();
    assert_eq!(results, vec!["user1".to_string()]);
}

#[test]
fn test_index_range_scan_integers() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    im.create_index(
        "users_age_idx",
        "users",
        vec![("age".to_string(), IndexFieldType::Integer)],
        false,
    )
    .unwrap();

    // Insert users with various ages
    for (name, age) in &[
        ("alice", 25),
        ("bob", 30),
        ("charlie", 35),
        ("diana", 20),
        ("eve", 40),
    ] {
        let doc = serde_json::json!({"name": name, "age": age});
        let mut batch = WriteBatch::new();
        let pk = format!("users:{name}");
        batch
            .set(&pk, serde_json::to_string(&doc).unwrap())
            .unwrap();
        im.index_document("users", name, &doc, &mut batch).unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Range scan: age 25 to 35
    let results = im
        .range_scan(
            "users_age_idx",
            &serde_json::json!(25),
            &serde_json::json!(35),
        )
        .unwrap();
    assert_eq!(
        results.len(),
        3,
        "Should find alice(25), bob(30), charlie(35)"
    );
}

#[test]
fn test_index_unique_constraint() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    im.create_index(
        "users_email_unique",
        "users",
        vec![("email".to_string(), IndexFieldType::String)],
        true,
    )
    .unwrap();

    // Insert first user
    let doc1 = serde_json::json!({"email": "shared@example.com"});
    let mut batch1 = WriteBatch::new();
    batch1
        .set("users:user1", serde_json::to_string(&doc1).unwrap())
        .unwrap();
    im.index_document("users", "user1", &doc1, &mut batch1)
        .unwrap();
    db.commit_batch(&batch1).unwrap();

    // Try to insert second user with same email — should fail
    let doc2 = serde_json::json!({"email": "shared@example.com"});
    let mut batch2 = WriteBatch::new();
    batch2
        .set("users:user2", serde_json::to_string(&doc2).unwrap())
        .unwrap();
    let result = im.index_document("users", "user2", &doc2, &mut batch2);
    assert!(
        result.is_err(),
        "Should reject duplicate unique index value"
    );
    let err = result.unwrap_err().to_string();
    assert!(err.contains("UNIQUE CONSTRAINT"), "Error: {err}");
}

#[test]
fn test_index_composite() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    // Composite index on (city, age)
    im.create_index(
        "users_city_age_idx",
        "users",
        vec![
            ("city".to_string(), IndexFieldType::String),
            ("age".to_string(), IndexFieldType::Integer),
        ],
        false,
    )
    .unwrap();

    let docs = vec![
        ("alice", serde_json::json!({"city": "NYC", "age": 25})),
        ("bob", serde_json::json!({"city": "NYC", "age": 30})),
        ("charlie", serde_json::json!({"city": "LA", "age": 25})),
    ];

    for (name, doc) in &docs {
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("users:{name}"),
                serde_json::to_string(doc).unwrap(),
            )
            .unwrap();
        im.index_document("users", name, doc, &mut batch).unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Lookup by (city=NYC, age=25) — should find only Alice
    let results = im
        .lookup(
            "users_city_age_idx",
            &[serde_json::json!("NYC"), serde_json::json!(25)],
        )
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], "alice");
}

#[test]
fn test_index_drop() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    im.create_index(
        "temp_idx",
        "items",
        vec![("name".to_string(), IndexFieldType::String)],
        false,
    )
    .unwrap();

    // Insert and index
    let doc = serde_json::json!({"name": "widget"});
    let mut batch = WriteBatch::new();
    batch
        .set("items:1", serde_json::to_string(&doc).unwrap())
        .unwrap();
    im.index_document("items", "1", &doc, &mut batch).unwrap();
    db.commit_batch(&batch).unwrap();

    // Verify lookup works
    let results = im
        .lookup("temp_idx", &[serde_json::json!("widget")])
        .unwrap();
    assert_eq!(results.len(), 1);

    // Drop the index
    im.drop_index("temp_idx").unwrap();

    // Lookup should fail now
    let result = im.lookup("temp_idx", &[serde_json::json!("widget")]);
    assert!(result.is_err());
}

#[test]
fn test_index_remove_document() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db.clone());

    im.create_index(
        "products_sku_idx",
        "products",
        vec![("sku".to_string(), IndexFieldType::String)],
        false,
    )
    .unwrap();

    let doc = serde_json::json!({"sku": "ABC-123"});
    let mut batch = WriteBatch::new();
    batch
        .set("products:1", serde_json::to_string(&doc).unwrap())
        .unwrap();
    im.index_document("products", "1", &doc, &mut batch)
        .unwrap();
    db.commit_batch(&batch).unwrap();

    // Verify it's indexed
    let results = im
        .lookup("products_sku_idx", &[serde_json::json!("ABC-123")])
        .unwrap();
    assert_eq!(results.len(), 1);

    // Remove index entries
    let mut del_batch = WriteBatch::new();
    del_batch.delete("products:1").unwrap();
    im.remove_document_indexes("products", "1", &doc, &mut del_batch)
        .unwrap();
    db.commit_batch(&del_batch).unwrap();

    // Lookup should return empty now
    let results = im
        .lookup("products_sku_idx", &[serde_json::json!("ABC-123")])
        .unwrap();
    assert_eq!(results.len(), 0);
}

#[test]
fn test_index_list() {
    let (db, _dir) = create_test_db();
    let im = IndexManager::new(db);

    im.create_index(
        "idx_a",
        "coll",
        vec![("f1".to_string(), IndexFieldType::String)],
        false,
    )
    .unwrap();
    im.create_index(
        "idx_b",
        "coll",
        vec![("f2".to_string(), IndexFieldType::Integer)],
        true,
    )
    .unwrap();
    im.create_index(
        "idx_c",
        "other",
        vec![("f3".to_string(), IndexFieldType::Float)],
        false,
    )
    .unwrap();

    let coll_indexes = im.list_indexes("coll").unwrap();
    assert_eq!(coll_indexes.len(), 2);

    let other_indexes = im.list_indexes("other").unwrap();
    assert_eq!(other_indexes.len(), 1);
}

// ═══════════════════════════════════════════════════════════════════════
// Prepared Statement & Query Cache Tests
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::prepared::{ParamRef, PreparedAction, QueryEngine, QueryResult};

#[test]
fn test_prepared_insert_and_select() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    // Prepare an INSERT with positional params
    let insert_stmt = qe.prepare("INSERT $1 $2").unwrap();
    assert_eq!(insert_stmt.param_count, 2);
    assert!(matches!(
        insert_stmt.action,
        PreparedAction::Insert(ParamRef::Positional(1), ParamRef::Positional(2))
    ));

    // Execute with different params
    let r1 = qe.execute(&insert_stmt, &["key_a", "value_a"]).unwrap();
    assert!(matches!(r1, QueryResult::Affected(1)));

    let r2 = qe.execute(&insert_stmt, &["key_b", "value_b"]).unwrap();
    assert!(matches!(r2, QueryResult::Affected(1)));

    // Verify data was written
    let seq = db.get_seq();
    assert_eq!(db.find("key_a", seq).unwrap(), Some("value_a".to_string()));
    assert_eq!(db.find("key_b", seq).unwrap(), Some("value_b".to_string()));
}

#[test]
fn test_prepared_select_range() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    // Insert some data
    for i in 0..10 {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("row_{i:03}"), format!("data_{i}"))
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Prepared range SELECT with params
    let stmt = qe
        .prepare("SELECT * WHERE key >= $1 AND key <= $2")
        .unwrap();
    let result = qe.execute(&stmt, &["row_003", "row_007"]).unwrap();

    if let QueryResult::Rows(rows) = result {
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0].0, "row_003");
        assert_eq!(rows[4].0, "row_007");
    } else {
        panic!("Expected Rows result");
    }
}

#[test]
fn test_prepared_select_count() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    for i in 0..5 {
        let mut batch = WriteBatch::new();
        batch.set(&format!("cnt_{i:03}"), format!("v{i}")).unwrap();
        db.commit_batch(&batch).unwrap();
    }

    let stmt = qe
        .prepare("SELECT COUNT WHERE key >= $1 AND key <= $2")
        .unwrap();
    let result = qe.execute(&stmt, &["cnt_001", "cnt_003"]).unwrap();

    if let QueryResult::Count(n) = result {
        assert_eq!(n, 3);
    } else {
        panic!("Expected Count result");
    }
}

#[test]
fn test_prepared_update() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    // Insert initial
    let mut batch = WriteBatch::new();
    batch.set("upd_key", "old_value".to_string()).unwrap();
    db.commit_batch(&batch).unwrap();

    // Prepared UPDATE
    let stmt = qe.prepare("UPDATE SET value = $1 WHERE key = $2").unwrap();
    let result = qe.execute(&stmt, &["new_value", "upd_key"]).unwrap();
    assert!(matches!(result, QueryResult::Affected(1)));

    let seq = db.get_seq();
    assert_eq!(
        db.find("upd_key", seq).unwrap(),
        Some("new_value".to_string())
    );
}

#[test]
fn test_prepared_delete() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    let mut batch = WriteBatch::new();
    batch.set("del_target", "exists".to_string()).unwrap();
    db.commit_batch(&batch).unwrap();

    let stmt = qe.prepare("DELETE WHERE key = $1").unwrap();
    let result = qe.execute(&stmt, &["del_target"]).unwrap();
    assert!(matches!(result, QueryResult::Affected(1)));

    let seq = db.get_seq();
    assert_eq!(db.find("del_target", seq).unwrap(), None);
}

#[test]
fn test_named_params() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    // Insert with named params
    let stmt = qe.prepare("INSERT :key :value").unwrap();
    assert_eq!(stmt.named_params.len(), 2);

    let result = qe
        .execute_named(&stmt, &[("key", "named_k"), ("value", "named_v")])
        .unwrap();
    assert!(matches!(result, QueryResult::Affected(1)));

    let seq = db.get_seq();
    assert_eq!(
        db.find("named_k", seq).unwrap(),
        Some("named_v".to_string())
    );
}

#[test]
fn test_plan_cache_hits() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db, 100);

    // First prepare → cache miss
    let _stmt1 = qe
        .prepare("SELECT * WHERE key >= $1 AND key <= $2")
        .unwrap();
    let (hits, misses, cached) = qe.cache_stats();
    assert_eq!(hits, 0);
    assert_eq!(misses, 1);
    assert_eq!(cached, 1);

    // Second prepare of SAME query → cache hit
    let _stmt2 = qe
        .prepare("SELECT * WHERE key >= $1 AND key <= $2")
        .unwrap();
    let (hits, misses, cached) = qe.cache_stats();
    assert_eq!(hits, 1);
    assert_eq!(misses, 1);
    assert_eq!(cached, 1);

    // Different query → cache miss
    let _stmt3 = qe.prepare("SELECT COUNT WHERE key = $1").unwrap();
    let (hits, misses, cached) = qe.cache_stats();
    assert_eq!(hits, 1);
    assert_eq!(misses, 2);
    assert_eq!(cached, 2);
}

#[test]
fn test_plan_cache_eviction() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db, 2); // tiny cache: 2 entries

    qe.prepare("SELECT * WHERE key = $1").unwrap();
    qe.prepare("SELECT COUNT WHERE key = $1").unwrap();

    let (_, _, cached) = qe.cache_stats();
    assert_eq!(cached, 2);

    // Third unique query should evict one
    qe.prepare("DELETE WHERE key = $1").unwrap();
    let (_, _, cached) = qe.cache_stats();
    assert_eq!(cached, 2); // still 2 (one was evicted)
}

#[test]
fn test_execute_query_oneshot() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    // One-shot: no params, literal values
    let r = qe.execute_query("INSERT hello world").unwrap();
    assert!(matches!(r, QueryResult::Affected(1)));

    let seq = db.get_seq();
    assert_eq!(db.find("hello", seq).unwrap(), Some("world".to_string()));
}

#[test]
fn test_select_with_limit_and_order() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db.clone(), 100);

    for i in 0..10 {
        let mut batch = WriteBatch::new();
        batch.set(&format!("ord_{i:03}"), format!("v{i}")).unwrap();
        db.commit_batch(&batch).unwrap();
    }

    let stmt = qe
        .prepare("SELECT * WHERE key >= $1 AND key <= $2 ORDER BY DESC LIMIT 3")
        .unwrap();
    let result = qe.execute(&stmt, &["ord_000", "ord_009"]).unwrap();

    if let QueryResult::Rows(rows) = result {
        assert_eq!(rows.len(), 3);
        // DESC order: ord_009 first
        assert_eq!(rows[0].0, "ord_009");
        assert_eq!(rows[2].0, "ord_007");
    } else {
        panic!("Expected Rows");
    }
}

#[test]
fn test_missing_param_error() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db, 100);

    let stmt = qe.prepare("INSERT $1 $2").unwrap();
    // Only provide 1 param instead of 2
    let result = qe.execute(&stmt, &["only_key"]);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("Missing parameter $2"), "Error: {err}");
}

#[test]
fn test_cache_clear() {
    let (db, _dir) = create_test_db();
    let qe = QueryEngine::new(db, 100);

    qe.prepare("SELECT * WHERE key = $1").unwrap();
    qe.prepare("DELETE WHERE key = $1").unwrap();

    let (_, _, cached) = qe.cache_stats();
    assert_eq!(cached, 2);

    qe.clear_cache();
    let (hits, misses, cached) = qe.cache_stats();
    assert_eq!(cached, 0);
    assert_eq!(hits, 0);
    assert_eq!(misses, 0);
}

// ═══════════════════════════════════════════════════════════════════════
// Online Schema Evolution Tests
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::schema::*;

fn create_test_schema_manager() -> (
    Arc<OmniKV>,
    Arc<IndexManager>,
    SchemaManager,
    tempfile::TempDir,
) {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let manifest = dir
        .path()
        .join("schema_manifest")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("schema_wal").to_string_lossy().to_string();
    let db = OmniKV::open(&manifest, &wal).expect("open");
    let im = Arc::new(IndexManager::new(db.clone()));
    let sm = SchemaManager::new(db.clone(), im.clone());
    (db, im, sm, dir)
}

#[test]
fn test_schema_version_starts_at_zero() {
    let (_db, _im, sm, _dir) = create_test_schema_manager();
    assert_eq!(sm.current_version().unwrap(), 0);
}

#[test]
fn test_schema_create_index_migration() {
    let (db, im, sm, _dir) = create_test_schema_manager();

    // Insert some documents BEFORE the index exists
    for i in 0..5 {
        let doc = serde_json::json!({"email": format!("user{}@test.com", i)});
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("users:{i}"), serde_json::to_string(&doc).unwrap())
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Create migration
    let m1 = create_index_migration(
        1,
        "Add email index",
        "users_email_idx",
        "users",
        vec![("email".to_string(), IndexFieldType::String)],
        false,
    );

    // Apply migration — should create index AND backfill existing data
    sm.migrate_up(&m1).unwrap();

    assert_eq!(sm.current_version().unwrap(), 1);

    // Index should work for existing data
    let results = im
        .lookup("users_email_idx", &[serde_json::json!("user2@test.com")])
        .unwrap();
    assert_eq!(results.len(), 1);
}

#[test]
fn test_schema_rollback() {
    let (_db, im, sm, _dir) = create_test_schema_manager();

    let m1 = create_index_migration(
        1,
        "Add index",
        "rollback_idx",
        "items",
        vec![("name".to_string(), IndexFieldType::String)],
        false,
    );

    sm.migrate_up(&m1).unwrap();
    assert_eq!(sm.current_version().unwrap(), 1);

    // Index should exist
    let indexes = im.list_indexes("items").unwrap();
    assert_eq!(indexes.len(), 1);

    // Rollback
    sm.migrate_down(&m1).unwrap();
    assert_eq!(sm.current_version().unwrap(), 0);

    // Index should be gone
    let indexes = im.list_indexes("items").unwrap();
    assert_eq!(indexes.len(), 0);
}

#[test]
fn test_schema_add_field_backfill() {
    let (db, _im, sm, _dir) = create_test_schema_manager();

    // Insert documents without "active" field
    for i in 0..3 {
        let doc = serde_json::json!({"name": format!("user{}", i)});
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("profiles:{i}"),
                serde_json::to_string(&doc).unwrap(),
            )
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }

    // Migration: add "active" field with default true
    let m1 = add_field_migration(
        1,
        "Add active field",
        "profiles",
        "active",
        serde_json::json!(true),
    );
    sm.migrate_up(&m1).unwrap();

    // Verify backfill
    let seq = db.get_seq();
    let val = db.find("profiles:1", seq).unwrap().unwrap();
    let doc: serde_json::Value = serde_json::from_str(&val).unwrap();
    assert_eq!(doc["active"], serde_json::json!(true));
    assert_eq!(doc["name"], serde_json::json!("user1"));
}

#[test]
fn test_schema_rename_field() {
    let (db, _im, sm, _dir) = create_test_schema_manager();

    let doc = serde_json::json!({"username": "alice", "age": 25});
    let mut batch = WriteBatch::new();
    batch
        .set("accounts:1", serde_json::to_string(&doc).unwrap())
        .unwrap();
    db.commit_batch(&batch).unwrap();

    let m1 = rename_field_migration(
        1,
        "Rename username to display_name",
        "accounts",
        "username",
        "display_name",
    );
    sm.migrate_up(&m1).unwrap();

    let seq = db.get_seq();
    let val = db.find("accounts:1", seq).unwrap().unwrap();
    let updated: serde_json::Value = serde_json::from_str(&val).unwrap();
    assert_eq!(updated["display_name"], serde_json::json!("alice"));
    assert!(updated.get("username").is_none());

    // Rollback should reverse it
    sm.migrate_down(&m1).unwrap();
    let val2 = db.find("accounts:1", db.get_seq()).unwrap().unwrap();
    let reverted: serde_json::Value = serde_json::from_str(&val2).unwrap();
    assert_eq!(reverted["username"], serde_json::json!("alice"));
    assert!(reverted.get("display_name").is_none());
}

#[test]
fn test_schema_migrate_to_target() {
    let (_db, _im, sm, _dir) = create_test_schema_manager();

    let migrations = vec![
        create_index_migration(
            1,
            "idx1",
            "idx_a",
            "coll",
            vec![("f1".to_string(), IndexFieldType::String)],
            false,
        ),
        create_index_migration(
            2,
            "idx2",
            "idx_b",
            "coll",
            vec![("f2".to_string(), IndexFieldType::Integer)],
            false,
        ),
        create_index_migration(
            3,
            "idx3",
            "idx_c",
            "coll",
            vec![("f3".to_string(), IndexFieldType::Float)],
            false,
        ),
    ];

    // Migrate to v2 (skip v3)
    sm.migrate_to(&migrations, 2).unwrap();
    assert_eq!(sm.current_version().unwrap(), 2);

    // Migrate to v3
    sm.migrate_to(&migrations, 3).unwrap();
    assert_eq!(sm.current_version().unwrap(), 3);

    // Rollback to v1
    sm.migrate_to(&migrations, 1).unwrap();
    assert_eq!(sm.current_version().unwrap(), 1);
}

#[test]
fn test_schema_idempotent_replay() {
    let (_db, _im, sm, _dir) = create_test_schema_manager();

    let m1 = create_index_migration(
        1,
        "Idempotent test",
        "idem_idx",
        "things",
        vec![("name".to_string(), IndexFieldType::String)],
        false,
    );

    // Apply twice — second should be no-op
    sm.migrate_up(&m1).unwrap();
    sm.migrate_up(&m1).unwrap(); // Should not error

    assert_eq!(sm.current_version().unwrap(), 1);
}

#[test]
fn test_schema_migration_log() {
    let (_db, _im, sm, _dir) = create_test_schema_manager();

    let m1 = create_index_migration(
        1,
        "First",
        "log_idx1",
        "c",
        vec![("f".to_string(), IndexFieldType::String)],
        false,
    );
    let m2 = create_index_migration(
        2,
        "Second",
        "log_idx2",
        "c",
        vec![("g".to_string(), IndexFieldType::Integer)],
        false,
    );

    sm.migrate_up(&m1).unwrap();
    sm.migrate_up(&m2).unwrap();

    let log = sm.migration_log().unwrap();
    assert_eq!(log.len(), 2);
    assert_eq!(log[0].version, 1);
    assert_eq!(log[0].state, MigrationState::Applied);
    assert_eq!(log[1].version, 2);
    assert_eq!(log[1].description, "Second");
}

#[test]
fn test_schema_migration_status() {
    let (_db, _im, sm, _dir) = create_test_schema_manager();

    let m1 = create_index_migration(
        1,
        "Status test",
        "status_idx",
        "c",
        vec![("f".to_string(), IndexFieldType::String)],
        false,
    );

    // Before migration
    assert!(sm.migration_status(1).unwrap().is_none());

    sm.migrate_up(&m1).unwrap();

    let status = sm.migration_status(1).unwrap().unwrap();
    assert_eq!(status.state, MigrationState::Applied);
    assert!(status.applied_at > 0);
}

// ═══════════════════════════════════════════════════════════════════════
// Production Hardening Tests (Items 1-5)
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::hardening::{GroupCommitEngine, RateLimiter};

#[test]
fn test_group_commit_single_writer() {
    let engine = GroupCommitEngine::new(100); // 100µs wait

    let guard = engine.join_group().unwrap();
    assert!(guard.is_leader, "Single writer should be the leader");

    // Simulate fsync
    guard.mark_synced(Ok(()));

    let (committed, pending) = engine.stats();
    assert_eq!(committed, 1);
    assert_eq!(pending, 0);
}

#[test]
fn test_group_commit_multiple_epochs() {
    let engine = GroupCommitEngine::new(50);

    // First group
    let g1 = engine.join_group().unwrap();
    assert!(g1.is_leader);
    g1.mark_synced(Ok(()));

    // Second group
    let g2 = engine.join_group().unwrap();
    assert!(g2.is_leader);
    g2.mark_synced(Ok(()));

    let (committed, _) = engine.stats();
    assert_eq!(committed, 2);
}

#[test]
fn test_rate_limiter_allows_burst() {
    let rl = RateLimiter::new(10.0, 5, 1000); // 10/sec, burst 5

    // Should allow 5 requests immediately (burst)
    for i in 0..5 {
        let result = rl.try_acquire("user1");
        assert!(result.is_ok(), "Request {i} should succeed");
    }

    // 6th should be rate limited
    let result = rl.try_acquire("user1");
    assert!(result.is_err(), "6th request should be rate limited");
}

#[test]
fn test_rate_limiter_per_user_isolation() {
    let rl = RateLimiter::new(10.0, 3, 1000);

    // User A uses all burst
    for _ in 0..3 {
        rl.try_acquire("user_a").unwrap();
    }
    assert!(rl.try_acquire("user_a").is_err());

    // User B should still have full burst
    for _ in 0..3 {
        rl.try_acquire("user_b").unwrap();
    }
}

#[test]
fn test_rate_limiter_retry_after() {
    let rl = RateLimiter::new(10.0, 1, 1000);

    rl.try_acquire("user1").unwrap(); // use the one token

    let err = rl.try_acquire("user1").unwrap_err();
    assert!(err > 0, "retry_after_ms should be positive: {err}");
    assert!(err <= 200, "retry_after should be reasonable: {err}ms");
}

#[test]
fn test_rate_limiter_eviction() {
    let rl = RateLimiter::new(100.0, 10, 3); // max 3 tracked users

    rl.try_acquire("u1").unwrap();
    rl.try_acquire("u2").unwrap();
    rl.try_acquire("u3").unwrap();
    assert_eq!(rl.tracked_users(), 3);

    // 4th user should trigger eviction
    rl.try_acquire("u4").unwrap();
    assert_eq!(rl.tracked_users(), 3); // still 3 (one evicted)
}

#[test]
fn test_rate_limiter_reset() {
    let rl = RateLimiter::new(10.0, 2, 1000);

    rl.try_acquire("u1").unwrap();
    rl.try_acquire("u1").unwrap();
    assert!(rl.try_acquire("u1").is_err());

    // Reset should give full burst back
    rl.reset_user("u1");
    assert!(rl.try_acquire("u1").is_ok());
}

#[test]
fn test_pooled_client_creation() {
    // Verify that the pooled client builds without panicking
    let client = omni_engine::hardening::create_pooled_client(16, 5, 60);
    // Client should be usable (won't connect, but construction succeeds)
    drop(client);

    let default_client = omni_engine::hardening::default_raft_client();
    drop(default_client);
}

#[test]
fn test_error_handling_no_panics() {
    // Verify that serialization and timestamp operations don't panic
    let (db, _dir) = create_test_db();

    // TTL path uses unwrap_or_default for system clock
    let mut batch = WriteBatch::new();
    batch
        .set_with_ttl("ttl_test", "value".to_string(), 3600)
        .unwrap();
    db.commit_batch(&batch).unwrap();

    // Manifest save uses proper error propagation
    let seq = db.get_seq();
    let val = db.find("ttl_test", seq).unwrap();
    assert_eq!(val, Some("value".to_string()));
}

// ═══════════════════════════════════════════════════════════════════════
// Jepsen/Chaos Testing (Item 10)
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::chaos;

#[test]
fn test_chaos_crash_recovery() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let manifest = dir
        .path()
        .join("chaos_manifest")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("chaos_wal").to_string_lossy().to_string();

    let result = chaos::test_crash_recovery(&manifest, &wal);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_concurrent_ww_conflicts() {
    let (db, _dir) = create_test_db();
    let result = chaos::test_concurrent_ww_conflicts(db, 4, 10);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_write_skew_detection() {
    let (db, _dir) = create_test_db();
    let result = chaos::test_write_skew_detection(db);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_data_integrity() {
    let (db, _dir) = create_test_db();
    let result = chaos::test_data_integrity(db, 50);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_monotonic_sequences() {
    let (db, _dir) = create_test_db();
    let result = chaos::test_monotonic_sequences(db, 4, 25);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_concurrent_stress() {
    let (db, _dir) = create_test_db();
    let result = chaos::test_concurrent_stress(db);
    assert!(
        result.passed,
        "CHAOS FAIL: {} — {}",
        result.test_name, result.details
    );
    assert_eq!(result.anomalies_detected, 0);
}

#[test]
fn test_chaos_run_all() {
    let mut results = Vec::new();

    // Each test gets its own DB to prevent cross-pollution
    let dir1 = tempfile::TempDir::new().expect("tempdir");
    let m1 = dir1.path().join("m").to_string_lossy().to_string();
    let w1 = dir1.path().join("w").to_string_lossy().to_string();
    results.push(chaos::test_crash_recovery(&m1, &w1));

    let (db2, _d2) = create_test_db();
    results.push(chaos::test_concurrent_ww_conflicts(db2, 4, 10));

    let (db3, _d3) = create_test_db();
    results.push(chaos::test_write_skew_detection(db3));

    let (db4, _d4) = create_test_db();
    results.push(chaos::test_data_integrity(db4, 50));

    let (db5, _d5) = create_test_db();
    results.push(chaos::test_monotonic_sequences(db5, 4, 25));

    let (db6, _d6) = create_test_db();
    results.push(chaos::test_concurrent_stress(db6));

    let total = results.len();
    let passed = results.iter().filter(|r| r.passed).count();
    let failed: Vec<_> = results.iter().filter(|r| !r.passed).collect();

    for f in &failed {
        eprintln!(
            "CHAOS FAILURE: {} — anomalies={} details={}",
            f.test_name, f.anomalies_detected, f.details
        );
    }

    assert_eq!(passed, total, "Chaos suite: {passed}/{total} passed");
}

// ═══════════════════════════════════════════════════════════════════════
// Distributed Transactions (2PC) Tests
// ═══════════════════════════════════════════════════════════════════════

use omni_engine::dist_txn::*;

#[test]
fn test_2pc_coordinator_lifecycle() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db, 5000);

    let txn_id = coord.begin().unwrap();
    assert_eq!(txn_id.0, 1); // node_id
    assert_eq!(coord.active_count(), 1);

    coord
        .add_write(txn_id, 2, "key_a".into(), Some("val_a".into()), 0)
        .unwrap();
    coord
        .add_write(txn_id, 3, "key_b".into(), Some("val_b".into()), 0)
        .unwrap();

    let participants = coord.prepare(txn_id).unwrap();
    assert_eq!(participants.len(), 2);
    assert!(participants.contains(&2));
    assert!(participants.contains(&3));

    assert_eq!(coord.get_state(txn_id), Some(DistTxnState::WaitingForVotes));
}

#[test]
fn test_2pc_coordinator_sequence_resumes_after_reopen() {
    let dir = TempDir::new().expect("tempdir");
    let manifest = dir
        .path()
        .join("test_manifest")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("test_wal").to_string_lossy().to_string();

    {
        let db = OmniKV::open(&manifest, &wal).expect("open");
        let coordinator = TwoPhaseCoordinator::new(7, db, 5000);
        let first = coordinator.begin().unwrap();
        assert_eq!(first, (7, 1));
    }

    let reopened_db = OmniKV::open(&manifest, &wal).expect("reopen");
    let reopened_coordinator = TwoPhaseCoordinator::new(7, reopened_db.clone(), 5000);
    let second = reopened_coordinator.begin().unwrap();
    assert_eq!(second, (7, 2));
    reopened_coordinator
        .add_write(second, 8, "sequence_key".into(), Some("value".into()), 0)
        .unwrap();
    reopened_coordinator.prepare(second).unwrap();

    let next_coordinator = TwoPhaseCoordinator::new(7, reopened_db, 5000);
    assert_eq!(next_coordinator.begin().unwrap(), (7, 3));
}

#[test]
fn test_2pc_single_node_commit() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);
    let participant = TwoPhaseParticipant::new(2, db.clone());

    // Begin and add writes
    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 2, "dist_key1".into(), Some("dist_val1".into()), 0)
        .unwrap();

    // Prepare
    let participants = coord.prepare(txn_id).unwrap();
    assert_eq!(participants, vec![2]);

    // Participant prepares and votes
    let writes = coord.get_participant_writes(txn_id, 2).unwrap();
    let result = participant.prepare(txn_id, &writes);
    assert_eq!(result.vote, Vote::Commit);
    assert_eq!(participant.prepared_count(), 1);

    // Coordinator receives vote → decides COMMIT
    let state = coord.receive_vote(txn_id, result).unwrap();
    assert_eq!(state, DistTxnState::Committing);

    // Participant commits
    let commit_seq = participant.commit(txn_id).unwrap();
    assert!(commit_seq > 0);
    assert_eq!(participant.prepared_count(), 0);

    // Coordinator finalizes
    coord.finalize_commit(txn_id).unwrap();
    assert_eq!(coord.active_count(), 0);

    // Verify data is readable
    let val = db.find("dist_key1", db.get_seq()).unwrap();
    assert_eq!(val, Some("dist_val1".to_string()));
}

#[test]
fn test_2pc_multi_node_commit() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);
    let p1 = TwoPhaseParticipant::new(2, db.clone());
    let p2 = TwoPhaseParticipant::new(3, db.clone());

    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 2, "node2_key".into(), Some("node2_val".into()), 0)
        .unwrap();
    coord
        .add_write(txn_id, 3, "node3_key".into(), Some("node3_val".into()), 0)
        .unwrap();

    coord.prepare(txn_id).unwrap();

    // Both participants vote COMMIT
    let writes2 = coord.get_participant_writes(txn_id, 2).unwrap();
    let r1 = p1.prepare(txn_id, &writes2);
    assert_eq!(r1.vote, Vote::Commit);

    let state = coord.receive_vote(txn_id, r1).unwrap();
    assert_eq!(state, DistTxnState::WaitingForVotes); // still waiting for p2

    let writes3 = coord.get_participant_writes(txn_id, 3).unwrap();
    let r2 = p2.prepare(txn_id, &writes3);
    assert_eq!(r2.vote, Vote::Commit);

    let state = coord.receive_vote(txn_id, r2).unwrap();
    assert_eq!(state, DistTxnState::Committing); // all votes in

    // Both commit
    p1.commit(txn_id).unwrap();
    p2.commit(txn_id).unwrap();
    coord.finalize_commit(txn_id).unwrap();

    // Verify both writes
    let seq = db.get_seq();
    assert_eq!(
        db.find("node2_key", seq).unwrap(),
        Some("node2_val".to_string())
    );
    assert_eq!(
        db.find("node3_key", seq).unwrap(),
        Some("node3_val".to_string())
    );
}

#[test]
fn test_2pc_participant_abort() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);
    let p1 = TwoPhaseParticipant::new(2, db.clone());
    let _p2 = TwoPhaseParticipant::new(3, db);

    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 2, "abort_key1".into(), Some("v1".into()), 0)
        .unwrap();
    // A second write on a different key
    coord
        .add_write(txn_id, 3, "abort_key2".into(), Some("v2".into()), 0)
        .unwrap();

    coord.prepare(txn_id).unwrap();

    // P1 votes COMMIT
    let writes2 = coord.get_participant_writes(txn_id, 2).unwrap();
    let r1 = p1.prepare(txn_id, &writes2);
    assert_eq!(r1.vote, Vote::Commit);
    coord.receive_vote(txn_id, r1).unwrap();

    // P2 votes ABORT (simulate by creating a manual abort vote)
    let abort_result = PrepareResult {
        node_id: 3,
        txn_id,
        vote: Vote::Abort("Simulated conflict".into()),
        prepare_seq: 0,
    };
    let result = coord.receive_vote(txn_id, abort_result);
    assert!(result.is_err()); // Transaction aborted

    // Cleanup
    p1.abort(txn_id).unwrap();
    assert_eq!(p1.prepared_count(), 0);
}

#[test]
fn test_2pc_coordinator_abort() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db, 5000);

    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 2, "will_abort".into(), Some("nope".into()), 0)
        .unwrap();

    // Abort before prepare
    let participants = coord.abort(txn_id).unwrap();
    assert_eq!(participants, vec![2]);
    assert_eq!(coord.active_count(), 0);
}

#[test]
fn test_2pc_timeout_detection() {
    let (db, _dir) = create_test_db();
    // Very short timeout (1ms)
    let coord = TwoPhaseCoordinator::new(1, db, 1);

    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 2, "timeout_key".into(), Some("v".into()), 0)
        .unwrap();
    coord.prepare(txn_id).unwrap();

    // Wait for timeout
    std::thread::sleep(std::time::Duration::from_millis(50));

    let timed_out = coord.check_timeouts();
    assert!(
        timed_out.contains(&txn_id),
        "a millisecond timeout should expire after the wait"
    );
    assert_eq!(coord.active_count(), 1); // remains active until explicitly aborted
}

#[test]
fn test_2pc_prepared_tracking() {
    let (db, _dir) = create_test_db();
    let participant = TwoPhaseParticipant::new(1, db);

    let txn1 = (1, 100);
    let txn2 = (1, 200);

    let writes1 = vec![DistWrite {
        node_id: 1,
        key: "prep1".into(),
        value: Some("v1".into()),
        ttl: 0,
    }];
    let writes2 = vec![DistWrite {
        node_id: 1,
        key: "prep2".into(),
        value: Some("v2".into()),
        ttl: 0,
    }];

    participant.prepare(txn1, &writes1);
    participant.prepare(txn2, &writes2);
    assert_eq!(participant.prepared_count(), 2);

    participant.commit(txn1).unwrap();
    assert_eq!(participant.prepared_count(), 1);

    participant.abort(txn2).unwrap();
    assert_eq!(participant.prepared_count(), 0);
}

#[test]
fn test_2pc_recovery_log() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);
    let participant = TwoPhaseParticipant::new(2, db.clone());

    let txn_id = coord.begin().unwrap();
    coord
        .add_write(
            txn_id,
            2,
            "recovery_key".into(),
            Some("recovery_val".into()),
            0,
        )
        .unwrap();
    coord.prepare(txn_id).unwrap();

    // Verify PREPARE log was written
    let seq = db.get_seq();
    let log_key = format!("__2PC_LOG__/{}_{}/PREPARE", txn_id.0, txn_id.1);
    let log_entry = db.find(&log_key, seq).unwrap();
    assert!(log_entry.is_some(), "PREPARE log should exist");

    // Participant prepares
    let writes = coord.get_participant_writes(txn_id, 2).unwrap();
    let result = participant.prepare(txn_id, &writes);
    coord.receive_vote(txn_id, result).unwrap();

    // Verify COMMIT log was written
    let seq = db.get_seq();
    let commit_key = format!("__2PC_LOG__/{}_{}/COMMIT", txn_id.0, txn_id.1);
    let commit_entry = db.find(&commit_key, seq).unwrap();
    assert!(commit_entry.is_some(), "COMMIT log should exist");
}

#[test]
fn test_2pc_terminal_decisions_cannot_be_reversed_after_recovery() {
    let (db, _dir) = create_test_db();
    let participant = TwoPhaseParticipant::new(2, db.clone());
    let aborted = (1, 101);
    let committed = (1, 102);
    let writes = vec![DistWrite {
        node_id: 2,
        key: "decision_key".into(),
        value: Some("value".into()),
        ttl: 0,
    }];
    assert!(matches!(
        participant.prepare(aborted, &writes).vote,
        Vote::Commit
    ));
    participant.abort(aborted).unwrap();
    assert!(
        participant.commit(aborted).is_err(),
        "ABORT must be terminal"
    );
    assert_eq!(db.find("decision_key", db.get_seq()).unwrap(), None);

    assert!(matches!(
        participant.prepare(committed, &writes).vote,
        Vote::Commit
    ));
    let sequence = participant.commit(committed).unwrap();
    assert!(
        participant.abort(committed).is_err(),
        "COMMIT must be terminal"
    );
    let recovered = TwoPhaseParticipant::new(2, db.clone());
    assert_eq!(recovered.commit(committed).unwrap(), sequence);
    assert!(recovered.commit(aborted).is_err());
    assert_eq!(
        db.find("decision_key", db.get_seq()).unwrap(),
        Some("value".into())
    );
}

#[test]
fn test_2pc_prepared_reservation_blocks_local_ssi_and_commit_records_history() {
    let (db, _dir) = create_test_db();
    let mgr = omni_engine::transaction::TransactionManager::new(db.clone());
    let participant = TwoPhaseParticipant::new(1, db.clone());
    let txn_2pc = (9, 1);
    let writes = vec![DistWrite {
        node_id: 1,
        key: "shared_key".into(),
        value: Some("from_2pc".into()),
        ttl: 0,
    }];

    let mut blocked_while_prepared = mgr.begin();
    mgr.set(
        &mut blocked_while_prepared,
        "shared_key",
        "local_while_prepared".into(),
    )
    .unwrap();

    let mut blocked_after_commit = mgr.begin();
    mgr.set(
        &mut blocked_after_commit,
        "shared_key",
        "local_after_commit".into(),
    )
    .unwrap();

    let prep = participant.prepare(txn_2pc, &writes);
    assert!(matches!(prep.vote, Vote::Commit));

    let mut direct_batch = WriteBatch::new();
    direct_batch
        .set("shared_key", "direct_overwrite".into())
        .unwrap();
    assert!(
        db.commit_batch(&direct_batch).is_err(),
        "direct commit_batch must reject keys held by a prepared 2PC txn"
    );
    assert!(
        mgr.commit(&mut blocked_while_prepared).is_err(),
        "local SSI commit must abort while key is prepared by 2PC"
    );
    assert_eq!(
        blocked_while_prepared.state,
        omni_engine::transaction::TxnState::Aborted
    );

    participant.commit(txn_2pc).unwrap();
    assert_eq!(
        db.find("shared_key", db.get_seq()).unwrap().as_deref(),
        Some("from_2pc")
    );
    assert!(
        mgr.commit(&mut blocked_after_commit).is_err(),
        "local SSI txn started before 2PC commit must conflict with recorded SsiHistory"
    );
    assert!(
        db.commit_batch(&direct_batch).is_ok(),
        "direct commit_batch succeeds once 2PC releases its reservation"
    );
    assert_eq!(
        db.find("shared_key", db.get_seq()).unwrap().as_deref(),
        Some("direct_overwrite")
    );
}

#[test]
fn test_2pc_coordinator_retains_unacknowledged_aborts() {
    let (db, _dir) = create_test_db();
    let coord = TwoPhaseCoordinator::new(1, db, 5000);
    let txn_id = coord.begin().unwrap();
    coord
        .add_write(txn_id, 10, "k_abort".into(), Some("v".into()), 0)
        .unwrap();
    coord.prepare(txn_id).unwrap();
    let _ = coord.receive_vote(
        txn_id,
        PrepareResult {
            node_id: 10,
            txn_id,
            vote: Vote::Abort("conflict".into()),
            prepare_seq: 0,
        },
    );

    let recovered = coord.recover().unwrap();
    assert!(
        recovered
            .iter()
            .any(|(id, state, parts)| *id == txn_id && state == "ABORT" && parts == &vec![10]),
        "recover() must include unacknowledged ABORT decisions: {recovered:?}"
    );
    assert_eq!(
        coord.gc_completed_logs(0).unwrap(),
        0,
        "gc_completed_logs must retain unacknowledged ABORT records"
    );

    coord.finalize_abort(txn_id).unwrap();
    assert!(
        !coord
            .recover()
            .unwrap()
            .iter()
            .any(|(id, _, _)| *id == txn_id),
        "completed ABORT must no longer be reported by recover()"
    );
}

#[test]
fn test_2pc_failed_commit_log_write_is_recoverable_and_participant_retries_release_reservations() {
    let (db, _dir) = create_test_db();
    for i in 0..2 {
        let mut seed = WriteBatch::new();
        seed.set(&format!("seed_l0_{i}"), "v".into()).unwrap();
        db.commit_batch(&seed).unwrap();
        db.compact_sstables().unwrap();
    }

    let stall_policy = omni_engine::CompactionPolicy {
        l0_compaction_trigger: 1,
        l1_compaction_trigger: 1,
        l0_write_stall_threshold: 2,
        write_stall_wait_attempts: 1,
        write_stall_wait_ms: 1,
    };
    let normal_policy = omni_engine::CompactionPolicy::default();

    let coord = TwoPhaseCoordinator::new(1, db.clone(), 5000);

    db.set_compaction_policy(stall_policy).unwrap();
    assert!(
        coord.begin().is_err(),
        "begin must fail when HWM persistence fails"
    );
    assert_eq!(coord.active_count(), 0);
    db.set_compaction_policy(normal_policy).unwrap();

    let txn_retry = coord.begin().unwrap();
    coord
        .add_write(txn_retry, 10, "k1".into(), Some("v1".into()), 0)
        .unwrap();
    coord.prepare(txn_retry).unwrap();

    db.set_compaction_policy(stall_policy).unwrap();
    let vote = PrepareResult {
        node_id: 10,
        txn_id: txn_retry,
        vote: Vote::Commit,
        prepare_seq: 1,
    };
    assert!(
        coord.receive_vote(txn_retry, vote.clone()).is_err(),
        "COMMIT log write should fail under write stall"
    );
    db.set_compaction_policy(normal_policy).unwrap();
    assert_eq!(
        coord.receive_vote(txn_retry, vote).unwrap(),
        DistTxnState::Committing,
        "replaying affirmative vote must recover COMMIT persistence"
    );
    assert!(
        coord.abort(txn_retry).is_err(),
        "abort must be rejected once COMMIT is durable"
    );
    coord.finalize_commit(txn_retry).unwrap();

    let txn_abort = coord.begin().unwrap();
    coord
        .add_write(txn_abort, 10, "k2".into(), Some("v2".into()), 0)
        .unwrap();
    coord.prepare(txn_abort).unwrap();
    db.set_compaction_policy(stall_policy).unwrap();
    assert!(
        coord
            .receive_vote(
                txn_abort,
                PrepareResult {
                    node_id: 10,
                    txn_id: txn_abort,
                    vote: Vote::Commit,
                    prepare_seq: 1,
                },
            )
            .is_err()
    );
    db.set_compaction_policy(normal_policy).unwrap();
    assert_eq!(coord.abort(txn_abort).unwrap(), vec![10]);

    let participant = TwoPhaseParticipant::new(10, db.clone());
    let p_txn = (1, 900);
    let writes = vec![DistWrite {
        node_id: 10,
        key: "lingering_key".into(),
        value: Some("v".into()),
        ttl: 0,
    }];
    assert_eq!(participant.prepare(p_txn, &writes).vote, Vote::Commit);
    participant.commit(p_txn).unwrap();
    assert!(participant.commit(p_txn).is_ok());
    let mut plain = WriteBatch::new();
    plain.set("lingering_key", "plain_ok".into()).unwrap();
    assert!(db.commit_batch(&plain).is_ok());
}
