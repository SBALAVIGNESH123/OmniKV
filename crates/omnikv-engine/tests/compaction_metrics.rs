use omni_engine::metrics_prometheus as metrics;
use omni_engine::{CompactionPolicy, OmniError, OmniKV, WriteBatch};
use std::path::Path;

fn size(path: impl AsRef<Path>) -> u64 {
    path.as_ref().metadata().unwrap().len()
}

fn output(stage: &str, file: &str) -> u64 {
    metrics::COMPACTION_OUTPUT_BYTES_TOTAL
        .with_label_values(&[stage, file])
        .get()
}

fn assert_output(stage: &str, tables: &[String], heap_bytes: u64) {
    let mut table_bytes = 0;
    let mut bloom_bytes = 0;
    for path in tables {
        table_bytes += size(path);
        bloom_bytes += size(Path::new(path).with_extension("bloom"));
    }
    assert_eq!(output(stage, "sstable"), table_bytes, "{stage}");
    assert_eq!(output(stage, "bloom"), bloom_bytes, "{stage}");
    assert_eq!(output(stage, "heap"), heap_bytes, "{stage}");
    assert!(
        metrics::COMPACTION_WRITE_LOCK_SECONDS
            .with_label_values(&[stage])
            .get_sample_count()
            > 0
    );
}

fn assert_backlog(db: &OmniKV, bytes: u64) {
    let text = metrics::render_metrics_for(db);
    let expected = format!("omnikv_compaction_backlog_bytes {bytes}");
    assert!(text.lines().any(|line| line == expected));
}

// Keep process-global Prometheus counters isolated in this test binary.
#[test]
fn compaction_metrics_match_published_files_and_committed_input() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.json");
    let wal = dir.path().join("wal.bin");
    let db = OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
    db.set_compaction_policy(CompactionPolicy {
        l0_compaction_trigger: 1,
        l1_compaction_trigger: 1,
        l0_write_stall_threshold: 2,
        write_stall_wait_attempts: 0,
        write_stall_wait_ms: 0,
    })
    .unwrap();
    let count = |outcome: &str| {
        metrics::COMMIT_BATCH_SECONDS
            .with_label_values(&[outcome])
            .get_sample_count()
    };
    let mut invalid = WriteBatch::new();
    invalid.set("__sys__/raft/test", "bad".into()).unwrap();
    assert!(db.commit_batch(&invalid).is_err());
    assert_eq!(count("error"), 1);
    assert_eq!(metrics::COMMITTED_LOGICAL_BYTES_TOTAL.get(), 0);

    let mut batch = WriteBatch::new();
    batch.set("key", "x".repeat(8192)).unwrap();
    batch.set("empty", String::new()).unwrap();
    batch.delete("old").unwrap();
    db.commit_batch(&batch).unwrap();
    db.compact_sstables().unwrap();
    let mut next = WriteBatch::new();
    next.set("a", "v".into()).unwrap();
    db.commit_batch(&next).unwrap();
    db.compact_sstables().unwrap();
    let logical = 3 + 8192 + 5 + 3 + 1 + 1;
    assert_eq!(metrics::COMMITTED_LOGICAL_BYTES_TOTAL.get(), logical);
    let l0 = db.load_roots().manifest.sstables.clone();
    assert_eq!(l0.len(), 2);
    assert_output("memtable_to_l0", &l0, 0);
    assert_backlog(&db, size(&l0[0]) + size(&l0[1]));
    assert!(matches!(db.commit_batch(&next), Err(OmniError::WriteStall)));
    assert_eq!(count("stall"), 1);
    assert_eq!(count("ok"), 2);
    assert_eq!(metrics::WRITE_STALL_WAIT_SECONDS.get_sample_count(), 1);
    assert_eq!(metrics::WRITE_STALLS_TOTAL.get(), 1);
    assert_eq!(metrics::COMMITTED_LOGICAL_BYTES_TOTAL.get(), logical);

    db.compact_l0_to_l1().unwrap();
    let l1 = db.load_roots().manifest.l1_sstables.clone();
    assert_eq!(l1.len(), 1);
    assert_output("l0_to_l1", &l1, 0);
    assert_eq!(
        metrics::COMPACTION_WRITE_LOCK_SECONDS
            .with_label_values(&["l0_to_l1"])
            .get_sample_count(),
        2
    );
    assert_backlog(&db, size(&l1[0]));
    db.compact_l0_to_l1().unwrap();
    assert_output("l0_to_l1", &l1, 0);
    db.compact_l1_to_l2().unwrap();
    assert_eq!(
        metrics::COMPACTION_WRITE_LOCK_SECONDS
            .with_label_values(&["l1_to_base"])
            .get_sample_count(),
        2
    );
    assert_output(
        "l1_to_base",
        std::slice::from_ref(&db.load_roots().manifest.base_path),
        0,
    );
    assert_backlog(&db, 0);
    db.run_garbage_collection().unwrap();
    let roots = db.load_roots();
    let heap = size(&roots.manifest.heap_path);
    assert!(heap > 0 && heap < logical);
    assert_output(
        "heap_gc",
        std::slice::from_ref(&roots.manifest.base_path),
        heap,
    );
    assert_eq!(metrics::COMMITTED_LOGICAL_BYTES_TOTAL.get(), logical);
    assert_eq!(
        db.find("key", db.get_seq()).unwrap(),
        Some("x".repeat(8192))
    );
}
