//! Time a foreground commit relative to the compaction worker window, including scheduling gaps.

use omni_engine::metrics_prometheus::COMPACTION_WRITE_LOCK_SECONDS;
use omni_engine::{OmniKV, WriteBatch};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn trial(trial: u32, base: bool) {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.json");
    let wal = dir.path().join("wal.bin");
    let open = || OmniKV::open(manifest.to_str().unwrap(), wal.to_str().unwrap()).unwrap();
    let db = open();
    for segment in 0..4 {
        for block in 0..10 {
            let mut batch = WriteBatch::new();
            for index in 0..1000 {
                let key = format!("key/{segment}/{block}/{index:04}");
                batch.set(&key, "x".repeat(64)).unwrap();
            }
            db.commit_batch(&batch).unwrap();
        }
        db.compact_sstables().unwrap();
        if base {
            db.compact_l0_to_l1().unwrap();
            if segment == 0 {
                db.compact_l1_to_l2().unwrap();
            }
        }
    }
    let stage = if base { "l1_to_base" } else { "l0_to_l1" };
    let counts = || (db.sstable_count(), db.l1_sstable_count());
    assert_eq!(counts(), if base { (0, 3) } else { (4, 0) });
    let mut write = WriteBatch::new();
    write.set("foreground", "committed".into()).unwrap();
    let lock = COMPACTION_WRITE_LOCK_SECONDS.with_label_values(&[stage]);
    let held_before = lock.get_sample_sum();
    let (tx, rx) = mpsc::sync_channel(1);
    let (offset, latency, window) = std::thread::scope(|scope| {
        let owner = &db;
        let worker = scope.spawn(move || {
            let start = Instant::now();
            tx.send(start).unwrap();
            if base {
                owner.compact_l1_to_l2().unwrap();
            } else {
                owner.compact_l0_to_l1().unwrap();
            }
            start.elapsed()
        });
        let start = rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(1).saturating_sub(start.elapsed()));
        let sent = Instant::now();
        db.commit_batch(&write).unwrap();
        let elapsed = sent.elapsed();
        (sent.duration_since(start), elapsed, worker.join().unwrap())
    });
    let held = Duration::from_secs_f64(lock.get_sample_sum() - held_before);
    assert_eq!(counts(), if base { (0, 0) } else { (0, 1) });
    drop(db);
    let db = open();
    let seq = db.get_seq();
    assert_eq!(
        db.find("foreground", seq).unwrap().as_deref(),
        Some("committed")
    );
    assert_eq!(db.find("key/0/0/0000", seq).unwrap(), Some("x".repeat(64)));
    assert_eq!(db.find("key/3/9/0999", seq).unwrap(), Some("x".repeat(64)));
    println!(
        "{trial},{},{},{},{},{},{}",
        offset.as_micros(),
        latency.as_micros(),
        window.as_micros(),
        held.as_micros(),
        offset < window,
        offset + latency < window,
    );
}

fn main() {
    println!(
        "trial,offset_us,commit_us,worker_window_us,mutex_us,started_in_worker_window,finished_in_worker_window"
    );
    let base = std::env::args().any(|arg| arg == "--base");
    for i in 1..=5 {
        trial(i, base);
    }
}
