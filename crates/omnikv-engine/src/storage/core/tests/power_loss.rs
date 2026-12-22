use super::{CommitTrace, OmniKV, WriteBatch, run_queued};
use crate::Manifest;
use crate::failpoints::FailRegistry;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BEFORE_HEAP: &str = "heap::sync_data";
const AFTER_HEAP: &str = "heap::after_sync_data";
const AFTER_WAL: &str = "wal::after_sync_data";
const CUTS: [&str; 3] = [BEFORE_HEAP, AFTER_HEAP, AFTER_WAL];
const DIR: &str = "OMNIKV_REUSE_POWER_LOSS_DIR";
const CUT: &str = "OMNIKV_REUSE_POWER_LOSS_CUT";
const CUT_EXIT: i32 = 73;

fn open(dir: &Path) -> Arc<OmniKV> {
    OmniKV::open(
        dir.join("manifest").to_str().unwrap(),
        dir.join("wal").to_str().unwrap(),
    )
    .unwrap()
}

fn run_writer(dir: &Path, cut: &str) {
    let db = open(dir);
    let heap = db.load_roots().manifest.heap_path.clone();
    let registry = FailRegistry::new();
    let steps = Arc::new(Mutex::new(0));
    // Each file advances independently, only after its own successful sync.
    for (point, files) in [
        (BEFORE_HEAP, None),
        (AFTER_HEAP, Some((heap.into(), dir.join("stable.heap")))),
        (AFTER_WAL, Some((dir.join("wal"), dir.join("stable.wal")))),
    ] {
        let steps = Arc::clone(&steps);
        let selected = point == cut;
        registry.set_hook(point, move || {
            let mut step = steps.lock().unwrap();
            assert_eq!(point, CUTS[*step % CUTS.len()]);
            if let Some((live, stable)) = &files {
                fs::copy(live, stable).unwrap();
            }
            if *step >= CUTS.len() && selected {
                std::process::exit(CUT_EXIT);
            }
            *step += 1;
        });
    }

    let origin = Instant::now();
    let acks = run_queued(
        &db,
        ["a", "b", "c"],
        || {
            db.sync_group_commit_files(&mut CommitTrace::default())
                .unwrap()
        },
        |db, batch| {
            let (result, group, trace) = db.commit_batch_with_timeline(batch, origin);
            assert!(trace.windows.heap_sync.is_none() && trace.windows.wal_sync.is_none());
            let seq = result.unwrap();
            let group = group.unwrap();
            assert_eq!(group.epoch, 2);
            assert_eq!(trace.windows.sync_coverage.is_some(), group.leader);
            seq
        },
    );
    assert_eq!(db.group_commit.stats(), (2, 0));
    assert_eq!(*steps.lock().unwrap(), CUTS.len());
    fs::write(
        dir.join("acked"),
        acks.into_iter().max().unwrap().to_le_bytes(),
    )
    .unwrap();

    let mut next = WriteBatch::new();
    next.set("a", "replacement".into()).unwrap();
    next.delete("b").unwrap();
    next.set("d", "value".repeat(1024)).unwrap();
    db.commit_batch(&next).unwrap();
    panic!("commit returned before the cut at {cut}");
}

fn restore(live: &Path, stable: &Path, synced: bool) {
    let visible = fs::read(live).unwrap();
    let saved = fs::read(stable).unwrap();
    assert!(!saved.is_empty() && visible.starts_with(&saved), "{live:?}");
    assert_eq!(visible.len() == saved.len(), synced, "{live:?}");
    fs::write(live, saved).unwrap();
}

fn cut_power(path: &Path, cut: &str) {
    // Isolate the process-wide hooks and stop before rollback or publication.
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::core::tests::power_loss::recover_reused_prefix",
        ])
        .env(DIR, path)
        .env(CUT, cut)
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("worker timed out at {cut}");
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(status.code(), Some(CUT_EXIT), "{cut}");
    let manifest = Manifest::load(path.join("manifest").to_str().unwrap()).unwrap();
    restore(
        Path::new(&manifest.heap_path),
        &path.join("stable.heap"),
        cut != BEFORE_HEAP,
    );
    restore(
        &path.join("wal"),
        &path.join("stable.wal"),
        cut == AFTER_WAL,
    );
}

#[test]
fn recover_reused_prefix() {
    if let Some(dir) = std::env::var_os(DIR) {
        run_writer(Path::new(&dir), &std::env::var(CUT).unwrap());
        return;
    }

    for cut in CUTS {
        let dir = TempDir::new().unwrap();
        let path = dir.path();
        cut_power(path, cut);
        let acked = u64::from_le_bytes(fs::read(path.join("acked")).unwrap().try_into().unwrap());
        let db = open(path);
        let mut expected = ["a", "b", "c"]
            .map(|k| (k.to_owned(), k.to_owned()))
            .to_vec();
        assert_eq!(db.scan("a", "z", acked).unwrap(), expected, "{cut}");
        let mut recovered = acked;
        if cut == AFTER_WAL {
            expected = vec![
                ("a".into(), "replacement".into()),
                ("c".into(), "c".into()),
                ("d".into(), "value".repeat(1024)),
            ];
            recovered += 4; // Three records and their commit marker.
        }
        assert_eq!(db.scan("a", "z", db.get_seq()).unwrap(), expected, "{cut}");
        assert_eq!(db.latest_committed_seq(), recovered, "{cut}");
        let mut post = WriteBatch::new();
        post.set("e", "after".into()).unwrap();
        let seq = db.commit_batch(&post).unwrap();
        assert!(seq > recovered);
        drop(db);
        let db = open(path);
        expected.push(("e".to_owned(), "after".to_owned()));
        assert_eq!(db.scan("a", "z", db.get_seq()).unwrap(), expected, "{cut}");
        assert_eq!(db.latest_committed_seq(), seq);
    }
}
