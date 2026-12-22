//! Closed-loop writers sharing one local database.

use super::sustained::{ns, row};
use super::{BenchDb, LatencyTracker, Profile, command_output, per_second, unix_seconds};
use omni_engine::{CommitGroup, CommitTimeline, OmniKV, WriteBatch};
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::{OnceLock, mpsc};
use std::time::{Duration, Instant};

#[derive(Serialize)]
struct Call {
    writer: u32,
    key_index: u32,
    start_ns: u64,
    end_ns: u64,
    group: CommitGroup,
    #[serde(flatten)]
    timeline: CommitTimeline,
}

struct StartGate<'a>(&'a OnceLock<Option<Instant>>);

impl Drop for StartGate<'_> {
    fn drop(&mut self) {
        // Release waiting workers if setup fails before the common start.
        let _ = self.0.set(None);
    }
}

fn write_load(db: &OmniKV, writers: u32, count: u32) -> Vec<Call> {
    let start = OnceLock::new();
    std::thread::scope(|scope| {
        let gate = StartGate(&start);
        let (ready, waiting) = mpsc::channel();
        let mut handles = Vec::new();
        for writer in 0..writers {
            let ready = ready.clone();
            let start = &start;
            handles.push(scope.spawn(move || {
                let mut calls = Vec::with_capacity(count.div_ceil(writers) as usize);
                ready.send(()).unwrap();
                drop(ready);
                let Some(epoch) = *start.wait() else {
                    return calls;
                };
                for i in (writer..count).step_by(writers as usize) {
                    let (key, value) = row(i);
                    let mut batch = WriteBatch::new();
                    batch.set(&key, value).unwrap();
                    let start_ns = ns(epoch.elapsed());
                    let (result, group, timeline) = db.commit_batch_with_timeline(&batch, epoch);
                    let end_ns = ns(epoch.elapsed());
                    result.unwrap_or_else(|e| panic!("writer {writer} key {i}: {e}"));
                    calls.push(Call {
                        writer,
                        key_index: i,
                        start_ns,
                        end_ns,
                        group: group.expect("missing local group"),
                        timeline,
                    });
                }
                calls
            }));
        }
        drop(ready);
        assert_eq!(waiting.into_iter().count(), writers as usize);
        gate.0.set(Some(Instant::now())).unwrap();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    })
}

fn verify(bench: BenchDb, count: u32) {
    let BenchDb {
        _dir,
        root,
        wal,
        db,
    } = bench;
    drop(db);
    let db = OmniKV::open(
        &root.join("manifest.json").to_string_lossy(),
        &wal.to_string_lossy(),
    )
    .expect("reopen after concurrent writes");
    let seq = db.get_seq();
    for i in 0..count {
        let (key, value) = row(i);
        assert_eq!(
            db.find(&key, seq).unwrap(),
            Some(value),
            "mismatch for {key}"
        );
    }
}

pub fn run(profile: Profile, writers: u32) -> Value {
    let count = match profile {
        Profile::Smoke => 512,
        Profile::Standard => 20_000,
        Profile::StallCheck => unreachable!(),
    };
    let bench = BenchDb::new("group-commit");
    let calls = write_load(&bench.db, writers, count);
    assert_eq!(calls.len(), count as usize);
    let elapsed = calls.iter().map(|c| c.end_ns).max().unwrap();
    let mut latency = LatencyTracker::with_capacity(calls.len());
    let mut leaders = 0u32;
    let mut sync_pairs = 0u32;
    for call in &calls {
        latency.record(Duration::from_nanos(call.end_ns - call.start_ns));
        leaders += u32::from(call.group.leader);
        sync_pairs += u32::from(call.timeline.windows.wal_sync.is_some());
    }
    assert!(sync_pairs > 0 && sync_pairs <= leaders);
    verify(bench, count);
    json!({
        "name": "group-commit",
        "schema_version": 6,
        "generated_at_unix_seconds": unix_seconds(),
        "metadata": {
            "profile": profile.as_str(),
            "git_commit": command_output("git", &["rev-parse", "HEAD"]),
            "package_version": env!("CARGO_PKG_VERSION"),
            "os": std::env::consts::OS, "arch": std::env::consts::ARCH,
            "rustc_version": command_output("rustc", &["--version"]),
        },
        "writers": writers,
        "elapsed_ns": elapsed,
        "writes_per_sec": per_second(u64::from(count), Duration::from_nanos(elapsed)),
        "commit_us": latency.summary(),
        "sync_groups": leaders,
        "sync_pairs": sync_pairs,
        "reused_groups": leaders - sync_pairs,
        "followers": count - leaders,
        "writes_per_group": f64::from(count) / f64::from(leaders),
        "verified_after_reopen": count,
        "calls": calls
    })
}
