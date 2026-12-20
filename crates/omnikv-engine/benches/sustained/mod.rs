//! Fixed-rate writes with a single, joinable maintenance worker.

use super::{
    BenchDb, LatencyTracker, Profile, command_output, device_writes, per_second, unix_seconds,
    written_sectors,
};
use omni_engine::metrics_prometheus::{
    COMMITTED_LOGICAL_BYTES_TOTAL, COMPACTION_OUTPUT_BYTES_TOTAL, COMPACTION_WRITE_LOCK_SECONDS,
};
use omni_engine::{CompactionPolicy, OmniError, OmniKV, WriteBatch};
use rand::{
    SeedableRng,
    distr::{Alphanumeric, SampleString},
    rngs::StdRng,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::num::NonZeroU32;
use std::sync::mpsc::{self, TrySendError};
use std::time::{Duration, Instant};

#[derive(Serialize)]
struct Attempt {
    scheduled_ns: u64,
    start_ns: u64,
    end_ns: u64,
    stalled: bool,
}

#[derive(Serialize)]
struct Maintenance {
    stage: &'static str,
    start_ns: u64,
    end_ns: u64,
}

#[derive(Serialize, Debug, Default, PartialEq)]
struct Backlog {
    memtable_entries: usize,
    l0_tables: usize,
    l1_tables: usize,
}

fn backlog(db: &OmniKV) -> Backlog {
    Backlog {
        memtable_entries: db.memtable_size(),
        l0_tables: db.sstable_count(),
        l1_tables: db.l1_sstable_count(),
    }
}

fn ns(duration: Duration) -> u64 {
    duration
        .as_nanos()
        .try_into()
        .expect("duration exceeds u64 nanoseconds")
}

fn row(i: u32) -> (String, String) {
    let mut rng = StdRng::seed_from_u64(u64::from(i));
    (
        format!("sustained:{i:08}"),
        Alphanumeric.sample_string(&mut rng, 128),
    )
}

fn maintain(
    db: &OmniKV,
    policy: CompactionPolicy,
    epoch: Instant,
    events: &mut Vec<Maintenance>,
    drain: bool,
) {
    let mut record = |stage, run: fn(&OmniKV) -> Result<(), OmniError>| {
        let start_ns = ns(epoch.elapsed());
        run(db).unwrap_or_else(|error| panic!("{stage} failed: {error}"));
        events.push(Maintenance {
            stage,
            start_ns,
            end_ns: ns(epoch.elapsed()),
        });
    };
    if db.memtable_size() > 0 {
        record("memtable_to_l0", OmniKV::compact_sstables);
    }
    let (l0_trigger, l1_trigger) = if drain {
        (1, 1)
    } else {
        (policy.l0_compaction_trigger, policy.l1_compaction_trigger)
    };
    if db.sstable_count() >= l0_trigger {
        record("l0_to_l1", OmniKV::compact_l0_to_l1);
    }
    if db.l1_sstable_count() >= l1_trigger {
        record("l1_to_base", OmniKV::compact_l1_to_l2);
    }
}

fn write_load(
    db: &OmniKV,
    count: u32,
    rate: NonZeroU32,
    flush_every: u32,
    epoch: Instant,
    wake: &mpsc::SyncSender<Instant>,
) -> Vec<Attempt> {
    let mut attempts = Vec::with_capacity(count as usize);
    for i in 0..count {
        // Keep the original arrival schedule even after a long commit.
        let scheduled_ns = u64::from(i) * 1_000_000_000 / u64::from(rate.get());
        let (key, value) = row(i);
        let mut batch = WriteBatch::new();
        batch.set(&key, value).expect("valid benchmark row");
        let remaining = Duration::from_nanos(scheduled_ns).saturating_sub(epoch.elapsed());
        if !remaining.is_zero() {
            std::thread::sleep(remaining);
        }
        let start_ns = ns(epoch.elapsed());
        let result = db.commit_batch(&batch);
        let end_ns = ns(epoch.elapsed());
        let stalled = match result {
            Ok(_) => false,
            Err(OmniError::WriteStall) => true,
            Err(error) => panic!("write {i} failed: {error}"),
        };
        attempts.push(Attempt {
            scheduled_ns,
            start_ns,
            end_ns,
            stalled,
        });
        if (i + 1).is_multiple_of(flush_every) {
            // A queued notification already covers everything in the memtable.
            assert_ne!(wake.try_send(epoch), Err(TrySendError::Disconnected(epoch)));
        }
    }
    attempts
}

fn verify(bench: BenchDb, attempts: &[Attempt]) {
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
    .expect("reopen after compaction");
    let seq = db.get_seq();
    for (i, attempt) in attempts.iter().enumerate() {
        let (key, value) = row(u32::try_from(i).unwrap());
        let found = db.find(&key, seq).expect("read after reopen");
        assert_eq!(
            found,
            (!attempt.stalled).then_some(value),
            "mismatch for {key}"
        );
    }
}

fn latencies(
    attempts: &[Attempt],
    elapsed: impl Fn(&Attempt) -> u64,
) -> Option<super::LatencySummary> {
    let mut samples = LatencyTracker::with_capacity(attempts.len());
    for attempt in attempts.iter().filter(|op| !op.stalled) {
        samples.record(Duration::from_nanos(elapsed(attempt)));
    }
    (!samples.samples.is_empty()).then(|| samples.summary())
}

fn stage_metrics(stage: &str, events: &[Maintenance], foreground_ns: u64) -> Value {
    let published_bytes = ["sstable", "bloom"]
        .into_iter()
        .map(|file| {
            COMPACTION_OUTPUT_BYTES_TOTAL
                .with_label_values(&[stage, file])
                .get()
        })
        .sum::<u64>();
    let writer_lock_seconds = COMPACTION_WRITE_LOCK_SECONDS
        .with_label_values(&[stage])
        .get_sample_sum();
    let calls = events.iter().filter(|event| event.stage == stage);
    json!({
        "calls": calls.clone().count(),
        "completed_before_last_commit": calls.filter(|event| event.end_ns <= foreground_ns).count(),
        "published_bytes": published_bytes,
        "writer_lock_seconds": writer_lock_seconds
    })
}

pub fn run(profile: Profile, rate: NonZeroU32) -> Value {
    let (count, flush_every) = match profile {
        Profile::Smoke => (512, 16),
        Profile::Standard => (20_000, 128),
    };
    let bench = BenchDb::new("sustained");
    let db = &bench.db;
    let policy = db.compaction_policy().unwrap();
    let sectors = written_sectors(&bench.root);
    let (epoch, attempts, mut events, at_stop) = std::thread::scope(|scope| {
        let (wake, requests) = mpsc::sync_channel(1);
        let worker = scope.spawn(move || {
            let mut events = Vec::new();
            for epoch in requests {
                maintain(db, policy, epoch, &mut events, false);
            }
            events
        });
        let epoch = Instant::now();
        let attempts = write_load(db, count, rate, flush_every, epoch, &wake);
        let at_stop = backlog(db);
        drop(wake);
        (
            epoch,
            attempts,
            worker.join().expect("maintenance worker panicked"),
            at_stop,
        )
    });
    let foreground_ns = attempts.last().unwrap().end_ns;
    let foreground = Duration::from_nanos(foreground_ns);
    maintain(db, policy, epoch, &mut events, true);
    let elapsed = epoch.elapsed();
    let after = written_sectors(&bench.root);
    let drained = backlog(db);
    assert_eq!(drained, Backlog::default());
    let success = u64::try_from(attempts.iter().filter(|op| !op.stalled).count()).unwrap();
    let logical = COMMITTED_LOGICAL_BYTES_TOTAL.get();
    let offer_window_ns = u64::from(count) * 1_000_000_000 / u64::from(rate.get());
    let outstanding = attempts
        .iter()
        .filter(|op| op.end_ns > offer_window_ns)
        .count();
    verify(bench, &attempts);
    json!({
        "schema_version": 1,
        "name": "sustained-compaction",
        "generated_at_unix_seconds": unix_seconds(),
        "metadata": {
            "package_version": env!("CARGO_PKG_VERSION"),
            "git_commit": command_output("git", &["rev-parse", "HEAD"]),
            "profile": profile.as_str(), "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH, "rustc_version": command_output("rustc", &["--version"]),
        },
        "offered_writes_per_sec": rate.get(),
        "offer_window_ns": offer_window_ns,
        "outstanding_at_window_end": outstanding,
        "flush_every_attempts": flush_every,
        "l0_trigger": policy.l0_compaction_trigger,
        "l1_trigger": policy.l1_compaction_trigger,
        "successful_writes": success,
        "write_stalls": u64::from(count) - success,
        "foreground_writes_per_sec": per_second(success, foreground),
        "drained_writes_per_sec": per_second(success, elapsed),
        "foreground_ns": foreground_ns,
        "catch_up_ns": ns(elapsed.checked_sub(foreground).unwrap()),
        "commit_us": latencies(&attempts, |op| op.end_ns - op.start_ns),
        "scheduled_to_finish_us": latencies(&attempts, |op| op.end_ns - op.scheduled_ns),
        "backlog_at_stop": at_stop,
        "backlog_after_drain": drained,
        "logical_bytes": logical,
        "device": device_writes(sectors, after, elapsed, logical),
        "stages": {
            "memtable_to_l0": stage_metrics("memtable_to_l0", &events, foreground_ns),
            "l0_to_l1": stage_metrics("l0_to_l1", &events, foreground_ns),
            "l1_to_base": stage_metrics("l1_to_base", &events, foreground_ns),
        },
        "verified_after_reopen": attempts.len(),
        "attempts": attempts,
        "maintenance": events
    })
}
