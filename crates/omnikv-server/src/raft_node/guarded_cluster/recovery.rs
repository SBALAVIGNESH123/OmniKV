use super::*;
use serde::Serialize;
use serde_json::json;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Serialize)]
struct Workload {
    recovering: usize,
    writes: u32,
    rate: u32,
    seed_rows: u32,
    chunk_kib: u32,
    delay_ms: u32,
    timeout_secs: u32,
    sample_during_writes: bool,
}

fn check_snapshot_size(recovering: usize, chunk_kib: u32, bytes: usize) {
    let initial = (chunk_kib as usize * 1024).min(snapshot_wire::CHUNK_BYTES);
    assert!(
        recovering == 0 || bytes > initial,
        "snapshot ({bytes} bytes) fits in the initial JSON request ({initial} bytes). Increase OMNIKV_RECOVERY_ROWS to exercise raw frames"
    );
}

#[test]
fn raw_frames_require_more_than_the_initial_request() {
    check_snapshot_size(0, 256, 1);
    for (chunk_kib, initial) in [(64, 64 * 1024), (256, 256 * 1024), (4096, 256 * 1024)] {
        check_snapshot_size(1, chunk_kib, initial + 1);
        assert!(std::panic::catch_unwind(|| check_snapshot_size(1, chunk_kib, initial)).is_err());
    }
}

fn setting(name: &str, default: u32, range: std::ops::RangeInclusive<u32>) -> u32 {
    let key = format!("OMNIKV_RECOVERY_{name}");
    let value = match std::env::var(&key) {
        Err(std::env::VarError::NotPresent) => default,
        Ok(s) => s.parse().unwrap_or_else(|_| panic!("invalid {key}")),
        Err(err) => panic!("{key}: {err}"),
    };
    assert!(range.contains(&value), "{key} must be in {range:?}");
    value
}

pub(super) struct Trace {
    start: Instant,
    delay: Duration,
    requests: Mutex<Vec<u64>>,
    max_raw_body: AtomicUsize,
}

impl Trace {
    pub(super) async fn record_request(&self, path: &str, headers: &axum::http::HeaderMap) {
        self.requests.lock().unwrap().push(elapsed(self.start));
        if path == snapshot_wire::PATH {
            let bytes = headers[axum::http::header::CONTENT_LENGTH]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            self.max_raw_body.fetch_max(bytes, Ordering::Relaxed);
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }
}

fn elapsed(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap()
}

#[derive(Serialize)]
struct Write {
    scheduled_ns: u64,
    start_ns: u64,
    finish_ns: u64,
    index: u64,
}

fn write_load(db: &OmniKV, load: &Workload, start: Instant, base: u64) -> Vec<Write> {
    let mut writes = Vec::with_capacity(load.writes as usize);
    for i in 0..load.writes {
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("write-{i}"), format!("value-{i}"))
            .unwrap();
        batch.set("latest", i.to_string()).unwrap();
        if i == 0 {
            batch.delete("seed").unwrap();
        }
        let scheduled_ns = u64::from(i) * 1_000_000_000 / u64::from(load.rate);
        let due = start + Duration::from_nanos(scheduled_ns);
        std::thread::sleep(due.saturating_duration_since(Instant::now()));
        let start_ns = elapsed(start);
        let index = db
            .commit_batch(&batch)
            .expect("unacknowledged foreground write");
        let finish_ns = elapsed(start);
        assert_eq!(index, base + u64::from(i) + 1, "unexpected Raft entry");
        writes.push(Write {
            scheduled_ns,
            start_ns,
            finish_ns,
            index,
        });
    }
    writes
}

fn latency(mut values: Vec<u64>) -> serde_json::Value {
    values.sort_unstable();
    let rank = |per_mille: usize| values[(values.len() * per_mille).div_ceil(1000) - 1];
    json!({"p50": rank(500), "p99": rank(990), "p999": rank(999), "max": values.last().unwrap()})
}

#[derive(Default, Serialize)]
struct Progress {
    first_write_ns: Option<u64>,
    caught_up_ns: Option<u64>,
    caught_up_index: Option<u64>,
    last_write_ns: Option<u64>,
}

impl Progress {
    fn observe(&mut self, base: u64, last: u64, target: u64, applied: u64, now: u64) {
        if applied > base {
            self.first_write_ns.get_or_insert(now);
        }
        let target = if applied >= last {
            self.last_write_ns.get_or_insert(now);
            last
        } else {
            target
        };
        if target > base && applied >= target && self.caught_up_ns.is_none() {
            self.caught_up_ns = Some(now);
            self.caught_up_index = Some(target);
        }
    }
}

#[test]
fn final_write_can_arrive_between_leader_and_learner_samples() {
    let mut progress = Progress::default();
    progress.observe(10, 12, 10, 12, 100);
    progress.observe(10, 12, 12, 12, 200);
    assert_eq!(progress.first_write_ns, Some(100));
    assert_eq!(progress.caught_up_ns, Some(100));
    assert_eq!(progress.caught_up_index, Some(12));
    assert_eq!(progress.last_write_ns, Some(100));
}

#[test]
fn final_write_preserves_an_earlier_catch_up() {
    let mut progress = Progress::default();
    progress.observe(10, 13, 12, 11, 100);
    assert_eq!(progress.caught_up_ns, None);
    progress.observe(10, 13, 12, 12, 150);
    progress.observe(10, 13, 13, 13, 200);
    assert_eq!(progress.first_write_ns, Some(100));
    assert_eq!(progress.caught_up_ns, Some(150));
    assert_eq!(progress.caught_up_index, Some(12));
    assert_eq!(progress.last_write_ns, Some(200));
}

#[derive(Default, Serialize)]
struct Samples {
    count: u64,
    active_max: u64,
    waiting_max: u64,
    buffer_bytes_max: u64,
    rss_kib_max: Option<u64>,
    process_hwm_kib: Option<u64>,
    progress: [Progress; 3],
}

impl Samples {
    fn observe(
        &mut self,
        leader: &Node,
        learners: &[Node; 3],
        start: Instant,
        base: u64,
        last: u64,
    ) {
        let target = leader.gateway.applied_index();
        for (peer, progress) in learners.iter().zip(&mut self.progress) {
            let applied = peer.gateway.applied_index();
            progress.observe(base, last, target, applied, elapsed(start));
        }
        let (active, waiting, bytes) = omni_engine::metrics_prometheus::raft_snapshot_gauges();
        self.count += 1;
        self.active_max = self.active_max.max(active.try_into().unwrap());
        self.waiting_max = self.waiting_max.max(waiting.try_into().unwrap());
        self.buffer_bytes_max = self.buffer_bytes_max.max(bytes.try_into().unwrap());
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            let kib = |field: &str| {
                status.lines().find_map(|line| {
                    line.strip_prefix(field)?
                        .split_whitespace()
                        .next()?
                        .parse::<u64>()
                        .ok()
                })
            };
            self.rss_kib_max = self.rss_kib_max.max(kib("VmRSS:"));
            self.process_hwm_kib = self.process_hwm_kib.max(kib("VmHWM:"));
        }
    }
}

fn measure(
    leader: &Node,
    learners: &[Node; 3],
    load: &Workload,
    base: u64,
) -> (Vec<Write>, Samples) {
    let mut samples = Samples::default();
    let start = Instant::now();
    for peer in learners {
        let trace = Trace {
            start,
            delay: Duration::from_millis(u64::from(load.delay_ms)),
            requests: Mutex::default(),
            max_raw_body: AtomicUsize::default(),
        };
        assert!(peer.faults.recovery.set(trace).is_ok());
    }
    for peer in learners {
        peer.faults.offline.store(false, Ordering::SeqCst);
    }
    let db = &leader.db;
    let last = base + u64::from(load.writes);
    let writes = std::thread::scope(|scope| {
        let writer = scope.spawn(|| write_load(db, load, start, base));
        while load.sample_during_writes && !writer.is_finished() {
            samples.observe(leader, learners, start, base, last);
            std::thread::sleep(Duration::from_millis(10));
        }
        writer.join().unwrap()
    });
    let until = Instant::now() + Duration::from_secs(u64::from(load.timeout_secs));
    loop {
        samples.observe(leader, learners, start, base, last);
        if samples
            .progress
            .iter()
            .all(|p| p.last_write_ns.is_some() && p.caught_up_ns.is_some())
        {
            break;
        }
        assert!(
            Instant::now() < until,
            "learner did not catch up within {}s after the writer finished (OMNIKV_RECOVERY_TIMEOUT_SECS)",
            load.timeout_secs
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    (writes, samples)
}

fn verify_data(leader: &Node, db: &OmniKV, load: &Workload) {
    let read = |key: &str| db.find_latest_internal(key).unwrap();
    assert_eq!(read("seed"), None);
    assert_eq!(read("latest"), Some((load.writes - 1).to_string()));
    for i in 0..load.writes {
        assert_eq!(read(&format!("write-{i}")), Some(format!("value-{i}")));
    }
    for i in 0..load.seed_rows {
        assert_eq!(read(&format!("bulk-{i}")), Some(payload(i)));
    }
    let protocol = leader.db.guarded_protocol_record().unwrap().unwrap();
    assert_eq!(db.guarded_protocol_record().unwrap(), Some(protocol));
}

fn payload(i: u32) -> String {
    format!("{i:08x}").repeat(4096)
}

fn check_learner(
    leader: &Node,
    peer: Node,
    load: &Workload,
    writes: &[Write],
    applied: openraft::LogId<u64>,
    recovering: bool,
) -> serde_json::Value {
    let last = writes.last().unwrap().index;
    peer.wait_applied(last);
    leader.wait_matched(peer.id, last);
    let trace = peer.faults.recovery.get().unwrap();
    let requests = trace.requests.lock().unwrap().clone();
    let max_raw_body = trace.max_raw_body.load(Ordering::Relaxed);
    let json_requests = peer.faults.json_chunks.load(Ordering::SeqCst);
    let raw_replies = peer.faults.raw_replies.load(Ordering::SeqCst);
    let mut overlap = 0;
    if recovering {
        assert_eq!(peer.raft.metrics().borrow().snapshot, Some(applied));
        assert!(
            json_requests > 0 && raw_replies > 0,
            "missing snapshot traffic"
        );
        let first = requests[0];
        let last = *requests.last().unwrap();
        overlap = writes
            .iter()
            .filter(|w| w.start_ns >= first && w.finish_ns <= last)
            .count();
        assert!(
            overlap > 0,
            "no full write between snapshot requests on learner {}",
            peer.id
        );
    } else {
        assert!(
            requests.is_empty(),
            "unexpected snapshot on healthy learner"
        );
    }
    let id = peer.id;
    verify_data(leader, &peer.db, load);
    let dir = peer.stop();
    verify_data(leader, &open(&dir), load);
    json!({
        "id": id, "recovering": recovering, "request_ns": requests,
        "max_raw_body_bytes": max_raw_body,
        "json_requests": json_requests, "raw_replies": raw_replies, "writes_between_requests": overlap,
    })
}

#[test]
#[ignore = "run separately with OMNIKV_RECOVERY_REPORT set"]
fn recovery_under_load() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let output = std::env::var_os("OMNIKV_RECOVERY_REPORT").expect("set OMNIKV_RECOVERY_REPORT");
    let load = Workload {
        recovering: setting("LEARNERS", 1, 0..=3) as usize,
        writes: setting("WRITES", 100, 2..=100_000),
        rate: setting("RATE", 25, 1..=10_000),
        seed_rows: setting("ROWS", 64, 1..=1024),
        chunk_kib: setting("CHUNK_KIB", 256, 64..=4096),
        delay_ms: setting("DELAY_MS", 20, 0..=1000),
        timeout_secs: setting("TIMEOUT_SECS", 15, 1..=86_400),
        sample_during_writes: setting("SAMPLE_DURING_WRITES", 1, 0..=1) == 1,
    };
    let node = |id| snapshot_node(id, Some(load.chunk_kib), None);
    let [leader, a, b] = protocol_cluster_with_leader(node(2));
    let learners = [5, 6, 7].map(|id| join_learner(&leader, node(id)));
    let protocol = leader.gateway.record_guarded_protocol().unwrap();
    for peer in &learners {
        peer.wait_applied(protocol);
    }
    for peer in &learners[..load.recovering] {
        peer.faults.offline.store(true, Ordering::SeqCst);
    }
    for i in 0..load.seed_rows {
        let mut batch = WriteBatch::new();
        batch.set(&format!("bulk-{i}"), payload(i)).unwrap();
        leader.db.commit_batch(&batch).unwrap();
    }
    for peer in [&a, &b].into_iter().chain(&learners[load.recovering..]) {
        peer.wait_applied(leader.gateway.applied_index());
    }
    let applied = snapshot_and_purge(&leader);
    let bytes = leader.snapshot().snapshot.get_ref().len();
    check_snapshot_size(load.recovering, load.chunk_kib, bytes);
    let (writes, samples) = measure(&leader, &learners, &load, applied.index);
    let peers: Vec<_> = learners
        .into_iter()
        .enumerate()
        .map(|(i, peer)| check_learner(&leader, peer, &load, &writes, applied, i < load.recovering))
        .collect();
    assert_eq!(snapshot_sends(), (0, 0));
    for voter in [&leader, &a, &b] {
        voter.wait_applied(writes.last().unwrap().index);
        verify_data(&leader, &voter.db, &load);
    }
    for voter in [leader, a, b] {
        voter.stop();
    }
    let offered_ns = (u64::from(load.writes) * 1_000_000_000).div_ceil(u64::from(load.rate));
    let elapsed_ns = offered_ns.max(writes.last().unwrap().finish_ns);
    let report = json!({
        "schema": 2,
        "profile": if cfg!(debug_assertions) { "smoke" } else { "benchmark" },
        "debug_assertions": cfg!(debug_assertions),
        "workload": load, "snapshot_bytes": bytes, "snapshot_index": applied.index,
        "peers": peers, "samples": samples,
        "elapsed_ns": elapsed_ns,
        "acknowledged_per_sec": f64::from(load.writes) / Duration::from_nanos(elapsed_ns).as_secs_f64(),
        "call_ns": latency(writes.iter().map(|w| w.finish_ns - w.start_ns).collect()),
        "scheduled_to_finish_ns": latency(writes.iter().map(|w| w.finish_ns - w.scheduled_ns).collect()),
        "writes": writes
    });
    let mut file = std::io::BufWriter::new(std::fs::File::create_new(output).unwrap());
    serde_json::to_writer(&mut file, &report).unwrap();
    std::io::Write::flush(&mut file).unwrap();
}
