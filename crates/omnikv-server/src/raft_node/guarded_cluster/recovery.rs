use super::*;
use serde::Serialize;
use serde_json::json;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Serialize)]
struct Workload {
    learner_count: u32,
    recovering: usize,
    slots: usize,
    writers: u32,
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

#[derive(Clone, Debug, Serialize)]
pub(super) struct Arrival {
    pub(super) attempt_id: u64,
    pub(super) sequence: u64,
    at_ns: u64,
}

pub(super) struct Trace {
    start: Instant,
    delay: Duration,
    requests: Mutex<Vec<Option<Arrival>>>,
    max_raw_body: AtomicUsize,
}

impl Trace {
    pub(super) fn new(start: Instant, delay: Duration) -> Self {
        Self {
            start,
            delay,
            requests: Mutex::default(),
            max_raw_body: AtomicUsize::default(),
        }
    }

    pub(super) fn arrivals(&self) -> Vec<Arrival> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect::<Option<_>>()
            .expect("missing or invalid snapshot attempt header")
    }

    fn arrival(&self, headers: &axum::http::HeaderMap) -> Option<Arrival> {
        let mut values = headers
            .get_all(omni_engine::raft_network::SNAPSHOT_ATTEMPT_HEADER)
            .iter();
        let (attempt, sequence) = values.next()?.to_str().ok()?.split_once('/')?;
        if values.next().is_some() {
            return None;
        }
        Some(Arrival {
            at_ns: elapsed(self.start),
            attempt_id: attempt.parse::<std::num::NonZeroU64>().ok()?.get(),
            sequence: sequence.parse::<std::num::NonZeroU64>().ok()?.get(),
        })
    }

    pub(super) async fn record_request(&self, path: &str, headers: &axum::http::HeaderMap) {
        self.requests.lock().unwrap().push(self.arrival(headers));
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

#[test]
fn snapshot_request_needs_one_attempt_and_sequence() {
    use omni_engine::raft_network::SNAPSHOT_ATTEMPT_HEADER as HEADER;
    let trace = Trace::new(Instant::now(), Duration::ZERO);
    let mut headers = axum::http::HeaderMap::new();
    assert!(trace.arrival(&headers).is_none());
    for value in ["1", "1/0", "0/1", "bad/2", "1/2/3"] {
        headers.insert(HEADER, value.parse().unwrap());
        assert!(trace.arrival(&headers).is_none());
    }
    headers.insert(HEADER, "4/7".parse().unwrap());
    let arrival = trace.arrival(&headers).unwrap();
    assert_eq!((arrival.attempt_id, arrival.sequence), (4, 7));
    headers.append(HEADER, "4/7".parse().unwrap());
    assert!(trace.arrival(&headers).is_none());
}

fn elapsed(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap()
}

fn relative_ns(start: Instant, at: Instant) -> i64 {
    if at < start {
        -i64::try_from((start - at).as_nanos()).unwrap()
    } else {
        i64::try_from((at - start).as_nanos()).unwrap()
    }
}

#[test]
fn queue_time_includes_wait_before_reconnection() {
    let queued = Instant::now();
    let start = queued + Duration::from_millis(2);
    let acquired = start + Duration::from_millis(3);
    assert_eq!(relative_ns(start, queued), -2_000_000);
    assert_eq!(relative_ns(start, acquired), 3_000_000);
}

#[derive(Serialize)]
struct Write {
    id: u32,
    scheduled_ns: u64,
    start_ns: u64,
    finish_ns: u64,
    index: u64,
}

fn write_load(db: &OmniKV, load: &Workload, start: Instant, worker: u32) -> Vec<Write> {
    let mut writes = Vec::with_capacity(load.writes.div_ceil(load.writers) as usize);
    for i in (worker..load.writes).step_by(load.writers as usize) {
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
        writes.push(Write {
            id: i,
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

#[test]
fn nearest_rank_includes_small_samples_and_exact_boundaries() {
    assert_eq!(
        latency(vec![9, 1]),
        json!({"p50":1,"p99":9,"p999":9,"max":9})
    );
    assert_eq!(
        latency((1..=1000).rev().collect()),
        json!({"p50":500,"p99":990,"p999":999,"max":1000})
    );
}

fn writer_stats(writes: &[Write], workers: u32) -> Vec<serde_json::Value> {
    let mut groups = vec![Vec::new(); workers as usize];
    for w in writes {
        groups[(w.id % workers) as usize].push(w);
    }
    groups.into_iter().map(|group| json!({
        "count": group.len(),
        "call_ns": latency(group.iter().map(|w| w.finish_ns - w.start_ns).collect()),
        "scheduled_to_finish_ns": latency(group.iter().map(|w| w.finish_ns - w.scheduled_ns).collect()),
    })).collect()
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
    progress: Vec<Progress>,
}

impl Samples {
    fn observe(&mut self, leader: &Node, learners: &[Node], start: Instant, base: u64, last: u64) {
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
    learners: &[Node],
    load: &Workload,
    base: u64,
) -> (Vec<Write>, Samples, Instant) {
    let mut samples = Samples {
        progress: (0..learners.len()).map(|_| Progress::default()).collect(),
        ..Samples::default()
    };
    let start = Instant::now();
    for peer in learners {
        let trace = Trace::new(start, Duration::from_millis(u64::from(load.delay_ms)));
        assert!(peer.faults.recovery.set(trace).is_ok());
    }
    for peer in learners {
        peer.faults.offline.store(false, Ordering::SeqCst);
    }
    let db = &leader.db;
    let last = base + u64::from(load.writes);
    let mut writes = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..load.writers)
            .map(|id| scope.spawn(move || write_load(db, load, start, id)))
            .collect();
        while load.sample_during_writes && workers.iter().any(|w| !w.is_finished()) {
            samples.observe(leader, learners, start, base, last);
            std::thread::sleep(Duration::from_millis(10));
        }
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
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
    assert_eq!(writes.len(), load.writes as usize);
    writes.sort_unstable_by_key(|w| w.index);
    for (w, expected) in writes.iter().zip(base + 1..=last) {
        assert_eq!(w.index, expected, "unexpected Raft entry");
    }
    (writes, samples, start)
}

fn verify_data(leader: &Node, db: &OmniKV, load: &Workload, latest: u32) {
    let read = |key: &str| db.find_latest_internal(key).unwrap();
    assert_eq!(read("seed"), None);
    assert_eq!(read("latest"), Some(latest.to_string()));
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

#[derive(Serialize)]
struct LearnerReport {
    id: u64,
    recovering: bool,
    requests: Vec<Arrival>,
    max_raw_body_bytes: usize,
    json_requests: usize,
    raw_replies: usize,
    writes_between_requests: usize,
}

fn check_learner(
    leader: &Node,
    peer: Node,
    load: &Workload,
    writes: &[Write],
    applied: openraft::LogId<u64>,
    recovering: bool,
) -> LearnerReport {
    let last = writes.last().unwrap().index;
    peer.wait_applied(last);
    leader.wait_matched(peer.id, last);
    if recovering {
        assert_eq!(peer.raft.metrics().borrow().snapshot, Some(applied));
    }
    let id = peer.id;
    let latest = writes.last().unwrap().id;
    verify_data(leader, &peer.db, load, latest);
    let faults = Arc::clone(&peer.faults);
    let dir = peer.stop();
    verify_data(leader, &open(&dir), load, latest);
    let trace = faults.recovery.get().unwrap();
    let requests = trace.arrivals();
    let max_raw_body = trace.max_raw_body.load(Ordering::Relaxed);
    let json_requests = faults.json_chunks.load(Ordering::SeqCst);
    let raw_replies = faults.raw_replies.load(Ordering::SeqCst);
    let writes_between_requests = if recovering {
        assert!(
            json_requests > 0 && raw_replies > 0,
            "missing snapshot traffic"
        );
        let first = requests[0].at_ns;
        let last = requests.last().unwrap().at_ns;
        writes
            .iter()
            .filter(|w| w.start_ns >= first && w.finish_ns <= last)
            .count()
    } else {
        assert!(
            requests.is_empty(),
            "unexpected snapshot on healthy learner"
        );
        0
    };
    LearnerReport {
        id,
        recovering,
        requests,
        max_raw_body_bytes: max_raw_body,
        json_requests,
        raw_replies,
        writes_between_requests,
    }
}

fn wrote_during_completed_send(
    peer: u64,
    requests: &[Arrival],
    sends: &[SnapshotSend],
    writes: &[Write],
    start: Instant,
) -> bool {
    sends.iter().any(|send| {
        send.peer == peer
            && send.outcome == SnapshotOutcome::Completed
            && requests.iter().any(|r| {
                let at = start + Duration::from_nanos(r.at_ns);
                (r.attempt_id, r.sequence) == (send.attempt_id, send.requests_prepared)
                    && (send.acquired..send.finished).contains(&at)
            })
            && writes.iter().any(|w| {
                w.start_ns < w.finish_ns
                    && send.acquired <= start + Duration::from_nanos(w.start_ns)
                    && start + Duration::from_nanos(w.finish_ns) <= send.finished
            })
    })
}

#[test]
fn write_must_fit_within_one_completed_send_to_the_learner() {
    use SnapshotOutcome::*;
    let start = Instant::now();
    let send = |peer, outcome, from, to| SnapshotSend {
        peer,
        outcome,
        attempt_id: from,
        requests_prepared: 3,
        was_pending: false,
        queued: start,
        acquired: start + Duration::from_nanos(from),
        finished: start + Duration::from_nanos(to),
    };
    let covered = |sends: &[SnapshotSend], finish_ns| {
        let write = Write {
            id: 0,
            index: 11,
            scheduled_ns: 0,
            start_ns: 10,
            finish_ns,
        };
        let requests = [2, 10, 11].map(|attempt_id| Arrival {
            attempt_id,
            sequence: 3,
            at_ns: attempt_id,
        });
        wrote_during_completed_send(5, &requests, sends, &[write], start)
    };
    assert!(!covered(&[send(5, Completed, 1, 12)], 11));
    assert!(!covered(&[send(5, Completed, 2, 10)], 11));
    assert!(!covered(&[send(6, Completed, 2, 12)], 11));
    assert!(!covered(
        &[send(5, Completed, 2, 11), send(5, Completed, 11, 14)],
        12
    ));
    for outcome in [Cancelled, Failed, HigherVote] {
        assert!(!covered(&[send(5, outcome, 2, 12)], 11));
    }
    assert!(!covered(&[send(5, Completed, 2, 12)], 10));
    assert!(covered(&[send(5, Completed, 10, 11)], 11));
}

fn recovery_workload() -> Workload {
    let learner_count = setting("LEARNER_COUNT", 3, 3..=4);
    let writes = setting("WRITES", 100, 2..=100_000);
    let load = Workload {
        learner_count,
        recovering: setting("LEARNERS", 1, 0..=learner_count) as usize,
        slots: setting("SLOTS", 2, 1..=4) as usize,
        writers: setting("WRITERS", 1, 1..=writes.min(32)),
        writes,
        rate: setting("RATE", 25, 1..=10_000),
        seed_rows: setting("ROWS", 64, 1..=1024),
        chunk_kib: setting("CHUNK_KIB", 256, 64..=4096),
        delay_ms: setting("DELAY_MS", 20, 0..=1000),
        timeout_secs: setting("TIMEOUT_SECS", 15, 1..=86_400),
        sample_during_writes: setting("SAMPLE_DURING_WRITES", 1, 0..=1) == 1,
    };
    assert!(
        matches!(load.slots, 1 | 2 | 4),
        "OMNIKV_RECOVERY_SLOTS must be 1, 2 or 4"
    );
    load
}

fn wait_for_healthy_peers<'a>(leader: &Node, peers: impl Iterator<Item = &'a Node>, index: u64) {
    leader.wait_applied(index);
    for peer in peers {
        peer.wait_applied(index);
        // A peer can apply the last row before the leader receives its acknowledgement.
        leader.wait_matched(peer.id, index);
    }
}

#[test]
#[ignore = "run separately with OMNIKV_RECOVERY_REPORT set"]
fn recovery_under_load() {
    let _snapshot_test = SNAPSHOT_TEST.blocking_lock();
    let output = std::env::var_os("OMNIKV_RECOVERY_REPORT").expect("set OMNIKV_RECOVERY_REPORT");
    let load = recovery_workload();
    let node = |id| snapshot_node(id, Some(load.chunk_kib), None);
    let leader = node(2);
    let sends = leader.gateway.benchmark_snapshot_sends(load.slots).unwrap();
    let [leader, a, b] = protocol_cluster_with_leader(leader);
    // The slot limit and sender trace belong to the initial leader.
    for voter in [&a, &b] {
        voter.raft.runtime_config().elect(false);
    }
    let term = leader.raft.metrics().borrow().current_term;
    let learners: Vec<_> = (5..5 + u64::from(load.learner_count))
        .map(|id| join_learner(&leader, node(id)))
        .collect();
    let protocol = leader.gateway.record_guarded_protocol().unwrap();
    for peer in [&leader, &a, &b].into_iter().chain(&learners) {
        peer.wait_applied(protocol);
        assert_eq!(
            peer.db.find_latest_internal("seed").unwrap().as_deref(),
            Some("ready")
        );
    }
    for peer in &learners[..load.recovering] {
        peer.faults.offline.store(true, Ordering::SeqCst);
    }
    let mut seeded = protocol;
    for i in 0..load.seed_rows {
        let mut batch = WriteBatch::new();
        batch.set(&format!("bulk-{i}"), payload(i)).unwrap();
        seeded = leader
            .db
            .commit_batch(&batch)
            .unwrap_or_else(|err| panic!("seed row {i} failed in term {term}: {err}"));
    }
    let healthy = [&a, &b].into_iter().chain(&learners[load.recovering..]);
    wait_for_healthy_peers(&leader, healthy, seeded);
    let applied = snapshot_and_purge(&leader);
    assert_eq!(applied.index, seeded);
    let bytes = leader.snapshot().snapshot.get_ref().len();
    check_snapshot_size(load.recovering, load.chunk_kib, bytes);
    let (writes, samples, start) = measure(&leader, &learners, &load, applied.index);
    let peers: Vec<_> = learners
        .into_iter()
        .enumerate()
        .map(|(i, peer)| check_learner(&leader, peer, &load, &writes, applied, i < load.recovering))
        .collect();
    assert_eq!(snapshot_sends(), (0, 0));
    for voter in [&leader, &a, &b] {
        voter.wait_applied(writes.last().unwrap().index);
        verify_data(&leader, &voter.db, &load, writes.last().unwrap().id);
    }
    let metrics = leader.raft.metrics().borrow().clone();
    assert_eq!(metrics.current_term, term, "term changed during recovery");
    assert_eq!(
        metrics.current_leader,
        Some(leader.id),
        "leader changed during recovery"
    );
    for voter in [leader, a, b] {
        voter.stop();
    }
    let ns = |t| relative_ns(start, t);
    let sends = drain_snapshot_sends(&sends);
    for peer in peers.iter().filter(|peer| peer.recovering) {
        assert!(
            wrote_during_completed_send(peer.id, &peer.requests, &sends, &writes, start),
            "no full write during a completed snapshot send with an observed final request to learner {}",
            peer.id
        );
    }
    let transfers: Vec<_> = sends
        .into_iter()
        .map(|s| {
            json!({
                "attempt_id": s.attempt_id, "outcome": s.outcome, "requests_prepared": s.requests_prepared,
                "peer": s.peer, "was_pending": s.was_pending,
                "queued_ns": ns(s.queued), "acquired_ns": ns(s.acquired),
                "finished_ns": ns(s.finished)
            })
        })
        .collect();
    let offered_ns = (u64::from(load.writes) * 1_000_000_000).div_ceil(u64::from(load.rate));
    let elapsed_ns = offered_ns.max(writes.iter().map(|w| w.finish_ns).max().unwrap());
    let report = json!({
        "schema": 4,
        "transfers": transfers, "per_writer": writer_stats(&writes, load.writers),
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
