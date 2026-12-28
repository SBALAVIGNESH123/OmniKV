//! Prometheus Metrics Exporter
//!
//! Exposes OmniKV internal metrics in Prometheus text format.

use lazy_static::lazy_static;
use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    TextEncoder, register_histogram, register_histogram_vec, register_int_counter,
    register_int_counter_vec, register_int_gauge,
};
use std::io::ErrorKind;
use std::time::Duration;

fn latency_options(name: &str, help: &str) -> HistogramOpts {
    HistogramOpts::new(name, help).buckets(
        prometheus::exponential_buckets(0.000_001, 2.0, 27).expect("valid latency buckets"),
    )
}

lazy_static! {
    pub(crate) static ref RAFT_SNAPSHOT_BYTES: IntGauge = register_int_gauge!(
        "omnikv_raft_snapshot_buffer_bytes",
        "Allocated capacity of live Raft snapshot buffers, counting shared buffers once"
    ).expect("register Raft snapshot memory gauge");
    pub(crate) static ref RAFT_SNAPSHOT_ACTIVE: IntGauge = register_int_gauge!(
        "omnikv_raft_snapshot_sends_active",
        "Outbound Raft snapshot transfers holding a send slot"
    ).expect("register active Raft snapshot gauge");
    pub(crate) static ref RAFT_SNAPSHOT_WAITING: IntGauge = register_int_gauge!(
        "omnikv_raft_snapshot_sends_waiting",
        "Outbound Raft snapshot transfers waiting for a send slot"
    ).expect("register waiting Raft snapshot gauge");
    pub static ref WRITES_TOTAL: IntCounter =
        register_int_counter!("omnikv_writes_total", "Total number of write operations").expect(
            "OmniKV metric registration failed at startup: duplicate or invalid metric name"
        );
    pub static ref READS_TOTAL: IntCounter =
        register_int_counter!("omnikv_reads_total", "Total number of read operations").expect(
            "OmniKV metric registration failed at startup: duplicate or invalid metric name"
        );
    pub static ref ACTIVE_TRANSACTIONS: IntGauge = register_int_gauge!(
        "omnikv_active_transactions",
        "Number of currently active transactions"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTIONS_TOTAL: IntCounter = register_int_counter!(
        "omnikv_compactions_total",
        "Total number of compaction runs"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTION_LATENCY_SECONDS: HistogramVec = register_histogram_vec!(
        HistogramOpts::new(
            "omnikv_compaction_latency_seconds",
            "Compaction latency by compaction stage"
        ),
        &["stage"]
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTION_BYTES_REWRITTEN_TOTAL: IntCounterVec = register_int_counter_vec!(
        "omnikv_compaction_bytes_rewritten_total",
        "Stored payload bytes referenced by retained records, excluding table and Bloom encoding",
        &["stage"]
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTION_OUTPUT_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "omnikv_compaction_output_bytes_total",
        "Published file bytes by maintenance stage and file type, excluding manifest and WAL",
        &["stage", "file"]
    )
    .expect("register compaction output bytes");
    pub static ref COMMITTED_LOGICAL_BYTES_TOTAL: IntCounter = register_int_counter!(
        "omnikv_committed_logical_bytes_total",
        "Input key and uncompressed value bytes in successful local batches including internal writes"
    )
    .expect("register committed logical bytes");
    pub static ref COMPACTION_BACKLOG_BYTES: IntGauge = register_int_gauge!(
        "omnikv_compaction_backlog_bytes",
        "Current L0 and L1 SSTable file bytes excluding Bloom filters and the base table"
    )
    .expect("register compaction backlog bytes");
    pub static ref COMPACTION_WRITE_LOCK_SECONDS: HistogramVec = register_histogram_vec!(
        latency_options(
            "omnikv_compaction_write_lock_seconds",
            "Time holding the write mutex per maintenance acquisition, including failed attempts"
        ),
        &["stage"]
    )
    .expect("register compaction lock duration");
    pub static ref WRITE_STALL_WAIT_SECONDS: Histogram = register_histogram!(latency_options(
        "omnikv_write_stall_wait_seconds",
        "Time in L0 backpressure per affected local batch, including rejected batches"
    ))
    .expect("register write stall duration");
    pub static ref COMMIT_BATCH_SECONDS: HistogramVec = register_histogram_vec!(
        latency_options(
            "omnikv_commit_batch_seconds",
            "Public commit_batch latency including validation, lock waits and replication"
        ),
        &["outcome"]
    )
    .expect("register batch latency");
    pub static ref COMPACTION_TOMBSTONES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "omnikv_compaction_tombstones_total",
        "Total tombstone records observed or dropped by compaction stage",
        &["stage"]
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTION_EXPIRED_RECORDS_DROPPED_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "omnikv_compaction_expired_records_dropped_total",
            "Total expired records dropped by compaction stage",
            &["stage"]
        )
        .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref COMPACTION_BACKLOG_SSTABLES: IntGauge = register_int_gauge!(
        "omnikv_compaction_backlog_sstables",
        "Current compaction backlog measured as L0 plus L1 SSTables"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref REPLICA_RETENTION_FLOOR: IntGauge = register_int_gauge!(
        "omnikv_replica_retention_floor",
        "Oldest sequence retained for lagging replicas or external catch-up consumers; 0 means none"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref WRITE_STALLS_TOTAL: IntCounter = register_int_counter!(
        "omnikv_write_stalls_total",
        "Total writes rejected because compaction backlog exceeded the write-stall threshold"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref WRITE_LATENCY: Histogram = register_histogram!(HistogramOpts::new(
        "omnikv_write_latency_seconds",
        "Write operation latency"
    ))
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref READ_LATENCY: Histogram = register_histogram!(HistogramOpts::new(
        "omnikv_read_latency_seconds",
        "Read operation latency"
    ))
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref MEMTABLE_SIZE: IntGauge = register_int_gauge!(
        "omnikv_memtable_size_bytes",
        "Current memtable size in bytes"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref SSTABLE_COUNT: IntGauge =
        register_int_gauge!("omnikv_sstable_count", "Total number of SSTables (L0 + L1)").expect(
            "OmniKV metric registration failed at startup: duplicate or invalid metric name"
        );
    pub static ref DB_SEQUENCE: IntGauge = register_int_gauge!(
        "omnikv_db_sequence",
        "Current database write sequence number"
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref UPTIME_SECONDS: IntGauge =
        register_int_gauge!("omnikv_uptime_seconds", "Server uptime in seconds").expect(
            "OmniKV metric registration failed at startup: duplicate or invalid metric name"
        );
    pub static ref COMMIT_RATE: IntCounter =
        register_int_counter!("omnikv_commits_total", "Total number of committed batches").expect(
            "OmniKV metric registration failed at startup: duplicate or invalid metric name"
        );
    pub static ref RATE_LIMIT_REJECTIONS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "omnikv_rate_limit_rejections_total",
        "Total number of rejected requests by protocol due to rate limiting",
        &["protocol"]
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
    pub static ref CLEANUP_DELETE_FAILURES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "omnikv_cleanup_delete_failures_total",
        "Total number of obsolete-file cleanup delete failures by context and error kind",
        &["context", "error_kind"]
    )
    .expect("OmniKV metric registration failed at startup: duplicate or invalid metric name");
}

/// Active sends, queued sends and live snapshot buffer bytes, read independently.
#[must_use]
pub fn raft_snapshot_gauges() -> (i64, i64, i64) {
    (
        RAFT_SNAPSHOT_ACTIVE.get(),
        RAFT_SNAPSHOT_WAITING.get(),
        RAFT_SNAPSHOT_BYTES.get(),
    )
}

/// Sample the live table set once per scrape, outside the commit path.
pub fn render_metrics_for(db: &crate::OmniKV) -> String {
    let roots = db.load_roots();
    let bytes = roots
        .sstables
        .iter()
        .chain(roots.l1_sstables.iter())
        .fold(0u64, |sum, (map, _, _)| {
            sum.saturating_add(map.len() as u64)
        });
    COMPACTION_BACKLOG_BYTES.set(i64::try_from(bytes).unwrap_or(i64::MAX));
    record_compaction_backlog(roots.sstables.len() + roots.l1_sstables.len());
    drop(roots);
    render_metrics()
}

/// Render all metrics in Prometheus text format.
pub fn render_metrics() -> String {
    lazy_static::initialize(&RAFT_SNAPSHOT_BYTES);
    lazy_static::initialize(&RAFT_SNAPSHOT_ACTIVE);
    lazy_static::initialize(&RAFT_SNAPSHOT_WAITING);
    let encoder = TextEncoder::new();
    let metric_families = prometheus::gather();
    let mut buffer = Vec::new();
    encoder
        .encode(&metric_families, &mut buffer)
        .unwrap_or_default();
    String::from_utf8(buffer).unwrap_or_default()
}

/// Update DB-level gauges. Call this periodically or per-request.
pub fn record_db_stats(seq: u64, sstable_count: usize, uptime_secs: u64) {
    DB_SEQUENCE.set(seq as i64);
    SSTABLE_COUNT.set(sstable_count as i64);
    UPTIME_SECONDS.set(uptime_secs as i64);
}

/// Record a completed compaction or garbage-collection maintenance pass.
pub fn record_compaction(
    stage: &str,
    elapsed: Duration,
    bytes_rewritten: u64,
    tombstones: u64,
    expired_records_dropped: u64,
    backlog_sstables: usize,
) {
    COMPACTIONS_TOTAL.inc();
    COMPACTION_LATENCY_SECONDS
        .with_label_values(&[stage])
        .observe(elapsed.as_secs_f64());
    COMPACTION_BYTES_REWRITTEN_TOTAL
        .with_label_values(&[stage])
        .inc_by(bytes_rewritten);
    COMPACTION_TOMBSTONES_TOTAL
        .with_label_values(&[stage])
        .inc_by(tombstones);
    COMPACTION_EXPIRED_RECORDS_DROPPED_TOTAL
        .with_label_values(&[stage])
        .inc_by(expired_records_dropped);
    record_compaction_backlog(backlog_sstables);
}

/// Update the observable compaction backlog gauge.
pub fn record_compaction_backlog(backlog_sstables: usize) {
    COMPACTION_BACKLOG_SSTABLES.set(backlog_sstables as i64);
}

/// Update the oldest sequence retained for lagging replicas.
pub fn record_replica_retention_floor(floor: Option<u64>) {
    let floor = floor.map_or(0, |seq| seq.min(i64::MAX as u64) as i64);
    REPLICA_RETENTION_FLOOR.set(floor);
}

/// Record a write stall caused by an excessive compaction backlog.
pub fn record_write_stall() {
    WRITE_STALLS_TOTAL.inc();
}

/// Record that a public protocol rejected a request because of rate limiting.
pub fn record_rate_limit_rejection(protocol: &str) {
    RATE_LIMIT_REJECTIONS_TOTAL
        .with_label_values(&[protocol])
        .inc();
}

/// Record that best-effort obsolete-file cleanup failed to delete a file.
pub fn record_cleanup_delete_failure(context: &str, error_kind: ErrorKind) {
    let error_kind = format!("{error_kind:?}");
    CLEANUP_DELETE_FAILURES_TOTAL
        .with_label_values(&[context, &error_kind])
        .inc();
}
