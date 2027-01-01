use super::{CmpOp, ColumnHistogram, DEFAULT_ROW_ESTIMATE, SqlValue, WhereExpr};
use crate::catalog::TableDef;
use crate::sql_exec::Row;
use crate::volcano::{ColumnTypeMap, try_eval_where_typed};
use rand::{Rng, SeedableRng, rngs::SmallRng};
use std::cell::RefCell;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};

const PREFIX_BYTES: usize = 256 * 1024;
const CACHE_TABLES: usize = 2;
const TAIL_ROWS: usize = 256;
const TAIL_BYTES: usize = 64 * 1024;

pub(super) struct ScanStats {
    pub row_count: u64,
    pub avg_row_bytes: u64,
    pub counts: Vec<(WhereExpr, u64)>,
    pub histograms: Vec<ColumnHistogram>,
}

#[derive(Default)]
pub struct SampleCache {
    entries: RefCell<VecDeque<CachedSample>>,
    #[cfg(test)]
    pub hits: std::cell::Cell<usize>,
}

struct CachedSample {
    roots: Weak<crate::StorageRoots>,
    seq: u64,
    revision: u64,
    table: String,
    uid: String,
    sample: TableSample,
}

pub(super) struct TableSample {
    prefix: Vec<String>,
    tail: TailSample,
    row_count: u64,
    truncated: bool,
}

impl TableSample {
    pub(super) fn load(
        table: &TableDef,
        db: &crate::OmniKV,
        seq: u64,
        sample_limit: usize,
        cache: Option<&SampleCache>,
        has_filter: bool,
        evaluate: impl Fn(&Self) -> Result<ScanStats, String>,
    ) -> Result<ScanStats, String> {
        crate::volcano::check_query_deadline()?;
        let Some(cache) = cache.filter(|_| !crate::volcano::work_limited()) else {
            let (sample, _) = Self::read(table, db, seq, sample_limit, has_filter)?;
            return evaluate(&sample);
        };
        // A weak reference distinguishes replaced storage without pinning a heap.
        let roots = Arc::downgrade(&db.load_roots());
        let revision = db.history_revision();
        if let Some(entry) = cache.entries.borrow().iter().find(|entry| {
            entry.seq == seq
                && entry.revision == revision
                && entry.roots.ptr_eq(&roots)
                && entry.table == table.name
                && entry.uid == table.table_uid
        }) {
            let result = evaluate(&entry.sample);
            if db.sample_is_current(&roots, revision) {
                #[cfg(test)]
                cache.hits.set(cache.hits.get() + 1);
                return result;
            }
            // Retry once from storage, without caching a contested read.
            let (sample, _) = Self::read(table, db, seq, sample_limit, has_filter)?;
            return evaluate(&sample);
        }
        let (sample, cacheable) = Self::read(table, db, seq, sample_limit, true)?;
        let result = evaluate(&sample)?;
        if cacheable && db.sample_is_current(&roots, revision) {
            let mut entries = cache.entries.borrow_mut();
            if entries.len() == CACHE_TABLES {
                entries.pop_front();
            }
            entries.push_back(CachedSample {
                roots,
                seq,
                revision,
                table: table.name.clone(),
                uid: table.table_uid.clone(),
                sample,
            });
        }
        Ok(result)
    }

    fn read(
        table: &TableDef,
        db: &crate::OmniKV,
        seq: u64,
        sample_limit: usize,
        sample_tail: bool,
    ) -> Result<(Self, bool), String> {
        let prefix = table.row_prefix();
        let scan_error = |error| {
            format!(
                "storage statistics scan failed for table '{}': {error}",
                table.name
            )
        };
        let mut cursor = db.prefix_cursor(&prefix, seq).map_err(scan_error)?;
        let mut cacheable = true;
        let mut tail = TailSample::new();
        let mut sample = Vec::new();
        let mut row_count = 0u64;
        let mut truncated = false;
        let mut bytes = 0usize;
        loop {
            crate::volcano::check_query_deadline()?;
            let Some((key, value, expiry)) = cursor.try_next_with_expiry(db).map_err(scan_error)?
            else {
                break;
            };
            row_count += 1;
            cacheable &= expiry == 0;
            if sample.len() < 1000 && bytes < PREFIX_BYTES {
                let size = key.len().saturating_add(value.len());
                crate::volcano::charge_work(size.saturating_mul(2).saturating_add(64))?;
                bytes = bytes.saturating_add(size);
                sample.push(value);
            } else if sample_tail {
                tail.push(value);
            }
            if crate::volcano::work_limited()
                && (sample.len() >= sample_limit || bytes >= PREFIX_BYTES)
            {
                // A truncated prefix is not a table count. Use the planner fallback.
                row_count = DEFAULT_ROW_ESTIMATE;
                truncated = true;
                break;
            }
        }

        let sample = Self {
            prefix: sample,
            tail,
            row_count,
            truncated,
        };
        Ok((sample, cacheable && !truncated && bytes <= PREFIX_BYTES))
    }

    pub(super) fn estimate(
        &self,
        table: &TableDef,
        filter: Option<&WhereExpr>,
        candidates: &[(&crate::secondary_index::IndexDefinition, WhereExpr)],
        collect_histograms: bool,
    ) -> Result<ScanStats, String> {
        let sample = &self.prefix;
        let row_count = self.row_count;
        let truncated = self.truncated;
        let estimate = ScanEstimate::new(table, filter, candidates);
        let avg_row_bytes = if row_count > 0 {
            let total: u64 = sample.iter().take(100).map(|v| v.len() as u64).sum();
            let sampled = sample.len().min(100) as u64;
            total.checked_div(sampled).unwrap_or(128)
        } else {
            128
        };

        let decode = |value: &str| {
            crate::plan_exec::PlanExecutor::deserialize_row_checked(value, table.row_format)
                .map_err(|error| {
                    format!(
                        "table '{}' row decode failed during statistics collection: {error}",
                        table.name
                    )
                })
        };
        let mut estimate = if truncated {
            None
        } else if let Some(est) = estimate {
            est.with_tail(
                &self.tail,
                row_count - sample.len() as u64,
                table.row_format,
            )?
        } else {
            None
        };
        let collect_histograms = collect_histograms
            || (!truncated
                && filter.is_some()
                && estimate.as_ref().is_none_or(|est| est.needs_histograms));
        let mut columns = HashMap::<String, (HashSet<String>, usize)>::new();
        for value in sample {
            crate::volcano::check_query_deadline()?;
            let row = decode(value)?;
            if let Some(est) = &mut estimate {
                est.observe(&row)?;
            }
            if collect_histograms {
                for (name, value) in row {
                    if let Some(value) = value {
                        let (values, present) = columns.entry(name).or_default();
                        values.insert(value);
                        *present += 1;
                    }
                }
            }
        }
        let counts = estimate
            .map(|est| {
                est.counts
                    .into_iter()
                    .map(|(expr, rows)| (expr.clone(), rows))
                    .collect()
            })
            .unwrap_or_default();
        let mut histograms = Vec::new();
        if collect_histograms && !sample.is_empty() {
            for col in &table.columns {
                let (values, present) = columns.remove(&col.name).unwrap_or_default();
                histograms.push(ColumnHistogram {
                    column: col.name.clone(),
                    distinct_count: values.len() as u64,
                    null_fraction: (sample.len() - present) as f64 / sample.len() as f64,
                    most_common: vec![],
                });
            }
        }
        Ok(ScanStats {
            row_count,
            avg_row_bytes,
            counts,
            histograms,
        })
    }
}

// The widest row in the entire tail sets k, independently of which rows win.
struct TailSample {
    rows: BinaryHeap<(u64, u64, String)>,
    slots: usize,
    seen: u64,
    rng: SmallRng,
}

impl TailSample {
    fn new() -> Self {
        Self {
            rows: BinaryHeap::new(),
            slots: TAIL_ROWS,
            seen: 0,
            rng: SmallRng::seed_from_u64(0),
        }
    }

    fn push(&mut self, value: String) {
        self.slots = self.slots.min(TAIL_BYTES / value.len().max(1));
        while self.rows.len() > self.slots {
            self.rows.pop();
        }
        if self.slots == 0 {
            return;
        }
        self.seen += 1;
        let priority = self.rng.next_u64();
        if self.rows.len() == self.slots {
            if self
                .rows
                .peek()
                .is_some_and(|(worst, _, _)| priority >= *worst)
            {
                return;
            }
            self.rows.pop();
        }
        self.rows.push((priority, self.seen, value));
    }
}

struct ScanEstimate<'a> {
    counts: Vec<(&'a WhereExpr, u64)>,
    types: ColumnTypeMap,
    needs_histograms: bool,
}

impl<'a> ScanEstimate<'a> {
    fn new(
        table: &TableDef,
        filter: Option<&'a WhereExpr>,
        candidates: &'a [(&crate::secondary_index::IndexDefinition, WhereExpr)],
    ) -> Option<Self> {
        let mut counts = Vec::new();
        let mut needs_histograms = false;
        for expr in filter
            .into_iter()
            .chain(candidates.iter().map(|(_, bounds)| bounds))
        {
            if !can_sample(expr, &mut 32) {
                needs_histograms = true;
            } else if !counts.iter().any(|(prev, _)| *prev == expr) {
                counts.push((expr, 0));
            }
        }
        if counts.is_empty() {
            return None;
        }
        Some(Self {
            counts,
            types: table
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.col_type.clone()))
                .collect(),
            needs_histograms,
        })
    }

    fn observe(&mut self, row: &Row) -> Result<(), String> {
        for (expr, count) in &mut self.counts {
            *count += u64::from(try_eval_where_typed(row, expr, &self.types)?);
        }
        Ok(())
    }

    fn with_tail(
        mut self,
        tail: &TailSample,
        remaining: u64,
        format: crate::catalog::RowFormat,
    ) -> Result<Option<Self>, String> {
        if remaining == 0 {
            return Ok(Some(self));
        }
        let count = tail.rows.len() as u64;
        if count < remaining.min(32) {
            return Ok(None);
        }
        for (_, _, value) in &tail.rows {
            crate::volcano::check_query_deadline()?;
            // Optional sampling must not fail a LIMIT that stops before this row.
            let Some(row) = crate::plan_exec::PlanExecutor::deserialize_row(value, format) else {
                return Ok(None);
            };
            self.observe(&row)?;
        }
        // Only the tail is sampled. The prefix contributes its actual count.
        for (_, hits) in &mut self.counts {
            let projected = (u128::from(remaining) * u128::from(*hits) + u128::from(count / 2))
                / u128::from(count);
            *hits = projected as u64;
        }
        Ok(Some(self))
    }
}

fn can_sample(expr: &WhereExpr, budget: &mut usize) -> bool {
    if *budget == 0 {
        return false;
    }
    *budget -= 1;
    match expr {
        WhereExpr::Comparison { op, value, .. } => {
            !matches!(op, CmpOp::Like) && cheap_literal(value)
        }
        WhereExpr::And(a, b) | WhereExpr::Or(a, b) => {
            can_sample(a, budget) && can_sample(b, budget)
        }
        WhereExpr::Not(inner) => can_sample(inner, budget),
        WhereExpr::IsNull(_) | WhereExpr::IsNotNull(_) => true,
        WhereExpr::In(_, values) => {
            if values.len() > *budget {
                return false;
            }
            *budget -= values.len();
            values.iter().all(cheap_literal)
        }
        WhereExpr::InSubquery(..) => false,
    }
}

fn cheap_literal(value: &SqlValue) -> bool {
    match value {
        SqlValue::Placeholder(_) => false,
        SqlValue::Text(s) => s.len() <= 256,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_fixture() -> (Arc<crate::OmniKV>, TableDef, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let table = TableDef {
            name: "events".into(),
            columns: Vec::new(),
            primary_key: "id".into(),
            created_at: 1,
            row_format: crate::catalog::RowFormat::Typed,
            table_uid: "events_1".into(),
        };
        let mut batch = crate::WriteBatch::new();
        batch
            .set(&format!("{}1", table.row_prefix()), r#"{"id":"1"}"#.into())
            .unwrap();
        batch.set("other", "value".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        (db, table, dir)
    }

    #[test]
    fn cache_hit_rechecks_backfill_before_revision_publication() {
        use std::sync::{Mutex, mpsc::channel};
        use std::time::Duration;
        let (db, table, _dir) = sample_fixture();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let cache = SampleCache::default();
        let estimate = |sample: &TableSample| sample.estimate(&table, None, &[], false);
        let first =
            TableSample::load(&table, &db, seq, 128, Some(&cache), false, estimate).unwrap();
        assert_eq!(first.row_count, 1);
        let revision = db.history_revision();
        let (visible, wait_visible) = channel();
        let (resume, wait_resume) = channel();
        let wait_resume = Mutex::new(wait_resume);
        let timeout = Duration::from_secs(10);
        assert!(
            db.after_replica_insert
                .set(Box::new(move || {
                    visible.send(()).unwrap();
                    wait_resume.lock().unwrap().recv_timeout(timeout).unwrap();
                }))
                .is_ok()
        );
        let key = format!("{}1", table.row_prefix()).into_bytes();
        let result = std::thread::scope(|scope| {
            let (start, wait_start) = channel();
            let writer = db.clone();
            scope.spawn(move || {
                wait_start.recv_timeout(timeout).unwrap();
                writer
                    .try_insert_replica_record(key, seq, 0, 0, 0, 0)
                    .unwrap();
            });
            let result = TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
                if sample.row_count == 1 {
                    start.send(()).unwrap();
                    wait_visible.recv_timeout(timeout).unwrap();
                    assert_eq!(db.history_revision(), revision);
                }
                estimate(sample)
            });
            resume.send(()).unwrap();
            result.unwrap()
        });
        assert_eq!(result.row_count, 0);
        assert_eq!(cache.hits.get(), 0);
        assert_ne!(db.history_revision(), revision);
    }

    #[test]
    fn cache_hit_rechecks_replaced_roots_before_returning() {
        let (db, table, _dir) = sample_fixture();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let cache = SampleCache::default();
        TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
            sample.estimate(&table, None, &[], false)
        })
        .unwrap();
        let result = TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    db.update_roots(|roots| crate::StorageRoots {
                        read_seq_floor: seq + 1,
                        ..roots.clone()
                    })
                });
            });
            sample.estimate(&table, None, &[], false)
        });
        assert!(matches!(result, Err(error) if error.contains("storage statistics scan failed")));
        assert_eq!(cache.hits.get(), 0);
    }

    #[test]
    fn tail_stays_bounded_and_repeatable_with_mixed_widths() {
        let sample = || {
            let mut tail = TailSample::new();
            for i in 0..10_000 {
                tail.push(format!("{i}:{}", "x".repeat(i % 1024)));
                let bytes = tail.rows.iter().map(|(_, _, v)| v.len()).sum::<usize>();
                assert!(bytes <= TAIL_BYTES);
                assert!(tail.rows.len() <= TAIL_ROWS);
            }
            tail.rows.into_sorted_vec()
        };
        let first = sample();
        assert!((32..TAIL_ROWS).contains(&first.len()));
        assert_eq!(first, sample());
    }

    #[test]
    fn sample_matches_sorted_priorities_even_when_the_widest_row_arrives_last() {
        for (width, count) in [(128, TAIL_ROWS), (1024, 64), (2048, 32)] {
            let mut rng = SmallRng::seed_from_u64(0);
            let mut priorities = Vec::new();
            let mut tail = TailSample::new();
            for i in 1..=4096 {
                let value = if i == 4096 {
                    "x".repeat(width)
                } else {
                    i.to_string()
                };
                priorities.push((rng.next_u64(), i, value.clone()));
                tail.push(value);
            }
            priorities.sort_unstable();
            assert_eq!(tail.rows.into_sorted_vec(), priorities[..count]);
        }
    }

    #[test]
    fn tail_projection_fits_even_at_the_largest_row_count() {
        let mut tail = TailSample::new();
        for _ in 0..TAIL_ROWS {
            tail.push(r#"{"v":"1"}"#.into());
        }
        let filter = WhereExpr::IsNotNull("v".into());
        let estimate = ScanEstimate {
            counts: vec![(&filter, 0)],
            types: ColumnTypeMap::new(),
            needs_histograms: false,
        };
        let projected = estimate
            .with_tail(&tail, u64::MAX, crate::catalog::RowFormat::Typed)
            .unwrap()
            .unwrap();
        assert_eq!(projected.counts[0].1, u64::MAX);
    }

    #[test]
    fn oversized_tail_falls_back_without_decoding_or_counting_only_small_rows() {
        let mut tail = TailSample::new();
        tail.push("x".repeat(TAIL_BYTES + 1));
        assert!(tail.rows.is_empty());
        let filter = WhereExpr::IsNull("v".to_string());
        let estimate = ScanEstimate {
            counts: vec![(&filter, 0)],
            types: ColumnTypeMap::new(),
            needs_histograms: false,
        };
        assert!(
            estimate
                .with_tail(&tail, 1, crate::catalog::RowFormat::Typed)
                .unwrap()
                .is_none()
        );
    }
}
