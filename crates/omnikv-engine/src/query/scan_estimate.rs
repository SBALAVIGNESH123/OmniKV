use super::{CmpOp, ColumnHistogram, DEFAULT_ROW_ESTIMATE, IndexOption, SqlValue, WhereExpr};
use crate::catalog::TableDef;
use crate::sql_exec::Row;
use crate::volcano::{ColumnTypeMap, try_eval_where_typed};
use rand::{Rng, SeedableRng, rngs::SmallRng, seq::SliceRandom};
use std::cell::RefCell;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};

#[path = "scan_refresh.rs"]
mod refresh;
use refresh::SampleKeys;

const PREFIX_ROWS: usize = 1000;
const PREFIX_BYTES: usize = 256 * 1024;
const CACHE_TABLES: usize = 2;
const TAIL_ROWS: usize = 256;
const TAIL_BYTES: usize = 64 * 1024;
const PREFIX_AND_TAIL_KEYS: usize = PREFIX_BYTES + TAIL_ROWS * refresh::MAX_TAIL_KEY;

#[derive(Default)]
pub(super) struct ScanCounts {
    pub filter: Option<(WhereExpr, u64)>,
    pub progress: Option<(usize, ScanProgress)>,
    pub index_rows: HashMap<u32, u64>,
    pub pruned: HashSet<u32>,
}

pub(super) struct ScanStats {
    pub row_count: u64,
    pub avg_row_bytes: u64,
    pub counts: Option<ScanCounts>,
    pub histograms: Vec<ColumnHistogram>,
}

impl ScanStats {
    fn fallback() -> Self {
        Self {
            row_count: DEFAULT_ROW_ESTIMATE,
            avg_row_bytes: 128,
            counts: None,
            histograms: Vec::new(),
        }
    }
}

#[derive(Default)]
pub struct SampleCache {
    entries: RefCell<VecDeque<CachedSample>>,
    #[cfg(test)]
    pub hits: std::cell::Cell<usize>,
    #[cfg(test)]
    pub refreshes: std::cell::Cell<usize>,
    #[cfg(test)]
    before_admission: RefCell<Option<Box<dyn FnOnce() + Send>>>,
}

#[cfg(test)]
impl SampleCache {
    pub(crate) fn retained_bytes(&self) -> (usize, usize) {
        let entries = self.entries.borrow();
        let mut bytes = size_of::<Self>() + entries.capacity() * size_of::<CachedSample>();
        let mut keys = 0;
        for entry in entries.iter() {
            let sample = &entry.sample;
            bytes += entry.table.capacity()
                + entry.uid.capacity()
                + sample.prefix.capacity() * size_of::<String>()
                + sample.prefix.iter().map(String::capacity).sum::<usize>()
                + sample.tail.rows.capacity() * size_of::<TailRow>();
            for row in &sample.tail.rows {
                bytes += row.value.capacity();
                keys += row.key.capacity();
            }
            if let Some(tracked) = &sample.keys {
                keys += tracked.last.capacity()
                    + tracked.prefix.capacity() * size_of::<String>()
                    + tracked.prefix.iter().map(String::capacity).sum::<usize>();
            }
        }
        (bytes + keys, keys)
    }
}

struct CachedSample {
    roots: Weak<crate::StorageRoots>,
    seq: u64,
    revision: u64,
    at_head: bool,
    table: String,
    uid: String,
    sample: TableSample,
}

pub(super) struct TableSample {
    prefix_checked: std::cell::Cell<bool>,
    keys: Option<SampleKeys>,
    prefix: Vec<String>,
    tail: TailSample,
    row_count: u64,
    truncated: bool,
}

// Validate the same object of nullable strings as Row without building a map.
fn valid_row_shape(value: &str) -> bool {
    use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
    use std::fmt;

    struct Text;
    impl<'de> Deserialize<'de> for Text {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_str(Self)
        }
    }
    impl Visitor<'_> for Text {
        type Value = Self;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a string")
        }
        fn visit_str<E>(self, _: &str) -> Result<Self, E> {
            Ok(Self)
        }
    }

    struct Fields;
    impl<'de> Visitor<'de> for Fields {
        type Value = ();
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a stored row")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while map.next_entry::<Text, Option<Text>>()?.is_some() {}
            Ok(())
        }
    }
    let mut json = serde_json::Deserializer::from_str(value);
    json.deserialize_map(Fields)
        .and_then(|()| json.end())
        .is_ok()
}

impl TableSample {
    fn fits_cache(&self, prefix_bytes: usize) -> bool {
        if prefix_bytes <= PREFIX_BYTES {
            return true;
        }
        // The last prefix row may cross the scan threshold. Borrow only spare
        // tail key space, without increasing the value or total payload limits.
        let Some(keys) = &self.keys else { return false };
        let Some((key, value)) = keys.prefix.last().zip(self.prefix.last()) else {
            return false;
        };
        let tail_keys: usize = self.tail.rows.iter().map(|row| row.key.len()).sum();
        prefix_bytes - key.len() - value.len() < PREFIX_BYTES
            && self.prefix.iter().map(String::len).sum::<usize>() <= PREFIX_BYTES
            && prefix_bytes + tail_keys <= PREFIX_AND_TAIL_KEYS
    }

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
            let (sample, _) = Self::read(table, db, seq, sample_limit, has_filter, false)?;
            return evaluate(&sample);
        };
        let retry = |first: Result<ScanStats, String>| {
            crate::volcano::check_query_deadline()?;
            let roots = Arc::downgrade(&db.load_roots());
            let revision = db.history_revision();
            // A read starting inside a backfill cannot pass final validation.
            if revision & 1 != 0 {
                return first.map(|_| ScanStats::fallback());
            }
            let (sample, _) = Self::read(table, db, seq, sample_limit, has_filter, false)?;
            let stats = evaluate(&sample)?;
            if db.sample_is_current(&roots, revision) {
                Ok(stats)
            } else {
                Ok(ScanStats::fallback())
            }
        };
        // A weak reference distinguishes replaced storage without pinning a heap.
        let roots = Arc::downgrade(&db.load_roots());
        let revision = db.history_revision();
        let candidate = cache
            .entries
            .borrow()
            .iter()
            .enumerate()
            .find_map(|(i, entry)| {
                if entry.revision != revision
                    || !entry.roots.ptr_eq(&roots)
                    || entry.table != table.name
                    || entry.uid != table.table_uid
                {
                    return None;
                }
                entry.changes(table, seq).map(|changes| (i, changes))
            });
        let refreshed = if let Some((i, changes)) = candidate {
            if changes.is_empty() {
                let result = evaluate(&cache.entries.borrow()[i].sample);
                if db.sample_is_current(&roots, revision) {
                    #[cfg(test)]
                    cache.hits.set(cache.hits.get() + 1);
                    return result;
                }
                return retry(result);
            }
            match cache.entries.borrow_mut().remove(i) {
                Some(entry) => entry.refresh(db, changes)?,
                None => None,
            }
        } else {
            None
        };
        let incremental = refreshed.is_some();
        let (sample, cacheable) = if let Some(sample) = refreshed {
            #[cfg(test)]
            cache.refreshes.set(cache.refreshes.get() + 1);
            (sample, true)
        } else {
            Self::read(table, db, seq, sample_limit, true, true)?
        };
        let result = evaluate(&sample);
        #[cfg(test)]
        if let Some(hook) = cache.before_admission.borrow_mut().take() {
            hook();
        }
        let current = cacheable && db.sample_is_current(&roots, revision);
        if current && result.is_ok() {
            let mut entries = cache.entries.borrow_mut();
            entries.retain(|entry| entry.table != table.name);
            if entries.len() == CACHE_TABLES {
                entries.pop_front();
            }
            entries.push_back(CachedSample {
                roots,
                seq,
                revision,
                at_head: seq != 0 && seq.checked_add(1) == Some(db.get_seq()),
                table: table.name.clone(),
                uid: table.table_uid.clone(),
                sample,
            });
        } else if (incremental && !current) || db.sample_history_changed(&roots, revision) {
            return retry(result);
        }
        result
    }

    fn read(
        table: &TableDef,
        db: &crate::OmniKV,
        seq: u64,
        sample_limit: usize,
        sample_tail: bool,
        track_keys: bool,
    ) -> Result<(Self, bool), String> {
        let prefix = table.row_prefix();
        let scan_error = |error| {
            format!(
                "storage statistics scan failed for table '{}': {error}",
                table.name
            )
        };
        let mut cursor = db.prefix_cursor(&prefix, seq).map_err(scan_error)?;
        let mut keys = track_keys.then(SampleKeys::default);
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
            if keys.is_some() && key.contains(char::REPLACEMENT_CHARACTER) {
                keys = None;
            }
            if sample.len() < PREFIX_ROWS && bytes < PREFIX_BYTES {
                let size = key.len().saturating_add(value.len());
                crate::volcano::charge_work(size.saturating_mul(2).saturating_add(64))?;
                bytes = bytes.saturating_add(size);
                if let Some(keys) = &mut keys {
                    keys.prefix.push(key);
                }
                sample.push(value);
            } else if sample_tail {
                if key.len() > refresh::MAX_TAIL_KEY {
                    keys = None;
                }
                if let Some(keys) = &mut keys {
                    tail.push(value, &key);
                    keys.last = key;
                } else {
                    tail.push(value, "");
                }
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
            prefix_checked: std::cell::Cell::new(false),
            keys,
            prefix: sample,
            tail,
            row_count,
            truncated,
        };
        cacheable &= !truncated && sample.fits_cache(bytes);
        Ok((sample, cacheable))
    }

    pub(super) fn estimate(
        &self,
        table: &TableDef,
        filter: Option<&WhereExpr>,
        candidates: &[IndexOption<'_>],
        collect_histograms: bool,
        scan_limit: Option<usize>,
    ) -> Result<ScanStats, String> {
        let sample = &self.prefix;
        let row_count = self.row_count;
        let truncated = self.truncated;
        let mut estimate = if truncated {
            None
        } else {
            ScanEstimate::new(
                table,
                filter,
                candidates,
                sample.len() + self.tail.rows.len(),
            )
        };
        if let Some(est) = &mut estimate {
            est.narrow(self, table.row_format, candidates)?;
        }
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
        if estimate.is_none() && !collect_histograms && filter.is_none() {
            if !self.prefix_checked.get() {
                for value in sample {
                    crate::volcano::check_query_deadline()?;
                    if !valid_row_shape(value) {
                        decode(value)?;
                    }
                }
                self.prefix_checked.set(true);
            }
            return Ok(ScanStats {
                row_count,
                avg_row_bytes,
                counts: None,
                histograms: Vec::new(),
            });
        }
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
        let mut prefix = ScanProgress::default();
        for value in sample {
            crate::volcano::check_query_deadline()?;
            let row = decode(value)?;
            if let Some(est) = &mut estimate {
                let matched = est.observe(&row)?;
                if scan_limit.is_some_and(|limit| prefix.matches < limit) {
                    prefix.visited += 1;
                    prefix.matches += usize::from(matched);
                }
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
        self.prefix_checked.set(true);
        let mut counts = estimate.map(ScanEstimate::finish);
        if let Some(limit) = scan_limit
            && let Some(counts) = &mut counts
            && counts.filter.is_some()
        {
            counts.progress = Some((limit, prefix));
        }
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

#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
struct TailRow {
    priority: u64,
    position: u64,
    value: String,
    key: String,
}

// The widest row in the entire tail sets k, independently of which rows win.
struct TailSample {
    rows: BinaryHeap<TailRow>,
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

    fn push(&mut self, value: String, key: &str) {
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
                .is_some_and(|worst| priority >= worst.priority)
            {
                return;
            }
            self.rows.pop();
        }
        self.rows.push(TailRow {
            priority,
            position: self.seen,
            value,
            key: key.to_owned(),
        });
    }
}

// Count range checks, independently of the full WHERE predicate.
const RANGE_CHECKS: usize = 8 * (PREFIX_ROWS + TAIL_ROWS);
const PILOT_ROWS: usize = 32;

#[cfg(test)]
thread_local! {
    static CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn refinement_draws(budget: usize, prefix: usize, tail: usize) -> [usize; 2] {
    let prefix = prefix.min(PILOT_ROWS);
    let tail = tail.min(PILOT_ROWS);
    let first = prefix.min(budget.div_ceil(2));
    let second = tail.min(budget - first);
    [prefix.min(budget - second), second]
}

struct ScanEstimate<'a> {
    counts: Vec<(Option<u32>, &'a WhereExpr, u64)>,
    types: ColumnTypeMap,
    needs_histograms: bool,
    pruned: HashSet<u32>,
}

impl<'a> ScanEstimate<'a> {
    fn new(
        table: &TableDef,
        filter: Option<&'a WhereExpr>,
        candidates: &'a [IndexOption<'_>],
        rows: usize,
    ) -> Option<Self> {
        let mut counts = Vec::new();
        let mut needs_histograms = false;
        for (id, expr) in filter.into_iter().map(|expr| (None, expr)).chain(
            candidates
                .iter()
                .map(|(idx, bounds)| (Some(idx.id), bounds)),
        ) {
            if can_sample(expr, &mut 32) || (id.is_none() && can_sample_comparisons(expr, rows)) {
                counts.push((id, expr, 0));
            } else {
                needs_histograms = true;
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
            pruned: HashSet::new(),
        })
    }

    fn finish(self) -> ScanCounts {
        let mut result = ScanCounts {
            pruned: self.pruned,
            ..ScanCounts::default()
        };
        for (id, expr, rows) in self.counts {
            if let Some(id) = id {
                result.index_rows.insert(id, rows);
            } else {
                result.filter = Some((expr.clone(), rows));
            }
        }
        result
    }

    fn narrow(
        &mut self,
        sample: &TableSample,
        format: crate::catalog::RowFormat,
        candidates: &[IndexOption<'_>],
    ) -> Result<(), String> {
        let remaining = sample.row_count - sample.prefix.len() as u64;
        if sample.tail.rows.len() < remaining.min(32) as usize {
            return Ok(());
        }
        let rows = sample.prefix.len() + sample.tail.rows.len();
        let n = self.counts.iter().filter(|(id, _, _)| id.is_some()).count();
        if rows.saturating_mul(n) <= RANGE_CHECKS {
            return Ok(());
        }
        let draws = (RANGE_CHECKS / 4 / n).min(PILOT_ROWS);
        if draws == 0 {
            self.needs_histograms = true;
            self.counts.retain(|(id, _, _)| id.is_none());
            return Ok(());
        }

        let mut rng = SmallRng::seed_from_u64(1);
        let mut prefix: Vec<_> = sample.prefix.iter().collect();
        let mut tail: Vec<_> = sample.tail.rows.iter().map(|row| &row.value).collect();
        prefix.shuffle(&mut rng);
        tail.shuffle(&mut rng);
        let (prefix, prefix_rest) = prefix.split_at(draws.min(prefix.len()));
        let (tail, tail_rest) = tail.split_at(draws.min(tail.len()));
        let populations = [sample.prefix.len() as u64, remaining];
        let mut ranges = self
            .counts
            .iter()
            .filter_map(|(id, expr, _)| id.map(|id| (id, *expr)))
            .collect::<Vec<_>>();
        let Some(scores) = self.score_ranges(&ranges, [prefix, tail], populations, format)? else {
            self.counts.clear();
            self.needs_histograms = true;
            return Ok(());
        };
        let mut ranked = candidates
            .iter()
            .filter_map(|(idx, _)| {
                scores
                    .get(&idx.id)
                    .map(|score| (*score, 0, &idx.name, idx.id))
            })
            .collect::<Vec<_>>();
        let budget = RANGE_CHECKS - (prefix.len() + tail.len()) * n;
        let finalists = budget / rows;
        if ranked.len() <= finalists {
            return Ok(());
        }
        let (_, first_pruned, _) = ranked.select_nth_unstable(finalists);
        let cutoff = first_pruned.0;
        if ranked[..finalists].iter().any(|entry| entry.0 == cutoff) {
            ranges.retain(|(id, _)| scores[id] == cutoff);
            // Reserve every full sample before spending the remainder on the tie.
            let extra = (budget % rows) / ranges.len();
            let [p, t] = refinement_draws(extra, prefix_rest.len(), tail_rest.len());
            if p + t > 0 {
                let Some(refined) = self.score_ranges(
                    &ranges,
                    [&prefix_rest[..p], &tail_rest[..t]],
                    populations,
                    format,
                )?
                else {
                    self.counts.clear();
                    self.needs_histograms = true;
                    return Ok(());
                };
                for (score, second, _, id) in &mut ranked {
                    if *score == cutoff {
                        *second = refined[id];
                    }
                }
                ranked.select_nth_unstable(finalists);
            }
        }
        self.pruned
            .extend(ranked[finalists..].iter().map(|entry| entry.3));
        self.counts
            .retain(|(id, _, _)| id.is_none_or(|id| !self.pruned.contains(&id)));
        Ok(())
    }

    fn score_ranges(
        &self,
        ranges: &[(u32, &WhereExpr)],
        samples: [&[&String]; 2],
        populations: [u64; 2],
        format: crate::catalog::RowFormat,
    ) -> Result<Option<HashMap<u32, u64>>, String> {
        let mut scores = HashMap::with_capacity(ranges.len());
        let mut hits = vec![0u64; ranges.len()];
        for (values, population) in samples.into_iter().zip(populations) {
            if values.is_empty() {
                continue;
            }
            hits.fill(0);
            for value in values {
                crate::volcano::check_query_deadline()?;
                let Some(row) = crate::plan_exec::PlanExecutor::deserialize_row(value, format)
                else {
                    return Ok(None);
                };
                for ((_, expr), count) in ranges.iter().zip(&mut hits) {
                    #[cfg(test)]
                    CHECKS.set(CHECKS.get() + 1);
                    *count += u64::from(try_eval_where_typed(&row, expr, &self.types)?);
                }
            }
            for ((id, _), count) in ranges.iter().zip(&hits) {
                *scores.entry(*id).or_default() += project(population, *count, values.len() as u64);
            }
        }
        Ok(Some(scores))
    }

    fn observe(&mut self, row: &Row) -> Result<bool, String> {
        let mut filter_match = false;
        for (id, expr, count) in &mut self.counts {
            #[cfg(test)]
            if id.is_some() {
                CHECKS.set(CHECKS.get() + 1);
            }
            let matched = try_eval_where_typed(row, expr, &self.types)?;
            *count += u64::from(matched);
            if id.is_none() {
                filter_match = matched;
            }
        }
        Ok(filter_match)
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
        for entry in &tail.rows {
            let value = &entry.value;
            crate::volcano::check_query_deadline()?;
            // Optional sampling must not fail a LIMIT that stops before this row.
            let Some(row) = crate::plan_exec::PlanExecutor::deserialize_row(value, format) else {
                return Ok(None);
            };
            self.observe(&row)?;
        }
        // Only the tail is sampled. The prefix contributes its actual count.
        for (_, _, hits) in &mut self.counts {
            *hits = project(remaining, *hits, count);
        }
        Ok(Some(self))
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct ScanProgress {
    visited: usize,
    matches: usize,
}

impl ScanProgress {
    pub fn visits(self, limit: usize, rows: u64, hits: u64) -> u128 {
        if self.matches == limit {
            return self.visited as u128;
        }
        if limit as u64 > hits {
            return u128::from(rows);
        }
        // The expected position of match k among m uniformly placed matches is k(n+1)/(m+1).
        let tail = u128::from(rows) - self.visited as u128;
        let tail_hits = u128::from(hits) - self.matches as u128;
        self.visited as u128 + ((tail + 1) * (limit - self.matches) as u128).div_ceil(tail_hits + 1)
    }
}

fn project(population: u64, hits: u64, count: u64) -> u64 {
    ((u128::from(population) * u128::from(hits) + u128::from(count / 2)) / u128::from(count)) as u64
}

// Count comparisons instead of syntax nodes for a conjunction of cheap bounds.
fn can_sample_comparisons(expr: &WhereExpr, rows: usize) -> bool {
    let mut left = (32 * (PREFIX_ROWS + TAIL_ROWS) / rows.max(1)).min(128);
    let mut stack = vec![expr];
    while let Some(term) = stack.pop() {
        match term {
            WhereExpr::And(a, b) if stack.len() + 2 <= left => {
                stack.push(a);
                stack.push(b);
            }
            WhereExpr::Comparison { .. } if left > 0 && can_sample(term, &mut 1) => left -= 1,
            _ => return false,
        }
    }
    true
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

    #[test]
    fn shape_check_matches_stored_rows() {
        use crate::catalog::RowFormat;
        use crate::plan_exec::PlanExecutor;
        for value in [
            "{}",
            r#"{"a":"NULL","b":null,"b":"again"}"#,
            r#"{"\u0000":"a\nb","a\"b":"\ud83d\udc4b"}"#,
            r#"{"bad":"\ud800"}"#,
            r#"{"bad":false}"#,
            r#"{"bad":0}"#,
            r#"{"bad":{}}"#,
            r#"{"bad":[]}"#,
            r#"{"good":"value"} []"#,
            r#"{"bad":null,}"#,
            r#"["bad"]"#,
            "null",
            "",
        ] {
            for format in [RowFormat::Legacy, RowFormat::Typed] {
                assert_eq!(
                    valid_row_shape(value),
                    PlanExecutor::deserialize_row_checked(value, format).is_ok(),
                    "{value}"
                );
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn shape_check_agrees_with_json_decode_on_escaped_fields(
            key in ".{0,32}",
            text in ".{0,64}",
            suffix in proptest::sample::select(vec!["", " ", "{}", "x"]),
            field in proptest::sample::select(vec!["null", "true", "[]", "{}", "0", "\"NULL\""]),
        ) {
            let key = serde_json::to_string(&key).unwrap();
            let text = serde_json::to_string(&text).unwrap();
            let value = format!(r#"{{{key}:{text},"v":{field}}}{suffix}"#);
            proptest::prop_assert_eq!(valid_row_shape(&value), serde_json::from_str::<Row>(&value).is_ok());
        }
    }

    #[test]
    fn prefix_values_and_tail_keys_both_limit_cache_admission() {
        let key = "k".repeat(refresh::MAX_TAIL_KEY);
        let mut sample = TableSample {
            prefix_checked: std::cell::Cell::new(false),
            keys: Some(SampleKeys {
                prefix: vec!["a".into()],
                last: key.clone(),
            }),
            prefix: vec!["x".repeat(PREFIX_BYTES)],
            tail: TailSample::new(),
            row_count: 1,
            truncated: false,
        };
        for _ in 0..TAIL_ROWS - 1 {
            sample.tail.push("v".into(), &key);
            sample.row_count += 1;
        }
        assert!(sample.fits_cache(PREFIX_BYTES + 1));
        sample.prefix[0].push('x');
        assert!(!sample.fits_cache(PREFIX_BYTES + 2));
        sample.prefix[0].pop();
        sample.tail.push("v".into(), &key[1..]);
        sample.row_count += 1;
        assert!(sample.fits_cache(PREFIX_BYTES + 1));
        sample.keys.as_mut().unwrap().prefix[0].push('a');
        assert!(!sample.fits_cache(PREFIX_BYTES + 2));
    }

    #[test]
    fn invalid_replacement_cannot_reuse_prefix_validation() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let read = || {
            let pin = db.snapshot_guard();
            TableSample::load(
                &table,
                &db,
                pin.sequence(),
                128,
                Some(&cache),
                false,
                |sample| sample.estimate(&table, None, &[], false, None),
            )
        };
        assert_eq!(read().unwrap().row_count, 1);
        assert!(cache.entries.borrow()[0].sample.prefix_checked.get());
        assert_eq!(read().unwrap().row_count, 1);
        let mut batch = crate::WriteBatch::new();
        batch
            .set(&format!("{}1", table.row_prefix()), r#"{"id":1}"#.into())
            .unwrap();
        db.commit_batch(&batch).unwrap();
        assert!(matches!(read(), Err(error) if error.contains("invalid stored row JSON")));
        assert_eq!(cache.refreshes.get(), 1);
        assert!(cache.entries.borrow().is_empty());
    }

    #[test]
    fn limit_projects_only_the_missing_matches() {
        let prefix = ScanProgress {
            visited: 1000,
            matches: 2,
        };
        assert_eq!(prefix.visits(3, 2000, 102), 1010);
        assert_eq!(prefix.visits(4, 2000, 5), 1501);
        assert_eq!(prefix.visits(5, 2000, 5), 1751);
        assert_eq!(prefix.visits(6, 2000, 5), 2000);
        assert_eq!(ScanProgress::default().visits(0, 0, 0), 0);
        let unknown = ScanProgress::default();
        assert_eq!(unknown.visits(1, 100, 1), 51);
        assert_eq!(unknown.visits(1, 100, 0), 100);
        assert_eq!(unknown.visits(1, u64::MAX, 1), 1_u128 << 63);
        assert_eq!(
            unknown.visits(usize::MAX, u64::MAX, u64::MAX),
            usize::MAX as u128
        );
    }

    pub(super) fn sample_fixture() -> (Arc<crate::OmniKV>, TableDef, tempfile::TempDir) {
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
        check_replica_insert(InsertTiming::CacheHit, ReplicaPause::AfterInsert);
    }

    #[test]
    fn cache_miss_rechecks_backfill_before_revision_publication() {
        check_replica_insert(InsertTiming::CacheMiss, ReplicaPause::AfterInsert);
    }

    #[test]
    fn cache_miss_does_not_repeat_a_scan_for_a_newer_write() {
        check_replica_insert(InsertTiming::CacheMiss, ReplicaPause::NewerWrite);
        check_replica_insert(InsertTiming::BeforeAdmission, ReplicaPause::NewerWrite);
    }

    #[test]
    fn cache_miss_rechecks_backfill_before_admission() {
        check_replica_insert(InsertTiming::BeforeAdmission, ReplicaPause::AfterInsert);
    }

    #[test]
    fn cache_hit_rejects_retry_before_backfill_insert() {
        check_replica_insert(InsertTiming::CacheHit, ReplicaPause::BeforeInsert);
    }

    #[test]
    fn cache_miss_rejects_retry_before_backfill_insert() {
        check_replica_insert(InsertTiming::CacheMiss, ReplicaPause::BeforeInsert);
    }

    enum ReplicaPause {
        BeforeInsert,
        AfterInsert,
        NewerWrite,
    }

    enum InsertTiming {
        CacheHit,
        CacheMiss,
        BeforeAdmission,
    }

    fn check_replica_insert(timing: InsertTiming, pause: ReplicaPause) {
        use std::sync::{Mutex, mpsc::channel};
        use std::time::Duration;
        let (db, table, _dir) = sample_fixture();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let cache = SampleCache::default();
        let estimate = |sample: &TableSample| sample.estimate(&table, None, &[], false, None);
        let warm = matches!(timing, InsertTiming::CacheHit);
        if warm {
            let first =
                TableSample::load(&table, &db, seq, 128, Some(&cache), false, estimate).unwrap();
            assert_eq!(first.row_count, 1);
        }
        let revision = db.history_revision();
        let backfill = !matches!(pause, ReplicaPause::NewerWrite);
        let hook = match pause {
            ReplicaPause::BeforeInsert => &db.before_backfill_insert,
            _ => &db.after_replica_insert,
        };
        let (paused, wait_paused) = channel();
        let (resume, wait_resume) = channel();
        let wait_resume = Mutex::new(wait_resume);
        let timeout = Duration::from_secs(10);
        assert!(
            hook.set(Box::new(move || {
                paused.send(()).unwrap();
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
                    .try_insert_replica_record(key, seq + u64::from(!backfill), 0, 0, 0, 0)
                    .unwrap();
            });
            let observer = db.clone();
            let trigger = move || {
                start.send(()).unwrap();
                wait_paused.recv_timeout(timeout).unwrap();
                assert_eq!(observer.history_revision(), revision + u64::from(backfill));
            };
            let during_evaluation = if matches!(timing, InsertTiming::BeforeAdmission) {
                cache.before_admission.replace(Some(Box::new(trigger)));
                None
            } else {
                Some(trigger)
            };
            let evaluations = std::cell::Cell::new(0);
            let result = TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
                if evaluations.get() == 0
                    && let Some(trigger) = &during_evaluation
                {
                    trigger();
                }
                evaluations.set(evaluations.get() + 1);
                estimate(sample)
            });
            resume.send(()).unwrap();
            assert_eq!(evaluations.get(), 1);
            result.unwrap()
        });
        if backfill {
            assert_eq!(result.row_count, DEFAULT_ROW_ESTIMATE);
            assert!(result.counts.is_none());
            assert!(result.histograms.is_empty());
        } else {
            assert_eq!(result.row_count, 1);
        }
        assert_eq!(cache.hits.get(), 0);
        assert_eq!(db.history_revision(), revision + 2 * u64::from(backfill));
        assert_eq!(cache.entries.borrow().len(), usize::from(warm));
        for expected_hits in [0, 1] {
            let fresh =
                TableSample::load(&table, &db, seq, 128, Some(&cache), false, estimate).unwrap();
            assert_eq!(fresh.row_count, u64::from(!backfill));
            assert_eq!(cache.hits.get(), expected_hits);
        }
    }

    #[test]
    fn retry_validates_both_roots_and_revision_after_evaluation() {
        enum Change {
            None,
            Roots,
            Backfill,
        }

        for warm in [false, true] {
            for change in [Change::None, Change::Roots, Change::Backfill] {
                let (db, table, _dir) = sample_fixture();
                let pin = db.snapshot_guard();
                let seq = pin.sequence();
                let cache = SampleCache::default();
                let estimate =
                    |sample: &TableSample| sample.estimate(&table, None, &[], false, None);
                if warm {
                    TableSample::load(&table, &db, seq, 128, Some(&cache), false, estimate)
                        .unwrap();
                }
                let evaluations = std::cell::Cell::new(0);
                let delete = |id| {
                    let key = format!("{}{id}", table.row_prefix()).into_bytes();
                    db.try_insert_replica_record(key, seq, 0, 0, 0, 0).unwrap();
                };
                let result =
                    TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
                        let stats = estimate(sample)?;
                        evaluations.set(evaluations.get() + 1);
                        match evaluations.get() {
                            1 => delete(1),
                            2 => {
                                assert_eq!(stats.row_count, 0);
                                match change {
                                    Change::None => {}
                                    Change::Roots => db.update_roots(|roots| roots.clone()),
                                    Change::Backfill => delete(2),
                                }
                            }
                            _ => panic!("more than one retry"),
                        }
                        Ok(stats)
                    })
                    .unwrap();
                assert_eq!(evaluations.get(), 2);
                let expected = if matches!(change, Change::None) {
                    0
                } else {
                    DEFAULT_ROW_ESTIMATE
                };
                assert_eq!(result.row_count, expected);
                assert_eq!(cache.hits.get(), 0);
                assert_eq!(cache.entries.borrow().len(), usize::from(warm));
            }
        }
    }

    #[test]
    fn cache_hit_rechecks_replaced_roots_before_returning() {
        check_replaced_roots(true);
    }

    #[test]
    fn cache_miss_rechecks_replaced_roots_before_returning() {
        check_replaced_roots(false);
    }

    #[test]
    fn cache_miss_rechecks_replaced_roots_before_admission() {
        let (db, table, _dir) = sample_fixture();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let cache = SampleCache::default();
        let writer = db.clone();
        cache.before_admission.replace(Some(Box::new(move || {
            writer.update_roots(|roots| crate::StorageRoots {
                read_seq_floor: seq + 1,
                ..roots.clone()
            });
        })));
        let result = TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
            sample.estimate(&table, None, &[], false, None)
        });
        assert!(matches!(result, Err(error) if error.contains("storage statistics scan failed")));
        assert!(cache.entries.borrow().is_empty());
    }

    fn check_replaced_roots(warm: bool) {
        let (db, table, _dir) = sample_fixture();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let cache = SampleCache::default();
        if warm {
            TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
                sample.estimate(&table, None, &[], false, None)
            })
            .unwrap();
        }
        let result = TableSample::load(&table, &db, seq, 128, Some(&cache), false, |sample| {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    db.update_roots(|roots| crate::StorageRoots {
                        read_seq_floor: seq + 1,
                        ..roots.clone()
                    })
                });
            });
            sample.estimate(&table, None, &[], false, None)
        });
        assert!(matches!(result, Err(error) if error.contains("storage statistics scan failed")));
        assert_eq!(cache.hits.get(), 0);
    }

    #[test]
    fn cross_sequence_reuse_stops_at_the_memtable_budget() {
        let (db, table, _dir) = sample_fixture();
        let mut batch = crate::WriteBatch::new();
        for i in 2..=1025 {
            batch
                .set(
                    &format!("{}{i}", table.row_prefix()),
                    r#"{"id":"2"}"#.into(),
                )
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        let cache = SampleCache::default();
        let count = || {
            let snapshot = db.snapshot_guard();
            let stats = TableSample::load(
                &table,
                &db,
                snapshot.sequence(),
                128,
                Some(&cache),
                false,
                |sample| sample.estimate(&table, None, &[], false, None),
            )
            .unwrap();
            assert_eq!(stats.row_count, 1025);
        };
        count();
        count();
        assert_eq!(cache.hits.get(), 1);
        let mut batch = crate::WriteBatch::new();
        batch.set("other", "another value".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        count();
        assert_eq!(cache.hits.get(), 1);
    }

    #[test]
    fn refinement_never_spends_more_than_the_leftover_budget() {
        for budget in 0..=128 {
            for prefix in [0, 1, 12, 32, PREFIX_ROWS] {
                for tail in [0, 1, 12, 32, TAIL_ROWS] {
                    let [p, t] = refinement_draws(budget, prefix, tail);
                    assert!(p <= prefix && t <= tail);
                    assert!(p <= PILOT_ROWS && t <= PILOT_ROWS);
                    assert_eq!(
                        p + t,
                        budget.min(prefix.min(PILOT_ROWS) + tail.min(PILOT_ROWS))
                    );
                }
            }
        }
    }

    #[test]
    fn range_budget_weights_the_tail_and_breaks_ties_by_name() {
        use crate::secondary_index::{
            CURRENT_INDEX_ENCODING_VERSION, IndexDefinition, IndexFieldType, IndexNamespace,
        };

        let (_db, table, _dir) = sample_fixture();
        let mut sample = TableSample {
            prefix_checked: std::cell::Cell::new(false),
            keys: None,
            prefix: vec![r#"{"id":"0"}"#.into(); 1000],
            tail: TailSample::new(),
            row_count: 10_000,
            truncated: false,
        };
        for _ in 0..9000 {
            sample.tail.push(r#"{"id":"1"}"#.into(), "");
        }
        for (n, finalists, checks) in [
            (2, 2, 2512),
            (8, 8, 10048),
            (9, 7, 9880),
            (24, 6, 10038),
            (104, 4, 10016),
            (3000, 0, 0),
        ] {
            let indexes = (0..n)
                .map(|id| IndexDefinition {
                    id,
                    name: format!("i{id:04}"),
                    collection: table.name.clone(),
                    fields: vec![("id".into(), IndexFieldType::Integer)],
                    unique: false,
                    encoding_version: CURRENT_INDEX_ENCODING_VERSION,
                    namespace: IndexNamespace::Sql,
                })
                .collect::<Vec<_>>();
            let mut options = indexes
                .iter()
                .map(|index| {
                    (
                        index,
                        WhereExpr::Comparison {
                            column: "id".into(),
                            op: CmpOp::Eq,
                            value: SqlValue::Text(if index.id == n - 1 { "0" } else { "1" }.into()),
                        },
                    )
                })
                .collect::<Vec<_>>();
            for _ in 0..2 {
                CHECKS.set(0);
                let stats = sample
                    .estimate(&table, None, &options, false, None)
                    .unwrap();
                assert_eq!(CHECKS.get(), checks, "n={n}");
                assert!(CHECKS.get() <= RANGE_CHECKS);
                let counts = stats.counts.unwrap();
                assert_eq!(counts.index_rows.len(), finalists, "n={n}");
                if finalists == 0 {
                    assert!(counts.pruned.is_empty());
                } else {
                    assert_eq!(counts.index_rows[&(n - 1)], 1000);
                    assert_eq!(counts.pruned.len(), n as usize - finalists);
                    for id in 0..(finalists - 1) as u32 {
                        assert_eq!(counts.index_rows[&id], 9000);
                    }
                }
                options.reverse();
            }
        }
    }

    #[test]
    fn tail_stays_bounded_and_repeatable_with_mixed_widths() {
        let sample = || {
            let mut tail = TailSample::new();
            for i in 0..10_000 {
                tail.push(format!("{i}:{}", "x".repeat(i % 1024)), "");
                let bytes = tail.rows.iter().map(|row| row.value.len()).sum::<usize>();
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
                priorities.push(TailRow {
                    priority: rng.next_u64(),
                    position: i,
                    value: value.clone(),
                    key: String::new(),
                });
                tail.push(value, "");
            }
            priorities.sort_unstable();
            assert_eq!(tail.rows.into_sorted_vec(), priorities[..count]);
        }
    }

    #[test]
    fn tail_projection_fits_even_at_the_largest_row_count() {
        let mut tail = TailSample::new();
        for _ in 0..TAIL_ROWS {
            tail.push(r#"{"v":"1"}"#.into(), "");
        }
        let filter = WhereExpr::IsNotNull("v".into());
        let estimate = ScanEstimate {
            counts: vec![(None, &filter, 0)],
            pruned: HashSet::new(),
            types: ColumnTypeMap::new(),
            needs_histograms: false,
        };
        let projected = estimate
            .with_tail(&tail, u64::MAX, crate::catalog::RowFormat::Typed)
            .unwrap()
            .unwrap();
        assert_eq!(projected.counts[0].2, u64::MAX);
    }

    #[test]
    fn oversized_tail_falls_back_without_decoding_or_counting_only_small_rows() {
        let mut tail = TailSample::new();
        tail.push("x".repeat(TAIL_BYTES + 1), "");
        assert!(tail.rows.is_empty());
        let filter = WhereExpr::IsNull("v".to_string());
        let estimate = ScanEstimate {
            counts: vec![(None, &filter, 0)],
            pruned: HashSet::new(),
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
