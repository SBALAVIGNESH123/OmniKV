//! Volcano Iterator Model — streaming executor
//!
//! A pull-based iterator pipeline. Each operator implements `next()`
//! returning one row at a time, which means:
//! - O(1) memory for filter, project, limit
//! - Only sort and hash-join buffer rows (unavoidable)
//! - Can process tables larger than RAM
//!
//! ## Architecture
//! ```text
//! Client calls next()
//!    ↓
//! ProjectIter::next()
//!    ↓
//! LimitIter::next()
//!    ↓
//! SortIter::next()  ← buffers all rows (unavoidable for sort)
//!    ↓
//! FilterIter::next()  ← O(1) memory, passes through matching rows
//!    ↓
//! SeqScanIter::next()  ← reads one row at a time from storage
//! ```

#![expect(
    dead_code,
    reason = "The streaming executor contains staged operator variants used by benchmark and planner work that is not fully wired into the public SQL path yet."
)]

use crate::OmniKV;
use crate::catalog::{Catalog, ColumnType, RowFormat, TableDef};
use crate::optimizer::{AccessMethod, PlanNode};
use crate::sql::{AggFunc, CmpOp, JoinType, OrderByItem, SelectColumn, SqlValue, WhereExpr};
use crate::sql_exec::Row;
use std::collections::HashMap;
use std::sync::Arc;

/// PostgreSQL-compatible cancellation error message raised when an active
/// `SqlExecutor` query timeout expires during execution.
pub const QUERY_TIMEOUT_ERROR: &str = "canceling statement due to statement timeout";

thread_local! {
    static ACTIVE_QUERY_DEADLINE: std::cell::Cell<Option<std::time::Instant>> =
        const { std::cell::Cell::new(None) };
}

thread_local! {
    static WORK_BYTES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

pub(crate) struct WorkScope(std::marker::PhantomData<std::rc::Rc<()>>);

impl Drop for WorkScope {
    fn drop(&mut self) {
        WORK_BYTES.set(None);
    }
}

pub(crate) fn begin_work(bytes: usize) -> Option<WorkScope> {
    if WORK_BYTES.get().is_some() {
        return None;
    }
    WORK_BYTES.set(Some(bytes));
    Some(WorkScope(std::marker::PhantomData))
}

pub(crate) fn work_limited() -> bool {
    WORK_BYTES.get().is_some()
}

pub(crate) fn check_work(bytes: usize) -> Result<(), String> {
    if WORK_BYTES.get().is_some_and(|left| bytes > left) {
        return Err("query exceeds PgWire working memory budget".into());
    }
    Ok(())
}

// Count materializations cumulatively so nested plans cannot each spend the full budget.
pub(crate) fn charge_work(bytes: usize) -> Result<(), String> {
    check_work(bytes)?;
    WORK_BYTES.set(WORK_BYTES.get().map(|left| left - bytes));
    Ok(())
}

fn row_bytes(row: &Row) -> usize {
    let base = std::mem::size_of::<Row>().saturating_add(row.capacity().saturating_mul(64));
    row.iter().fold(base, |bytes, (key, value)| {
        bytes
            .saturating_add(key.capacity())
            .saturating_add(value.as_ref().map_or(0, String::capacity))
    })
}

pub(crate) fn retain_row(row: &Row) -> Result<(), String> {
    if work_limited() {
        charge_work(row_bytes(row))?;
    }
    Ok(())
}

pub(crate) struct QueryDeadlineGuard {
    prev: Option<std::time::Instant>,
}

impl Drop for QueryDeadlineGuard {
    fn drop(&mut self) {
        ACTIVE_QUERY_DEADLINE.with(|cell| cell.set(self.prev));
    }
}

pub(crate) fn install_query_deadline(deadline: Option<std::time::Instant>) -> QueryDeadlineGuard {
    let prev = ACTIVE_QUERY_DEADLINE.with(|cell| {
        let old = cell.get();
        let effective = match (old, deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
        cell.set(effective);
        old
    });
    QueryDeadlineGuard { prev }
}

#[inline]
pub(crate) fn check_query_deadline() -> Result<(), String> {
    ACTIVE_QUERY_DEADLINE.with(|cell| {
        if let Some(deadline) = cell.get()
            && std::time::Instant::now() > deadline
        {
            return Err(QUERY_TIMEOUT_ERROR.to_string());
        }
        Ok(())
    })
}

// ─── Iterator Trait ─────────────────────────────────────────────────────────

/// The core volcano iterator trait. Every operator implements this.
///
/// `next_row` is the compatibility primitive for custom operators and
/// complex nodes. Built-in streaming operators also override `next_chunk`, so
/// a caller can use batch dispatch for scan/filter/project/limit without
/// closing the operator set. The SQL dispatch policy is documented in
/// `docs/volcano-dispatch.md`.
pub trait RowIterator {
    /// Returns the next row, or None when exhausted.
    fn next_row(&mut self) -> Option<Row>;

    /// Returns the next row, or the storage/decoding error encountered while
    /// producing it. The infallible [`Self::next_row`] method remains the
    /// compatibility primitive for existing custom iterators; its default
    /// implementation treats those iterators as infallible.
    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        Ok(self.next_row())
    }

    /// Check for an error discovered while constructing or buffering an
    /// operator, without consuming a row. Existing custom iterators are
    /// infallible by default, preserving the public compatibility contract.
    fn check_error(&self) -> Result<(), String> {
        Ok(())
    }

    /// Fill `out` with up to `max_rows` rows and return the number appended.
    ///
    /// Implementations must return `0` only when exhausted or when
    /// `max_rows == 0`. The default preserves compatibility for existing and
    /// third-party row-at-a-time operators.
    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        let start_len = out.len();
        if max_rows == 0 {
            return 0;
        }
        while out.len() - start_len < max_rows {
            match self.next_row() {
                Some(row) => out.push(row),
                None => break,
            }
        }
        out.len() - start_len
    }

    /// Reset the iterator to the beginning (for nested loops).
    fn reset(&mut self) {}

    /// Collect all remaining rows (convenience, used for sort/hash-join).
    fn collect_all(&mut self) -> Vec<Row> {
        let mut rows = Vec::new();
        while let Some(row) = self.next_row() {
            rows.push(row);
        }
        rows
    }

    /// Collect all remaining rows, preserving storage and decoding errors.
    fn try_collect_all(&mut self) -> Result<Vec<Row>, String> {
        let mut rows = Vec::new();
        while let Some(row) = self.try_next_row()? {
            if rows.len().trailing_zeros() >= 6 {
                check_query_deadline()?;
            }
            retain_row(&row)?;
            rows.push(row);
        }
        Ok(rows)
    }
}

/// Default batch size for the chunked volcano path.
///
/// 1024 rows is intentionally conservative: it amortizes vtable dispatch while
/// keeping per-operator scratch buffers modest for typical SQL result rows.
pub const DEFAULT_ROW_CHUNK_SIZE: usize = 1024;

// ─── Sequential Scan Iterator ───────────────────────────────────────────────

/// Streams rows from a table one at a time.
///
/// The scan reads at a caller-provided MVCC sequence and overlays the
/// transaction's own buffered writes: rows the transaction has written or
/// deleted (but not yet committed) appear exactly as the transaction's
/// later statements will see them — PostgreSQL's read-your-own-writes.
/// A delete in the overlay removes the row; a write replaces it.
pub struct SeqScanIter {
    db: Arc<OmniKV>,
    cursor: Option<crate::RangeCursor>,
    table: String,
    format: RowFormat,
    overlay: TxnOverlay,
    staged: Vec<String>,
    staged_pos: usize,
    needed: Vec<String>,
    error: Option<String>,
}

/// A transaction's uncommitted writes as seen by scans inside that
/// transaction: full storage key → serialized row (Some) for a write,
/// tombstone (None) for a delete. Tombstones shadow (hide) storage rows
/// and writes replace them. Owned keys: an overlay is built per statement
/// from the transaction's staged batch and dropped with the plan.
pub type TxnOverlay = std::collections::HashMap<String, Option<String>>;

impl SeqScanIter {
    pub fn new(db: &Arc<OmniKV>, table: &TableDef) -> Self {
        Self::with_scan(db, table, db.get_seq(), None, None)
    }

    pub fn new_pruned(db: &Arc<OmniKV>, table: &TableDef, needed: &[String]) -> Self {
        let mut iter = Self::new(db, table);
        iter.needed = needed.to_vec();
        iter
    }

    /// Transaction-aware scan: reads at `scan_seq` (the transaction's
    /// snapshot) and applies `overlay` on top — the transaction's own
    /// buffered writes. Overlay keys are full storage row keys
    /// (`table.row_prefix() + pk`); a `Some` value replaces the stored
    /// row, `None` deletes it. Rows the overlay covers are skipped from
    /// the storage scan so exactly one copy survives.
    pub fn with_scan(
        db: &Arc<OmniKV>,
        table: &TableDef,
        scan_seq: u64,
        overlay: Option<&TxnOverlay>,
        reads: Option<&std::sync::Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        let prefix = table.row_prefix();
        if let Some(reads) = reads
            && let Ok(mut collector) = reads.lock()
            && let (_, Some(end)) = OmniKV::prefix_range_exclusive(&prefix)
        {
            collector.record_range(&prefix, &end);
        }
        let (cursor, mut error) = match db.prefix_cursor(&prefix, scan_seq) {
            Ok(cursor) => (Some(cursor), None),
            Err(e) => (
                None,
                Some(format!(
                    "storage scan failed for table '{}': {e}",
                    table.name
                )),
            ),
        };
        let mut staged = Vec::new();
        let mut pending = TxnOverlay::new();
        if let Some(overlay) = overlay {
            for (key, value) in overlay {
                if key.starts_with(&prefix) {
                    let bytes = 96 + 2 * key.len() + value.as_ref().map_or(0, String::len);
                    if let Err(e) = charge_work(bytes) {
                        error = Some(e);
                        break;
                    }
                    if value.is_some() && key.len() > prefix.len() {
                        staged.push(key.clone());
                    }
                    pending.insert(key.clone(), value.clone());
                }
            }
        }
        Self {
            db: db.clone(),
            cursor,
            table: table.name.clone(),
            format: table.row_format,
            overlay: pending,
            staged,
            staged_pos: 0,
            needed: Vec::new(),
            error,
        }
    }

    fn read_next(&mut self) -> Result<Option<Row>, String> {
        loop {
            check_query_deadline()?;
            let Some(cursor) = &mut self.cursor else {
                return Ok(None);
            };
            let stored = cursor.try_next(&self.db).map_err(|error| {
                format!("storage scan failed for table '{}': {error}", self.table)
            })?;
            let mut row = match stored {
                Some((key, value)) => {
                    if self.overlay.contains_key(&key) {
                        continue;
                    }
                    crate::plan_exec::PlanExecutor::deserialize_row_checked(&value, self.format)
                        .map_err(|error| {
                            format!("table '{}' row decode failed: {error}", self.table)
                        })?
                }
                None => {
                    let Some(key) = self.staged.get(self.staged_pos) else {
                        return Ok(None);
                    };
                    self.staged_pos += 1;
                    let value = self
                        .overlay
                        .get(key)
                        .and_then(Option::as_ref)
                        .ok_or("missing staged row")?;
                    crate::plan_exec::PlanExecutor::deserialize_row_checked(value, RowFormat::Typed)
                        .map_err(|error| {
                            format!("table '{}' staged row decode failed: {error}", self.table)
                        })?
                }
            };
            if work_limited() {
                check_work(row_bytes(&row))?;
            }
            if !self.needed.is_empty() {
                row.retain(|key, _| self.needed.iter().any(|c| c.eq_ignore_ascii_case(key)));
            }
            return Ok(Some(row));
        }
    }
}

impl RowIterator for SeqScanIter {
    fn next_row(&mut self) -> Option<Row> {
        self.try_next_row().ok().flatten()
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        self.check_error()?;
        self.read_next()
            .inspect_err(|e| self.error = Some(e.clone()))
    }

    fn check_error(&self) -> Result<(), String> {
        self.error.clone().map_or(Ok(()), Err)
    }

    fn reset(&mut self) {
        if let Some(cursor) = &mut self.cursor {
            cursor.reset();
        }
        self.staged_pos = 0;
    }
}

pub struct IndexScanIter {
    rows: Vec<Row>,
    pos: usize,
    error: Option<String>,
}

impl IndexScanIter {
    pub fn with_scan(
        db: &Arc<OmniKV>,
        catalog: &Arc<Catalog>,
        table: &TableDef,
        index_name: &str,
        predicate: Option<&WhereExpr>,
        scan_seq: u64,
        reads: Option<&Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        Self::with_scan_optional_id(
            db, catalog, table, index_name, None, predicate, scan_seq, reads,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_scan_id(
        db: &Arc<OmniKV>,
        catalog: &Arc<Catalog>,
        table: &TableDef,
        index_name: &str,
        expected_index_id: crate::secondary_index::IndexId,
        predicate: Option<&WhereExpr>,
        scan_seq: u64,
        reads: Option<&Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        Self::with_scan_optional_id(
            db,
            catalog,
            table,
            index_name,
            Some(expected_index_id),
            predicate,
            scan_seq,
            reads,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn with_scan_optional_id(
        db: &Arc<OmniKV>,
        catalog: &Arc<Catalog>,
        table: &TableDef,
        index_name: &str,
        expected_index_id: Option<crate::secondary_index::IndexId>,
        predicate: Option<&WhereExpr>,
        scan_seq: u64,
        reads: Option<&Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        let Some(reads) = reads else {
            return Self::build(
                db,
                catalog,
                table,
                index_name,
                expected_index_id,
                predicate,
                scan_seq,
                None,
            );
        };
        if let Ok(mut collector) = reads.lock()
            && let (start, Some(end)) = OmniKV::prefix_range_exclusive(&table.row_prefix())
        {
            collector.record_range(&start, &end);
        }
        Self::build(
            db,
            catalog,
            table,
            index_name,
            expected_index_id,
            predicate,
            scan_seq,
            Some(reads),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        db: &Arc<OmniKV>,
        catalog: &Arc<Catalog>,
        table: &TableDef,
        index_name: &str,
        expected_index_id: Option<crate::secondary_index::IndexId>,
        predicate: Option<&WhereExpr>,
        scan_seq: u64,
        _reads: Option<&Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        let manager = catalog.index_manager();
        let definition = match manager.catalog_snapshot_at(scan_seq).and_then(|idx_cat| {
            let def = idx_cat.get_by_name(index_name).cloned().ok_or_else(|| {
                crate::OmniError::IoError(format!("Index '{}' not found", index_name))
            })?;
            let is_sql = idx_cat.effective_namespace(&def)
                == Some(crate::secondary_index::IndexNamespace::Sql);
            Ok((def, is_sql))
        }) {
            Ok((definition, is_sql))
                if !definition.fields.is_empty()
                    && expected_index_id.is_none_or(|id| definition.id == id)
                    && is_sql
                    && definition.collection.eq_ignore_ascii_case(&table.name) =>
            {
                definition
            }
            Ok((definition, _)) if definition.fields.is_empty() => {
                return Self {
                    rows: Vec::new(),
                    pos: 0,
                    error: Some(format!("index '{}' has no fields", index_name)),
                };
            }
            Ok(_) => {
                return Self {
                    rows: Vec::new(),
                    pos: 0,
                    error: Some(format!(
                        "index '{}' no longer matches planned index for table '{}'",
                        index_name, table.name
                    )),
                };
            }
            Err(error) => {
                return Self {
                    rows: Vec::new(),
                    pos: 0,
                    error: Some(error.to_string()),
                };
            }
        };
        let (field, field_type) = &definition.fields[0];
        let (lower, upper) = index_bounds(
            predicate,
            &table.name,
            field,
            field_type,
            definition.encoding_version,
        );
        let primary_keys = match manager.range_scan_bounds_at(
            index_name,
            lower.as_ref(),
            upper.as_ref(),
            scan_seq,
        ) {
            Ok(keys) => keys,
            Err(error) => {
                return Self {
                    rows: Vec::new(),
                    pos: 0,
                    error: Some(format!("index scan failed: {error}")),
                };
            }
        };

        let mut rows = Vec::with_capacity(primary_keys.len());
        let mut seen = std::collections::HashSet::new();
        for (idx, primary_key) in primary_keys.into_iter().enumerate() {
            if idx.trailing_zeros() >= 8
                && let Err(error) = check_query_deadline()
            {
                return Self {
                    rows: Vec::new(),
                    pos: 0,
                    error: Some(error),
                };
            }
            if !seen.insert(primary_key.clone()) {
                continue;
            }
            let key = format!("{}{}", table.row_prefix(), primary_key);
            let stored = match db.find(&key, scan_seq) {
                Ok(stored) => stored,
                Err(error) => {
                    return Self {
                        rows,
                        pos: 0,
                        error: Some(format!("indexed row lookup failed: {error}")),
                    };
                }
            };
            if let Some(value) = stored {
                match crate::plan_exec::PlanExecutor::deserialize_row_checked(
                    &value,
                    table.row_format,
                ) {
                    Ok(row) => {
                        if let Err(error) = retain_row(&row) {
                            return Self::from_error(error);
                        }
                        rows.push(row);
                    }
                    Err(error) => {
                        return Self {
                            rows,
                            pos: 0,
                            error: Some(format!(
                                "table '{}' row decode failed: {error}",
                                table.name
                            )),
                        };
                    }
                }
            }
        }
        Self {
            rows,
            pos: 0,
            error: None,
        }
    }

    pub(crate) fn from_error(error: String) -> Self {
        Self {
            rows: Vec::new(),
            pos: 0,
            error: Some(error),
        }
    }
}

impl RowIterator for IndexScanIter {
    fn next_row(&mut self) -> Option<Row> {
        if self.pos < self.rows.len() {
            let row = self.rows[self.pos].clone();
            self.pos += 1;
            Some(row)
        } else {
            None
        }
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok(self.next_row())
    }

    fn check_error(&self) -> Result<(), String> {
        self.error.clone().map_or(Ok(()), Err)
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        let remaining = self.rows.len().saturating_sub(self.pos);
        let take = remaining.min(max_rows);
        if take == 0 {
            return 0;
        }
        out.extend(self.rows[self.pos..self.pos + take].iter().cloned());
        self.pos += take;
        take
    }

    fn reset(&mut self) {
        self.pos = 0;
    }
}

pub(crate) fn index_bounds<'a>(
    predicates: impl IntoIterator<Item = &'a WhereExpr>,
    table_name: &str,
    field: &str,
    field_type: &crate::secondary_index::IndexFieldType,
    encoding_version: u8,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    let mut lower: Option<(Vec<u8>, serde_json::Value)> = None;
    let mut upper: Option<(Vec<u8>, serde_json::Value)> = None;
    fn tighten_lower(
        lower: &mut Option<(Vec<u8>, serde_json::Value)>,
        encoded: Vec<u8>,
        value: serde_json::Value,
    ) {
        if lower
            .as_ref()
            .is_none_or(|(existing, _)| encoded > *existing)
        {
            *lower = Some((encoded, value));
        }
    }
    fn tighten_upper(
        upper: &mut Option<(Vec<u8>, serde_json::Value)>,
        encoded: Vec<u8>,
        value: serde_json::Value,
    ) {
        if upper
            .as_ref()
            .is_none_or(|(existing, _)| encoded < *existing)
        {
            *upper = Some((encoded, value));
        }
    }
    fn visit(
        expr: &WhereExpr,
        table_name: &str,
        field: &str,
        field_type: &crate::secondary_index::IndexFieldType,
        encoding_version: u8,
        lower: &mut Option<(Vec<u8>, serde_json::Value)>,
        upper: &mut Option<(Vec<u8>, serde_json::Value)>,
    ) {
        match expr {
            WhereExpr::And(left, right) => {
                visit(
                    left,
                    table_name,
                    field,
                    field_type,
                    encoding_version,
                    lower,
                    upper,
                );
                visit(
                    right,
                    table_name,
                    field,
                    field_type,
                    encoding_version,
                    lower,
                    upper,
                );
            }
            WhereExpr::Comparison { column, op, value } => {
                let (qualifies, bare_col) = match crate::sql::split_unquoted_dot(column) {
                    Some((qual, name)) => (qual.eq_ignore_ascii_case(table_name), name),
                    None => (true, column.as_str()),
                };
                if !qualifies || !bare_col.eq_ignore_ascii_case(field) {
                    return;
                }
                let Some(value) = crate::secondary_index::sql_index_bound_for_version(
                    value,
                    field_type,
                    encoding_version,
                ) else {
                    return;
                };
                let Some(encoded) = crate::secondary_index::try_encode_index_value_for_version(
                    &value,
                    field_type,
                    encoding_version,
                ) else {
                    return;
                };
                // Pre-rebuild v0 float indexes stored -0.0 and +0.0 at adjacent
                // keys (7fffffffffffffff and 8000000000000000). Widen zero
                // bounds across both signed zeros so SQL scans match both.
                let is_v0_zero_float = encoding_version
                    < crate::secondary_index::CURRENT_INDEX_ENCODING_VERSION
                    && *field_type == crate::secondary_index::IndexFieldType::Float
                    && value
                        .as_f64()
                        .filter(|f| f.is_finite())
                        .or_else(|| {
                            value
                                .as_str()
                                .and_then(|s| s.parse::<f64>().ok().filter(|f| f.is_finite()))
                        })
                        .is_some_and(|f| f == 0.0);
                let (low_val, low_enc, high_val, high_enc) = if is_v0_zero_float {
                    let neg_val = serde_json::Value::String("-0.0".into());
                    let pos_val = serde_json::Value::String("0.0".into());
                    let neg_enc = crate::secondary_index::try_encode_index_value_for_version(
                        &neg_val,
                        field_type,
                        encoding_version,
                    )
                    .unwrap_or_else(|| encoded.clone());
                    let pos_enc = crate::secondary_index::try_encode_index_value_for_version(
                        &pos_val,
                        field_type,
                        encoding_version,
                    )
                    .unwrap_or_else(|| encoded.clone());
                    (neg_val, neg_enc, pos_val, pos_enc)
                } else {
                    (value.clone(), encoded.clone(), value, encoded)
                };
                match op {
                    CmpOp::Eq => {
                        tighten_lower(lower, low_enc, low_val);
                        tighten_upper(upper, high_enc, high_val);
                    }
                    CmpOp::Gt | CmpOp::Gte => tighten_lower(lower, low_enc, low_val),
                    CmpOp::Lt | CmpOp::Lte => tighten_upper(upper, high_enc, high_val),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    for predicate in predicates {
        visit(
            predicate,
            table_name,
            field,
            field_type,
            encoding_version,
            &mut lower,
            &mut upper,
        );
    }
    (lower.map(|(_, v)| v), upper.map(|(_, v)| v))
}

// ─── PK Lookup Iterator ────────────────────────────────────────────────────

/// Single-row lookup by primary key. O(1).
pub struct PkLookupIter {
    row: Option<Row>,
    consumed: bool,
    error: Option<String>,
}

impl PkLookupIter {
    pub fn new(db: &Arc<OmniKV>, table: &TableDef, key_value: &str) -> Self {
        Self::with_scan(db, table, key_value, db.get_seq(), None, None)
    }

    /// Transaction-aware lookup: the transaction's overlay wins over
    /// storage — a buffered write for this key is visible even though it
    /// is not committed, and a buffered delete hides the stored row.
    pub fn with_scan(
        db: &Arc<OmniKV>,
        table: &TableDef,
        key_value: &str,
        scan_seq: u64,
        overlay: Option<&TxnOverlay>,
        reads: Option<&std::sync::Arc<std::sync::Mutex<ReadCollector>>>,
    ) -> Self {
        let key = format!("{}{}", table.row_prefix(), key_value);
        if let Some(ov) = overlay {
            match ov.get(key.as_str()) {
                // Buffered write: read our own uncommitted row.
                Some(Some(serialized)) => {
                    let (row, error) = match crate::plan_exec::PlanExecutor::deserialize_row_checked(
                        serialized,
                        RowFormat::Typed,
                    ) {
                        Ok(row) => (Some(row), None),
                        Err(error) => (None, Some(format!("staged row decode failed: {error}"))),
                    };
                    return Self {
                        row,
                        consumed: false,
                        error,
                    };
                }
                // Buffered delete: the row is gone for this transaction.
                Some(None) => {
                    return Self {
                        row: None,
                        consumed: false,
                        error: None,
                    };
                }
                None => {}
            }
        }
        if let Some(reads) = reads
            && let Ok(mut collector) = reads.lock()
        {
            collector.record_point(&key);
        }
        let (row, error) = match db.find(&key, scan_seq) {
            Ok(Some(value)) => match crate::plan_exec::PlanExecutor::deserialize_row_checked(
                &value,
                table.row_format,
            ) {
                Ok(row) => (Some(row), None),
                Err(error) => (
                    None,
                    Some(format!("table '{}' row decode failed: {error}", table.name)),
                ),
            },
            Ok(None) => (None, None),
            Err(error) => (
                None,
                Some(format!(
                    "storage PK lookup failed for table '{}': {error}",
                    table.name
                )),
            ),
        };
        Self {
            row,
            consumed: false,
            error,
        }
    }
}

impl RowIterator for PkLookupIter {
    fn next_row(&mut self) -> Option<Row> {
        if !self.consumed {
            self.consumed = true;
            self.row.clone()
        } else {
            None
        }
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok(self.next_row())
    }

    fn check_error(&self) -> Result<(), String> {
        self.error.clone().map_or(Ok(()), Err)
    }

    fn reset(&mut self) {
        self.consumed = false;
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        if max_rows == 0 || self.consumed {
            return 0;
        }
        self.consumed = true;
        if let Some(row) = &self.row {
            out.push(row.clone());
            1
        } else {
            0
        }
    }
}

// ─── Filter Iterator ────────────────────────────────────────────────────────

/// Passes through only rows matching the predicate. O(1) memory.
pub struct FilterIter {
    child: Box<dyn RowIterator>,
    predicate: WhereExpr,
    col_types: ColumnTypeMap,
    scratch: Vec<Row>,
}

impl FilterIter {
    pub fn new(child: Box<dyn RowIterator>, predicate: WhereExpr) -> Self {
        Self::with_types(child, predicate, ColumnTypeMap::default())
    }

    /// Build with the table's declared column types, so ordering follows the
    /// column's affinity rather than the literal's shape.
    pub fn with_types(
        child: Box<dyn RowIterator>,
        predicate: WhereExpr,
        col_types: ColumnTypeMap,
    ) -> Self {
        Self {
            child,
            predicate,
            col_types,
            scratch: Vec::with_capacity(DEFAULT_ROW_CHUNK_SIZE),
        }
    }
}

impl RowIterator for FilterIter {
    fn next_row(&mut self) -> Option<Row> {
        loop {
            let row = self.child.next_row()?;
            if eval_where_typed(&row, &self.predicate, &self.col_types) {
                return Some(row);
            }
        }
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        loop {
            check_query_deadline()?;
            let Some(row) = self.child.try_next_row()? else {
                return Ok(None);
            };
            if try_eval_where_typed(&row, &self.predicate, &self.col_types)? {
                return Ok(Some(row));
            }
        }
    }

    fn check_error(&self) -> Result<(), String> {
        self.child.check_error()
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        let start_len = out.len();
        if max_rows == 0 {
            return 0;
        }

        while out.len() - start_len < max_rows {
            self.scratch.clear();
            let requested = max_rows - (out.len() - start_len);
            let n = self.child.next_chunk(requested, &mut self.scratch);
            if n == 0 {
                break;
            }
            out.extend(
                self.scratch
                    .drain(..)
                    .filter(|row| eval_where_typed(row, &self.predicate, &self.col_types)),
            );
        }

        out.len() - start_len
    }
}

// ─── Project Iterator ───────────────────────────────────────────────────────

/// Projects specific columns from each row. O(1) memory.
pub struct ProjectIter {
    child: Box<dyn RowIterator>,
    columns: Vec<SelectColumn>,
    scratch: Vec<Row>,
}

impl ProjectIter {
    pub fn new(child: Box<dyn RowIterator>, columns: Vec<SelectColumn>) -> Self {
        Self {
            child,
            columns,
            scratch: Vec::with_capacity(DEFAULT_ROW_CHUNK_SIZE),
        }
    }
}

impl RowIterator for ProjectIter {
    fn next_row(&mut self) -> Option<Row> {
        let row = self.child.next_row()?;
        Some(project_row(row, &self.columns))
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        let Some(row) = self.child.try_next_row()? else {
            return Ok(None);
        };
        let projected = project_row(row, &self.columns);
        if work_limited() {
            check_work(row_bytes(&projected))?;
        }
        Ok(Some(projected))
    }

    fn check_error(&self) -> Result<(), String> {
        self.child.check_error()
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        if max_rows == 0 {
            return 0;
        }
        self.scratch.clear();
        let n = self.child.next_chunk(max_rows, &mut self.scratch);
        out.extend(
            self.scratch
                .drain(..)
                .map(|row| project_row(row, &self.columns)),
        );
        n
    }
}

fn project_row(row: Row, columns: &[SelectColumn]) -> Row {
    if columns
        .iter()
        .any(|c| matches!(c.unwrap_alias(), SelectColumn::Star))
    {
        return row;
    }
    let mut projected = Row::new();
    for col in columns {
        match col.unwrap_alias() {
            SelectColumn::Named(n) => {
                if let Some(v) = row_lookup(&row, n) {
                    projected.insert(n.clone(), Some(v.to_string()));
                }
            }
            SelectColumn::Qualified(t, n) => {
                let key = format!("{}.{}", t, n);
                let val = row_lookup(&row, &key).map(str::to_string);
                projected.insert(key, val.clone());
                projected.entry(n.clone()).or_insert(val);
            }
            SelectColumn::Aggregate(func, target) => {
                let name = format!("{}({})", format!("{:?}", func).to_lowercase(), target);
                if let Some(v) = row.get(&name) {
                    projected.insert(name, v.clone());
                }
            }
            SelectColumn::WindowFunc { order_by: ob, .. } => {
                // The window's sort key is read after this projection, so it
                // has to survive it.
                if let Some(v) = row_lookup(&row, ob) {
                    projected.insert(ob.clone(), Some(v.to_string()));
                }
            }
            _ => {}
        }
    }
    projected
}

// ─── Limit Iterator ─────────────────────────────────────────────────────────

/// Stops after emitting `count` rows. O(1) memory.
pub struct LimitIter {
    child: Box<dyn RowIterator>,
    limit: usize,
    emitted: usize,
}

impl LimitIter {
    pub fn new(child: Box<dyn RowIterator>, limit: usize) -> Self {
        Self {
            child,
            limit,
            emitted: 0,
        }
    }
}

struct EmptyIter;

impl RowIterator for EmptyIter {
    fn next_row(&mut self) -> Option<Row> {
        None
    }
}

impl RowIterator for LimitIter {
    fn next_row(&mut self) -> Option<Row> {
        if self.emitted >= self.limit {
            return None;
        }
        let row = self.child.next_row()?;
        self.emitted += 1;
        Some(row)
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        if self.emitted >= self.limit {
            return Ok(None);
        }
        let Some(row) = self.child.try_next_row()? else {
            return Ok(None);
        };
        self.emitted += 1;
        Ok(Some(row))
    }

    fn check_error(&self) -> Result<(), String> {
        self.child.check_error()
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        if max_rows == 0 || self.emitted >= self.limit {
            return 0;
        }
        let remaining = self.limit - self.emitted;
        let requested = max_rows.min(remaining);
        let n = self.child.next_chunk(requested, out);
        self.emitted += n;
        n
    }
}

// ─── Sort Iterator ──────────────────────────────────────────────────────────

/// Materializes all child rows, sorts them, then streams out.
/// Memory: O(N) — unavoidable for general sort.
pub struct SortIter {
    sorted: Vec<Row>,
    pos: usize,
    error: Option<String>,
}

impl SortIter {
    pub fn new(
        mut child: Box<dyn RowIterator>,
        order_by: Vec<OrderByItem>,
        types: ColumnTypeMap,
    ) -> Self {
        let (mut rows, error) = match child.try_collect_all() {
            Ok(rows) => (rows, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        if error.is_none() {
            sort_rows(&mut rows, &order_by, &types);
        }
        Self {
            sorted: rows,
            pos: 0,
            error,
        }
    }
}

impl RowIterator for SortIter {
    fn next_row(&mut self) -> Option<Row> {
        if self.pos < self.sorted.len() {
            let row = self.sorted[self.pos].clone();
            self.pos += 1;
            Some(row)
        } else {
            None
        }
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok(self.next_row())
    }

    fn check_error(&self) -> Result<(), String> {
        self.error.clone().map_or(Ok(()), Err)
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        let remaining = self.sorted.len().saturating_sub(self.pos);
        let take = remaining.min(max_rows);
        if take == 0 {
            return 0;
        }
        out.extend(self.sorted[self.pos..self.pos + take].iter().cloned());
        self.pos += take;
        take
    }
}

// ─── Hash Join Iterator ─────────────────────────────────────────────────────

/// Build phase: materializes the build (smaller) side into a hash table.
/// Probe phase: streams probe side, looking up matches.
/// Memory: O(build_size) — standard hash join cost.
pub struct HashJoinIter {
    hash_table: HashMap<String, Vec<Row>>,
    probe: Box<dyn RowIterator>,
    build_col: String,
    probe_col: String,
    join_type: JoinType,
    // Probe columns are also stored qualified so a name shared with the
    // build side survives the merge.
    probe_prefix: String,
    // The build side's own qualifier, so it is stored `table.column` too
    // and a qualified predicate binds to the right table on either side.
    build_prefix: String,
    current_match: Option<(String, Row)>,
    match_pos: usize,
    // For RIGHT JOIN: track which build keys were matched
    matched_build_keys: std::collections::HashSet<String>,
    null_key_build_rows: Vec<Row>,
    right_unmatched: Vec<Row>,
    right_unmatched_pos: usize,
    probe_exhausted: bool,
    probe_key_type: Option<ColumnType>,
    error: Option<String>,
}

impl HashJoinIter {
    #[expect(
        clippy::too_many_arguments,
        reason = "Each join side supplies its iterator, key column, table name, and key type; the sides stay positional so the build/probe pairing is visible at the call site."
    )]
    pub fn new(
        mut build: Box<dyn RowIterator>,
        probe: Box<dyn RowIterator>,
        build_col: String,
        probe_col: String,
        join_type: JoinType,
        build_table: &str,
        probe_table: &str,
        build_key_type: Option<ColumnType>,
        probe_key_type: Option<ColumnType>,
    ) -> Self {
        // Build phase: materialize build side into hash table
        let mut hash_table: HashMap<String, Vec<Row>> = HashMap::new();
        let mut null_key_build_rows: Vec<Row> = Vec::new();
        let mut error = None;
        loop {
            let row = match build.try_next_row() {
                Ok(Some(row)) => row,
                Ok(None) => break,
                Err(e) => {
                    error = Some(e);
                    break;
                }
            };
            if let Err(e) = check_query_deadline().and_then(|()| retain_row(&row)) {
                error = Some(e);
                break;
            }
            let Some(key) = row.get(&build_col).cloned().flatten() else {
                null_key_build_rows.push(row);
                continue;
            };
            let key = canonicalize_join_key(&key, build_key_type.as_ref());
            if let Err(e) = charge_work(128 + 2 * key.len()) {
                error = Some(e);
                break;
            }
            hash_table.entry(key).or_default().push(row);
        }
        Self {
            hash_table,
            null_key_build_rows,
            probe,
            build_col,
            probe_col,
            join_type,
            probe_prefix: format!("{probe_table}."),
            build_prefix: format!("{build_table}."),
            current_match: None,
            match_pos: 0,
            matched_build_keys: std::collections::HashSet::new(),
            right_unmatched: Vec::new(),
            right_unmatched_pos: 0,
            probe_exhausted: false,
            probe_key_type,
            error,
        }
    }
}

/// Store a row's columns under `table.` as well as the bare name.
///
/// An unmatched outer-join row would otherwise carry only bare keys, and a
/// predicate naming the absent table would rebind to the present table's
/// column of the same name. Carrying its own qualified keys keeps the
/// binding and lets the missing side read as NULL.
pub(crate) fn qualify_row(row: Row, prefix: &str) -> Row {
    let mut out = Row::new();
    for (k, v) in &row {
        out.insert(k.clone(), v.clone());
        out.insert(format!("{prefix}{k}"), v.clone());
    }
    out
}

impl HashJoinIter {
    fn next_row_result(&mut self) -> Result<Option<Row>, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let mut steps = 0usize;
        loop {
            steps += 1;
            if steps.trailing_zeros() >= 7 {
                check_query_deadline()?;
            }
            if let Some((key, probe)) = &self.current_match
                && let Some(build) = self
                    .hash_table
                    .get(key)
                    .and_then(|rows| rows.get(self.match_pos))
            {
                self.match_pos += 1;
                let mut combined = qualify_row(build.clone(), &self.build_prefix);
                for (k, v) in probe {
                    combined.insert(format!("{}{k}", self.probe_prefix), v.clone());
                    combined.entry(k.clone()).or_insert_with(|| v.clone());
                }
                if work_limited() {
                    check_work(row_bytes(&combined))?;
                }
                return Ok(Some(combined));
            }
            self.current_match = None;

            // For RIGHT JOIN: after probe exhausted, emit unmatched build rows
            if self.probe_exhausted {
                if self.right_unmatched_pos < self.right_unmatched.len() {
                    let row = self.right_unmatched[self.right_unmatched_pos].clone();
                    self.right_unmatched_pos += 1;
                    return Ok(Some(row));
                }
                return Ok(None);
            }

            // Get next probe row
            let probe_row = match self.probe.try_next_row()? {
                Some(r) => r,
                None => {
                    // Probe exhausted — for RIGHT JOIN, collect unmatched build rows
                    self.probe_exhausted = true;
                    if matches!(self.join_type, JoinType::Right) {
                        let unmatched = self
                            .hash_table
                            .iter()
                            .filter(|(key, _)| !self.matched_build_keys.contains(*key))
                            .flat_map(|(_, rows)| rows)
                            .chain(&self.null_key_build_rows);
                        for row in unmatched {
                            check_query_deadline()?;
                            let qualified = qualify_row(row.clone(), &self.build_prefix);
                            retain_row(&qualified)?;
                            self.right_unmatched.push(qualified);
                        }
                    }
                    continue;
                }
            };
            let key = probe_row
                .get(&self.probe_col)
                .cloned()
                .flatten()
                .map(|k| canonicalize_join_key(&k, self.probe_key_type.as_ref()));

            if let Some(key) = key.filter(|k| self.hash_table.contains_key(k)) {
                if matches!(self.join_type, JoinType::Right) {
                    self.matched_build_keys.insert(key.clone());
                }
                self.current_match = Some((key, probe_row));
                self.match_pos = 0;
            } else if matches!(self.join_type, JoinType::Left) {
                return Ok(Some(qualify_row(probe_row, &self.probe_prefix)));
            }
        }
    }
}

impl RowIterator for HashJoinIter {
    fn next_row(&mut self) -> Option<Row> {
        self.next_row_result().ok().flatten()
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        self.next_row_result()
    }

    fn check_error(&self) -> Result<(), String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.probe.check_error()
    }
}

// ─── Aggregate Iterator ─────────────────────────────────────────────────────

/// Materializes child, groups, computes aggregates, streams result groups.
pub struct AggregateIter {
    result: Vec<Row>,
    pos: usize,
    error: Option<String>,
}

fn count_rows(child: &mut dyn RowIterator, columns: &[SelectColumn]) -> Result<Row, String> {
    let mut counts = columns
        .iter()
        .filter_map(|column| match column.unwrap_alias() {
            SelectColumn::Aggregate(AggFunc::Count, target) => Some((target.as_str(), 0u64)),
            _ => None,
        })
        .collect::<Vec<_>>();
    child.check_error()?;
    while let Some(row) = child.try_next_row()? {
        check_query_deadline()?;
        for (target, count) in &mut counts {
            if *target == "*" || row_lookup(&row, target).is_some() {
                *count = count.checked_add(1).ok_or("COUNT overflow")?;
            }
        }
    }
    Ok(counts
        .into_iter()
        .map(|(target, n)| (format!("count({target})"), Some(n.to_string())))
        .collect())
}

impl AggregateIter {
    pub fn new(
        mut child: Box<dyn RowIterator>,
        group_by: Vec<String>,
        agg_columns: Vec<SelectColumn>,
        types: ColumnTypeMap,
    ) -> Self {
        for col in &agg_columns {
            if let SelectColumn::Aggregate(func, target) = col.unwrap_alias()
                && let Err(error) = validate_aggregate_type(func, type_lookup(&types, target))
            {
                return Self {
                    result: Vec::new(),
                    pos: 0,
                    error: Some(error),
                };
            }
        }
        if group_by.is_empty()
            && !agg_columns.is_empty()
            && agg_columns
                .iter()
                .all(|c| matches!(c.unwrap_alias(), SelectColumn::Aggregate(AggFunc::Count, _)))
        {
            return match count_rows(child.as_mut(), &agg_columns) {
                Ok(row) => Self {
                    result: vec![row],
                    pos: 0,
                    error: None,
                },
                Err(error) => Self {
                    result: Vec::new(),
                    pos: 0,
                    error: Some(error),
                },
            };
        }
        let (all_rows, error) = match child.try_collect_all() {
            Ok(rows) => (rows, None),
            Err(error) => (Vec::new(), Some(error)),
        };

        if let Some(error) = error {
            return Self {
                result: Vec::new(),
                pos: 0,
                error: Some(error),
            };
        }

        if group_by.is_empty()
            && agg_columns
                .iter()
                .any(|c| matches!(c.unwrap_alias(), SelectColumn::Aggregate(..)))
        {
            // Aggregate without GROUP BY — single result row
            let refs: Vec<&Row> = all_rows.iter().collect();
            let mut row = Row::new();
            for col in &agg_columns {
                if let SelectColumn::Aggregate(func, target) = col.unwrap_alias() {
                    match compute_aggregate(func, target, &refs, type_lookup(&types, target)) {
                        Ok((name, val)) => {
                            row.insert(name, val);
                        }
                        Err(error) => {
                            return Self {
                                result: Vec::new(),
                                pos: 0,
                                error: Some(error),
                            };
                        }
                    }
                }
            }
            return Self {
                result: vec![row],
                pos: 0,
                error: None,
            };
        }

        let mut groups: HashMap<String, Vec<&Row>> = HashMap::new();
        for (idx, row) in all_rows.iter().enumerate() {
            if idx.trailing_zeros() >= 8
                && let Err(error) = check_query_deadline()
            {
                return Self {
                    result: Vec::new(),
                    pos: 0,
                    error: Some(error),
                };
            }
            let key: String = group_by
                .iter()
                .map(|g| encode_key_part(row_lookup(row, g)))
                .collect::<Vec<_>>()
                .join("\u{0}");
            if let Err(error) = charge_work(96 + key.len()) {
                return Self {
                    result: Vec::new(),
                    pos: 0,
                    error: Some(error),
                };
            }
            groups.entry(key).or_default().push(row);
        }

        let mut result = Vec::with_capacity(groups.len());
        for group_rows in groups.values() {
            let mut row = Row::new();
            for col in &agg_columns {
                match col.unwrap_alias() {
                    SelectColumn::Named(name) => {
                        row.insert(
                            name.clone(),
                            row_lookup(group_rows[0], name).map(str::to_string),
                        );
                    }
                    SelectColumn::Qualified(t, n) => {
                        let key = format!("{}.{}", t, n);
                        row.insert(
                            key.clone(),
                            row_lookup(group_rows[0], &key).map(str::to_string),
                        );
                        row.entry(n.clone())
                            .or_insert_with(|| row_lookup(group_rows[0], &key).map(str::to_string));
                    }
                    SelectColumn::Aggregate(func, target) => {
                        match compute_aggregate(
                            func,
                            target,
                            group_rows,
                            type_lookup(&types, target),
                        ) {
                            Ok((name, val)) => {
                                row.insert(name, val);
                            }
                            Err(error) => {
                                return Self {
                                    result: Vec::new(),
                                    pos: 0,
                                    error: Some(error),
                                };
                            }
                        }
                    }
                    _ => {}
                }
            }
            if let Err(error) = retain_row(&row) {
                return Self {
                    result: Vec::new(),
                    pos: 0,
                    error: Some(error),
                };
            }
            result.push(row);
        }

        Self {
            result,
            pos: 0,
            error: None,
        }
    }
}

impl RowIterator for AggregateIter {
    fn next_row(&mut self) -> Option<Row> {
        if self.pos < self.result.len() {
            let row = self.result[self.pos].clone();
            self.pos += 1;
            Some(row)
        } else {
            None
        }
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok(self.next_row())
    }

    fn check_error(&self) -> Result<(), String> {
        self.error.clone().map_or(Ok(()), Err)
    }

    fn next_chunk(&mut self, max_rows: usize, out: &mut Vec<Row>) -> usize {
        let remaining = self.result.len().saturating_sub(self.pos);
        let take = remaining.min(max_rows);
        if take == 0 {
            return 0;
        }
        out.extend(self.result[self.pos..self.pos + take].iter().cloned());
        self.pos += take;
        take
    }
}

// ─── Plan-to-Iterator Compiler ──────────────────────────────────────────────

/// The read context for scans inside a transaction: the MVCC snapshot
/// sequence reads must use, and the transaction's own uncommitted writes
/// overlaid on storage (read-your-own-writes). `None` scans read at
/// `db.get_seq()` with no overlay — the autocommit behavior.
/// Where a transactional plan's scans record their SSI read
/// dependencies: point reads land in `keys`, range scans in `ranges`.
/// The wire core merges both into the transaction alongside its staged
/// writes, so any committed write that invalidates these reads aborts
/// the COMMIT.
#[derive(Default)]
pub struct ReadCollector {
    pub keys: std::collections::HashSet<String>,
    pub ranges: Vec<(String, String)>,
}

impl ReadCollector {
    fn record_point(&mut self, key: &str) {
        self.keys.insert(key.to_string());
    }

    fn record_range(&mut self, start: &str, end: &str) {
        self.ranges.push((start.to_string(), end.to_string()));
    }
}

pub struct ScanContext {
    pub scan_seq: u64,
    pub overlay: TxnOverlay,
    /// SSI read-dependency collector — `None` on autocommit plans.
    pub reads: Option<std::sync::Arc<std::sync::Mutex<ReadCollector>>>,
}

/// Sentinel iterator returned by infallible compatibility entry points
/// (`compile_plan` / `compile_plan_with_scan`) when plan compilation encounters
/// an unresolved table or invalid plan instead of panicking.
struct ErrorIter {
    error: String,
}

impl ErrorIter {
    fn new(error: String) -> Self {
        Self { error }
    }
}

impl RowIterator for ErrorIter {
    fn next_row(&mut self) -> Option<Row> {
        None
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        Err(self.error.clone())
    }

    fn check_error(&self) -> Result<(), String> {
        Err(self.error.clone())
    }
}

/// Compiles a `PlanNode` tree into a volcano iterator pipeline, returning an
/// error instead of panicking if any referenced table is missing from `catalog`.
pub fn try_compile_plan(
    plan: &PlanNode,
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
) -> Result<Box<dyn RowIterator>, String> {
    try_compile_plan_with_scan(plan, db, catalog, None)
}

/// Fallible counterpart to [`compile_plan_with_scan`]: every scan in the plan
/// reads at the transaction's snapshot and sees its own buffered writes, and
/// missing tables return `Err` instead of panicking.
pub fn try_compile_plan_with_scan(
    plan: &PlanNode,
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
    scan: Option<&ScanContext>,
) -> Result<Box<dyn RowIterator>, String> {
    compile_node(plan, db, catalog, scan, &mut None)
}

#[derive(Default)]
pub(crate) struct QueryProfile {
    nodes: Vec<(String, SharedStats)>,
}

impl QueryProfile {
    pub(crate) fn finish(self) -> Vec<(String, crate::plan_exec::NodeStats)> {
        self.nodes
            .into_iter()
            .map(|(label, stats)| (label, stats.borrow().clone()))
            .collect()
    }
}

type SharedStats = std::rc::Rc<std::cell::RefCell<crate::plan_exec::NodeStats>>;

struct MeasuredIter {
    child: Box<dyn RowIterator>,
    stats: SharedStats,
}

impl RowIterator for MeasuredIter {
    fn next_row(&mut self) -> Option<Row> {
        self.try_next_row().ok().flatten()
    }

    fn check_error(&self) -> Result<(), String> {
        self.child.check_error()
    }

    fn try_next_row(&mut self) -> Result<Option<Row>, String> {
        let start = std::time::Instant::now();
        let row = self.child.try_next_row()?;
        let mut stats = self.stats.borrow_mut();
        stats.actual_time_ms += start.elapsed().as_secs_f64() * 1000.0;
        stats.actual_rows += u64::from(row.is_some());
        Ok(row)
    }
}

pub(crate) fn compile_node(
    plan: &PlanNode,
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
    scan: Option<&ScanContext>,
    profile: &mut Option<&mut QueryProfile>,
) -> Result<Box<dyn RowIterator>, String> {
    // Blocking operators consume children during construction.
    let start = profile.as_ref().map(|_| std::time::Instant::now());
    let mut actual_access = None;
    let iter: Result<Box<dyn RowIterator>, String> = match plan {
        PlanNode::Scan {
            table,
            access,
            filter,
            ..
        } => {
            let Some(table_def) = catalog.get_table(table) else {
                return Err(format!("Table '{table}' does not exist"));
            };
            let col_types = table_def
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.col_type.clone()))
                .collect::<ColumnTypeMap>();
            let base: Box<dyn RowIterator> = match access {
                AccessMethod::PkLookup { key_value } => {
                    let key_value = canonicalize_pk_key(&table_def, key_value);
                    // Defensive runtime guard for manually constructed plans:
                    // `Optimizer::plan_table_scan` already plans `SeqScan` (or
                    // an explicit secondary `IndexScan`) whenever
                    // `pk_lookup_needs_scan_parts` is true.
                    if pk_lookup_needs_scan(&table_def, &key_value) {
                        // A legacy numeric key may be stored as "007", or a
                        // cross-format numeric literal like '1.0' on an INTEGER
                        // PK may still match via `smart_cmp`; scan + filter keeps
                        // equality semantics identical to SeqScan.
                        let base: Box<dyn RowIterator> = match scan {
                            Some(ctx) => Box::new(SeqScanIter::with_scan(
                                db,
                                &table_def,
                                ctx.scan_seq,
                                Some(&ctx.overlay),
                                ctx.reads.as_ref(),
                            )),
                            None => Box::new(SeqScanIter::new(db, &table_def)),
                        };
                        Box::new(FilterIter::with_types(
                            base,
                            pk_equality(&table_def, &key_value),
                            col_types.clone(),
                        ))
                    } else {
                        actual_access = Some(access);
                        match scan {
                            Some(ctx) => Box::new(PkLookupIter::with_scan(
                                db,
                                &table_def,
                                &key_value,
                                ctx.scan_seq,
                                Some(&ctx.overlay),
                                ctx.reads.as_ref(),
                            )),
                            None => Box::new(PkLookupIter::new(db, &table_def, &key_value)),
                        }
                    }
                }
                AccessMethod::SeqScan => match scan {
                    Some(ctx) => Box::new(SeqScanIter::with_scan(
                        db,
                        &table_def,
                        ctx.scan_seq,
                        Some(&ctx.overlay),
                        ctx.reads.as_ref(),
                    )),
                    None => Box::new(SeqScanIter::new(db, &table_def)),
                },
                AccessMethod::IndexScan {
                    index_name,
                    index_id,
                } => match scan {
                    // Staged rows aren't in the persisted index; fall back to overlay scan.
                    Some(ctx) if !ctx.overlay.is_empty() => Box::new(SeqScanIter::with_scan(
                        db,
                        &table_def,
                        ctx.scan_seq,
                        Some(&ctx.overlay),
                        ctx.reads.as_ref(),
                    )),
                    Some(ctx) => match catalog.index_manager().catalog_snapshot_at(ctx.scan_seq) {
                        Ok(idx_catalog)
                            if idx_catalog.is_ready_for_plan(
                                *index_id,
                                index_name,
                                &table_def.name,
                            ) =>
                        {
                            actual_access = Some(access);
                            Box::new(IndexScanIter::with_scan_id(
                                db,
                                catalog,
                                &table_def,
                                index_name,
                                *index_id,
                                filter.as_ref(),
                                ctx.scan_seq,
                                ctx.reads.as_ref(),
                            ))
                        }
                        Ok(_) => Box::new(SeqScanIter::with_scan(
                            db,
                            &table_def,
                            ctx.scan_seq,
                            Some(&ctx.overlay),
                            ctx.reads.as_ref(),
                        )),
                        Err(error) => Box::new(IndexScanIter::from_error(format!(
                            "index catalog read failed: {error}"
                        ))),
                    },
                    None => {
                        let seq = db.get_seq();
                        match catalog.index_manager().catalog_snapshot_at(seq) {
                            Ok(idx_catalog)
                                if idx_catalog.is_ready_for_plan(
                                    *index_id,
                                    index_name,
                                    &table_def.name,
                                ) =>
                            {
                                actual_access = Some(access);
                                Box::new(IndexScanIter::with_scan_id(
                                    db,
                                    catalog,
                                    &table_def,
                                    index_name,
                                    *index_id,
                                    filter.as_ref(),
                                    seq,
                                    None,
                                ))
                            }
                            Ok(_) => {
                                Box::new(SeqScanIter::with_scan(db, &table_def, seq, None, None))
                            }
                            Err(error) => Box::new(IndexScanIter::from_error(format!(
                                "index catalog read failed: {error}"
                            ))),
                        }
                    }
                },
            };
            Ok(match filter {
                Some(pred) => Box::new(FilterIter::with_types(base, pred.clone(), col_types)),
                None => base,
            })
        }
        PlanNode::HashJoin {
            left,
            right,
            join_type,
            on_left_col,
            on_right_col,
            left_table,
            right_table,
            ..
        } => {
            let left_iter = compile_node(left, db, catalog, scan, profile)?;
            let right_iter = compile_node(right, db, catalog, scan, profile)?;
            Ok(Box::new(HashJoinIter::new(
                left_iter,
                right_iter,
                on_left_col.clone(),
                on_right_col.clone(),
                join_type.clone(),
                left_table,
                right_table,
                join_key_type(catalog, left_table, on_left_col),
                join_key_type(catalog, right_table, on_right_col),
            )))
        }
        PlanNode::Filter {
            child, predicate, ..
        } => {
            let child_iter = compile_node(child, db, catalog, scan, profile)?;
            let col_types = child.output_types(catalog);
            Ok(Box::new(FilterIter::with_types(
                child_iter,
                predicate.clone(),
                col_types,
            )))
        }
        PlanNode::Project { child, columns } => {
            let child_iter = compile_node(child, db, catalog, scan, profile)?;
            Ok(Box::new(ProjectIter::new(child_iter, columns.clone())))
        }
        PlanNode::Sort {
            child, order_by, ..
        } => {
            let child_iter = compile_node(child, db, catalog, scan, profile)?;
            let col_types = child.output_types(catalog);
            Ok(Box::new(SortIter::new(
                child_iter,
                order_by.clone(),
                col_types,
            )))
        }
        PlanNode::Limit { child, count: 0 } if child.can_skip_scan(catalog) => {
            Ok(Box::new(EmptyIter))
        }
        PlanNode::Limit { child, count } => {
            let child_iter = compile_node(child, db, catalog, scan, profile)?;
            Ok(Box::new(LimitIter::new(child_iter, *count)))
        }
        PlanNode::Aggregate {
            child,
            group_by,
            aggregates,
            ..
        } => {
            let child_iter = compile_node(child, db, catalog, scan, profile)?;
            let types = child.output_types(catalog);
            Ok(Box::new(AggregateIter::new(
                child_iter,
                group_by.clone(),
                aggregates.clone(),
                types,
            )))
        }
    };
    let child = iter?;
    let (Some(profile), Some(start)) = (profile, start) else {
        return Ok(child);
    };
    let elapsed = start.elapsed();
    let label = match plan {
        PlanNode::Scan { table, access, .. } => match actual_access {
            Some(AccessMethod::IndexScan { index_name, .. }) => {
                format!("Index Scan ({index_name}) on {table}")
            }
            Some(AccessMethod::PkLookup { .. }) => format!("PK Lookup on {table}"),
            None if matches!(access, AccessMethod::PkLookup { .. }) => {
                format!("Seq Scan on {table} (PK compatibility fallback)")
            }
            None if matches!(access, AccessMethod::IndexScan { .. }) => {
                format!("Seq Scan on {table} (index fallback)")
            }
            _ => format!("Seq Scan on {table}"),
        },
        PlanNode::HashJoin {
            on_left_col,
            on_right_col,
            ..
        } => format!("Hash Join on {on_left_col} = {on_right_col}"),
        PlanNode::Filter { .. } => "Filter".into(),
        PlanNode::Sort { order_by, .. } => format!(
            "Sort [{}]",
            order_by
                .iter()
                .map(|o| o.column.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        PlanNode::Aggregate { group_by, .. } => {
            format!("Aggregate [GROUP BY {}]", group_by.join(", "))
        }
        PlanNode::Limit { count, .. } => format!("Limit {count}"),
        PlanNode::Project { .. } => "Project".into(),
    };
    let stats = std::rc::Rc::new(std::cell::RefCell::new(crate::plan_exec::NodeStats {
        actual_rows: 0,
        actual_time_ms: elapsed.as_secs_f64() * 1000.0,
        estimated_rows: plan.estimated_rows(),
    }));
    profile.nodes.push((label, stats.clone()));
    Ok(Box::new(MeasuredIter { child, stats }))
}

/// Compiles a `PlanNode` tree into a volcano iterator pipeline.
///
/// Missing tables return an error-bearing [`ErrorIter`] rather than panicking.
/// Note that [`RowIterator::next_row`] and [`RowIterator::collect_all`] return
/// `None` / empty results on an [`ErrorIter`], making compile errors look like
/// EOF; callers that need to distinguish compilation errors from empty tables
/// MUST use [`try_compile_plan`], [`RowIterator::check_error`], or
/// [`RowIterator::try_next_row`].
pub fn compile_plan(
    plan: &PlanNode,
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
) -> Box<dyn RowIterator> {
    compile_plan_with_scan(plan, db, catalog, None)
}

/// `compile_plan` with a transaction's [`ScanContext`]: every scan in the
/// plan reads at the transaction's snapshot and sees its own buffered
/// writes.
///
/// Missing tables return an [`ErrorIter`] whose [`RowIterator::next_row`]
/// yields `None` (so [`RowIterator::collect_all`] appears empty unless
/// [`RowIterator::check_error`] or [`RowIterator::try_next_row`] is called);
/// prefer [`try_compile_plan_with_scan`] to surface compilation errors eagerly.
pub fn compile_plan_with_scan(
    plan: &PlanNode,
    db: &Arc<OmniKV>,
    catalog: &Arc<Catalog>,
    scan: Option<&ScanContext>,
) -> Box<dyn RowIterator> {
    match try_compile_plan_with_scan(plan, db, catalog, scan) {
        Ok(iter) => iter,
        Err(error) => Box::new(ErrorIter::new(error)),
    }
}

// ─── Shared helpers ─────────────────────────────────────────────────────────

/// Declared column types, keyed by the name a predicate uses. A miss on a
/// join-qualified name falls back to the literal's own type.
pub type ColumnTypeMap = std::collections::HashMap<String, ColumnType>;

/// Ordering by the column's declared affinity, shared by `=` and `IN`. An
/// unknown type falls back to the literal's own type.
fn cmp_by_affinity(
    row_val: &str,
    value: &SqlValue,
    cmp_val: &str,
    col_type: Option<&ColumnType>,
) -> std::cmp::Ordering {
    match col_type {
        Some(ColumnType::Float) => row_val
            .parse::<f64>()
            .ok()
            .zip(cmp_val.parse::<f64>().ok())
            .and_then(|(a, b)| a.partial_cmp(&b))
            .unwrap_or_else(|| smart_cmp(row_val, cmp_val)),
        Some(ColumnType::Boolean) => crate::sql::parse_pg_bool_literal(row_val)
            .zip(crate::sql::parse_pg_bool_literal(cmp_val))
            .map_or_else(|| row_val.cmp(cmp_val), |(a, b)| a.cmp(&b)),
        Some(t) if t.is_numeric() => smart_cmp(row_val, cmp_val),
        Some(_) => row_val.cmp(cmp_val),
        None => cmp_by_literal(row_val, value, cmp_val),
    }
}

/// Declared type of a join key, resolving either a bare column or a
/// `table.column` reference against the named table.
pub(crate) fn join_key_type(catalog: &Catalog, table: &str, col: &str) -> Option<ColumnType> {
    let table_def = catalog.get_table(table)?;
    let bare = crate::sql::bare_column_name(col);
    table_def
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(bare))
        .map(|c| c.col_type.clone())
}

/// Canonical form of a numeric join key, so a legacy "007" hashes next to a
/// probe key written as "7".
pub(crate) fn canonicalize_join_key(value: &str, col_type: Option<&ColumnType>) -> String {
    match col_type {
        Some(t) if t.is_numeric() => t.canonicalize(value),
        _ => value.to_string(),
    }
}

/// Whether an equality lookup on `table`'s primary key must fall back to a
/// scan-and-filter so typed `smart_cmp` matches identically:
/// - legacy numeric tables (may hold non-canonical keys like `"007"`),
/// - unknown primary-key column types (`None`, when caller stats omitted the
///   PK type — fail safe so the optimizer never advertises `PkLookup` without
///   knowing whether exact key equality is valid),
/// - `INTEGER` primary keys (storage permits non-`i128` numeric representations
///   such as `'1.0'` that still compare equal under `smart_cmp`),
/// - `FLOAT` primary keys when looking up zero (legacy typed rows persisted
///   before `-0.0 -> "0"` normalization may live under suffix `"-0"`) or any
///   non-finite value.
pub(crate) fn pk_lookup_needs_scan_parts(
    row_format: RowFormat,
    pk_type: Option<&ColumnType>,
    key_value: &str,
) -> bool {
    if row_format == RowFormat::Legacy && pk_type.is_some_and(|t| t.is_numeric()) {
        return true;
    }
    match pk_type {
        None | Some(ColumnType::Integer | ColumnType::Boolean) => true,
        Some(ColumnType::Float) => !key_value
            .parse::<f64>()
            .is_ok_and(|f| f.is_finite() && f != 0.0),
        _ => false,
    }
}

pub(crate) fn pk_lookup_needs_scan(table: &TableDef, key_value: &str) -> bool {
    let pk_type = table
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(&table.primary_key))
        .map(|c| &c.col_type);
    pk_lookup_needs_scan_parts(table.row_format, pk_type, key_value)
}

/// `pk = value` for the scan-and-filter fallback, so the comparison runs
/// through the typed predicate path and matches by the column's affinity.
pub(crate) fn pk_equality(table: &TableDef, value: &str) -> WhereExpr {
    WhereExpr::Comparison {
        column: table.primary_key.clone(),
        op: CmpOp::Eq,
        value: SqlValue::Text(value.to_string()),
    }
}

/// Stored form of a primary-key value: canonical for a numeric key, so a
/// lookup for "007" reads the row written as "7".
pub(crate) fn canonicalize_pk_key(table: &TableDef, key_value: &str) -> String {
    let pk_type = table
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(&table.primary_key))
        .map(|c| &c.col_type);
    match pk_type {
        Some(t) => t.canonicalize(key_value),
        None => key_value.to_string(),
    }
}

/// Ordering by the literal's type — numeric for a number, lexical for text.
fn cmp_by_literal(row_val: &str, value: &SqlValue, cmp_val: &str) -> std::cmp::Ordering {
    if matches!(value, SqlValue::Integer(_) | SqlValue::Float(_)) {
        smart_cmp(row_val, cmp_val)
    } else {
        row_val.cmp(cmp_val)
    }
}

/// Resolve a column reference to a row value.
///
/// Joins store each side under a `table.column` key as well as the bare
/// name, so a qualified name binds to the table it names even when both
/// sides share the column. On a join row, a qualified name that matches no
/// key is the missing outer-join side and reads as NULL — it must not fall
/// back to the bare key, which belongs to the present table. Only a
/// bare-keyed single-table row falls back. The qualifier is matched
/// case-insensitively because table names are.
///
/// Every read of a qualified name — predicate, projection, ORDER BY, GROUP
/// BY — goes through this, so a column resolves one way everywhere. A stored
/// NULL is `None` in the row and reads as absent.
pub(crate) fn row_lookup<'a>(row: &'a Row, column: &str) -> Option<&'a str> {
    if let Some(Some(v)) = row.get(column) {
        return Some(v.as_str());
    }
    let (qual, bare) = crate::sql::split_unquoted_dot(column)?;
    if !row
        .keys()
        .any(|k| crate::sql::split_unquoted_dot(k).is_some())
    {
        return row.get(bare).and_then(|v| v.as_deref());
    }
    row.iter()
        .find(|(k, _)| {
            crate::sql::split_unquoted_dot(k)
                .is_some_and(|(q, b)| q.eq_ignore_ascii_case(qual) && b == bare)
        })
        .and_then(|(_, v)| v.as_deref())
}

/// Resolve a predicate column to its declared type, mirroring [`row_lookup`]
/// so a qualified predicate compares by the named column's affinity.
pub(crate) fn type_lookup<'a>(types: &'a ColumnTypeMap, column: &str) -> Option<&'a ColumnType> {
    if let Some(t) = types.get(column) {
        return Some(t);
    }
    let (qual, bare) = crate::sql::split_unquoted_dot(column)?;
    if !types
        .keys()
        .any(|k| crate::sql::split_unquoted_dot(k).is_some())
    {
        return types.get(bare);
    }
    types
        .iter()
        .find(|(k, _)| {
            crate::sql::split_unquoted_dot(k)
                .is_some_and(|(q, b)| q.eq_ignore_ascii_case(qual) && b == bare)
        })
        .map(|(_, v)| v)
}

/// Order `rows` by `order_by`, resolving each key through [`row_lookup`] and
/// [`type_lookup`] so a qualified join column sorts by the column it names,
/// and comparing by that column's type when it is known. NULLs sort last,
/// which PostgreSQL does by default and `DESC` reverses.
pub(crate) fn sort_rows(rows: &mut [Row], order_by: &[OrderByItem], types: &ColumnTypeMap) {
    for item in order_by.iter().rev() {
        let col = item.column.clone();
        let desc = item.desc;
        let col_type = type_lookup(types, &col).cloned();
        rows.sort_by(|a, b| {
            let cmp = match (row_lookup(a, &col), row_lookup(b, &col)) {
                (Some(x), Some(y)) => cmp_by_type(x, y, col_type.as_ref()),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            if desc { cmp.reverse() } else { cmp }
        });
    }
}

/// Evaluate a predicate, preserving SQL three-valued logic: `None` is
/// Evaluate a predicate, preserving SQL three-valued logic (`None` is
/// UNKNOWN, which never selects a row and survives `NOT` unchanged) while
/// propagating active query-timeout cancellations.
fn try_eval_tri(
    row: &Row,
    expr: &WhereExpr,
    types: &ColumnTypeMap,
) -> Result<Option<bool>, String> {
    match expr {
        WhereExpr::Comparison { column, op, value } => {
            if matches!(value, SqlValue::Null) {
                return Ok(None);
            }
            let Some(row_val) = row_lookup(row, column) else {
                return Ok(None);
            };
            let cmp_val = value.as_string();
            if matches!(op, CmpOp::Like) {
                return Ok(Some(try_sql_like_match(row_val, &cmp_val)?));
            }
            let col_type = type_lookup(types, column);
            let ord = cmp_by_affinity(row_val, value, &cmp_val, col_type);
            Ok(Some(match op {
                CmpOp::Eq => ord == std::cmp::Ordering::Equal,
                CmpOp::Ne => ord != std::cmp::Ordering::Equal,
                CmpOp::Gt => ord == std::cmp::Ordering::Greater,
                CmpOp::Lt => ord == std::cmp::Ordering::Less,
                CmpOp::Gte => ord != std::cmp::Ordering::Less,
                CmpOp::Lte => ord != std::cmp::Ordering::Greater,
                CmpOp::Like => unreachable!("handled above"),
            }))
        }
        WhereExpr::And(a, b) => {
            let lhs = try_eval_tri(row, a, types)?;
            if lhs == Some(false) {
                return Ok(Some(false));
            }
            Ok(and_tri(lhs, try_eval_tri(row, b, types)?))
        }
        WhereExpr::Or(a, b) => {
            let lhs = try_eval_tri(row, a, types)?;
            if lhs == Some(true) {
                return Ok(Some(true));
            }
            Ok(or_tri(lhs, try_eval_tri(row, b, types)?))
        }
        WhereExpr::Not(inner) => Ok(try_eval_tri(row, inner, types)?.map(std::ops::Not::not)),
        WhereExpr::IsNull(col) => Ok(Some(row_lookup(row, col).is_none())),
        WhereExpr::IsNotNull(col) => Ok(Some(row_lookup(row, col).is_some())),
        WhereExpr::In(col, vals) => {
            // In SQL three-valued logic, `x IN ()` (e.g. from an empty subquery)
            // is ALWAYS FALSE — even when `x` is NULL — so `NOT (NULL IN ())` is TRUE.
            if vals.is_empty() {
                return Ok(Some(false));
            }
            // A NULL element that didn't match makes the result UNKNOWN, not FALSE.
            let Some(row_val) = row_lookup(row, col) else {
                return Ok(None);
            };
            let col_type = type_lookup(types, col);
            let mut matched = false;
            let mut saw_null = false;
            for v in vals {
                if matches!(v, SqlValue::Null) {
                    saw_null = true;
                    continue;
                }
                if cmp_by_affinity(row_val, v, &v.as_string(), col_type)
                    == std::cmp::Ordering::Equal
                {
                    matched = true;
                    break;
                }
            }
            Ok(match (matched, saw_null) {
                (true, _) => Some(true),
                (false, true) => None,
                (false, false) => Some(false),
            })
        }
        WhereExpr::InSubquery(_, _) => Ok(Some(false)),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SegToken {
    AnyOne,
    Literal(char),
}

fn parse_like_segments(pattern: &str) -> (Vec<Vec<SegToken>>, bool) {
    let mut segments: Vec<Vec<SegToken>> = vec![Vec::new()];
    let mut has_percent = false;
    let mut pchars = pattern.chars();
    while let Some(ch) = pchars.next() {
        match ch {
            '\\' => {
                let lit = pchars.next().unwrap_or('\\');
                if let Some(last) = segments.last_mut() {
                    last.push(SegToken::Literal(lit));
                }
            }
            '%' => {
                has_percent = true;
                if !segments.last().is_some_and(Vec::is_empty) || segments.len() == 1 {
                    segments.push(Vec::new());
                }
            }
            '_' => {
                if let Some(last) = segments.last_mut() {
                    last.push(SegToken::AnyOne);
                }
            }
            other => {
                if let Some(last) = segments.last_mut() {
                    last.push(SegToken::Literal(other));
                }
            }
        }
    }
    (segments, has_percent)
}

#[inline]
fn seg_matches_at(text: &[char], offset: usize, seg: &[SegToken]) -> bool {
    text[offset..offset + seg.len()]
        .iter()
        .zip(seg.iter())
        .all(|(&tc, &tok)| match tok {
            SegToken::AnyOne => true,
            SegToken::Literal(c) => tc == c,
        })
}

fn kmp_build_lps(pat: &[char]) -> Vec<usize> {
    let mut lps = vec![0usize; pat.len()];
    let mut len = 0usize;
    let mut i = 1usize;
    while i < pat.len() {
        if pat[i] == pat[len] {
            len += 1;
            lps[i] = len;
            i += 1;
        } else if len != 0 {
            len = lps[len - 1];
        } else {
            lps[i] = 0;
            i += 1;
        }
    }
    lps
}

fn kmp_find(hay: &[char], pat: &[char], lps: &[usize]) -> Result<Option<usize>, String> {
    let mut j = 0usize;
    for (i, &ch) in hay.iter().enumerate() {
        if i.trailing_zeros() >= 16 {
            check_query_deadline()?;
        }
        while j > 0 && pat[j] != ch {
            j = lps[j - 1];
        }
        if pat[j] == ch {
            j += 1;
            if j == pat.len() {
                return Ok(Some(i + 1 - pat.len()));
            }
        }
    }
    Ok(None)
}

fn longest_literal_run(core: &[SegToken]) -> (usize, Vec<char>) {
    let (mut best_start, mut best_len) = (0usize, 0usize);
    let (mut cur_start, mut cur_len) = (0usize, 0usize);
    for (idx, tok) in core.iter().enumerate() {
        if matches!(tok, SegToken::Literal(_)) {
            if cur_len == 0 {
                cur_start = idx;
            }
            cur_len += 1;
            if cur_len > best_len {
                best_start = cur_start;
                best_len = cur_len;
            }
        } else {
            cur_len = 0;
        }
    }
    let anchor: Vec<char> = core[best_start..best_start + best_len]
        .iter()
        .filter_map(|t| match t {
            SegToken::Literal(c) => Some(*c),
            SegToken::AnyOne => None,
        })
        .collect();
    (best_start, anchor)
}

fn match_interior_segment(rem: &[char], seg: &[SegToken]) -> Result<Option<usize>, String> {
    let lead_any = seg
        .iter()
        .take_while(|t| matches!(t, SegToken::AnyOne))
        .count();
    if lead_any == seg.len() {
        return Ok((rem.len() >= lead_any).then_some(lead_any));
    }
    let trail_any = seg
        .iter()
        .rev()
        .take_while(|t| matches!(t, SegToken::AnyOne))
        .count();
    let core = &seg[lead_any..seg.len() - trail_any];
    if rem.len() < lead_any + core.len() + trail_any {
        return Ok(None);
    }
    let window = &rem[lead_any..rem.len() - trail_any];
    let (best_start, anchor) = longest_literal_run(core);
    let lps = kmp_build_lps(&anchor);
    if anchor.len() == core.len() {
        return Ok(
            kmp_find(window, &anchor, &lps)?.map(|pos| lead_any + pos + core.len() + trail_any)
        );
    }
    let post_start = best_start + anchor.len();
    let mut j = 0usize;
    let mut verify_steps = 0usize;
    for (i, &ch) in window.iter().enumerate() {
        if i.trailing_zeros() >= 16 {
            check_query_deadline()?;
        }
        while j > 0 && anchor[j] != ch {
            j = lps[j - 1];
        }
        if anchor[j] == ch {
            j += 1;
            if j == anchor.len() {
                let anchor_pos = i + 1 - anchor.len();
                if anchor_pos >= best_start {
                    let cand = anchor_pos - best_start;
                    if cand + core.len() <= window.len() {
                        verify_steps += core.len();
                        if verify_steps >= 2048 {
                            verify_steps = 0;
                            check_query_deadline()?;
                        }
                        if seg_matches_at(window, cand, &core[..best_start])
                            && seg_matches_at(window, cand + post_start, &core[post_start..])
                        {
                            return Ok(Some(lead_any + cand + core.len() + trail_any));
                        }
                    }
                }
                j = lps[j - 1];
            }
        }
    }
    Ok(None)
}

/// PostgreSQL-compatible `LIKE` matcher (`%` matches 0+ chars including `\n`,
/// `_` matches 1 char including `\n`, `\` escapes the next character).
/// Uses anchored prefix/suffix checks plus greedy KMP segment search (`O(|text| + |pattern|)`
/// on `%` + literal patterns) and honors the active query deadline on `_`-heavy patterns.
fn try_sql_like_match(text: &str, pattern: &str) -> Result<bool, String> {
    check_query_deadline()?;
    let (segments, has_percent) = parse_like_segments(pattern);
    let tchars: Vec<char> = text.chars().collect();
    if !has_percent {
        let seg = &segments[0];
        return Ok(tchars.len() == seg.len() && seg_matches_at(&tchars, 0, seg));
    }
    let mut rem: &[char] = &tchars;
    let first = &segments[0];
    if !first.is_empty() {
        if rem.len() < first.len() || !seg_matches_at(rem, 0, first) {
            return Ok(false);
        }
        rem = &rem[first.len()..];
    }
    let last_idx = segments.len() - 1;
    let last = &segments[last_idx];
    if !last.is_empty() {
        if rem.len() < last.len() || !seg_matches_at(rem, rem.len() - last.len(), last) {
            return Ok(false);
        }
        rem = &rem[..rem.len() - last.len()];
    }
    for seg in &segments[1..last_idx] {
        if seg.is_empty() {
            continue;
        }
        let Some(consumed) = match_interior_segment(rem, seg)? else {
            return Ok(false);
        };
        rem = &rem[consumed..];
    }
    Ok(true)
}

fn sql_like_match(text: &str, pattern: &str) -> bool {
    try_sql_like_match(text, pattern).unwrap_or(false)
}

fn and_tri(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (None, _) | (_, None) => None,
        _ => Some(true),
    }
}

fn or_tri(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (None, _) | (_, None) => None,
        _ => Some(false),
    }
}

/// Predicate evaluation without the table's column types; the literal's own
/// type picks the ordering.
pub fn eval_where(row: &Row, expr: &WhereExpr) -> bool {
    eval_where_typed(row, expr, &ColumnTypeMap::default())
}

/// Predicate evaluation with the table's declared column types, so ordering
/// follows the column's affinity.
pub fn eval_where_typed(row: &Row, expr: &WhereExpr, types: &ColumnTypeMap) -> bool {
    try_eval_tri(row, expr, types)
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// Fallible predicate evaluation that propagates active query-timeout cancellations.
pub fn try_eval_where_typed(
    row: &Row,
    expr: &WhereExpr,
    types: &ColumnTypeMap,
) -> Result<bool, String> {
    Ok(try_eval_tri(row, expr, types)?.unwrap_or(false))
}

/// Integers compare as `i128`, not `f64`: two distinct ids above 2^53 are
/// one `f64` apart and would match the wrong row on `WHERE id = ...`.
/// One part of a composite grouping key.
///
/// The parts are joined with a NUL separator, so a value containing an
/// embedded NUL would blend into its neighbors and two distinct tuples
/// could share one key. Length-prefixing each part makes the split
/// unambiguous, and a NULL gets its own tag so it can never equal a text
/// value that happens to look like the marker.
pub(crate) fn encode_key_part(v: Option<&str>) -> String {
    match v {
        Some(s) => format!("{}:{s}", s.len()),
        None => "\u{2}NULL\u{2}".to_string(),
    }
}

fn cmp_exact_signed_decimal(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    let norm_a = crate::sql::normalize_exact_numeric_literal(a.trim())?;
    let norm_b = crate::sql::normalize_exact_numeric_literal(b.trim())?;

    fn split_parts(s: &str) -> (bool, &str, &str) {
        let (neg, abs) = s.strip_prefix('-').map_or((false, s), |rest| (true, rest));
        let (int_raw, frac_raw) = abs.split_once('.').unwrap_or((abs, ""));
        let int_d = int_raw.trim_start_matches('0');
        let frac_d = frac_raw.trim_end_matches('0');
        let is_zero = int_d.is_empty() && frac_d.is_empty();
        (neg && !is_zero, int_d, frac_d)
    }

    let (neg_a, int_a, frac_a) = split_parts(&norm_a);
    let (neg_b, int_b, frac_b) = split_parts(&norm_b);

    match (neg_a, neg_b) {
        (true, false) => Some(std::cmp::Ordering::Less),
        (false, true) => Some(std::cmp::Ordering::Greater),
        (same_neg, _) => {
            let mag = int_a
                .len()
                .cmp(&int_b.len())
                .then_with(|| int_a.cmp(int_b))
                .then_with(|| frac_a.cmp(frac_b));
            Some(if same_neg { mag.reverse() } else { mag })
        }
    }
}

pub(crate) fn smart_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    if let (Ok(x), Ok(y)) = (a.parse::<i128>(), b.parse::<i128>()) {
        return x.cmp(&y);
    }
    // Exact arbitrary-precision signed decimal comparison runs before f64 so
    // > 2^53 integer-vs-decimal checks (e.g. 9007199254740992 vs .1) and
    // > i128 integers never collide under IEEE-754 rounding.
    if let Some(ord) = cmp_exact_signed_decimal(a, b) {
        return ord;
    }
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(x), Ok(y)) if x.is_finite() && y.is_finite() => {
            x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal)
        }
        _ => a.cmp(b),
    }
}

/// MIN/MAX ordering by the column's declared affinity, so a TEXT column
/// orders lexically like it does in WHERE and ORDER BY while a numeric
/// column still orders numerically. An unresolved type keeps the
/// type-agnostic comparison.
pub(crate) fn cmp_by_type(a: &str, b: &str, col_type: Option<&ColumnType>) -> std::cmp::Ordering {
    match col_type {
        Some(t) if t.is_numeric() => smart_cmp(a, b),
        Some(_) => a.cmp(b),
        None => smart_cmp(a, b),
    }
}

/// Add two non-negative decimal integers without imposing an i128-sized
/// accumulator. INTEGER columns are stored as i128 values, but an aggregate
/// over several valid rows can exceed that domain; decimal strings keep the
/// result exact instead of panicking in debug or wrapping in release.
fn add_abs_decimal(left: &str, right: &str) -> String {
    let mut out = Vec::with_capacity(left.len().max(right.len()) + 1);
    let mut i = left.len();
    let mut j = right.len();
    let mut carry = 0u8;
    while i > 0 || j > 0 || carry != 0 {
        let a = if i > 0 {
            i -= 1;
            left.as_bytes()[i] - b'0'
        } else {
            0
        };
        let b = if j > 0 {
            j -= 1;
            right.as_bytes()[j] - b'0'
        } else {
            0
        };
        let digit = a + b + carry;
        out.push(b'0' + digit % 10);
        carry = digit / 10;
    }
    out.reverse();
    String::from_utf8(out).expect("decimal digits are valid UTF-8")
}

fn cmp_abs_decimal(left: &str, right: &str) -> std::cmp::Ordering {
    let left = left.trim_start_matches('0');
    let right = right.trim_start_matches('0');
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

/// Subtract `right` from `left` where both are non-negative and left >= right.
fn sub_abs_decimal(left: &str, right: &str) -> String {
    let mut out = Vec::with_capacity(left.len());
    let mut i = left.len();
    let mut j = right.len();
    let mut borrow = 0i8;
    while i > 0 {
        i -= 1;
        let mut digit = (left.as_bytes()[i] - b'0') as i8 - borrow;
        let other = if j > 0 {
            j -= 1;
            (right.as_bytes()[j] - b'0') as i8
        } else {
            0
        };
        if digit < other {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        out.push((digit - other) as u8 + b'0');
    }
    while out.len() > 1 && out.last() == Some(&b'0') {
        out.pop();
    }
    out.reverse();
    String::from_utf8(out).expect("decimal digits are valid UTF-8")
}

fn normalized_decimal(value: &str) -> (bool, &str) {
    let (negative, digits) = value
        .strip_prefix('-')
        .map_or((false, value), |v| (true, v));
    let digits = digits.strip_prefix('+').unwrap_or(digits);
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        (false, "0")
    } else {
        (negative, digits)
    }
}

fn add_signed_decimal(left: &str, right: &str) -> String {
    let (left_negative, left_abs) = normalized_decimal(left);
    let (right_negative, right_abs) = normalized_decimal(right);
    if left_negative == right_negative {
        let sum = add_abs_decimal(left_abs, right_abs);
        if left_negative && sum != "0" {
            format!("-{sum}")
        } else {
            sum
        }
    } else {
        match cmp_abs_decimal(left_abs, right_abs) {
            std::cmp::Ordering::Equal => "0".to_string(),
            std::cmp::Ordering::Greater => {
                let difference = sub_abs_decimal(left_abs, right_abs);
                if left_negative {
                    format!("-{difference}")
                } else {
                    difference
                }
            }
            std::cmp::Ordering::Less => {
                let difference = sub_abs_decimal(right_abs, left_abs);
                if right_negative {
                    format!("-{difference}")
                } else {
                    difference
                }
            }
        }
    }
}

/// Base-10000 (`NBASE`) weight and leading digit matching PostgreSQL's
/// `NumericVar` representation in `src/backend/utils/adt/numeric.c`.
fn pg_base10000_weight_and_lead(abs_digits: &str) -> (i32, u32) {
    if abs_digits == "0" || abs_digits.is_empty() {
        return (0, 0);
    }
    let len = abs_digits.len();
    let weight = i32::try_from((len - 1) / 4).unwrap_or(i32::MAX / 4);
    let lead_len = ((len - 1) % 4) + 1;
    let first_digit = abs_digits[..lead_len]
        .parse::<u32>()
        .expect("1..=4 ASCII digits fit u32");
    (weight, first_digit)
}

/// PostgreSQL's `select_div_scale` rule for integer `AVG` (`NUMERIC` division):
/// targets at least `NUMERIC_MIN_SIG_DIGITS = 16` significant digits in base-10000
/// (`DEC_DIGITS = 4`), clamped to `[0, 1000]`.
fn pg_select_div_scale(abs_sum: &str, n: usize) -> usize {
    const NUMERIC_MIN_SIG_DIGITS: i32 = 16;
    const DEC_DIGITS: i32 = 4;
    const NUMERIC_MAX_DISPLAY_SCALE: i32 = 1000;
    let n_str = n.to_string();
    let (weight1, first_digit1) = pg_base10000_weight_and_lead(abs_sum);
    let (weight2, first_digit2) = pg_base10000_weight_and_lead(&n_str);
    let mut qweight = weight1.saturating_sub(weight2);
    if first_digit1 <= first_digit2 {
        qweight = qweight.saturating_sub(1);
    }
    let rscale = NUMERIC_MIN_SIG_DIGITS
        .saturating_sub(qweight.saturating_mul(DEC_DIGITS))
        .clamp(0, NUMERIC_MAX_DISPLAY_SCALE);
    usize::try_from(rscale).unwrap_or(0)
}

/// `sum / n` as a decimal string with exactly PostgreSQL's `select_div_scale`
/// fractional digits, rounded half away from zero. Like `numeric_div`, the
/// display scale equals the computed scale, so trailing zeros are kept
/// (`AVG(2, 2, 2)` is `2.0000000000000000`, `AVG(-1, 1)` is
/// `0.00000000000000000000`). The sum is kept as a decimal string so AVG
/// remains safe when SUM exceeds i128.
fn avg_decimal(sum: &str, n: usize) -> String {
    debug_assert!(n > 0);
    let (negative, absolute_sum) = normalized_decimal(sum);
    let frac_digits = pg_select_div_scale(absolute_sum, n);
    let divisor = n as u128;
    let mut quotient = String::new();
    let mut remainder = 0u128;
    for byte in absolute_sum.bytes() {
        let current = remainder * 10 + u128::from(byte - b'0');
        let digit = current / divisor;
        remainder = current % divisor;
        if !quotient.is_empty() || digit != 0 {
            quotient.push(char::from(b'0' + digit as u8));
        }
    }
    if quotient.is_empty() {
        quotient.push('0');
    }

    let mut digits = Vec::with_capacity(frac_digits);
    while digits.len() < frac_digits {
        remainder *= 10;
        digits.push((remainder / divisor) as u8);
        remainder %= divisor;
    }

    if remainder != 0 {
        let next = remainder * 10 / divisor;
        if next >= 5 {
            let mut carried = true;
            for digit in digits.iter_mut().rev() {
                if *digit < 9 {
                    *digit += 1;
                    carried = false;
                    break;
                }
                *digit = 0;
            }
            if carried {
                quotient = add_abs_decimal(&quotient, "1");
            }
        }
    }
    let fraction: String = digits
        .iter()
        .map(|digit| char::from(b'0' + *digit))
        .collect();
    let result = if fraction.is_empty() {
        quotient
    } else {
        format!("{quotient}.{fraction}")
    };
    let is_zero = result.bytes().all(|b| b == b'0' || b == b'.');
    if negative && !is_zero {
        format!("-{result}")
    } else {
        result
    }
}

/// Running total of a SUM/AVG input: exact decimal digits when every value is
/// an integer, otherwise an IEEE-754 double.
enum NumericSum {
    Exact(String),
    Float(f64),
}

/// Exact integer accumulator using a checked `i128` register fast path and
/// falling back to arbitrary-precision decimal strings only on `i128` overflow.
fn sum_exact_integers(values: &[&str]) -> NumericSum {
    let mut acc: i128 = 0;
    for v in values {
        let trimmed = v.trim();
        match trimmed
            .parse::<i128>()
            .ok()
            .and_then(|n| acc.checked_add(n))
        {
            Some(next) => acc = next,
            None => {
                let sum = values.iter().fold("0".to_string(), |s, value| {
                    add_signed_decimal(&s, value.trim())
                });
                return NumericSum::Exact(sum);
            }
        }
    }
    NumericSum::Exact(acc.to_string())
}

/// Validates and sums SUM/AVG inputs in one pass according to the declared
/// column type. Fails closed (`22P02` / `22003`): any non-NULL value that does
/// not match the numeric domain returns an error instead of being silently
/// skipped.
fn sum_numeric_values(
    values: &[&str],
    col_type: Option<&ColumnType>,
) -> Result<NumericSum, String> {
    match col_type {
        Some(ColumnType::Integer) => {
            for v in values {
                if !crate::sql::is_unquoted_signed_digits(v.trim()) {
                    return Err(format!("invalid input syntax for type integer: \"{v}\""));
                }
            }
            Ok(sum_exact_integers(values))
        }
        Some(ColumnType::Float) => {
            let mut float_sum = 0.0f64;
            for v in values {
                let Some(f) = v.trim().parse::<f64>().ok().filter(|f| f.is_finite()) else {
                    return Err(format!(
                        "invalid input syntax for type double precision: \"{v}\""
                    ));
                };
                float_sum += f;
            }
            if !float_sum.is_finite() {
                return Err("value out of range: overflow".to_string());
            }
            Ok(NumericSum::Float(float_sum))
        }
        _ => {
            if values
                .iter()
                .all(|v| crate::sql::is_unquoted_signed_digits(v.trim()))
            {
                return Ok(sum_exact_integers(values));
            }
            let mut float_sum = 0.0f64;
            for v in values {
                let Some(f) = v.trim().parse::<f64>().ok().filter(|f| f.is_finite()) else {
                    return Err(format!("invalid input syntax for type numeric: \"{v}\""));
                };
                float_sum += f;
            }
            if !float_sum.is_finite() {
                return Err("value out of range: overflow".to_string());
            }
            Ok(NumericSum::Float(float_sum))
        }
    }
}

pub(crate) fn validate_aggregate_type(
    func: &AggFunc,
    col_type: Option<&ColumnType>,
) -> Result<(), String> {
    if matches!(func, AggFunc::Sum | AggFunc::Avg)
        && let Some(ct) = col_type
        && !matches!(ct, ColumnType::Integer | ColumnType::Float)
    {
        let fn_name = if matches!(func, AggFunc::Sum) {
            "sum"
        } else {
            "avg"
        };
        let ty_name = match ct {
            ColumnType::Text => "text",
            ColumnType::Boolean => "boolean",
            ColumnType::Timestamp => "timestamp without time zone",
            ColumnType::Json => "json",
            ColumnType::Integer | ColumnType::Float => unreachable!(),
        };
        return Err(format!("function {fn_name}({ty_name}) does not exist"));
    }
    Ok(())
}

pub fn compute_aggregate(
    func: &AggFunc,
    target: &str,
    rows: &[&Row],
    col_type: Option<&ColumnType>,
) -> Result<(String, Option<String>), String> {
    validate_aggregate_type(func, col_type)?;
    let name = format!("{}({})", format!("{:?}", func).to_lowercase(), target);
    // COUNT(*) tallies rows; COUNT(col) skips nulls, per the SQL standard.
    let values: Vec<&str> = if target == "*" {
        Vec::new()
    } else {
        rows.iter().filter_map(|r| row_lookup(r, target)).collect()
    };
    Ok(match func {
        AggFunc::Count => {
            let n = if target == "*" {
                rows.len()
            } else {
                values.len()
            };
            (name, Some(n.to_string()))
        }
        // SQL: over no non-null values these are NULL, not 0.
        AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max if values.is_empty() => {
            (name, None)
        }
        AggFunc::Sum => match sum_numeric_values(&values, col_type)? {
            NumericSum::Exact(sum) => (name, Some(sum)),
            NumericSum::Float(sum) => {
                let s = if sum == 0.0 { 0.0 } else { sum };
                (name, Some(s.to_string()))
            }
        },
        AggFunc::Avg => match sum_numeric_values(&values, col_type)? {
            NumericSum::Exact(sum) => (name, Some(avg_decimal(&sum, values.len()))),
            NumericSum::Float(sum) => {
                let a = sum / values.len() as f64;
                let a = if a == 0.0 { 0.0 } else { a };
                (name, Some(a.to_string()))
            }
        },
        AggFunc::Min => {
            // Aggregates skip nulls, so MIN never reports "NULL" as a value.
            let min = values
                .iter()
                .copied()
                .min_by(|a, b| cmp_by_type(a, b, col_type))
                .map(str::to_string);
            (name, min)
        }
        AggFunc::Max => {
            let max = values
                .iter()
                .copied()
                .max_by(|a, b| cmp_by_type(a, b, col_type))
                .map(str::to_string);
            (name, max)
        }
    })
}
