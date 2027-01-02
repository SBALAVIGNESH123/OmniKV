//! SQL Executor — Runs parsed SQL statements against OmniKV
//!
//! Handles table row storage, JOIN execution, WHERE filtering,
//! GROUP BY aggregation, and ORDER BY sorting.

use crate::catalog::{Catalog, Column, ColumnType, TableDef};
use crate::optimizer::{SampleCache, extract_where_columns};
use crate::sql::{
    AggFunc, FromClause, JoinType, OrderByItem, SelectColumn, SetOpType, SqlColumnDef,
    SqlStatement, SqlValue, WhereExpr, WindowFuncType,
};
use crate::volcano::ColumnTypeMap;
use crate::{OmniKV, WriteBatch};
use std::collections::HashMap;
use std::sync::Arc;

/// `None` is a SQL NULL; `Some("NULL")` is the literal text.
pub type Row = HashMap<String, Option<String>>;

#[cfg(test)]
struct MigrationCatalogHook {
    table: String,
    armed: std::sync::atomic::AtomicBool,
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(test)]
static MIGRATION_CATALOG_HOOK: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<MigrationCatalogHook>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
static MIGRATION_TEST_LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();

#[cfg(test)]
fn migration_catalog_hook_slot() -> &'static std::sync::Mutex<Option<Arc<MigrationCatalogHook>>> {
    MIGRATION_CATALOG_HOOK.get_or_init(|| std::sync::Mutex::new(None))
}

#[cfg(test)]
fn migration_test_lock() -> &'static std::sync::Mutex<()> {
    MIGRATION_TEST_LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

#[cfg(test)]
fn pause_after_migration_catalog_scan(table: &str) {
    let hook = migration_catalog_hook_slot()
        .lock()
        .expect("migration catalog hook lock")
        .clone();
    let Some(hook) = hook else {
        return;
    };
    if hook.table.eq_ignore_ascii_case(table)
        && hook.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
    {
        hook.entered
            .send(())
            .expect("migration hook entry receiver");
        hook.release
            .lock()
            .expect("migration hook release lock")
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("migration hook release signal");
    }
}

/// One cell of an output row. NULL stays `None` until the wire boundary
/// renders it, so subqueries and set operations never confuse the two.
pub type Cell = Option<String>;

fn set_operation_label(op: &SetOpType, all: bool) -> String {
    let name = match op {
        SetOpType::Union => "UNION",
        SetOpType::Intersect => "INTERSECT",
        SetOpType::Except => "EXCEPT",
    };
    if all {
        format!("{name} ALL")
    } else {
        name.to_owned()
    }
}

/// Execution result
pub enum ExecResult {
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Cell>>,
    },
    Modified {
        count: usize,
        command: String,
    },
    Ok(String),
}

pub struct SqlExecutor {
    pub db: Arc<OmniKV>,
    pub catalog: Arc<Catalog>,
    scan_samples: SampleCache,
    /// If set, all reads use this MVCC snapshot instead of the current seq.
    /// Used by PgWire transaction blocks for snapshot isolation.
    snapshot_seq: Option<u64>,
    /// Read point captured for the outermost statement. Nested subqueries
    /// reuse it so one SQL statement cannot mix MVCC snapshots.
    statement_seq: std::cell::RefCell<Option<u64>>,
    /// Retention pin paired with `statement_seq` for autocommit statements.
    /// Explicit transaction snapshots are owned by `TransactionManager`.
    statement_snapshot: std::cell::RefCell<Option<crate::SnapshotGuard>>,
    /// SSI read dependencies collected by this statement's scans — the
    /// read counterpart of `pending_batch`. The wire core drains them
    /// into the open transaction alongside the staged writes, so any
    /// committed write that invalidates a read this statement made
    /// aborts the COMMIT (write-skew prevention). `None` on autocommit
    /// executors.
    pending_reads: std::cell::RefCell<Option<crate::volcano::ReadCollector>>,
    /// Uncommitted writes staged inside an explicit transaction. DML
    /// buffers here instead of hitting `commit_batch`, so ROLLBACK
    /// discards it and COMMIT applies it atomically through the SSI
    /// transaction engine; later statements in the same transaction read
    /// the staged rows back (read-your-own-writes). `None` (or a `None`
    /// inside the RefCell) on autocommit executors, which keep committing
    /// each statement directly. Interior mutability keeps `execute(&self)`
    /// while a transaction is open — only this executor's own thread
    /// touches the batch.
    pending_batch: std::cell::RefCell<Option<WriteBatch>>,
    /// Key-indexed mirror of `pending_batch` (storage key → `Some(value)` or
    /// `None` tombstone) maintained incrementally on `stage_or_commit` so point
    /// lookups in multi-statement transactional `INSERT`s run in O(1) without
    /// copying the entire staged batch.
    pending_index: std::cell::RefCell<Option<HashMap<String, Option<String>>>>,
    // A PgWire request creates one executor. Branches and subqueries share
    // its remaining allowance. Moving rows into a union does not charge twice.
    result_budget: std::cell::Cell<Option<(usize, usize)>>,
    /// Query timeout duration. None = no timeout.
    query_timeout: Option<std::time::Duration>,
    /// Slow query log threshold. Queries exceeding this are logged.
    slow_query_threshold: std::time::Duration,
}

struct StatementScope<'a> {
    executor: &'a SqlExecutor,
}

impl Drop for StatementScope<'_> {
    fn drop(&mut self) {
        *self.executor.statement_seq.borrow_mut() = None;
        self.executor.statement_snapshot.borrow_mut().take();
    }
}

impl SqlExecutor {
    pub fn new(db: Arc<OmniKV>, catalog: Arc<Catalog>) -> Self {
        Self {
            db,
            catalog,
            snapshot_seq: None,
            scan_samples: SampleCache::default(),
            statement_seq: std::cell::RefCell::new(None),
            statement_snapshot: std::cell::RefCell::new(None),
            pending_reads: std::cell::RefCell::new(None),
            pending_batch: std::cell::RefCell::new(None),
            pending_index: std::cell::RefCell::new(None),
            result_budget: std::cell::Cell::new(None),
            query_timeout: Some(std::time::Duration::from_secs(30)),
            slow_query_threshold: std::time::Duration::from_millis(100),
        }
    }

    /// Creates a SqlExecutor that reads at a specific MVCC snapshot.
    /// Used by PgWire when inside an explicit transaction block (BEGIN...COMMIT).
    pub fn with_snapshot(db: Arc<OmniKV>, catalog: Arc<Catalog>, seq: u64) -> Self {
        Self {
            db,
            catalog,
            snapshot_seq: Some(seq),
            scan_samples: SampleCache::default(),
            statement_seq: std::cell::RefCell::new(None),
            statement_snapshot: std::cell::RefCell::new(None),
            pending_reads: std::cell::RefCell::new(None),
            pending_batch: std::cell::RefCell::new(None),
            pending_index: std::cell::RefCell::new(None),
            result_budget: std::cell::Cell::new(None),
            query_timeout: Some(std::time::Duration::from_secs(30)),
            slow_query_threshold: std::time::Duration::from_millis(100),
        }
    }

    /// Creates a transaction-aware executor: reads at the transaction's
    /// snapshot, DML staged into an internal pending batch instead of
    /// committed, and later statements in the same transaction see the
    /// staged rows (read-your-own-writes). `staged_writes` is the
    /// transaction's write set so far — seeded into the batch so this
    /// statement reads earlier statements' writes too. Durability is the
    /// caller's: [`Self::flush_batch`] hands the accumulated writes to the
    /// SSI transaction engine — `TransactionManager::commit` applies them
    /// atomically, a ROLLBACK discards them untouched.
    pub fn with_transaction(
        db: Arc<OmniKV>,
        catalog: Arc<Catalog>,
        read_seq: u64,
        staged_writes: &HashMap<String, (Option<String>, u64)>,
    ) -> Self {
        // Seed the pending batch with everything the transaction has
        // staged so far, so this statement's reads see earlier
        // statements' uncommitted writes (read-your-own-writes across
        // statements — each statement runs on its own executor).
        let mut pending = WriteBatch::new();
        for (key, (value, ttl)) in staged_writes {
            match value {
                Some(value) if *ttl > 0 => {
                    let _ = pending.set_with_ttl(key, value.clone(), *ttl);
                }
                Some(value) => {
                    let _ = pending.set(key, value.clone());
                }
                None => {
                    let _ = pending.delete(key);
                }
            }
        }
        let mut index =
            HashMap::with_capacity(pending.buffered_writes.len() + pending.buffered_deletes.len());
        for (key, value, _) in &pending.buffered_writes {
            index.insert(
                String::from_utf8_lossy(key).into_owned(),
                Some(value.clone()),
            );
        }
        for key in &pending.buffered_deletes {
            index.insert(String::from_utf8_lossy(key).into_owned(), None);
        }
        Self {
            db,
            catalog,
            snapshot_seq: Some(read_seq),
            scan_samples: SampleCache::default(),
            statement_seq: std::cell::RefCell::new(None),
            statement_snapshot: std::cell::RefCell::new(None),
            pending_reads: std::cell::RefCell::new(Some(crate::volcano::ReadCollector::default())),
            pending_batch: std::cell::RefCell::new(Some(pending)),
            pending_index: std::cell::RefCell::new(Some(index)),
            result_budget: std::cell::Cell::new(None),
            query_timeout: Some(std::time::Duration::from_secs(30)),
            slow_query_threshold: std::time::Duration::from_millis(100),
        }
    }

    /// Drains this statement's collected read dependencies. The wire
    /// core merges them into the open transaction's read set and read
    /// ranges — the read counterpart of [`Self::flush_batch`].
    pub fn drain_reads(&mut self) -> Option<crate::volcano::ReadCollector> {
        self.pending_reads.get_mut().take()
    }

    /// Records a point read dependency (storage key).
    fn record_point_read(&self, key: &str) {
        let mut slot = self.pending_reads.borrow_mut();
        if let Some(collector) = slot.as_mut() {
            collector.keys.insert(key.to_string());
        }
    }

    /// Records a range read dependency ([start, end)) — a predicate
    /// lock over every key in the range.
    fn record_range_read(&self, start: &str, end: &str) {
        let mut slot = self.pending_reads.borrow_mut();
        if let Some(collector) = slot.as_mut() {
            collector.ranges.push((start.to_string(), end.to_string()));
        }
    }

    /// Records the catalog key of a table this statement depends on, so
    /// a concurrent CREATE/DROP of the same name aborts this COMMIT.
    fn record_catalog_read(&self, table_name: &str) {
        self.record_point_read(&Catalog::staged_drop_key(table_name));
    }

    /// The one MVCC read point for the current statement. Explicit
    /// transactions already carry a fixed snapshot; autocommit statements
    /// capture the current sequence once and thread it through all reads.
    fn statement_read_seq(&self) -> u64 {
        if let Some(snapshot) = self.statement_snapshot.borrow().as_ref() {
            snapshot.sequence()
        } else {
            self.snapshot_seq.unwrap_or_else(|| self.db.get_seq())
        }
    }

    /// Begins the outermost statement scope. The RAII scope clears the
    /// per-statement state on both normal `Result` errors and panics.
    fn begin_statement_scope(&self) -> StatementScope<'_> {
        if let Some(seq) = self.snapshot_seq {
            *self.statement_seq.borrow_mut() = Some(seq);
        } else {
            let snapshot = self.db.snapshot_guard();
            let seq = snapshot.sequence();
            *self.statement_snapshot.borrow_mut() = Some(snapshot);
            *self.statement_seq.borrow_mut() = Some(seq);
        }
        StatementScope { executor: self }
    }

    /// After waiting for another legacy migration, refresh an autocommit
    /// statement's read point so it cannot apply a stale migration batch over
    /// the migration that just completed. Explicit transactions retain their
    /// original snapshot by design.
    fn refresh_statement_seq_after_migration_lock(&self) -> u64 {
        if self.snapshot_seq.is_some() {
            return self.statement_read_seq();
        }
        let snapshot = self.db.snapshot_guard();
        let seq = snapshot.sequence();
        *self.statement_snapshot.borrow_mut() = Some(snapshot);
        *self.statement_seq.borrow_mut() = Some(seq);
        seq
    }

    /// Acquires the SQL-layer lock for one table. Autocommit DML holds this
    /// from its first visibility check through commit; DDL uses the same lock
    /// so a stale cached definition cannot resurrect a dropped table.
    fn table_lock(
        &self,
        table_name: &str,
    ) -> Result<Arc<crate::storage::core::SqlTableLock>, String> {
        self.db
            .sql_table_lock(table_name)
            .map_err(|e| format!("{:?}", e))
    }

    /// Reconcile a cached legacy definition with the catalog at this
    /// statement's read point before decoding rows. A stale executor may have
    /// been created before another executor completed the migration; using the
    /// persisted definition here prevents the preflight scan from decoding
    /// typed rows with legacy NULL rules.
    fn effective_dml_table(&self, table: &TableDef, seq: u64) -> Result<TableDef, String> {
        let persisted = self
            .effective_table(&table.name, seq)?
            .ok_or_else(|| format!("Table '{}' does not exist", table.name))?;
        self.catalog.insert_staged(persisted.clone());
        Ok(persisted)
    }

    /// Resolves a DML target after the per-table SQL lock is held. The cached
    /// catalog is only a hint: an executor can outlive a CREATE or DROP done
    /// by another executor, so the persisted definition at this statement's
    /// read point is authoritative.
    fn resolve_dml_table(&self, table_name: &str, seq: u64) -> Result<TableDef, String> {
        if let Some(cached) = self.catalog.get_table(table_name) {
            return self.effective_dml_table(&cached, seq);
        }
        let persisted = self
            .effective_table(table_name, seq)?
            .ok_or_else(|| format!("Table '{}' does not exist", table_name))?;
        self.catalog.insert_staged(persisted.clone());
        Ok(persisted)
    }

    /// Whether this executor stages writes into a pending batch (created
    /// via [`Self::with_transaction`]) instead of committing directly.
    pub fn is_transactional(&self) -> bool {
        self.pending_batch.borrow().is_some()
    }

    /// Drains the staged writes of a transactional executor. The wire
    /// protocol core merges them into the open transaction's write set;
    /// the SSI engine then applies them atomically at COMMIT and
    /// discards them on ROLLBACK. Returns `None` for autocommit
    /// executors and after an earlier flush.
    pub fn flush_batch(&mut self) -> Option<WriteBatch> {
        let _ = self.pending_index.get_mut().take();
        self.pending_batch.get_mut().take()
    }

    /// Stages one DML `batch` into the pending batch: a later write of
    /// the same key replaces an earlier one, a delete removes an earlier
    /// write — the merged batch is exactly what COMMIT must apply and
    /// what reads-in-transaction must see. Autocommit executors commit
    /// immediately.
    fn stage_or_commit(&self, batch: WriteBatch) -> Result<(), String> {
        crate::volcano::check_query_deadline()?;
        let mut pending_slot = self.pending_batch.borrow_mut();
        match pending_slot.as_mut() {
            Some(pending) => {
                let delete_keys: std::collections::HashSet<Vec<u8>> =
                    batch.buffered_deletes.iter().cloned().collect();
                let mut incoming_keys = delete_keys.clone();
                let mut seen_writes =
                    std::collections::HashSet::with_capacity(batch.buffered_writes.len());
                let mut deduped_writes = Vec::with_capacity(batch.buffered_writes.len());
                for (key, value, ttl) in batch.buffered_writes.into_iter().rev() {
                    incoming_keys.insert(key.clone());
                    if !delete_keys.contains(&key) && seen_writes.insert(key.clone()) {
                        deduped_writes.push((key, value, ttl));
                    }
                }
                deduped_writes.reverse();

                let mut seen_deletes =
                    std::collections::HashSet::with_capacity(batch.buffered_deletes.len());
                let mut deduped_deletes = Vec::with_capacity(batch.buffered_deletes.len());
                for key in batch.buffered_deletes {
                    if seen_deletes.insert(key.clone()) {
                        deduped_deletes.push(key);
                    }
                }

                let mut merged = WriteBatch::from_raw_parts(
                    pending
                        .buffered_writes
                        .iter()
                        .filter(|(k, _, _)| !incoming_keys.contains(k))
                        .cloned()
                        .collect(),
                    pending
                        .buffered_deletes
                        .iter()
                        .filter(|k| !incoming_keys.contains(*k))
                        .cloned()
                        .collect(),
                );
                let mut applied_writes = Vec::with_capacity(deduped_writes.len());
                for (key, value, ttl) in deduped_writes {
                    let key_str = String::from_utf8_lossy(&key).into_owned();
                    merged
                        .set_with_expiry(&key_str, value.clone(), ttl)
                        .map_err(|e| format!("{:?}", e))?;
                    applied_writes.push((key_str, value));
                }
                let mut applied_deletes = Vec::with_capacity(deduped_deletes.len());
                for key in deduped_deletes {
                    let key_str = String::from_utf8_lossy(&key).into_owned();
                    merged.delete(&key_str).map_err(|e| format!("{:?}", e))?;
                    applied_deletes.push(key_str);
                }
                *pending = merged;
                if let Some(index) = self.pending_index.borrow_mut().as_mut() {
                    for (key_str, value) in applied_writes {
                        index.insert(key_str, Some(value));
                    }
                    for key_str in applied_deletes {
                        index.insert(key_str, None);
                    }
                }
                Ok(())
            }
            None => self
                .db
                .commit_batch(&batch)
                .map(|_| ())
                .map_err(|e| format!("{:?}", e)),
        }
    }

    /// Merges earlier statements' index mutations for cross-statement uniqueness.
    fn seed_pending_indexes(&self, batch: &mut WriteBatch) -> Result<(), String> {
        let pending = self.pending_batch.borrow();
        let Some(pending) = pending.as_ref() else {
            return Ok(());
        };
        let existing_keys: std::collections::HashSet<Vec<u8>> = batch
            .buffered_writes
            .iter()
            .map(|(k, _, _)| k.clone())
            .chain(batch.buffered_deletes.iter().cloned())
            .collect();
        for (key, value, expiry) in &pending.buffered_writes {
            if key.starts_with(b"\x00IDX\x00") && !existing_keys.contains(key) {
                let key = std::str::from_utf8(key).map_err(|error| error.to_string())?;
                batch
                    .set_with_expiry(key, value.clone(), *expiry)
                    .map_err(|error| error.to_string())?;
            }
        }
        for key in &pending.buffered_deletes {
            if key.starts_with(b"\x00IDX\x00") && !existing_keys.contains(key) {
                let key = std::str::from_utf8(key).map_err(|error| error.to_string())?;
                batch.delete(key).map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }

    /// The staged writes of this transaction as an owned overlay storage key →
    /// serialized row (Some) or tombstone (None), consumed by scan contexts
    /// that store an owned map. Prefer [`Self::with_pending_overlay`] for
    /// point lookups or read-only inspection to avoid cloning the map.
    fn pending_overlay(&self) -> Option<std::collections::HashMap<String, Option<String>>> {
        self.pending_index.borrow().clone()
    }

    /// Borrows the incremental staged-write overlay map without cloning it.
    fn with_pending_overlay<R>(
        &self,
        f: impl FnOnce(Option<&std::collections::HashMap<String, Option<String>>>) -> R,
    ) -> R {
        let borrow = self.pending_index.borrow();
        f(borrow.as_ref())
    }

    /// O(1) point check against the transaction's staged writes without
    /// cloning the entire overlay map: `Some(true)` = staged write,
    /// `Some(false)` = staged tombstone, `None` = not staged (fall through to storage).
    fn pending_lookup_exists(&self, key: &str) -> Option<bool> {
        self.pending_index
            .borrow()
            .as_ref()
            .and_then(|index| index.get(key).map(Option::is_some))
    }

    pub(crate) fn set_result_budget(&self, rows: usize, bytes: usize) {
        self.result_budget.set(Some((rows, bytes)));
    }

    fn charge(&self, rows: usize, bytes: usize) -> Result<(), String> {
        if let Some((r, b)) = self.result_budget.get() {
            if rows > r || bytes > b {
                return Err("query exceeds PgWire result budget".into());
            }
            self.result_budget.set(Some((r - rows, b - bytes)));
        }
        Ok(())
    }

    fn project_rows(
        &self,
        rows: &[Row],
        names: Vec<String>,
        keys: &[String],
    ) -> Result<(Vec<String>, Vec<Vec<Cell>>), String> {
        self.charge(0, names.iter().map(|n| 24 + n.len()).sum())?;
        let mut projected = Vec::new();
        for row in rows {
            crate::volcano::check_query_deadline()?;
            self.charge(1, 24)?;
            let mut values = Vec::with_capacity(keys.len());
            for k in keys {
                let value = crate::volcano::row_lookup(row, k);
                self.charge(0, 24 + value.map_or(0, str::len))?;
                values.push(value.map(str::to_owned));
            }
            projected.push(values);
        }
        Ok((names, projected))
    }

    /// Set query timeout. None = no timeout.
    pub fn set_query_timeout(&mut self, timeout: Option<std::time::Duration>) {
        self.query_timeout = timeout;
    }

    /// Set slow query log threshold.
    pub fn set_slow_query_threshold(&mut self, threshold: std::time::Duration) {
        self.slow_query_threshold = threshold;
    }

    pub fn execute(&self, stmt: &SqlStatement) -> Result<ExecResult, String> {
        let start = std::time::Instant::now();
        let _work = self
            .result_budget
            .get()
            .and_then(|_| crate::volcano::begin_work(64 * 1024 * 1024));
        let _statement_scope = if self.statement_seq.borrow().is_none() {
            Some(self.begin_statement_scope())
        } else {
            None
        };

        // Refresh index catalog at this statement's read point.
        self.catalog
            .index_manager()
            .refresh_catalog_at(self.statement_read_seq())
            .map_err(|error| format!("index catalog read failed: {error}"))?;

        // A transactional executor's catalog overlay: staged DDL from
        // earlier statements in the block becomes visible to this
        // statement's catalog lookups. The overlay is rebuilt from the
        // pending batch (seeded from the transaction's write set), so
        // CREATEs and DROPs from earlier statements appear here.
        if self.is_transactional() {
            self.with_pending_overlay(|ov| {
                if let Some(overlay) = ov {
                    self.catalog.apply_pending_overlay(overlay);
                }
            });
        }

        let result = if let Some(timeout) = self.query_timeout {
            if timeout.is_zero() {
                Err(format!(
                    "{}: Query timeout is zero",
                    crate::volcano::QUERY_TIMEOUT_ERROR
                ))
            } else {
                let _deadline_guard =
                    crate::volcano::install_query_deadline(start.checked_add(timeout));
                crate::volcano::check_query_deadline()?;
                match self.execute_inner(stmt, None) {
                    Ok(val) => {
                        // After a successful write cancellation would falsely
                        // report a durable mutation as failed.
                        if matches!(val, ExecResult::Rows { .. }) {
                            crate::volcano::check_query_deadline()?;
                        }
                        Ok(val)
                    }
                    Err(e) => Err(e),
                }
            }
        } else {
            self.execute_inner(stmt, None)
        };

        // Slow query logging
        let elapsed = start.elapsed();
        if elapsed > self.slow_query_threshold {
            eprintln!(
                "[SLOW QUERY] {:.1}ms | {:?}",
                elapsed.as_secs_f64() * 1000.0,
                match stmt {
                    SqlStatement::Select { .. } | SqlStatement::SelectValues { .. } => {
                        "SELECT ..."
                    }
                    SqlStatement::Insert { .. } => "INSERT ...",
                    SqlStatement::Update { .. } => "UPDATE ...",
                    SqlStatement::Delete { .. } => "DELETE ...",
                    _ => "OTHER",
                }
            );
        }

        result
    }

    fn execute_inner(
        &self,
        stmt: &SqlStatement,
        profile: Option<&mut crate::volcano::QueryProfile>,
    ) -> Result<ExecResult, String> {
        match stmt {
            SqlStatement::CreateTable {
                name,
                columns,
                if_not_exists,
            } => self.exec_create_table(name, columns, *if_not_exists),
            SqlStatement::DropTable { name, if_exists } => self.exec_drop_table(name, *if_exists),
            SqlStatement::Insert {
                table,
                columns,
                values,
            } => self.exec_insert(table, columns, values),
            SqlStatement::Select {
                columns,
                from,
                where_clause,
                group_by,
                having,
                order_by,
                limit,
                offset,
            } => self.exec_select(
                columns,
                from,
                where_clause.as_ref(),
                group_by,
                having.as_ref(),
                order_by,
                *limit,
                *offset,
                profile,
            ),
            SqlStatement::SelectValues { items, tail, .. } => {
                self.charge(1, 24)?;
                let mut columns = Vec::with_capacity(items.len());
                let mut row = Vec::with_capacity(items.len());
                for (val, alias) in items {
                    columns.push(alias.clone().unwrap_or_else(|| "?column?".to_string()));
                    self.charge(
                        0,
                        48 + columns.last().map_or(0, String::len) + val.as_string().len(),
                    )?;
                    row.push(match val {
                        SqlValue::Null => None,
                        other => Some(other.as_string()),
                    });
                }
                tail.sort_keys(&columns)?;
                Ok(ExecResult::Rows {
                    columns,
                    rows: if tail.limit == Some(0) || tail.offset.unwrap_or(0) > 0 {
                        vec![]
                    } else {
                        vec![row]
                    },
                })
            }
            SqlStatement::Update {
                table,
                assignments,
                where_clause,
            } => self.exec_update(table, assignments, where_clause.as_ref()),
            SqlStatement::Delete {
                table,
                where_clause,
            } => self.exec_delete(table, where_clause.as_ref()),
            SqlStatement::ShowTables => {
                // Read storage even inside transactions: the cache cannot
                // represent read/decode errors. Merge staged DDL for the
                // transaction's read-your-own-CREATE/DROP visibility.
                let tables = self.with_pending_overlay(|ov| {
                    self.catalog
                        .list_tables_with_overlay_at(self.statement_read_seq(), ov)
                })?;
                let rows: Vec<Vec<Cell>> = tables
                    .into_iter()
                    .map(|t| {
                        self.charge(1, 48 + t.len())?;
                        Ok::<_, String>(vec![Some(t)])
                    })
                    .collect::<Result<_, _>>()?;
                Ok(ExecResult::Rows {
                    columns: vec!["table_name".into()],
                    rows,
                })
            }
            SqlStatement::Explain(inner) => self.explain(inner),
            SqlStatement::ExplainAnalyze(inner) => self.explain_analyze(inner),
            SqlStatement::SetOp {
                op,
                left,
                right,
                all,
                tail,
            } => {
                let left_result = self.execute(left)?;
                let right_result = self.execute(right)?;

                let (left_cols, left_rows) = match left_result {
                    ExecResult::Rows { columns, rows } => (columns, rows),
                    _ => return Err("SET operation requires SELECT on left side".into()),
                };
                let (right_cols, right_rows) = match right_result {
                    ExecResult::Rows { columns, rows } => (columns, rows),
                    _ => return Err("SET operation requires SELECT on right side".into()),
                };
                if left_cols.len() != right_cols.len() {
                    return Err(format!(
                        "each {:?} query must have the same number of columns (left has {}, right has {})",
                        op,
                        left_cols.len(),
                        right_cols.len()
                    ));
                }

                let op_name = match op {
                    SetOpType::Union => "UNION",
                    SetOpType::Intersect => "INTERSECT",
                    SetOpType::Except => "EXCEPT",
                };
                let left_types = self.infer_setop_col_types(left)?;
                let right_types = self.infer_setop_col_types(right)?;
                let mut col_types = Vec::with_capacity(left_cols.len());
                for i in 0..left_cols.len() {
                    let l = left_types.get(i).copied().unwrap_or(SetOpColType::Text);
                    let r = right_types.get(i).copied().unwrap_or(SetOpColType::Text);
                    let combined = combine_setop_col_type(l, r, op_name)?;
                    col_types.push(finalize_setop_col_type(combined));
                }

                let left_rows: Vec<Vec<Cell>> = left_rows
                    .into_iter()
                    .map(|r| coerce_setop_row(self, r, &left_types, &col_types))
                    .collect::<Result<_, _>>()?;
                let right_rows: Vec<Vec<Cell>> = right_rows
                    .into_iter()
                    .map(|r| coerce_setop_row(self, r, &right_types, &col_types))
                    .collect::<Result<_, _>>()?;

                crate::volcano::check_query_deadline()?;
                let mut combined_rows = match op {
                    SetOpType::Union => {
                        let mut result = left_rows;
                        result.extend(right_rows);
                        if !all {
                            let mut seen = std::collections::HashSet::new();
                            result.retain(|row| {
                                seen.insert(canonical_setop_row_key(row, &col_types))
                            });
                        }
                        result
                    }
                    SetOpType::Intersect => {
                        if *all {
                            let mut right_counts: HashMap<Vec<Option<String>>, usize> =
                                HashMap::new();
                            for r in right_rows {
                                let key = canonical_setop_row_key(&r, &col_types);
                                *right_counts.entry(key).or_insert(0) += 1;
                            }
                            let mut result = Vec::new();
                            for r in left_rows {
                                let key = canonical_setop_row_key(&r, &col_types);
                                if let Some(rem) = right_counts.get_mut(&key)
                                    && *rem > 0
                                {
                                    *rem -= 1;
                                    result.push(r);
                                }
                            }
                            result
                        } else {
                            let right_set: std::collections::HashSet<Vec<Option<String>>> =
                                right_rows
                                    .iter()
                                    .map(|r| canonical_setop_row_key(r, &col_types))
                                    .collect();
                            let mut seen = std::collections::HashSet::new();
                            left_rows
                                .into_iter()
                                .filter(|r| {
                                    let key = canonical_setop_row_key(r, &col_types);
                                    right_set.contains(&key) && seen.insert(key)
                                })
                                .collect()
                        }
                    }
                    SetOpType::Except => {
                        if *all {
                            let mut right_counts: HashMap<Vec<Option<String>>, usize> =
                                HashMap::new();
                            for r in right_rows {
                                let key = canonical_setop_row_key(&r, &col_types);
                                *right_counts.entry(key).or_insert(0) += 1;
                            }
                            let mut result = Vec::new();
                            for r in left_rows {
                                let key = canonical_setop_row_key(&r, &col_types);
                                if let Some(rem) = right_counts.get_mut(&key)
                                    && *rem > 0
                                {
                                    *rem -= 1;
                                } else {
                                    result.push(r);
                                }
                            }
                            result
                        } else {
                            let right_set: std::collections::HashSet<Vec<Option<String>>> =
                                right_rows
                                    .iter()
                                    .map(|r| canonical_setop_row_key(r, &col_types))
                                    .collect();
                            let mut seen = std::collections::HashSet::new();
                            left_rows
                                .into_iter()
                                .filter(|r| {
                                    let key = canonical_setop_row_key(r, &col_types);
                                    !right_set.contains(&key) && seen.insert(key)
                                })
                                .collect()
                        }
                    }
                };

                let keys = tail.sort_keys(&left_cols)?;
                if !keys.is_empty() {
                    combined_rows.sort_by(|a, b| {
                        use std::cmp::Ordering;
                        for &(i, desc) in &keys {
                            let cmp = match (&a[i], &b[i]) {
                                (None, None) => Ordering::Equal,
                                (None, Some(_)) => Ordering::Greater,
                                (Some(_), None) => Ordering::Less,
                                (Some(x), Some(y)) => match col_types[i] {
                                    SetOpColType::Int2
                                    | SetOpColType::Int4
                                    | SetOpColType::Int8
                                    | SetOpColType::Int128
                                    | SetOpColType::Numeric
                                    | SetOpColType::Float4
                                    | SetOpColType::Float => crate::volcano::smart_cmp(x, y),
                                    SetOpColType::Boolean => crate::sql::parse_pg_bool_literal(x)
                                        .cmp(&crate::sql::parse_pg_bool_literal(y)),
                                    _ => x.cmp(y),
                                },
                            };
                            if cmp != Ordering::Equal {
                                return if desc { cmp.reverse() } else { cmp };
                            }
                        }
                        Ordering::Equal
                    });
                }
                if let Some(off) = tail.offset {
                    combined_rows.drain(..off.min(combined_rows.len()));
                }
                if let Some(limit) = tail.limit {
                    combined_rows.truncate(limit);
                }
                Ok(ExecResult::Rows {
                    columns: left_cols,
                    rows: combined_rows,
                })
            }
        }
    }

    fn explain(&self, inner: &SqlStatement) -> Result<ExecResult, String> {
        let mut lines = Vec::new();
        self.plan_lines(inner, &mut lines)?;
        Ok(ExecResult::Rows {
            columns: vec!["QUERY PLAN".into()],
            rows: lines.into_iter().map(|line| vec![Some(line)]).collect(),
        })
    }

    fn plan_lines(
        &self,
        inner: &SqlStatement,
        lines: &mut Vec<String>,
    ) -> Result<Vec<String>, String> {
        match inner {
            SqlStatement::SelectValues { items, tail, .. } => {
                let names = items
                    .iter()
                    .map(|(_, alias)| alias.clone().unwrap_or_else(|| "?column?".into()))
                    .collect::<Vec<_>>();
                tail.sort_keys(&names)?;
                let rows = usize::from(tail.limit != Some(0) && tail.offset.unwrap_or(0) == 0);
                lines.push(format!("Result (rows={rows})"));
                Ok(names)
            }
            SqlStatement::SetOp {
                op,
                all,
                left,
                right,
                tail,
            } => {
                lines.push(set_operation_label(op, *all));
                let names = self.plan_lines(left, lines)?;
                let right_names = self.plan_lines(right, lines)?;
                if names.len() != right_names.len() {
                    return Err("SET queries must have the same number of columns".into());
                }
                self.infer_setop_col_types(inner)?;
                tail.sort_keys(&names)?;
                if !tail.order_by.is_empty() {
                    lines.push("Sort".into());
                }
                if let Some(offset) = tail.offset {
                    lines.push(format!("Offset {offset}"));
                }
                if let Some(limit) = tail.limit {
                    lines.push(format!("Limit {limit}"));
                }
                Ok(names)
            }
            SqlStatement::Select {
                columns,
                from,
                having,
                offset,
                ..
            } => {
                let tables = self.refresh_from_tables(from, self.statement_read_seq())?;
                let mut index_catalog = self
                    .catalog
                    .index_manager()
                    .catalog_snapshot_at(self.statement_read_seq())
                    .map_err(|error| format!("index catalog read failed: {error}"))?;
                let has_staged_rows = self.with_pending_overlay(|ov| {
                    if let Some(overlay) = ov {
                        index_catalog.apply_overlay(overlay);
                        overlay.keys().any(|k| k.starts_with("\x00T\x00"))
                    } else {
                        false
                    }
                });
                let plan_indexes = (!has_staged_rows).then_some(&index_catalog);
                let optimizer = crate::optimizer::gather_table_stats_at(
                    tables,
                    plan_indexes,
                    &self.db,
                    self.statement_read_seq(),
                    128,
                    Some(inner),
                    self.statement_snapshot
                        .borrow()
                        .as_ref()
                        .map(|_| &self.scan_samples),
                )?;
                let plan = optimizer.optimize(inner)?;
                lines.extend(plan.to_string().lines().map(str::to_owned));
                if having.is_some() {
                    lines.push("Having".into());
                }
                if let Some(offset) = offset {
                    lines.push(format!("Offset {offset}"));
                }
                let (names, _) = self.project(&[], columns, from)?;
                Ok(names)
            }
            _ => Err("unsupported statement for EXPLAIN".into()),
        }
    }

    fn explain_analyze(&self, inner: &SqlStatement) -> Result<ExecResult, String> {
        let label = match inner {
            SqlStatement::SelectValues { .. } => "Result".to_string(),
            SqlStatement::Select { .. } => "Output".to_string(),
            SqlStatement::SetOp { op, all, .. } => set_operation_label(op, *all),
            _ => return Err("unsupported statement for EXPLAIN ANALYZE".into()),
        };
        let start = std::time::Instant::now();
        let mut profile = crate::volcano::QueryProfile::default();
        let ExecResult::Rows { rows, .. } = self.execute_inner(inner, Some(&mut profile))? else {
            return Err("EXPLAIN ANALYZE expected a query".into());
        };
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        let count = rows.len();
        drop(rows);
        let mut output = Vec::new();
        for (name, stats, examined) in profile.into_nodes() {
            let scan = examined
                .map(|rows| format!("rows examined={rows}, "))
                .unwrap_or_default();
            output.push(vec![Some(format!(
                "{} (est. rows={}, actual rows={}, {scan}time={:.3}ms)",
                name, stats.estimated_rows, stats.actual_rows, stats.actual_time_ms
            ))]);
        }
        output.push(vec![Some(format!(
            "{label} (actual rows={count}, time={elapsed:.3}ms)"
        ))]);
        Ok(ExecResult::Rows {
            columns: vec!["QUERY PLAN (ANALYZE)".into()],
            rows: output,
        })
    }

    fn infer_setop_col_types(&self, stmt: &SqlStatement) -> Result<Vec<SetOpColType>, String> {
        match stmt {
            SqlStatement::SelectValues {
                items, type_oids, ..
            } => Ok(items
                .iter()
                .enumerate()
                .map(|(idx, (v, _))| match type_oids.get(idx).copied() {
                    Some(crate::sql::PG_UNSPECIFIED_OID | crate::sql::PG_UNKNOWN_OID) => {
                        SetOpColType::Unknown
                    }
                    Some(21) => SetOpColType::Int2,
                    Some(23) => SetOpColType::Int4,
                    Some(20) => SetOpColType::Int8,
                    Some(1700) => SetOpColType::Numeric,
                    Some(700) => SetOpColType::Float4,
                    Some(701) => SetOpColType::Float,
                    Some(16) => SetOpColType::Boolean,
                    Some(114) => SetOpColType::Json,
                    Some(3802) => SetOpColType::Jsonb,
                    Some(2950) => SetOpColType::Uuid,
                    Some(25 | 1043 | 1042 | 19) => SetOpColType::Text,
                    Some(other) => SetOpColType::OtherOid(other),
                    None => match v {
                        SqlValue::Integer(n) => {
                            if i32::try_from(*n).is_ok() {
                                SetOpColType::Int4
                            } else {
                                SetOpColType::Int8
                            }
                        }
                        SqlValue::Float(_) => SetOpColType::Float,
                        SqlValue::Boolean(_) => SetOpColType::Boolean,
                        SqlValue::Null | SqlValue::Text(_) | SqlValue::Placeholder(_) => {
                            SetOpColType::Unknown
                        }
                    },
                })
                .collect()),
            SqlStatement::Select { columns, from, .. } => {
                let tables: Vec<&str> = match from {
                    FromClause::Table(t) => vec![t.as_str()],
                    FromClause::Join { left, right, .. } => vec![left.as_str(), right.as_str()],
                };
                let mut out = Vec::new();
                for col in columns {
                    match col.unwrap_alias() {
                        SelectColumn::Star => {
                            for t in &tables {
                                if let Some(def) = self.catalog.get_table(t) {
                                    for c in &def.columns {
                                        out.push(table_col_to_setop(def.row_format, &c.col_type));
                                    }
                                }
                            }
                        }
                        SelectColumn::Aggregate(AggFunc::Count, _)
                        | SelectColumn::WindowFunc { .. } => out.push(SetOpColType::Int8),
                        SelectColumn::Aggregate(AggFunc::Avg, t) => {
                            let avg_type = match self.lookup_setop_col_type(&tables, t) {
                                SetOpColType::Int2
                                | SetOpColType::Int4
                                | SetOpColType::Int8
                                | SetOpColType::Int128
                                | SetOpColType::Numeric => SetOpColType::Numeric,
                                SetOpColType::Float => SetOpColType::Float,
                                _ => SetOpColType::Text,
                            };
                            out.push(avg_type);
                        }
                        SelectColumn::Aggregate(AggFunc::Sum | AggFunc::Min | AggFunc::Max, t)
                        | SelectColumn::Named(t) => {
                            out.push(self.lookup_setop_col_type(&tables, t));
                        }
                        SelectColumn::Qualified(q, n) => {
                            out.push(self.lookup_setop_col_type(&tables, &format!("{q}.{n}")));
                        }
                        SelectColumn::Aliased(..) => {
                            unreachable!("unwrap_alias removes alias layers")
                        }
                    }
                }
                Ok(out)
            }
            SqlStatement::SetOp {
                op, left, right, ..
            } => {
                let op_name = match op {
                    SetOpType::Union => "UNION",
                    SetOpType::Intersect => "INTERSECT",
                    SetOpType::Except => "EXCEPT",
                };
                let lt = self.infer_setop_col_types(left)?;
                let rt = self.infer_setop_col_types(right)?;
                let n = lt.len().max(rt.len());
                let mut out = Vec::with_capacity(n);
                for i in 0..n {
                    let l = lt.get(i).copied().unwrap_or(SetOpColType::Text);
                    let r = rt.get(i).copied().unwrap_or(SetOpColType::Text);
                    // PostgreSQL resolves each set-operation node on its own: a
                    // nested `'1' UNION '2'` becomes TEXT before the outer node
                    // sees it, so `... UNION SELECT 3` then fails with 42804.
                    out.push(finalize_setop_col_type(combine_setop_col_type(
                        l, r, op_name,
                    )?));
                }
                Ok(out)
            }
            _ => Ok(Vec::new()),
        }
    }

    fn lookup_setop_col_type(&self, tables: &[&str], target: &str) -> SetOpColType {
        if let Some((qual, col_name)) = crate::sql::split_unquoted_dot(target) {
            return tables
                .iter()
                .find(|t| t.eq_ignore_ascii_case(qual))
                .and_then(|t| self.catalog.get_table(t))
                .and_then(|def| {
                    def.columns
                        .iter()
                        .find(|c| c.name == col_name)
                        .map(|c| table_col_to_setop(def.row_format, &c.col_type))
                })
                .unwrap_or(SetOpColType::Text);
        }
        for t in tables {
            if let Some(def) = self.catalog.get_table(t)
                && let Some(c) = def.columns.iter().find(|c| c.name == target)
            {
                return table_col_to_setop(def.row_format, &c.col_type);
            }
        }
        SetOpColType::Text
    }

    fn exec_create_table(
        &self,
        name: &str,
        cols: &[SqlColumnDef],
        if_not_exists: bool,
    ) -> Result<ExecResult, String> {
        let table_lock = self.table_lock(name)?;
        let _table_guard = table_lock
            .lock()
            .map_err(|_| "SQL table lock poisoned".to_string())?;
        let seq = self.refresh_statement_seq_after_migration_lock();
        let persisted = self.effective_table(name, seq)?;
        if persisted.is_some() {
            if if_not_exists {
                return Ok(ExecResult::Ok("Table already exists".into()));
            }
            return Err(format!("Table '{}' already exists", name));
        }

        let mut pk = None;
        let mut columns = Vec::new();
        for c in cols {
            let col_type = c.col_type.parse::<ColumnType>()?;
            if c.primary_key {
                pk = Some(c.name.clone());
            }
            columns.push(Column {
                name: c.name.clone(),
                col_type,
                nullable: c.nullable,
                primary_key: c.primary_key,
                default: c.default.clone(),
            });
        }

        let primary_key = pk.unwrap_or_else(|| columns[0].name.clone());
        let table = TableDef {
            name: name.to_string(),
            columns,
            primary_key,
            created_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            // This table is created by the typed-Row code, so its NULLs are
            // JSON `null` and "NULL" is literal text. Old manifests lack the
            // field and default to legacy.
            row_format: crate::catalog::RowFormat::Typed,
            table_uid: TableDef::generate_uid(),
        };

        // Inside a transaction the CREATE stages in the pending batch —
        // the SSI engine applies it at COMMIT, a ROLLBACK discards it —
        // and the statement's own catalog cache learns the table so
        // later statements in the block see it. Outside one, the
        // catalog's own autocommit path (which also updates its cache).
        if self.is_transactional() {
            // Check whether an interrupted large drop was still pending at this
            // transaction's fixed MVCC snapshot. If so, finish draining the dead
            // table now and require the transaction to restart at a newer snapshot
            // so subsequent SELECT/DML in the same transaction cannot read old
            // pre-drain rows that were still live at `seq`.
            let pending_at_snapshot = self
                .db
                .find(&Catalog::dropping_table_key(name), seq)
                .map_err(|e| format!("{e:?}"))?
                .is_some();
            self.catalog.finish_pending_drop(name)?;
            if pending_at_snapshot {
                return Err(format!(
                    "table '{}' had an interrupted DROP TABLE pending at this transaction's snapshot; cleanup is now complete — restart the transaction and retry CREATE TABLE",
                    name
                ));
            }
            // The staging path must reject a duplicate exactly like the
            // autocommit path (Catalog::create_table checks the cache):
            // staging would silently overwrite the existing definition
            // at COMMIT instead of failing the statement.
            self.record_catalog_read(name);
            let (cat_key, cat_value) = Catalog::staged_create_entry(&table)?;
            let mut batch = WriteBatch::new();
            batch
                .set(&cat_key, cat_value)
                .map_err(|e| format!("{:?}", e))?;
            self.stage_or_commit(batch)?;
            self.catalog.insert_staged(table);
            return Ok(ExecResult::Ok(format!("CREATE TABLE {}", name)));
        }

        // The cache may still contain a definition from a table that another
        // executor dropped. We resolved the persisted catalog under the
        // table lock above, so clear that stale entry before Catalog's own
        // duplicate check.
        self.catalog.remove_staged(name);
        crate::volcano::check_query_deadline()?;
        self.catalog.create_table(table)?;
        Ok(ExecResult::Ok(format!("CREATE TABLE {}", name)))
    }

    fn exec_drop_table(&self, name: &str, if_exists: bool) -> Result<ExecResult, String> {
        let table_lock = self.table_lock(name)?;
        let _table_guard = table_lock
            .lock()
            .map_err(|_| "SQL table lock poisoned".to_string())?;
        let seq = self.refresh_statement_seq_after_migration_lock();
        let table = self.effective_table(name, seq)?;
        let Some(table) = table else {
            if if_exists {
                if !self.is_transactional() {
                    self.catalog.finish_pending_drop(name)?;
                }
                return Ok(ExecResult::Ok("Table does not exist".into()));
            }
            return Err(format!("Table '{}' does not exist", name));
        };
        self.catalog.insert_staged(table.clone());
        // Inside a transaction the DROP stages: the catalog entry's
        // delete and the row deletes all land in the pending batch —
        // applied atomically at COMMIT, discarded by ROLLBACK — and the
        // statement's own cache forgets the table for this block's later
        // statements. Outside one, the catalog's autocommit path handles.
        if self.is_transactional() {
            self.record_catalog_read(name);
            let read_seq = self.statement_read_seq();
            // The table's own rows go through the normal DML staging: the
            // row reads use this statement's snapshot+overlay, so only
            // rows that exist for this transaction are deleted.
            let rows = self.load_table_rows_with_keys_at(&table, read_seq)?;
            let mut batch = WriteBatch::new();
            for (raw_stored_pk, _) in &rows {
                let key = format!("{}{}", table.row_prefix(), raw_stored_pk);
                batch.delete(&key).map_err(|e| format!("{:?}", e))?;
            }
            let overlay = self.pending_overlay();
            for stage_key in self.active_rename_stages(&table.name, read_seq)? {
                let row_marker_prefix =
                    crate::schema::SchemaManager::rename_row_stage_prefix(&stage_key);
                for (marker_key, _) in self.collect_prefix(&row_marker_prefix, read_seq)? {
                    Self::stage_batch_delete(&mut batch, &marker_key)?;
                }
                if let Some(ov) = &overlay {
                    for (staged_key, staged_val) in ov {
                        if staged_val.is_some()
                            && staged_key.starts_with(row_marker_prefix.as_str())
                        {
                            Self::stage_batch_delete(&mut batch, staged_key)?;
                        }
                    }
                }
                Self::stage_batch_delete(&mut batch, &stage_key)?;
            }
            self.seed_pending_indexes(&mut batch)?;
            let (idx_start, idx_end) = crate::secondary_index::IndexCatalog::catalog_scan_range();
            self.record_range_read(idx_start, idx_end);
            self.catalog
                .index_manager()
                .append_drop_indexes_for_collection_at(&table.name, read_seq, &mut batch)
                .map_err(|e| format!("{:?}", e))?;
            let cat_key = Catalog::staged_drop_key(name);
            batch.delete(&cat_key).map_err(|e| format!("{:?}", e))?;
            self.stage_or_commit(batch)?;
            self.catalog.remove_staged(name);
            return Ok(ExecResult::Ok(format!("DROP TABLE {}", name)));
        }
        crate::volcano::check_query_deadline()?;
        self.catalog.drop_table(name)?;
        Ok(ExecResult::Ok(format!("DROP TABLE {}", name)))
    }

    /// The table definition as recorded at this statement's read point. The
    /// catalog cache can lag a migration, and a stale `row_format` would
    /// re-migrate rows that are already typed.
    fn dml_index_catalog(&self, seq: u64) -> Result<crate::secondary_index::IndexCatalog, String> {
        let (start, end) = crate::secondary_index::IndexCatalog::catalog_scan_range();
        self.record_range_read(start, end);
        let mut catalog = self
            .catalog
            .index_manager()
            .catalog_snapshot_at(seq)
            .map_err(|e| format!("Index catalog snapshot failed: {e}"))?;
        self.with_pending_overlay(|ov| {
            if let Some(overlay) = ov {
                catalog.apply_overlay(overlay);
            }
        });
        Ok(catalog)
    }

    fn effective_table(&self, name: &str, seq: u64) -> Result<Option<TableDef>, String> {
        let key = Catalog::catalog_key(name);
        if let Some(staged_result) = self.with_pending_overlay(|ov| {
            ov.and_then(|overlay| overlay.get(&key)).map(|staged| {
                staged
                    .as_deref()
                    .and_then(|v| serde_json::from_str::<TableDef>(v).ok())
            })
        }) {
            return Ok(staged_result);
        }
        self.record_point_read(&key);
        Ok(self
            .db
            .find(&key, seq)
            .map_err(|e| format!("{:?}", e))?
            .and_then(|value| serde_json::from_str::<TableDef>(&value).ok()))
    }

    /// Rewrites a legacy table's rows to the typed encoding and returns the
    /// final batch carrying the catalog flip (plus any un-flushed migration
    /// writes). In explicit transactions all writes remain staged in the
    /// returned batch so `ROLLBACK` leaves storage untouched; in autocommit
    /// mode large tables flush bounded intermediate chunks first, so callers
    /// must finish all statement validation before invoking this helper.
    fn migration_batch(
        &self,
        table: &TableDef,
        seq: u64,
        reserved_statement_ops: usize,
    ) -> Result<(WriteBatch, u64), String> {
        // Use one read point for the catalog format and the rows. An
        // autocommit executor can otherwise observe a concurrent migration
        // between these two reads and decode typed rows with legacy rules.
        let persisted = self
            .effective_table(&table.name, seq)?
            .ok_or_else(|| format!("Table '{}' does not exist", table.name))?;
        #[cfg(test)]
        pause_after_migration_catalog_scan(&table.name);
        // Already migrated: nothing to rewrite. Refresh this executor's
        // cached copy so its own later reads decode rows as typed.
        if persisted.row_format == crate::catalog::RowFormat::Typed {
            self.catalog.insert_staged(persisted);
            return Ok((WriteBatch::new(), seq));
        }

        let prefix = table.row_prefix();
        if let (_, Some(end)) = OmniKV::prefix_range_exclusive(&prefix) {
            self.record_range_read(&prefix, &end);
        }
        let mut stored = self.collect_prefix(&prefix, seq)?;

        let overlay = self.pending_overlay();
        if let Some(ov) = &overlay {
            stored.retain(|(key, _)| !ov.contains_key(key.as_str()));
            for (key, value) in ov {
                let in_table = key.starts_with(prefix.as_str()) && key.len() > prefix.len();
                if let (true, Some(serialized)) = (in_table, value)
                    && serde_json::from_str::<Row>(serialized).is_ok()
                {
                    stored.push((key.clone(), serialized.clone()));
                }
            }
        }

        // Validate every legacy row, canonical PK uniqueness, and secondary
        // index value encoding before committing any bounded chunk, so an
        // invalid table is never partially mutated.
        let index_manager = self.catalog.index_manager();
        let index_catalog = self.dml_index_catalog(seq)?;
        let mut canonical_keys: HashMap<String, String> = HashMap::new();
        let mut unique_index_prefixes: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let mut planned_rows = Vec::with_capacity(stored.len());
        for (key, serialized) in &stored {
            let mut row =
                crate::plan_exec::PlanExecutor::deserialize_row(serialized, table.row_format)
                    .ok_or_else(|| {
                        format!(
                            "table '{}' holds a row that cannot be decoded; refusing to migrate it",
                            table.name
                        )
                    })?;
            let old_document = serde_json::to_value(&row)
                .map_err(|e| format!("Serialize old index document: {e}"))?;

            let stored_suffix = key
                .strip_prefix(prefix.as_str())
                .unwrap_or_default()
                .to_string();
            let canonical_suffix = crate::volcano::canonicalize_pk_key(table, &stored_suffix);
            if let Some(first) =
                canonical_keys.insert(canonical_suffix.clone(), stored_suffix.clone())
            {
                return Err(format!(
                    "primary key values '{first}' and '{stored_suffix}' in table '{}' both canonicalize to '{canonical_suffix}'",
                    table.name
                ));
            }
            if let Some(slot) = row.get_mut(&table.primary_key)
                && let Some(pk) = slot
            {
                *pk = crate::volcano::canonicalize_pk_key(table, pk);
            }

            let typed = serde_json::to_string(&row).map_err(|e| format!("{}", e))?;
            let canonical_key = format!("{prefix}{canonical_suffix}");
            let new_document = serde_json::to_value(&row)
                .map_err(|e| format!("Serialize new index document: {e}"))?;
            index_manager
                .validate_document_indexes_with_catalog_for_namespace(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &stored_suffix,
                    &old_document,
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
            let new_entries = index_manager
                .validate_document_indexes_with_catalog_for_namespace(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &canonical_suffix,
                    &new_document,
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
            for (idx_def, idx_key) in new_entries {
                if idx_def.unique {
                    let prefix_key = crate::secondary_index::IndexManager::canonical_unique_prefix(
                        &idx_def,
                        &idx_key,
                        &canonical_suffix,
                    );
                    if !unique_index_prefixes.insert(prefix_key) {
                        return Err(format!(
                            "Index maintenance failed: UNIQUE CONSTRAINT VIOLATION: index '{}' on {:?}",
                            idx_def.name,
                            idx_def
                                .fields
                                .iter()
                                .map(|(field, _)| field.as_str())
                                .collect::<Vec<_>>()
                        ));
                    }
                }
            }
            planned_rows.push((
                key.clone(),
                serialized.clone(),
                stored_suffix,
                canonical_suffix,
                canonical_key,
                typed,
                old_document,
                new_document,
            ));
        }

        let mut batch = WriteBatch::new();
        self.seed_pending_indexes(&mut batch)?;
        let active_stages = self.active_rename_stages(&table.name, seq)?;
        let index_count = index_catalog
            .indexes_for_namespace(&table.name, crate::secondary_index::IndexNamespace::Sql)
            .len();
        let per_row_budget = 2 + 2 * index_count + 2 * active_stages.len();
        let tail_reserve = reserved_statement_ops.saturating_add(1);
        // Only autocommit statements may flush intermediate chunks; explicit
        // transactions must stay staged so ROLLBACK leaves storage untouched.
        let can_chunk = self.pending_batch.borrow().is_none();
        let mut flushed_any = false;

        let chunk_limit = WriteBatch::MAX_OPS.saturating_sub(per_row_budget);
        for (
            key,
            serialized,
            stored_suffix,
            canonical_suffix,
            canonical_key,
            typed,
            old_document,
            new_document,
        ) in planned_rows
        {
            let needs_rekey = canonical_key != key;
            let needs_rewrite = typed != serialized;
            if !needs_rekey && !needs_rewrite && old_document == new_document {
                continue;
            }
            if can_chunk && !batch.is_empty() && batch.op_count() > chunk_limit {
                self.db
                    .commit_batch(&batch)
                    .map_err(|e| format!("{:?}", e))?;
                batch = WriteBatch::new();
                flushed_any = true;
            }
            if needs_rekey {
                batch.delete(&key).map_err(|e| format!("{:?}", e))?;
                batch
                    .set(&canonical_key, typed)
                    .map_err(|e| format!("{:?}", e))?;
                for stage_key in &active_stages {
                    let old_marker =
                        crate::schema::SchemaManager::rename_row_stage_key(stage_key, &key);
                    if let Some(val) =
                        self.find_row_stage_marker_with_batch(Some(&batch), &old_marker, seq)?
                    {
                        let new_marker = crate::schema::SchemaManager::rename_row_stage_key(
                            stage_key,
                            &canonical_key,
                        );
                        Self::stage_batch_delete(&mut batch, &old_marker)?;
                        Self::stage_batch_set(&mut batch, &new_marker, val)?;
                    }
                }
            } else if needs_rewrite {
                batch.set(&key, typed).map_err(|e| format!("{:?}", e))?;
            }
            let row_overlay = self.pending_overlay();
            let mut reads = self.pending_reads.borrow_mut();
            index_manager
                .replace_document_indexes_with_catalog_for_namespace_with_overlay(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &stored_suffix,
                    &old_document,
                    &canonical_suffix,
                    &new_document,
                    &mut batch,
                    reads.as_mut(),
                    row_overlay.as_ref(),
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
        }
        if can_chunk
            && !batch.is_empty()
            && batch.op_count().saturating_add(tail_reserve) > WriteBatch::MAX_OPS
        {
            self.db
                .commit_batch(&batch)
                .map_err(|e| format!("{:?}", e))?;
            batch = WriteBatch::new();
            flushed_any = true;
        }

        let mut updated = table.clone();
        updated.row_format = crate::catalog::RowFormat::Typed;
        let (cat_key, cat_value) = Catalog::staged_create_entry(&updated)?;
        batch
            .set(&cat_key, cat_value)
            .map_err(|e| format!("{:?}", e))?;
        let effective_seq = if flushed_any { self.db.get_seq() } else { seq };
        Ok((batch, effective_seq))
    }

    fn legacy_post_migration_unique_prefixes<'a>(
        &self,
        table: &TableDef,
        index_catalog: &crate::secondary_index::IndexCatalog,
        rows: impl IntoIterator<Item = &'a Row>,
    ) -> Result<std::collections::HashSet<String>, String> {
        let index_manager = self.catalog.index_manager();
        let mut prefixes = std::collections::HashSet::new();
        for row in rows {
            let Some(pk) = row.get(&table.primary_key).cloned().flatten() else {
                continue;
            };
            let canonical_pk = crate::volcano::canonicalize_pk_key(table, &pk);
            let mut migrated = row.clone();
            if let Some(slot) = migrated.get_mut(&table.primary_key) {
                *slot = Some(canonical_pk.clone());
            }
            let doc = serde_json::to_value(&migrated)
                .map_err(|e| format!("Serialize index document: {e}"))?;
            let entries = index_manager
                .validate_document_indexes_with_catalog_for_namespace(
                    index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &canonical_pk,
                    &doc,
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
            for (idx_def, idx_key) in entries {
                if idx_def.unique {
                    let prefix = crate::secondary_index::IndexManager::canonical_unique_prefix(
                        &idx_def,
                        &idx_key,
                        &canonical_pk,
                    );
                    prefixes.insert(prefix);
                }
            }
        }
        Ok(prefixes)
    }

    fn exec_insert(
        &self,
        table_name: &str,
        col_names: &[String],
        values: &[Vec<SqlValue>],
    ) -> Result<ExecResult, String> {
        let table_lock = self.table_lock(table_name)?;
        let _table_guard = table_lock
            .lock()
            .map_err(|_| "SQL table lock poisoned".to_string())?;
        self.record_catalog_read(table_name);
        let read_seq = self.refresh_statement_seq_after_migration_lock();
        let table = self.resolve_dml_table(table_name, read_seq)?;

        // Resolve and validate every column before touching storage: a
        // failed statement must not leave a migrated table behind.
        let columns = if col_names.is_empty() {
            table
                .column_names()
                .into_iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>()
        } else {
            let mut resolved = Vec::with_capacity(col_names.len());
            for c in col_names {
                resolved.push(resolve_column_name(&table, c)?.to_string());
            }
            resolved
        };
        for row_vals in values {
            if row_vals.len() != columns.len() {
                return Err(format!(
                    "Column count mismatch: expected {}, got {}",
                    columns.len(),
                    row_vals.len()
                ));
            }
        }

        // Check canonical primary keys before building the batch. Legacy tables
        // can hold non-canonical keys such as `'007'` for `7` and may also need
        // full-table rows for autocommit legacy migration preflight, so they scan
        // the table. Typed tables store every row under its canonical PK key, so
        // point lookups suffice and avoid taking a spurious full-table SSI range
        // lock on every INSERT.
        let mut existing_rows = Vec::new();
        let mut occupied_keys = std::collections::HashSet::new();
        // Older typed tables can contain multiple spellings for Boolean keys.
        let boolean_pk = table
            .columns
            .iter()
            .any(|c| c.name == table.primary_key && c.col_type == ColumnType::Boolean);
        if boolean_pk || table.row_format == crate::catalog::RowFormat::Legacy {
            existing_rows = self.load_table_rows_at(&table, read_seq)?;
            for row in &existing_rows {
                let Some(pk) = row.get(&table.primary_key).cloned().flatten() else {
                    return Err(format!(
                        "table '{}' contains a row without a primary key; refusing to insert",
                        table.name
                    ));
                };
                let canonical = crate::volcano::canonicalize_pk_key(&table, &pk);
                occupied_keys.insert(format!(
                    "{}{}",
                    table.row_prefix(),
                    if boolean_pk {
                        canonical_boolean(&canonical)
                    } else {
                        canonical
                    }
                ));
            }
        }

        let index_manager = self.catalog.index_manager();
        let index_catalog = self.dml_index_catalog(read_seq)?;
        let insert_reserved_ops = values.len().saturating_mul(
            1 + index_catalog
                .indexes_for_namespace(&table.name, crate::secondary_index::IndexNamespace::Sql)
                .len(),
        );

        // Validate every inserted row (PK presence, PK uniqueness, serialization,
        // and for autocommit legacy migrations, unique indexes and batch caps)
        // before migration_batch can flush bounded chunks to storage.
        let pk_is_float = table.columns.iter().any(|c| {
            c.name.eq_ignore_ascii_case(&table.primary_key)
                && matches!(c.col_type, crate::catalog::ColumnType::Float)
        });
        let mut planned_inserts = Vec::with_capacity(values.len());
        for row_vals in values {
            let mut row_map = Row::new();
            let mut pk_val = String::new();
            for (i, col) in columns.iter().enumerate() {
                let val = match &row_vals[i] {
                    SqlValue::Null => None,
                    v => {
                        let col_type = table
                            .columns
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(col))
                            .map(|c| &c.col_type);
                        Some(match col_type {
                            Some(ColumnType::Boolean) => canonical_boolean(&v.as_string()),
                            Some(t) => t.canonicalize(&v.as_string()),
                            None => v.as_string(),
                        })
                    }
                };
                if col.eq_ignore_ascii_case(&table.primary_key) {
                    pk_val = val.clone().unwrap_or_default();
                }
                row_map.insert(col.clone(), val);
            }

            if pk_val.is_empty() {
                return Err("Primary key value is required".into());
            }

            let canonical_pk = crate::volcano::canonicalize_pk_key(&table, &pk_val);
            let key = format!("{}{}", table.row_prefix(), canonical_pk);
            if table.row_format != crate::catalog::RowFormat::Legacy {
                let neg_zero_alias = (pk_is_float && canonical_pk == "0")
                    .then(|| format!("{}-0", table.row_prefix()));
                for probe_key in std::iter::once(&key).chain(neg_zero_alias.as_ref()) {
                    self.record_point_read(probe_key);
                    let exists = match self.pending_lookup_exists(probe_key) {
                        Some(present) => present,
                        None => self
                            .db
                            .find(probe_key, read_seq)
                            .map_err(|e| {
                                format!("storage lookup failed for table '{}': {e}", table.name)
                            })?
                            .is_some(),
                    };
                    if exists {
                        return Err(format!(
                            "duplicate key value violates primary key of table '{}'",
                            table.name
                        ));
                    }
                }
            }
            if !occupied_keys.insert(key.clone()) {
                return Err(format!(
                    "duplicate key value violates primary key of table '{}'",
                    table.name
                ));
            }
            let value = serde_json::to_string(&row_map).map_err(|e| format!("Serialize: {}", e))?;
            let document = serde_json::to_value(&row_map)
                .map_err(|e| format!("Serialize index document: {e}"))?;
            planned_inserts.push((key, canonical_pk, value, document));
        }

        if table.row_format == crate::catalog::RowFormat::Legacy
            && self.pending_batch.borrow().is_none()
        {
            // Check unique constraints against the post-migration view of all
            // existing rows (including unbuilt `!is_ready` unique indexes whose
            // entries don't exist in storage yet) before migration_batch can
            // commit any bounded chunk.
            let mut unique_prefixes = self.legacy_post_migration_unique_prefixes(
                &table,
                &index_catalog,
                existing_rows.iter(),
            )?;
            let mut dry_ops: usize = 1; // catalog format flip
            for (key, canonical_pk, value, document) in &planned_inserts {
                let mut probe = WriteBatch::new();
                probe
                    .set(key, value.clone())
                    .map_err(|e| format!("{:?}", e))?;
                let entries = index_manager
                    .validate_document_indexes_with_catalog_for_namespace(
                        &index_catalog,
                        &table.name,
                        crate::secondary_index::IndexNamespace::Sql,
                        canonical_pk,
                        document,
                    )
                    .map_err(|e| format!("Index maintenance failed: {e}"))?;
                for (idx_def, idx_key) in &entries {
                    if idx_def.unique {
                        let prefix = crate::secondary_index::IndexManager::canonical_unique_prefix(
                            idx_def,
                            idx_key,
                            canonical_pk,
                        );
                        if !unique_prefixes.insert(prefix) {
                            return Err(format!(
                                "Index maintenance failed: UNIQUE CONSTRAINT VIOLATION: index '{}' on {:?}",
                                idx_def.name,
                                idx_def
                                    .fields
                                    .iter()
                                    .map(|(field, _)| field.as_str())
                                    .collect::<Vec<_>>()
                            ));
                        }
                    }
                    probe
                        .set(idx_key, canonical_pk.clone())
                        .map_err(|e| format!("{:?}", e))?;
                }
                dry_ops = dry_ops.saturating_add(1).saturating_add(entries.len());
            }
            if dry_ops > WriteBatch::MAX_OPS {
                return Err(format!(
                    "{:?}",
                    crate::OmniError::BatchTooLarge(WriteBatch::MAX_OPS)
                ));
            }
        }

        // The migration and the inserts commit together in the final batch, so
        // a ROLLBACK (or an error above) leaves the table untouched.
        let mut batch = if table.row_format == crate::catalog::RowFormat::Legacy {
            self.migration_batch(&table, read_seq, insert_reserved_ops)?
                .0
        } else {
            WriteBatch::new()
        };
        let mut count = 0;
        self.seed_pending_indexes(&mut batch)?;

        let row_overlay = self.pending_overlay();
        for (key, canonical_pk, value, document) in planned_inserts {
            batch.set(&key, value).map_err(|e| format!("{:?}", e))?;
            let mut reads = self.pending_reads.borrow_mut();
            index_manager
                .index_document_with_catalog_for_namespace_with_overlay(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &canonical_pk,
                    &document,
                    &mut batch,
                    reads.as_mut(),
                    row_overlay.as_ref(),
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
            count += 1;
        }

        self.stage_or_commit(batch)?;
        if table.row_format == crate::catalog::RowFormat::Legacy {
            let mut migrated = table.clone();
            migrated.row_format = crate::catalog::RowFormat::Typed;
            self.catalog.insert_staged(migrated);
        }
        Ok(ExecResult::Modified {
            count,
            command: format!("INSERT 0 {}", count),
        })
    }

    fn collect_prefix(&self, prefix: &str, seq: u64) -> Result<Vec<(String, String)>, String> {
        let mut cursor = self
            .db
            .prefix_cursor(prefix, seq)
            .map_err(|e| e.to_string())?;
        let mut rows = Vec::new();
        while let Some((key, value)) = cursor.try_next(&self.db).map_err(|e| e.to_string())? {
            crate::volcano::check_query_deadline()?;
            crate::volcano::charge_work(64 + key.len() + value.len())?;
            rows.push((key, value));
        }
        Ok(rows)
    }

    fn load_table_rows(&self, table: &TableDef) -> Result<Vec<Row>, String> {
        self.load_table_rows_at(table, self.statement_read_seq())
    }

    fn load_table_rows_at(&self, table: &TableDef, seq: u64) -> Result<Vec<Row>, String> {
        self.load_table_rows_with_keys_at(table, seq)
            .map(|rows| rows.into_iter().map(|(_, row)| row).collect())
    }

    fn load_table_rows_with_keys_at(
        &self,
        table: &TableDef,
        seq: u64,
    ) -> Result<Vec<(String, Row)>, String> {
        let prefix = table.row_prefix();
        // Every read of a table's rows is a range read of its prefix —
        // recorded for SSI so a concurrent write inside the prefix
        // aborts this transaction's COMMIT (phantom/write-skew
        // protection). Autocommit executors collect nothing (their
        // collector is None — nothing to abort).
        if let (_, Some(end)) = OmniKV::prefix_range_exclusive(&prefix) {
            self.record_range_read(&prefix, &end);
        }
        let mut results = self
            .collect_prefix(&prefix, seq)
            .map_err(|error| format!("storage scan failed for table '{}': {error}", table.name))?;

        // Read-your-own-writes: staged rows replace their stored copies,
        // staged deletes hide stored rows. Only this table's key range is
        // overlaid — the pending batch may span tables.
        if let Some(overlay) = self.pending_overlay() {
            results.retain(|(key, _)| !overlay.contains_key(key.as_str()));
            for (key, value) in &overlay {
                let in_table = key.starts_with(prefix.as_str()) && key.len() > prefix.len();
                if let (true, Some(serialized)) = (in_table, value) {
                    results.push((key.clone(), serialized.clone()));
                }
            }
        }

        results
            .into_iter()
            .map(|(key, value)| {
                let suffix = key
                    .strip_prefix(prefix.as_str())
                    .unwrap_or_default()
                    .to_string();
                let row = crate::plan_exec::PlanExecutor::deserialize_row_checked(
                    &value,
                    table.row_format,
                )
                .map_err(|error| {
                    format!(
                        "table '{}' holds a row that cannot be decoded: {error}",
                        table.name
                    )
                })?;
                crate::volcano::retain_row(&row)?;
                Ok((suffix, row))
            })
            .collect()
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The SELECT executor mirrors SQL clauses explicitly; refactoring into an execution context is planned separately to avoid query semantics churn."
    )]
    fn exec_select(
        &self,
        columns: &[SelectColumn],
        from: &FromClause,
        where_clause: Option<&WhereExpr>,
        group_by: &[String],
        having: Option<&WhereExpr>,
        order_by: &[OrderByItem],
        limit: Option<usize>,
        offset: Option<usize>,
        mut profile: Option<&mut crate::volcano::QueryProfile>,
    ) -> Result<ExecResult, String> {
        let tables = self.refresh_from_tables(from, self.statement_read_seq())?;

        // ═══ Pre-process: resolve subqueries in WHERE clause ═══
        let resolved_where = if let Some(expr) = where_clause {
            Some(self.resolve_subqueries(expr)?)
        } else {
            None
        };
        let where_clause = resolved_where.as_ref();

        // ═══ Production path: Optimizer → Volcano iterators ╀══
        let has_window = columns
            .iter()
            .any(|c| matches!(c.unwrap_alias(), SelectColumn::WindowFunc { .. }));

        // Every table referenced by the statement must resolve before the
        // plan is built: the optimizer estimates rows for unknown tables
        // with a default, so a missing table only surfaces as a panic deep
        // inside plan compilation. Fail here with the catalog's error
        // instead — including tables that were dropped (and not re-created)
        // earlier in this transaction.
        self.validate_from_tables(from)?;
        let per_table_for_alias = self.columns_per_table(from)?;
        // An explicitly grouped primary key determines its entire row.
        // Include those columns in the physical grouping so they are also
        // available to projection, HAVING and sorting.
        let mut expanded_group = group_by.to_vec();
        if !group_by.is_empty()
            && let FromClause::Table(name) = from
            && let Some(table) = self.catalog.get_table(name)
            && table.columns.iter().any(|c| {
                c.primary_key && group_by.iter().any(|g| same_column_reference(g, &c.name))
            })
        {
            for col in &table.columns {
                if !group_by.iter().any(|g| same_column_reference(g, &col.name)) {
                    expanded_group.push(col.name.clone());
                }
            }
        }
        let group_by = expanded_group.as_slice();

        // Resolve output column labels/aliases in ORDER BY (e.g.
        // `SELECT name, COUNT(*) AS cnt FROM users GROUP BY name ORDER BY cnt DESC`)
        // case-insensitively to their underlying expression keys before validation
        // and planning, rejecting genuinely ambiguous labels like
        // `SELECT a, b AS a ORDER BY a` while treating `SELECT id, t.id FROM t ORDER BY id`
        // as a single underlying column (matching PostgreSQL).
        let canonical_col_identity = |col_ref: &str| -> String {
            if let Some((qual, col_name)) = crate::sql::split_unquoted_dot(col_ref) {
                let canonical_col = per_table_for_alias
                    .iter()
                    .find(|(t, _)| t.eq_ignore_ascii_case(qual))
                    .and_then(|(_, cols)| {
                        cols.iter()
                            .find(|c| c.eq_ignore_ascii_case(col_name))
                            .map(String::as_str)
                    })
                    .unwrap_or(col_name);
                format!(
                    "col:{}.{}",
                    qual.to_ascii_lowercase(),
                    canonical_col.to_ascii_lowercase()
                )
            } else {
                let owners: Vec<(&str, &str)> = per_table_for_alias
                    .iter()
                    .filter_map(|(t, cols)| {
                        cols.iter()
                            .find(|c| c.eq_ignore_ascii_case(col_ref))
                            .map(|c| (t.as_str(), c.as_str()))
                    })
                    .collect();
                if owners.len() == 1 {
                    format!(
                        "col:{}.{}",
                        owners[0].0.to_ascii_lowercase(),
                        owners[0].1.to_ascii_lowercase()
                    )
                } else {
                    format!("col:*.{}", col_ref.to_ascii_lowercase())
                }
            }
        };
        let mut resolved_order_by = Vec::with_capacity(order_by.len());
        for item in order_by {
            let mapped = if crate::sql::split_unquoted_dot(&item.column).is_some() {
                None
            } else {
                let mut matched_identities: Vec<(String, String)> = Vec::new();
                for (col_idx, col) in columns.iter().enumerate() {
                    if matches!(col.unwrap_alias(), SelectColumn::Star) {
                        for (table, cols) in &per_table_for_alias {
                            for c in cols {
                                if c.eq_ignore_ascii_case(&item.column) {
                                    let qual = format!("{table}.{c}");
                                    let identity = canonical_col_identity(&qual);
                                    let expr_key = if per_table_for_alias.len() > 1 {
                                        qual
                                    } else {
                                        c.clone()
                                    };
                                    if !matched_identities.iter().any(|(id, _)| id == &identity) {
                                        matched_identities.push((identity, expr_key));
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    let output_label = col.alias().or_else(|| match col.unwrap_alias() {
                        SelectColumn::Named(n) => Some(n.as_str()),
                        SelectColumn::Qualified(_, n) => Some(n.as_str()),
                        SelectColumn::WindowFunc { func, .. } => Some(window_default_label(func)),
                        _ => None,
                    });
                    if output_label.is_some_and(|lbl| lbl.eq_ignore_ascii_case(&item.column)) {
                        let pair = match col.unwrap_alias() {
                            SelectColumn::Named(n) => Some((canonical_col_identity(n), n.clone())),
                            SelectColumn::Qualified(t, n) => {
                                let qual = format!("{t}.{n}");
                                Some((canonical_col_identity(&qual), qual))
                            }
                            SelectColumn::Aggregate(func, target) => {
                                let key =
                                    format!("{}({target})", format!("{func:?}").to_lowercase());
                                let canonical_target = if target == "*" {
                                    "*".to_string()
                                } else {
                                    canonical_col_identity(target)
                                };
                                Some((
                                    format!(
                                        "agg:{}({canonical_target})",
                                        format!("{func:?}").to_lowercase()
                                    ),
                                    key,
                                ))
                            }
                            SelectColumn::WindowFunc {
                                func,
                                order_by: ob,
                                desc,
                            } => Some((
                                format!("win:{func:?}:{}:{desc}", canonical_col_identity(ob)),
                                window_internal_key(col_idx),
                            )),
                            SelectColumn::Star | SelectColumn::Aliased(..) => None,
                        };
                        if let Some((identity, expr_key)) = pair
                            && !matched_identities.iter().any(|(id, _)| id == &identity)
                        {
                            matched_identities.push((identity, expr_key));
                        }
                    }
                }
                if matched_identities.len() > 1 {
                    return Err(format!("ORDER BY \"{}\" is ambiguous", item.column));
                }
                matched_identities.into_iter().next().map(|(_, key)| key)
            };
            resolved_order_by.push(OrderByItem {
                column: mapped.unwrap_or_else(|| item.column.clone()),
                desc: item.desc,
            });
        }
        let order_by = resolved_order_by.as_slice();

        let has_aggregation = !group_by.is_empty()
            || columns
                .iter()
                .any(|column| matches!(column.unwrap_alias(), SelectColumn::Aggregate(..)))
            || having.is_some()
            || order_by
                .iter()
                .any(|item| parse_aggregate_reference(&item.column).is_some());

        self.validate_where_columns(from, where_clause)?;
        self.validate_output_columns(from, columns, order_by, group_by, has_aggregation)?;
        self.validate_having_columns(from, group_by, having)?;
        let resolved_having = match having {
            Some(expr) => Some(self.resolve_subqueries(expr)?),
            None => None,
        };
        let having = resolved_having.as_ref();

        // When OFFSET is present, fetch limit+offset rows from the pipeline,
        // then skip offset rows in post-processing.
        let effective_limit = match (limit, offset) {
            (Some(0), _) => Some(0),
            (Some(l), Some(o)) => Some(l.saturating_add(o)),
            _ => limit,
        };

        // The physical plan normally applies ORDER BY/LIMIT before its final
        // projection. Window functions must see the complete filtered input,
        // and HAVING must run before either ORDER BY or LIMIT. Aggregate rows
        // also need to retain group/order/HAVING expressions that are not part
        // of the visible SELECT list. Keep those values in the internal
        // projection and defer the relevant post-processing until below.
        let mut plan_columns = columns.to_vec();
        if has_window || has_aggregation {
            for item in order_by {
                append_plan_column(&mut plan_columns, &item.column);
            }
        }
        if has_aggregation {
            for group in group_by {
                append_plan_column(&mut plan_columns, group);
            }
            for col in columns {
                if let SelectColumn::WindowFunc { order_by: ob, .. } = col.unwrap_alias() {
                    append_plan_column(&mut plan_columns, ob);
                }
            }
            if columns
                .iter()
                .any(|c| matches!(c.unwrap_alias(), SelectColumn::Star))
            {
                for (table, cols) in &per_table_for_alias {
                    for col in cols {
                        append_plan_column(&mut plan_columns, &format!("{table}.{col}"));
                    }
                }
            }
            if let Some(having_expr) = having {
                append_having_plan_columns(&mut plan_columns, having_expr);
            }
        }

        let stmt = SqlStatement::Select {
            columns: plan_columns,
            from: from.clone(),
            where_clause: where_clause.cloned(),
            group_by: group_by.to_vec(),
            having: having.cloned(),
            order_by: if having.is_some() {
                Vec::new()
            } else {
                order_by.to_vec()
            },
            limit: if has_window || having.is_some() {
                None
            } else {
                effective_limit
            },
            offset: None, // offset handled in post-processing below
        };

        let mut index_catalog = self
            .catalog
            .index_manager()
            .catalog_snapshot_at(self.statement_read_seq())
            .map_err(|error| format!("index catalog read failed: {error}"))?;
        self.with_pending_overlay(|ov| {
            if let Some(overlay) = ov {
                index_catalog.apply_overlay(overlay);
            }
        });
        let optimizer = crate::optimizer::gather_table_stats_at(
            tables,
            Some(&index_catalog),
            &self.db,
            self.statement_read_seq(),
            effective_limit.unwrap_or(128).clamp(1, 128),
            Some(&stmt),
            self.statement_snapshot
                .borrow()
                .as_ref()
                .map(|_| &self.scan_samples),
        )?;

        match optimizer.optimize(&stmt) {
            Ok(plan) => {
                use crate::volcano::RowIterator;
                // Every scan in one SQL statement uses the same read point.
                // Explicit transactions use their fixed snapshot; autocommit
                // statements use the sequence captured by `execute`. The
                // empty overlay is harmless and lets the same scan context
                // serve both modes.
                let scan_ctx = crate::volcano::ScanContext {
                    scan_seq: self.statement_read_seq(),
                    overlay: self.pending_overlay().unwrap_or_default(),
                    reads: self.pending_reads.borrow().as_ref().map(|_| {
                        std::sync::Arc::new(std::sync::Mutex::new(
                            crate::volcano::ReadCollector::default(),
                        ))
                    }),
                };
                let iter_reads = scan_ctx.reads.clone();
                let mut iter = crate::volcano::compile_node(
                    &plan,
                    &self.db,
                    &self.catalog,
                    Some(&scan_ctx),
                    &mut profile,
                )?;

                iter.check_error()?;
                let mut rows: Vec<Row> = Vec::new();
                let mut buffered_bytes = 0usize;
                while let Some(row) = iter.try_next_row()? {
                    if let Some((r, b)) = self.result_budget.get() {
                        buffered_bytes = buffered_bytes.saturating_add(
                            24 + row
                                .values()
                                .map(|v| 24 + v.as_ref().map_or(0, String::len))
                                .sum::<usize>(),
                        );
                        if rows.len() >= r || buffered_bytes > b {
                            return Err("query exceeds PgWire result budget".into());
                        }
                    }
                    if rows.len().trailing_zeros() >= 6 {
                        crate::volcano::check_query_deadline()?;
                    }
                    crate::volcano::retain_row(&row)?;
                    rows.push(row);
                }

                // The plan's scans recorded their read dependencies into
                // the shared collector; fold them into the executor's
                // pending reads so the wire core drains one set.
                if let Some(reads) = iter_reads
                    && let Ok(collected) = reads.lock()
                {
                    let mut slot = self.pending_reads.borrow_mut();
                    if let Some(collector) = slot.as_mut() {
                        collector.keys.extend(collected.keys.iter().cloned());
                        collector.ranges.extend(collected.ranges.iter().cloned());
                    }
                }

                let plan_types = plan.output_types(&self.catalog);

                // HAVING is evaluated against the materialized aggregate rows
                // before the outer ORDER BY/LIMIT. Aggregate and group
                // expressions are retained in `plan_columns` above for this
                // purpose, including expressions absent from SELECT.
                if let Some(having_expr) = having {
                    let mut kept = Vec::with_capacity(rows.len());
                    for row in rows {
                        crate::volcano::check_query_deadline()?;
                        if crate::volcano::try_eval_where_typed(&row, having_expr, &plan_types)? {
                            kept.push(row);
                        }
                    }
                    rows = kept;
                }

                if has_window {
                    self.apply_window_functions(&mut rows, columns, from)?;
                    // Window evaluation temporarily orders the input by each
                    // window's own key. SQL's outer ORDER BY is a separate
                    // clause and must be restored after all window values
                    // have been computed, before projection/limit are applied.
                    // Ensure window rank columns always sort numerically even if
                    // a base table happens to have a TEXT column with the same name.
                    let mut sort_types = plan_types.clone();
                    for (col_idx, col) in columns.iter().enumerate() {
                        if matches!(col.unwrap_alias(), SelectColumn::WindowFunc { .. }) {
                            sort_types.insert(
                                window_internal_key(col_idx),
                                crate::catalog::ColumnType::Integer,
                            );
                        }
                    }
                    crate::volcano::sort_rows(&mut rows, order_by, &sort_types);
                } else if having.is_some() {
                    crate::volcano::sort_rows(&mut rows, order_by, &plan_types);
                }

                let (col_names, mut result_rows) = self.project(&rows, columns, from)?;

                // OFFSET: skip first N rows, then re-apply original LIMIT
                if let Some(off) = offset {
                    if off < result_rows.len() {
                        result_rows = result_rows.into_iter().skip(off).collect();
                    } else {
                        result_rows.clear();
                    }
                }
                // Re-apply original limit (optimizer got limit+offset)
                if let Some(lim) = limit {
                    result_rows.truncate(lim);
                }

                Ok(ExecResult::Rows {
                    columns: col_names,
                    rows: result_rows,
                })
            }
            Err(e) if self.result_budget.get().is_some() => Err(e),
            Err(_) => {
                self.exec_select_legacy(columns, from, where_clause, group_by, order_by, limit)
            }
        }
    }

    /// Resolve InSubquery expressions by executing the inner SELECT
    /// and converting to a plain IN(values) expression.
    fn resolve_subqueries(&self, expr: &WhereExpr) -> Result<WhereExpr, String> {
        match expr {
            WhereExpr::InSubquery(col, sub_stmt) => match self.execute(sub_stmt)? {
                ExecResult::Rows { columns, rows } => {
                    if columns.len() != 1 {
                        return Err("subquery must return only one column".into());
                    }
                    let values: Vec<SqlValue> = rows
                        .into_iter()
                        .filter_map(|row| row.into_iter().next())
                        .map(|cell| match cell {
                            None => SqlValue::Null,
                            // Preserve exact cell text (e.g. '001') for TEXT columns;
                            // numeric columns compare by declared numeric affinity via
                            // `cmp_by_affinity` (`smart_cmp`).
                            Some(v) => SqlValue::Text(v),
                        })
                        .collect();
                    Ok(WhereExpr::In(col.clone(), values))
                }
                _ => Ok(WhereExpr::In(col.clone(), vec![])),
            },
            WhereExpr::And(left, right) => {
                let l = self.resolve_subqueries(left)?;
                let r = self.resolve_subqueries(right)?;
                Ok(WhereExpr::And(Box::new(l), Box::new(r)))
            }
            WhereExpr::Or(left, right) => {
                let l = self.resolve_subqueries(left)?;
                let r = self.resolve_subqueries(right)?;
                Ok(WhereExpr::Or(Box::new(l), Box::new(r)))
            }
            WhereExpr::Not(inner) => {
                let resolved = self.resolve_subqueries(inner)?;
                Ok(WhereExpr::Not(Box::new(resolved)))
            }
            // All other variants pass through unchanged
            other => Ok(other.clone()),
        }
    }

    /// Window function post-processing (ROW_NUMBER, RANK, DENSE_RANK).
    fn apply_window_functions(
        &self,
        rows: &mut [Row],
        columns: &[SelectColumn],
        from: &FromClause,
    ) -> Result<(), String> {
        let count = columns
            .iter()
            .filter(|col| matches!(col.unwrap_alias(), SelectColumn::WindowFunc { .. }))
            .count();
        if let Some((_, bytes)) = self.result_budget.get()
            && rows.len().saturating_mul(count).saturating_mul(24) > bytes
        {
            return Err("windows exceed PgWire result budget".into());
        }
        let col_types = self.column_types_for_from(from);

        // Each window expression has its own ordering. Sort immediately
        // before evaluating that expression, rather than sorting once and
        // applying every function to the first window's order. The final
        // query ORDER BY is restored by exec_select after this pass.
        for (col_idx, col) in columns.iter().enumerate() {
            if let SelectColumn::WindowFunc {
                func,
                order_by: ob,
                desc,
            } = col.unwrap_alias()
            {
                crate::volcano::check_query_deadline()?;
                let win_key = window_internal_key(col_idx);
                crate::volcano::sort_rows(
                    rows,
                    std::slice::from_ref(&OrderByItem {
                        column: ob.clone(),
                        desc: *desc,
                    }),
                    &col_types,
                );
                let peer_col_type = crate::volcano::type_lookup(&col_types, ob).cloned();
                let mut prev_val: Option<String> = None;
                // The first row always starts a new peer group, even when its
                // value is NULL: `None != None` would otherwise call it a tie
                // with the nonexistent previous row and rank it zero.
                let mut have_prev = false;
                let mut rank = 0usize;
                let mut dense_rank = 0usize;
                for (i, row) in rows.iter_mut().enumerate() {
                    let cur_val = crate::volcano::row_lookup(row, ob).map(str::to_string);
                    let same_peer = have_prev
                        && match (prev_val.as_deref(), cur_val.as_deref()) {
                            (None, None) => true,
                            (Some(a), Some(b)) => {
                                crate::volcano::cmp_by_type(a, b, peer_col_type.as_ref())
                                    == std::cmp::Ordering::Equal
                            }
                            (None, Some(_)) | (Some(_), None) => false,
                        };
                    let new_peer = !same_peer;
                    match func {
                        WindowFuncType::RowNumber => {
                            row.insert(win_key.clone(), Some((i + 1).to_string()));
                        }
                        WindowFuncType::Rank => {
                            if new_peer {
                                rank = i + 1;
                            }
                            row.insert(win_key.clone(), Some(rank.to_string()));
                        }
                        WindowFuncType::DenseRank => {
                            if new_peer {
                                dense_rank += 1;
                            }
                            row.insert(win_key.clone(), Some(dense_rank.to_string()));
                        }
                    }
                    prev_val = cur_val;
                    have_prev = true;
                }
            }
        }
        Ok(())
    }

    /// Build the declared type map used by filtering and sorting for every
    /// table referenced by a statement. Bare names resolve to the leftmost
    /// table, while qualified names retain their table prefix.
    fn column_types_for_from(&self, from: &FromClause) -> crate::volcano::ColumnTypeMap {
        let tables: Vec<String> = match from {
            FromClause::Table(table) => vec![table.clone()],
            FromClause::Join { left, right, .. } => vec![left.clone(), right.clone()],
        };
        let mut col_types = crate::volcano::ColumnTypeMap::new();
        for table_name in tables {
            if let Some(table) = self.catalog.get_table(&table_name) {
                for column in &table.columns {
                    col_types
                        .entry(column.name.clone())
                        .or_insert(column.col_type.clone());
                    col_types.insert(
                        format!("{table_name}.{}", column.name),
                        column.col_type.clone(),
                    );
                }
            }
        }
        col_types
    }

    /// Refreshes every table definition used by this statement from the same
    /// MVCC point as its row scans. A long-lived executor's cached catalog is
    /// intentionally not authoritative for autocommit SQL.
    fn refresh_from_tables(&self, from: &FromClause, seq: u64) -> Result<Vec<TableDef>, String> {
        let tables: Vec<&str> = match from {
            FromClause::Table(table) => vec![table],
            FromClause::Join { left, right, .. } => vec![left, right],
        };
        let mut definitions = Vec::with_capacity(tables.len());
        for table_name in tables {
            self.record_catalog_read(table_name);
            let table = self
                .effective_table(table_name, seq)?
                .ok_or_else(|| format!("Table '{}' does not exist", table_name))?;
            self.catalog.insert_staged(table.clone());
            definitions.push(table);
        }
        Ok(definitions)
    }

    /// Fallback execution path for queries the optimizer cannot handle.
    /// Fails with the catalog's error when any table in the FROM clause
    /// (or a join's side) is unknown to this statement's catalog view.
    /// The optimizer would happily plan scans over unknown tables and the
    /// panic would surface far from the cause.
    fn validate_from_tables(&self, from: &FromClause) -> Result<(), String> {
        match from {
            FromClause::Table(name) => {
                if self.catalog.get_table(name).is_none() {
                    return Err(format!("Table '{}' does not exist", name));
                }
                self.record_catalog_read(name);
                Ok(())
            }
            FromClause::Join {
                left,
                right,
                on_left,
                on_right,
                ..
            } => {
                for side in [left, right] {
                    if self.catalog.get_table(side).is_none() {
                        return Err(format!("Table '{}' does not exist", side));
                    }
                    self.record_catalog_read(side);
                }
                // An unknown ON column would otherwise read as a missing key
                // and yield an empty or wrongly-bound outer join.
                for (table, col) in [(left, on_left), (right, on_right)] {
                    let table_def = self
                        .catalog
                        .get_table(table)
                        .ok_or_else(|| format!("Table '{table}' does not exist"))?;
                    let bare = crate::sql::bare_column_name(col);
                    if let Some((qual, _)) = crate::sql::split_unquoted_dot(col)
                        && !qual.eq_ignore_ascii_case(table)
                    {
                        return Err(format!(
                            "table \"{qual}\" is not in the FROM clause of this statement"
                        ));
                    }
                    if !table_def.column_names().contains(&bare) {
                        return Err(format!("column \"{col}\" does not exist"));
                    }
                }
                Ok(())
            }
        }
    }

    fn validate_where_columns_of(
        &self,
        table_name: &str,
        where_clause: Option<&WhereExpr>,
    ) -> Result<(), String> {
        let table = self
            .catalog
            .get_table(table_name)
            .ok_or_else(|| format!("Table '{}' does not exist", table_name))?;
        let cols: Vec<String> = table
            .column_names()
            .into_iter()
            .map(str::to_string)
            .collect();
        for col in extract_where_columns(where_clause) {
            // A qualified name must name THIS table.
            if let Some((qual, bare)) = crate::sql::split_unquoted_dot(&col) {
                if !qual.eq_ignore_ascii_case(table_name) {
                    return Err(format!(
                        "table \"{qual}\" is not in the FROM clause of this statement"
                    ));
                }
                if !cols.iter().any(|c| c == bare) {
                    return Err(format!("column \"{col}\" does not exist"));
                }
            } else if !cols.iter().any(|c| c == &col) {
                return Err(format!("column \"{col}\" does not exist"));
            }
        }
        validate_like_patterns(where_clause)?;
        Ok(())
    }

    /// A WHERE clause naming a column the table does not have must be an
    /// error, not an empty result: comparing a missing key yields "" and
    /// silently matches nothing, which looks like a legitimate answer.
    fn validate_where_columns(
        &self,
        from: &FromClause,
        where_clause: Option<&WhereExpr>,
    ) -> Result<(), String> {
        let per_table = self.columns_per_table(from)?;
        for col in extract_where_columns(where_clause) {
            self.check_column_reference(&per_table, &col)?;
        }
        validate_like_patterns(where_clause)?;
        Ok(())
    }

    /// Validate HAVING references against the grouped result, not just the
    /// base table. A grouped query may use a GROUP BY key or an aggregate
    /// expression, but an unknown/non-grouped base column must fail rather
    /// than silently evaluating against a missing aggregate-row key.
    fn validate_having_columns(
        &self,
        from: &FromClause,
        group_by: &[String],
        having: Option<&WhereExpr>,
    ) -> Result<(), String> {
        let Some(having) = having else {
            return Ok(());
        };
        validate_like_patterns(Some(having))?;
        let per_table = self.columns_per_table(from)?;
        self.validate_having_expr(&per_table, group_by, having)
    }

    fn validate_having_expr(
        &self,
        per_table: &[(String, Vec<String>)],
        group_by: &[String],
        expr: &WhereExpr,
    ) -> Result<(), String> {
        match expr {
            WhereExpr::Comparison { column, .. }
            | WhereExpr::IsNull(column)
            | WhereExpr::IsNotNull(column)
            | WhereExpr::In(column, _)
            | WhereExpr::InSubquery(column, _) => {
                if let Some((_, target)) = parse_aggregate_reference(column) {
                    if target != "*" {
                        self.check_column_reference(per_table, &target)?;
                    }
                    return Ok(());
                }

                self.check_column_reference(per_table, column)?;
                if !group_by
                    .iter()
                    .any(|group| same_column_reference(group, column))
                {
                    return Err(format!(
                        "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
                    ));
                }
                Ok(())
            }
            WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
                self.validate_having_expr(per_table, group_by, left)?;
                self.validate_having_expr(per_table, group_by, right)
            }
            WhereExpr::Not(inner) => self.validate_having_expr(per_table, group_by, inner),
        }
    }

    /// Reject an unqualified column that exists on both sides of a join.
    ///
    /// A bare name binds to whichever side hashed as the build table, so the
    /// same query can read a different column when the planner swaps the join
    /// order. Standard SQL calls this ambiguous; the error names both tables.
    fn check_column_reference(
        &self,
        per_table: &[(String, Vec<String>)],
        col: &str,
    ) -> Result<(), String> {
        let Some((qual, bare)) = crate::sql::split_unquoted_dot(col) else {
            let owners: Vec<&str> = per_table
                .iter()
                .filter(|(_, cols)| cols.iter().any(|c| c == col))
                .map(|(t, _)| t.as_str())
                .collect();
            if owners.len() > 1 {
                return Err(format!(
                    "column \"{}\" is ambiguous — it exists in tables {} and {}; qualify it as \"{}.{}\" or \"{}.{}\"",
                    col, owners[0], owners[1], owners[0], col, owners[1], col
                ));
            }
            if owners.is_empty() {
                return Err(format!("column \"{col}\" does not exist"));
            }
            return Ok(());
        };
        match per_table.iter().find(|(t, _)| t.eq_ignore_ascii_case(qual)) {
            Some((_, cols)) => {
                if !cols.iter().any(|c| c == bare) {
                    return Err(format!("column \"{col}\" does not exist"));
                }
                Ok(())
            }
            None => Err(format!(
                "table \"{qual}\" is not in the FROM clause of this statement"
            )),
        }
    }

    /// Column lists per table in FROM order.
    fn columns_per_table(&self, from: &FromClause) -> Result<Vec<(String, Vec<String>)>, String> {
        let tables = match from {
            FromClause::Table(t) => vec![t.clone()],
            FromClause::Join { left, right, .. } => vec![left.clone(), right.clone()],
        };
        let mut per_table = Vec::with_capacity(tables.len());
        for t in &tables {
            let table = self
                .catalog
                .get_table(t)
                .ok_or_else(|| format!("Table '{t}' does not exist"))?;
            let names: Vec<String> = table
                .column_names()
                .into_iter()
                .map(str::to_string)
                .collect();
            per_table.push((t.clone(), names));
        }
        Ok(per_table)
    }

    /// Validate the columns named by the SELECT list, ORDER BY and GROUP BY.
    fn validate_output_columns(
        &self,
        from: &FromClause,
        columns: &[SelectColumn],
        order_by: &[OrderByItem],
        group_by: &[String],
        has_aggregation: bool,
    ) -> Result<(), String> {
        let per_table = self.columns_per_table(from)?;
        let has_window = columns
            .iter()
            .any(|c| matches!(c.unwrap_alias(), SelectColumn::WindowFunc { .. }));
        // Pass 1: resolve every column reference (existence + ambiguity) before
        // checking grouping semantics, matching PostgreSQL's analyzer order.
        for col in columns {
            match col.unwrap_alias() {
                SelectColumn::Named(n) => self.check_column_reference(&per_table, n)?,
                SelectColumn::Qualified(t, n) => {
                    self.check_column_reference(&per_table, &format!("{t}.{n}"))?
                }
                SelectColumn::Aggregate(_, target) => {
                    // COUNT(*) tallies rows and names no column.
                    if target != "*" {
                        self.check_column_reference(&per_table, target)?
                    }
                }
                SelectColumn::WindowFunc { order_by: ob, .. } => {
                    self.check_column_reference(&per_table, ob)?
                }
                SelectColumn::Star => {}
                SelectColumn::Aliased(..) => unreachable!("unwrap_alias removes alias layers"),
            }
        }
        for item in order_by {
            if let Some((_, target)) = parse_aggregate_reference(&item.column) {
                if target != "*" {
                    self.check_column_reference(&per_table, &target)?;
                }
            } else if has_window && is_window_internal_key(&item.column) {
                // ORDER BY a resolved selected window expression is evaluated
                // after window computation.
            } else {
                self.check_column_reference(&per_table, &item.column)?;
            }
        }
        for g in group_by {
            self.check_column_reference(&per_table, g)?;
        }

        // Pass 2: enforce SQL grouping rules once every column name is valid.
        if has_aggregation {
            for col in columns {
                match col.unwrap_alias() {
                    SelectColumn::Named(n)
                        if !group_by.iter().any(|g| same_column_reference(g, n)) =>
                    {
                        return Err(format!(
                            "column \"{n}\" must appear in the GROUP BY clause or be used in an aggregate function"
                        ));
                    }
                    SelectColumn::Qualified(t, n) => {
                        let qual = format!("{t}.{n}");
                        if !group_by.iter().any(|g| same_column_reference(g, &qual)) {
                            return Err(format!(
                                "column \"{qual}\" must appear in the GROUP BY clause or be used in an aggregate function"
                            ));
                        }
                    }
                    SelectColumn::WindowFunc { order_by: ob, .. }
                        if !group_by.iter().any(|g| same_column_reference(g, ob)) =>
                    {
                        return Err(format!(
                            "column \"{ob}\" must appear in the GROUP BY clause or be used in an aggregate function"
                        ));
                    }
                    SelectColumn::Star => {
                        for (table_name, table_cols) in &per_table {
                            for col_name in table_cols {
                                let qual = format!("{table_name}.{col_name}");
                                if !group_by.iter().any(|g| same_column_reference(g, &qual)) {
                                    let display = if per_table.len() > 1 {
                                        qual.as_str()
                                    } else {
                                        col_name.as_str()
                                    };
                                    return Err(format!(
                                        "column \"{display}\" must appear in the GROUP BY clause or be used in an aggregate function"
                                    ));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            for item in order_by {
                if parse_aggregate_reference(&item.column).is_none()
                    && !(has_window && is_window_internal_key(&item.column))
                    && !group_by
                        .iter()
                        .any(|g| same_column_reference(g, &item.column))
                {
                    return Err(format!(
                        "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
                        item.column
                    ));
                }
            }
        }
        Ok(())
    }

    fn exec_select_legacy(
        &self,
        columns: &[SelectColumn],
        from: &FromClause,
        where_clause: Option<&WhereExpr>,
        group_by: &[String],
        order_by: &[OrderByItem],
        limit: Option<usize>,
    ) -> Result<ExecResult, String> {
        let mut rows = match from {
            FromClause::Table(name) => {
                let table = self
                    .catalog
                    .get_table(name)
                    .ok_or_else(|| format!("Table '{}' does not exist", name))?;
                self.record_catalog_read(name);
                self.load_table_rows(&table)?
            }
            FromClause::Join {
                left,
                right,
                join_type,
                on_left,
                on_right,
            } => {
                self.record_catalog_read(left);
                self.record_catalog_read(right);
                let lt = self
                    .catalog
                    .get_table(left)
                    .ok_or_else(|| format!("Table '{}' does not exist", left))?;
                let rt = self
                    .catalog
                    .get_table(right)
                    .ok_or_else(|| format!("Table '{}' does not exist", right))?;
                let left_rows = self.load_table_rows(&lt)?;
                let right_rows = self.load_table_rows(&rt)?;
                self.execute_join(
                    &left_rows,
                    &right_rows,
                    left,
                    right,
                    on_left,
                    on_right,
                    join_type,
                )
            }
        };

        // Predicates compare by the column's affinity, and a qualified name
        // resolves through the `table.column` key the join stores. The same
        // types govern ORDER BY below, so they are built once here.
        let from_tables: Vec<String> = match from {
            FromClause::Table(t) => vec![t.clone()],
            FromClause::Join { left, right, .. } => vec![left.clone(), right.clone()],
        };
        let mut col_types = crate::volcano::ColumnTypeMap::new();
        for t in &from_tables {
            if let Some(table) = self.catalog.get_table(t) {
                for c in &table.columns {
                    // Left wins a bare-key clash, matching execute_join.
                    col_types
                        .entry(c.name.clone())
                        .or_insert(c.col_type.clone());
                    col_types.insert(format!("{t}.{}", c.name), c.col_type.clone());
                }
            }
        }
        if let Some(expr) = where_clause {
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows {
                crate::volcano::check_query_deadline()?;
                if crate::volcano::try_eval_where_typed(&row, expr, &col_types)? {
                    kept.push(row);
                }
            }
            rows = kept;
        }

        if !group_by.is_empty() {
            return self.exec_group_by(&rows, columns, group_by, order_by, limit, &col_types);
        }

        let has_agg = columns
            .iter()
            .any(|c| matches!(c.unwrap_alias(), SelectColumn::Aggregate(..)));
        if has_agg {
            return self.exec_aggregate_no_group(&rows, columns, &col_types);
        }

        let mut sort_types = col_types;
        if columns
            .iter()
            .any(|column| matches!(column.unwrap_alias(), SelectColumn::WindowFunc { .. }))
        {
            self.apply_window_functions(&mut rows, columns, from)?;
            for (col_idx, col) in columns.iter().enumerate() {
                if matches!(col.unwrap_alias(), SelectColumn::WindowFunc { .. }) {
                    sort_types.insert(window_internal_key(col_idx), ColumnType::Integer);
                }
            }
        }

        // Window evaluation temporarily orders rows by each window key. Apply
        // the statement's outer ORDER BY after that pass, just as the
        // optimized executor does.
        crate::volcano::sort_rows(&mut rows, order_by, &sort_types);

        if let Some(lim) = limit {
            rows.truncate(lim);
        }

        let (col_names, result_rows) = self.project(&rows, columns, from)?;
        Ok(ExecResult::Rows {
            columns: col_names,
            rows: result_rows,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Join execution keeps the parsed join shape explicit; collapsing into a context struct is a later planner cleanup."
    )]
    fn execute_join(
        &self,
        left: &[Row],
        right: &[Row],
        left_name: &str,
        right_name: &str,
        on_left: &str,
        on_right: &str,
        join_type: &JoinType,
    ) -> Vec<Row> {
        let mut result = Vec::new();

        // Build hash index on right table
        let mut right_index: HashMap<String, Vec<&Row>> = HashMap::new();
        let mut null_key_right_rows: Vec<&Row> = Vec::new();
        for r in right {
            match r.get(on_right).cloned().flatten() {
                Some(key) => {
                    right_index.entry(key).or_default().push(r);
                }
                None => null_key_right_rows.push(r),
            }
        }

        let mut matched_right_keys: std::collections::HashSet<String> =
            std::collections::HashSet::new();

        for lr in left {
            // A NULL left key matches nothing, but on a LEFT join the row is
            // still preserved.
            let join_key = lr.get(on_left).cloned().flatten();
            let matches = join_key.as_deref().and_then(|k| right_index.get(k));

            match (matches, join_type) {
                (Some(rights), _) => {
                    if let Some(k) = join_key {
                        matched_right_keys.insert(k);
                    }
                    for rr in rights {
                        let mut combined = Row::new();
                        for (k, v) in lr {
                            combined.insert(format!("{}.{}", left_name, k), v.clone());
                            combined.insert(k.clone(), v.clone());
                        }
                        for (k, v) in *rr {
                            combined.insert(format!("{}.{}", right_name, k), v.clone());
                            if !combined.contains_key(k) {
                                combined.insert(k.clone(), v.clone());
                            }
                        }
                        result.push(combined);
                    }
                }
                (None, JoinType::Left) => {
                    let mut combined = Row::new();
                    for (k, v) in lr {
                        combined.insert(format!("{}.{}", left_name, k), v.clone());
                        combined.insert(k.clone(), v.clone());
                    }
                    result.push(combined);
                }
                _ => {}
            }
        }

        // A RIGHT JOIN preserves right rows that no left row matched,
        // including those whose key is NULL.
        if matches!(join_type, JoinType::Right) {
            for (key, rows) in &right_index {
                if matched_right_keys.contains(key) {
                    continue;
                }
                for rr in rows {
                    let mut combined = Row::new();
                    for (k, v) in *rr {
                        combined.insert(format!("{}.{}", right_name, k), v.clone());
                        combined.insert(k.clone(), v.clone());
                    }
                    result.push(combined);
                }
            }
            for rr in &null_key_right_rows {
                let mut combined = Row::new();
                for (k, v) in *rr {
                    combined.insert(format!("{}.{}", right_name, k), v.clone());
                    combined.insert(k.clone(), v.clone());
                }
                result.push(combined);
            }
        }
        result
    }

    fn exec_group_by(
        &self,
        rows: &[Row],
        columns: &[SelectColumn],
        group_by: &[String],
        order_by: &[OrderByItem],
        limit: Option<usize>,
        col_types: &ColumnTypeMap,
    ) -> Result<ExecResult, String> {
        let mut groups: HashMap<String, Vec<&Row>> = HashMap::new();
        for row in rows {
            let key: String = group_by
                .iter()
                .map(|g| crate::volcano::encode_key_part(crate::volcano::row_lookup(row, g)))
                .collect::<Vec<_>>()
                .join("|");
            groups.entry(key).or_default().push(row);
        }

        let mut col_names = Vec::new();
        let mut result_rows: Vec<Vec<Cell>> = Vec::new();

        for group_rows in groups.values() {
            let mut result_row = Vec::new();
            for col in columns {
                let alias = col.alias().map(str::to_string);
                match col.unwrap_alias() {
                    SelectColumn::Named(name) => {
                        col_names.push(alias.unwrap_or_else(|| name.clone()));
                        result_row.push(
                            crate::volcano::row_lookup(group_rows[0], name).map(str::to_string),
                        );
                    }
                    SelectColumn::Qualified(t, n) => {
                        col_names.push(alias.unwrap_or_else(|| n.clone()));
                        let key = format!("{}.{}", t, n);
                        result_row.push(
                            crate::volcano::row_lookup(group_rows[0], &key).map(str::to_string),
                        );
                    }
                    SelectColumn::Aggregate(func, target) => {
                        let (name, val) = compute_aggregate(
                            func,
                            target,
                            group_rows,
                            crate::volcano::type_lookup(col_types, target),
                        )?;
                        col_names.push(alias.unwrap_or(name));
                        result_row.push(val);
                    }
                    _ => {}
                }
            }
            result_rows.push(result_row);
        }
        col_names.truncate(columns.len());

        if let Some(lim) = limit {
            result_rows.truncate(lim);
        }
        Ok(ExecResult::Rows {
            columns: col_names,
            rows: result_rows,
        })
    }

    fn exec_aggregate_no_group(
        &self,
        rows: &[Row],
        columns: &[SelectColumn],
        col_types: &ColumnTypeMap,
    ) -> Result<ExecResult, String> {
        let refs: Vec<&Row> = rows.iter().collect();
        let mut col_names = Vec::new();
        let mut result_row: Vec<Cell> = Vec::new();

        for col in columns {
            if let SelectColumn::Aggregate(func, target) = col.unwrap_alias() {
                let (name, val) = compute_aggregate(
                    func,
                    target,
                    &refs,
                    crate::volcano::type_lookup(col_types, target),
                )?;
                col_names.push(col.alias().map_or(name, str::to_string));
                result_row.push(val);
            }
        }
        Ok(ExecResult::Rows {
            columns: col_names,
            rows: vec![result_row],
        })
    }

    fn project(
        &self,
        rows: &[Row],
        columns: &[SelectColumn],
        from: &FromClause,
    ) -> Result<(Vec<String>, Vec<Vec<Cell>>), String> {
        let mut names = Vec::new();
        let mut keys = Vec::new();
        for (idx, col) in columns.iter().enumerate() {
            let (key, label) = match col.unwrap_alias() {
                SelectColumn::Star => {
                    for (table, cols) in self.columns_per_table(from)? {
                        for c in cols {
                            if self.result_budget.get().is_some() && keys.len() >= i16::MAX as usize
                            {
                                return Err("column count exceeds PgWire result budget".into());
                            }
                            keys.push(format!("{table}.{c}"));
                            names.push(c);
                        }
                    }
                    continue;
                }
                SelectColumn::Named(n) => (n.clone(), n.clone()),
                SelectColumn::Qualified(t, n) => (format!("{t}.{n}"), n.clone()),
                SelectColumn::Aggregate(f, t) => {
                    let key = format!("{}({t})", format!("{f:?}").to_lowercase());
                    (key.clone(), key)
                }
                SelectColumn::WindowFunc { func, .. } => (
                    window_internal_key(idx),
                    window_default_label(func).to_string(),
                ),
                SelectColumn::Aliased(..) => unreachable!("unwrap_alias removes alias layers"),
            };
            names.push(col.alias().map_or(label, str::to_owned));
            keys.push(key);
        }
        self.project_rows(rows, names, &keys)
    }

    fn exec_update(
        &self,
        table_name: &str,
        assignments: &[(String, SqlValue)],
        where_clause: Option<&WhereExpr>,
    ) -> Result<ExecResult, String> {
        let table_lock = self.table_lock(table_name)?;
        let _table_guard = table_lock
            .lock()
            .map_err(|_| "SQL table lock poisoned".to_string())?;
        self.record_catalog_read(table_name);
        let read_seq = self.refresh_statement_seq_after_migration_lock();
        let table = self.resolve_dml_table(table_name, read_seq)?;
        self.validate_where_columns_of(table_name, where_clause)?;
        let resolved_where = match where_clause {
            Some(expr) => Some(self.resolve_subqueries(expr)?),
            None => None,
        };
        let where_clause = resolved_where.as_ref();
        // Validate the assignments before filtering: a statement that
        // matches no rows would otherwise skip the loop and silently accept
        // an unknown column.
        let assignments: Vec<(&str, &SqlValue)> = assignments
            .iter()
            .map(|(col, val)| Ok((resolve_column_name(&table, col)?, val)))
            .collect::<Result<_, String>>()?;
        let mut rows = self.load_table_rows_with_keys_at(&table, read_seq)?;
        for (_, row) in &rows {
            if row.get(&table.primary_key).cloned().flatten().is_none() {
                return Err(format!(
                    "table '{}' contains a row without a primary key; refusing to update",
                    table.name
                ));
            }
        }

        let mut untouched_rows_with_keys: Vec<(String, Row)> = Vec::new();
        if let Some(expr) = where_clause {
            let col_types = column_types_of_table(&table);
            let mut matched = Vec::new();
            for item in rows {
                crate::volcano::check_query_deadline()?;
                if crate::volcano::try_eval_where_typed(&item.1, expr, &col_types)? {
                    matched.push(item);
                } else {
                    untouched_rows_with_keys.push(item);
                }
            }
            rows = matched;
        }

        // Build occupied key reservations strictly from untouched rows so
        // rewriting a matched row (e.g., a pre-existing "-0" FLOAT key) can
        // never release a canonical key ("0") still owned by an unmatched row,
        // while a lone "-0" row can still move cleanly to "0".
        let mut available_keys = std::collections::HashSet::with_capacity(
            untouched_rows_with_keys.len().saturating_mul(2),
        );
        let boolean_pk = table
            .columns
            .iter()
            .any(|c| c.name == table.primary_key && c.col_type == ColumnType::Boolean);
        let mut untouched_rows = Vec::with_capacity(untouched_rows_with_keys.len());
        for (raw_stored_pk, row) in untouched_rows_with_keys {
            let pk = row
                .get(&table.primary_key)
                .cloned()
                .flatten()
                .ok_or_else(|| format!("primary key is NULL in table '{}'", table.name))?;
            available_keys.insert(format!(
                "{}{}",
                table.row_prefix(),
                crate::volcano::canonicalize_pk_key(&table, &pk)
            ));
            if boolean_pk {
                available_keys.insert(format!("{}{}", table.row_prefix(), canonical_boolean(&pk)));
            }
            available_keys.insert(format!("{}{}", table.row_prefix(), raw_stored_pk));
            untouched_rows.push(row);
        }

        let mut old_keys = Vec::with_capacity(rows.len());
        for (raw_stored_pk, row) in &rows {
            let pk = row
                .get(&table.primary_key)
                .cloned()
                .flatten()
                .ok_or_else(|| format!("primary key is NULL in table '{}'", table.name))?;
            let canonical_old_key = format!(
                "{}{}",
                table.row_prefix(),
                crate::volcano::canonicalize_pk_key(&table, &pk)
            );
            // For Legacy tables, migration_batch rekeys rows to canonical_old_key
            // before this statement's writes run. For Typed tables, keep the
            // actual stored suffix (e.g. a pre-existing "-0" FLOAT key) so
            // updates delete the old key and replace its exact index entries.
            let old_key = if table.row_format == crate::catalog::RowFormat::Legacy {
                canonical_old_key
            } else {
                format!("{}{}", table.row_prefix(), raw_stored_pk)
            };
            old_keys.push(old_key);
        }

        let index_manager = self.catalog.index_manager();
        let index_catalog = self.dml_index_catalog(read_seq)?;
        let update_stage_count = if rows.is_empty() {
            0
        } else {
            self.active_rename_stages(&table.name, read_seq)?.len()
        };
        let update_reserved_ops = rows.len().saturating_mul(
            2 + 2 * index_catalog
                .indexes_for_namespace(&table.name, crate::secondary_index::IndexNamespace::Sql)
                .len()
                + 2 * update_stage_count,
        );

        // Validate every updated row (non-NULL PK, PK uniqueness, serialization,
        // and for autocommit legacy migrations, unique indexes and batch caps)
        // before migration_batch can flush bounded chunks to storage.
        let count = rows.len();
        let mut new_keys = std::collections::HashSet::with_capacity(rows.len());
        let mut stale_keys = Vec::new();
        let mut moved_keys = Vec::new();
        let mut planned_updates = Vec::with_capacity(rows.len());
        for ((raw_stored_pk, mut row), old_key) in rows.into_iter().zip(old_keys) {
            let old_raw_document = serde_json::to_value(&row)
                .map_err(|e| format!("Serialize old index document: {e}"))?;
            let mut old_document = old_raw_document.clone();
            for (resolved, val) in &assignments {
                let stored = match val {
                    SqlValue::Null => None,
                    v => {
                        let col = table.columns.iter().find(|c| c.name == *resolved);
                        Some(match col {
                            Some(c)
                                if c.col_type == ColumnType::Boolean
                                    && c.name != table.primary_key =>
                            {
                                canonical_boolean(&v.as_string())
                            }
                            Some(c) => c.col_type.canonicalize(&v.as_string()),
                            None => v.as_string(),
                        })
                    }
                };
                row.insert((*resolved).to_string(), stored);
            }
            let pk = row
                .get(&table.primary_key)
                .cloned()
                .flatten()
                .ok_or_else(|| format!("primary key cannot be NULL in table '{}'", table.name))?;
            // A legacy row (or a pre-existing typed row like "-0" under FLOAT)
            // may be stored under a non-canonical key; write under the canonical
            // key and keep the stored PK column consistent with it.
            let canonical_pk = crate::volcano::canonicalize_pk_key(&table, &pk);
            if (table.row_format == crate::catalog::RowFormat::Legacy
                || raw_stored_pk != canonical_pk)
                && let Some(slot) = row.get_mut(&table.primary_key)
            {
                *slot = Some(canonical_pk.clone());
            }
            let key = format!("{}{}", table.row_prefix(), canonical_pk);
            let identity = if boolean_pk {
                format!("{}{}", table.row_prefix(), canonical_boolean(&canonical_pk))
            } else {
                key.clone()
            };
            if !available_keys.insert(identity) {
                return Err(format!(
                    "duplicate key value violates primary key of table '{}'",
                    table.name
                ));
            }
            let raw_old_pk = &old_key[table.row_prefix().len()..];
            let effective_old_pk = if table.row_format == crate::catalog::RowFormat::Legacy {
                let migrated_pk = crate::volcano::canonicalize_pk_key(&table, raw_old_pk);
                if let Some(obj) = old_document.as_object_mut()
                    && let Some(slot) = obj.get_mut(&table.primary_key)
                    && let Some(old_val) = slot.as_str().map(str::to_string)
                {
                    *slot = serde_json::Value::String(crate::volcano::canonicalize_pk_key(
                        &table, &old_val,
                    ));
                }
                migrated_pk
            } else {
                raw_old_pk.to_string()
            };
            let migrated_old_key = format!("{}{}", table.row_prefix(), effective_old_pk);
            new_keys.insert(key.clone());
            if old_key != key {
                stale_keys.push(old_key.clone());
                moved_keys.push((old_key.clone(), key.clone()));
            }
            if migrated_old_key != old_key && migrated_old_key != key {
                stale_keys.push(migrated_old_key.clone());
                moved_keys.push((migrated_old_key.clone(), key.clone()));
            }
            let value = serde_json::to_string(&row).map_err(|e| format!("{}", e))?;
            let new_document = serde_json::to_value(&row)
                .map_err(|e| format!("Serialize new index document: {e}"))?;
            planned_updates.push((
                raw_stored_pk,
                old_raw_document,
                effective_old_pk,
                old_document,
                canonical_pk,
                key,
                value,
                new_document,
            ));
        }

        if table.row_format == crate::catalog::RowFormat::Legacy
            && self.pending_batch.borrow().is_none()
        {
            // Validate post-migration unique constraints against all untouched
            // rows (including unbuilt `!is_ready` unique indexes) and count the
            // exact post-migration op budget before migration_batch flushes any
            // bounded chunks.
            let mut unique_prefixes = self.legacy_post_migration_unique_prefixes(
                &table,
                &index_catalog,
                untouched_rows.iter(),
            )?;
            let mut dry_ops: usize = 1; // catalog format flip
            for (_, _, effective_old_pk, old_document, canonical_pk, key, value, new_document) in
                &planned_updates
            {
                let mut probe = WriteBatch::new();
                probe
                    .set(key, value.clone())
                    .map_err(|e| format!("{:?}", e))?;
                let old_entries = index_manager
                    .validate_document_indexes_with_catalog_for_namespace(
                        &index_catalog,
                        &table.name,
                        crate::secondary_index::IndexNamespace::Sql,
                        effective_old_pk,
                        old_document,
                    )
                    .map_err(|e| format!("Index maintenance failed: {e}"))?;
                let new_entries = index_manager
                    .validate_document_indexes_with_catalog_for_namespace(
                        &index_catalog,
                        &table.name,
                        crate::secondary_index::IndexNamespace::Sql,
                        canonical_pk,
                        new_document,
                    )
                    .map_err(|e| format!("Index maintenance failed: {e}"))?;
                let new_set: std::collections::HashSet<&str> =
                    new_entries.iter().map(|(_, k)| k.as_str()).collect();
                for (idx_def, idx_key) in &new_entries {
                    if idx_def.unique {
                        let prefix = crate::secondary_index::IndexManager::canonical_unique_prefix(
                            idx_def,
                            idx_key,
                            canonical_pk,
                        );
                        if !unique_prefixes.insert(prefix) {
                            return Err(format!(
                                "Index maintenance failed: UNIQUE CONSTRAINT VIOLATION: index '{}' on {:?}",
                                idx_def.name,
                                idx_def
                                    .fields
                                    .iter()
                                    .map(|(field, _)| field.as_str())
                                    .collect::<Vec<_>>()
                            ));
                        }
                    }
                    // Execution (`replace_document_indexes_with_catalog_and_reads`)
                    // writes every entry in `new_entries`, including unchanged keys.
                    probe
                        .set(idx_key, canonical_pk.clone())
                        .map_err(|e| format!("{:?}", e))?;
                    dry_ops = dry_ops.saturating_add(1);
                }
                for (_, old_idx_key) in &old_entries {
                    if !new_set.contains(old_idx_key.as_str()) {
                        dry_ops = dry_ops.saturating_add(1);
                    }
                }
                dry_ops = dry_ops.saturating_add(1);
            }
            for stale in &stale_keys {
                if !new_keys.contains(stale) {
                    dry_ops = dry_ops.saturating_add(1);
                }
            }
            dry_ops = dry_ops.saturating_add(
                2usize
                    .saturating_mul(update_stage_count)
                    .saturating_mul(moved_keys.len()),
            );
            if dry_ops > WriteBatch::MAX_OPS {
                return Err(format!(
                    "{:?}",
                    crate::OmniError::BatchTooLarge(WriteBatch::MAX_OPS)
                ));
            }
        }

        // The migration batch lands first so its rewrite of an untouched
        // row loses to this statement's write of the same (canonical) key.
        let (mut batch, marker_read_seq) = if table.row_format == crate::catalog::RowFormat::Legacy
        {
            self.migration_batch(&table, read_seq, update_reserved_ops)?
        } else {
            (WriteBatch::new(), read_seq)
        };
        self.seed_pending_indexes(&mut batch)?;
        let row_overlay = self.pending_overlay();
        for (_, _, effective_old_pk, old_document, canonical_pk, key, value, new_document) in
            planned_updates
        {
            batch
                .buffered_writes
                .retain(|(k, _, _)| k.as_slice() != key.as_bytes());
            batch
                .buffered_deletes
                .retain(|k| k.as_slice() != key.as_bytes());
            batch.set(&key, value).map_err(|e| format!("{:?}", e))?;
            let mut reads = self.pending_reads.borrow_mut();
            index_manager
                .replace_document_indexes_with_catalog_for_namespace_with_overlay(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &effective_old_pk,
                    &old_document,
                    &canonical_pk,
                    &new_document,
                    &mut batch,
                    reads.as_mut(),
                    row_overlay.as_ref(),
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
        }
        self.move_rename_stage_markers(&table.name, &moved_keys, &mut batch, marker_read_seq)?;
        for stale in stale_keys {
            if !new_keys.contains(&stale) {
                batch
                    .buffered_writes
                    .retain(|(k, _, _)| k.as_slice() != stale.as_bytes());
                batch
                    .buffered_deletes
                    .retain(|k| k.as_slice() != stale.as_bytes());
                batch.delete(&stale).map_err(|e| format!("{:?}", e))?;
            }
        }

        if !batch.is_empty() {
            self.stage_or_commit(batch)?;
            if table.row_format == crate::catalog::RowFormat::Legacy {
                let mut migrated = table.clone();
                migrated.row_format = crate::catalog::RowFormat::Typed;
                self.catalog.insert_staged(migrated);
            }
        }
        Ok(ExecResult::Modified {
            count,
            command: format!("UPDATE {}", count),
        })
    }

    fn exec_delete(
        &self,
        table_name: &str,
        where_clause: Option<&WhereExpr>,
    ) -> Result<ExecResult, String> {
        let table_lock = self.table_lock(table_name)?;
        let _table_guard = table_lock
            .lock()
            .map_err(|_| "SQL table lock poisoned".to_string())?;
        self.record_catalog_read(table_name);
        let read_seq = self.refresh_statement_seq_after_migration_lock();
        let table = self.resolve_dml_table(table_name, read_seq)?;
        self.validate_where_columns_of(table_name, where_clause)?;
        let resolved_where = match where_clause {
            Some(expr) => Some(self.resolve_subqueries(expr)?),
            None => None,
        };
        let where_clause = resolved_where.as_ref();
        let mut rows = self.load_table_rows_with_keys_at(&table, read_seq)?;

        if let Some(expr) = where_clause {
            let col_types = column_types_of_table(&table);
            let mut kept = Vec::with_capacity(rows.len());
            for item in rows {
                crate::volcano::check_query_deadline()?;
                if crate::volcano::try_eval_where_typed(&item.1, expr, &col_types)? {
                    kept.push(item);
                }
            }
            rows = kept;
        }

        let index_manager = self.catalog.index_manager();
        let index_catalog = self.dml_index_catalog(read_seq)?;
        let active_stages = if rows.is_empty() {
            Vec::new()
        } else {
            self.active_rename_stages(&table.name, read_seq)?
        };
        let mut delete_reserved_ops = rows.len().saturating_mul(
            1 + index_catalog
                .indexes_for_namespace(&table.name, crate::secondary_index::IndexNamespace::Sql)
                .len()
                + active_stages.len(),
        );
        let count = rows.len();
        let mut planned_deletes = Vec::with_capacity(rows.len());
        for (raw_stored_pk, row) in rows {
            let pk = row
                .get(&table.primary_key)
                .cloned()
                .flatten()
                .unwrap_or_default();
            let canonical_pk = crate::volcano::canonicalize_pk_key(&table, &pk);
            let key = format!("{}{}", table.row_prefix(), canonical_pk);
            let old_raw_document = serde_json::to_value(&row)
                .map_err(|e| format!("Serialize old index document: {e}"))?;
            let mut document = old_raw_document.clone();
            if table.row_format == crate::catalog::RowFormat::Legacy
                && let Some(obj) = document.as_object_mut()
                && let Some(slot) = obj.get_mut(&table.primary_key)
                && let Some(old_val) = slot.as_str().map(str::to_string)
            {
                *slot = serde_json::Value::String(crate::volcano::canonicalize_pk_key(
                    &table, &old_val,
                ));
            }
            planned_deletes.push((raw_stored_pk, canonical_pk, key, old_raw_document, document));
        }

        if table.row_format == crate::catalog::RowFormat::Legacy
            && self.pending_batch.borrow().is_none()
        {
            let mut exact_delete_ops: usize = 0;
            for (raw_stored_pk, canonical_pk, key, _, document) in &planned_deletes {
                let mut probe = WriteBatch::new();
                probe.delete(key).map_err(|e| format!("{:?}", e))?;
                let entries = index_manager
                    .validate_document_indexes_with_catalog_for_namespace(
                        &index_catalog,
                        &table.name,
                        crate::secondary_index::IndexNamespace::Sql,
                        canonical_pk,
                        document,
                    )
                    .map_err(|e| format!("Index maintenance failed: {e}"))?;
                for (_, idx_key) in &entries {
                    probe.delete(idx_key).map_err(|e| format!("{:?}", e))?;
                }
                let raw_key = format!("{}{}", table.row_prefix(), raw_stored_pk);
                let mut actual_marker_deletes: usize = 0;
                for stage_key in &active_stages {
                    let canonical_marker =
                        crate::schema::SchemaManager::rename_row_stage_key(stage_key, key);
                    let has_canonical = self
                        .find_row_stage_marker_with_batch(None, &canonical_marker, read_seq)?
                        .is_some();
                    let has_moved_legacy = !has_canonical
                        && raw_key != *key
                        && self
                            .find_row_stage_marker_with_batch(
                                None,
                                &crate::schema::SchemaManager::rename_row_stage_key(
                                    stage_key, &raw_key,
                                ),
                                read_seq,
                            )?
                            .is_some();
                    if has_canonical || has_moved_legacy {
                        probe
                            .delete(&canonical_marker)
                            .map_err(|e| format!("{:?}", e))?;
                        actual_marker_deletes = actual_marker_deletes.saturating_add(1);
                    }
                }
                exact_delete_ops = exact_delete_ops
                    .saturating_add(1)
                    .saturating_add(entries.len())
                    .saturating_add(actual_marker_deletes);
            }
            delete_reserved_ops = exact_delete_ops;
            let dry_ops = exact_delete_ops.saturating_add(1); // +1 catalog format flip
            if dry_ops > WriteBatch::MAX_OPS {
                return Err(format!(
                    "{:?}",
                    crate::OmniError::BatchTooLarge(WriteBatch::MAX_OPS)
                ));
            }
        }

        // Deletes run after the migration's rewrites (whether chunked in
        // autocommit mode or staged together in an explicit transaction), so
        // a row the statement removes disappears even if migration moved it.
        let (mut batch, marker_read_seq) = if table.row_format == crate::catalog::RowFormat::Legacy
        {
            self.migration_batch(&table, read_seq, delete_reserved_ops)?
        } else {
            (WriteBatch::new(), read_seq)
        };
        self.seed_pending_indexes(&mut batch)?;
        for (raw_stored_pk, canonical_pk, key, old_raw_document, document) in planned_deletes {
            let (target_pk, target_key, target_doc) =
                if table.row_format == crate::catalog::RowFormat::Legacy {
                    (canonical_pk, key, document)
                } else {
                    let stored_key = format!("{}{}", table.row_prefix(), raw_stored_pk);
                    (raw_stored_pk, stored_key, old_raw_document)
                };
            index_manager
                .remove_document_indexes_with_catalog_for_namespace(
                    &index_catalog,
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                    &target_pk,
                    &target_doc,
                    &mut batch,
                )
                .map_err(|e| format!("Index maintenance failed: {e}"))?;
            Self::stage_batch_delete(&mut batch, &target_key)?;
            for stage_key in &active_stages {
                let marker =
                    crate::schema::SchemaManager::rename_row_stage_key(stage_key, &target_key);
                if self
                    .find_row_stage_marker_with_batch(Some(&batch), &marker, marker_read_seq)?
                    .is_some()
                {
                    Self::stage_batch_delete(&mut batch, &marker)?;
                }
            }
        }

        if !batch.is_empty() {
            self.stage_or_commit(batch)?;
            if table.row_format == crate::catalog::RowFormat::Legacy {
                let mut migrated = table.clone();
                migrated.row_format = crate::catalog::RowFormat::Typed;
                self.catalog.insert_staged(migrated);
            }
        }
        Ok(ExecResult::Modified {
            count,
            command: format!("DELETE {}", count),
        })
    }

    fn active_rename_stages(&self, table_name: &str, read_seq: u64) -> Result<Vec<String>, String> {
        crate::schema::SchemaManager::active_rename_stages_for_namespace(
            &self.db,
            table_name,
            crate::secondary_index::IndexNamespace::Sql,
            read_seq,
        )
        .map(|entries| entries.into_iter().map(|(k, _)| k).collect())
        .map_err(|e| format!("{:?}", e))
    }

    fn move_rename_stage_markers(
        &self,
        table_name: &str,
        moved_keys: &[(String, String)],
        batch: &mut WriteBatch,
        read_seq: u64,
    ) -> Result<(), String> {
        if moved_keys.is_empty() {
            return Ok(());
        }
        let active_stages = self.active_rename_stages(table_name, read_seq)?;
        if active_stages.is_empty() {
            return Ok(());
        }
        let mut moved_markers = Vec::new();
        for stage_key in &active_stages {
            for (from_key, to_key) in moved_keys {
                let old_marker =
                    crate::schema::SchemaManager::rename_row_stage_key(stage_key, from_key);
                if let Some(val) =
                    self.find_row_stage_marker_with_batch(Some(batch), &old_marker, read_seq)?
                {
                    let new_marker =
                        crate::schema::SchemaManager::rename_row_stage_key(stage_key, to_key);
                    moved_markers.push((old_marker, new_marker, val));
                }
            }
        }
        for (old_marker, _, _) in &moved_markers {
            Self::stage_batch_delete(batch, old_marker)?;
        }
        for (_, new_marker, val) in moved_markers {
            Self::stage_batch_set(batch, &new_marker, val)?;
        }
        Ok(())
    }

    fn find_row_stage_marker_with_batch(
        &self,
        batch: Option<&WriteBatch>,
        marker_key: &str,
        read_seq: u64,
    ) -> Result<Option<String>, String> {
        if let Some(batch) = batch {
            if batch
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == marker_key.as_bytes())
            {
                return Ok(None);
            }
            if let Some((_, val, _)) = batch
                .buffered_writes
                .iter()
                .rev()
                .find(|(k, _, _)| k.as_slice() == marker_key.as_bytes())
            {
                return Ok(Some(val.clone()));
            }
        }
        if let Some(pending) = self.pending_batch.borrow().as_ref() {
            if pending
                .buffered_deletes
                .iter()
                .any(|k| k.as_slice() == marker_key.as_bytes())
            {
                return Ok(None);
            }
            if let Some((_, val, _)) = pending
                .buffered_writes
                .iter()
                .rev()
                .find(|(k, _, _)| k.as_slice() == marker_key.as_bytes())
            {
                return Ok(Some(val.clone()));
            }
        }
        self.db
            .find(marker_key, read_seq)
            .map_err(|e| format!("{:?}", e))
    }

    fn stage_batch_set(batch: &mut WriteBatch, key: &str, val: String) -> Result<(), String> {
        batch
            .buffered_writes
            .retain(|(k, _, _)| k.as_slice() != key.as_bytes());
        batch
            .buffered_deletes
            .retain(|k| k.as_slice() != key.as_bytes());
        batch.set(key, val).map_err(|e| format!("{:?}", e))
    }

    fn stage_batch_delete(batch: &mut WriteBatch, key: &str) -> Result<(), String> {
        batch
            .buffered_writes
            .retain(|(k, _, _)| k.as_slice() != key.as_bytes());
        batch
            .buffered_deletes
            .retain(|k| k.as_slice() != key.as_bytes());
        batch.delete(key).map_err(|e| format!("{:?}", e))
    }
}

/// A table's column types keyed by both bare and qualified name, so a
/// `WHERE t.col` predicate compares by the column's affinity rather than
/// the literal's shape.
fn column_types_of_table(table: &TableDef) -> crate::volcano::ColumnTypeMap {
    let mut map = crate::volcano::ColumnTypeMap::new();
    for c in &table.columns {
        map.insert(c.name.clone(), c.col_type.clone());
        map.insert(format!("{}.{}", table.name, c.name), c.col_type.clone());
    }
    map
}

/// Rejects `LIKE` patterns ending with an unescaped trailing `\` (PostgreSQL
/// SQLSTATE `22025`: `LIKE pattern must not end with escape character`).
fn validate_like_patterns(expr: Option<&WhereExpr>) -> Result<(), String> {
    let Some(expr) = expr else {
        return Ok(());
    };
    match expr {
        WhereExpr::Comparison {
            op: crate::sql::CmpOp::Like,
            value,
            ..
        } if !matches!(value, SqlValue::Null) => {
            let pat = value.as_string();
            let trailing_escapes = pat.chars().rev().take_while(|&c| c == '\\').count();
            if trailing_escapes % 2 == 1 {
                return Err("LIKE pattern must not end with escape character".into());
            }
            Ok(())
        }
        WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
            validate_like_patterns(Some(left))?;
            validate_like_patterns(Some(right))
        }
        WhereExpr::Not(inner) => validate_like_patterns(Some(inner)),
        _ => Ok(()),
    }
}

/// Parse the canonical internal spelling used for aggregate result columns,
/// such as `count(*)` or `sum(amount)` in HAVING and ORDER BY expressions.
fn parse_aggregate_reference(reference: &str) -> Option<(AggFunc, String)> {
    let (func, rest) = reference.split_once('(')?;
    if !rest.ends_with(')') {
        return None;
    }
    let target = &rest[..rest.len() - 1];
    let func = match func.to_ascii_lowercase().as_str() {
        "count" => AggFunc::Count,
        "sum" => AggFunc::Sum,
        "avg" => AggFunc::Avg,
        "min" => AggFunc::Min,
        "max" => AggFunc::Max,
        _ => return None,
    };
    if target.is_empty() {
        return None;
    }
    Some((func, target.to_string()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetOpColType {
    Unknown,
    Int2,
    Int4,
    Int8,
    Int128,
    Numeric,
    Float4,
    Float,
    Boolean,
    Text,
    Json,
    Jsonb,
    Uuid,
    OtherOid(i32),
}

impl SetOpColType {
    const fn pg_type_name(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            Self::Int128 | Self::Numeric => "numeric",
            Self::Float4 => "real",
            Self::Float => "double precision",
            Self::Boolean => "boolean",
            Self::Text => "text",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
            Self::Uuid => "uuid",
            Self::OtherOid(_) => "other",
        }
    }
}

const fn table_col_to_setop(
    row_format: crate::catalog::RowFormat,
    col_type: &ColumnType,
) -> SetOpColType {
    if matches!(row_format, crate::catalog::RowFormat::Legacy) {
        return SetOpColType::Text;
    }
    match col_type {
        ColumnType::Integer => SetOpColType::Int128,
        ColumnType::Float => SetOpColType::Float,
        ColumnType::Boolean => SetOpColType::Boolean,
        _ => SetOpColType::Text,
    }
}

fn combine_setop_col_type(
    left: SetOpColType,
    right: SetOpColType,
    op_name: &str,
) -> Result<SetOpColType, String> {
    match (left, right) {
        (SetOpColType::Unknown, other) | (other, SetOpColType::Unknown) => Ok(other),
        (a, b) if a == b => Ok(a),
        (SetOpColType::Float4, r) => combine_setop_col_type(SetOpColType::Float, r, op_name),
        (l, SetOpColType::Float4) => combine_setop_col_type(l, SetOpColType::Float, op_name),
        (SetOpColType::Int2, SetOpColType::Int4) | (SetOpColType::Int4, SetOpColType::Int2) => {
            Ok(SetOpColType::Int4)
        }
        (SetOpColType::Int2 | SetOpColType::Int4, SetOpColType::Int8)
        | (SetOpColType::Int8, SetOpColType::Int2 | SetOpColType::Int4) => Ok(SetOpColType::Int8),
        (SetOpColType::Int2 | SetOpColType::Int4 | SetOpColType::Int8, SetOpColType::Int128)
        | (SetOpColType::Int128, SetOpColType::Int2 | SetOpColType::Int4 | SetOpColType::Int8) => {
            Ok(SetOpColType::Int128)
        }
        (
            SetOpColType::Int2 | SetOpColType::Int4 | SetOpColType::Int8 | SetOpColType::Int128,
            SetOpColType::Numeric,
        )
        | (
            SetOpColType::Numeric,
            SetOpColType::Int2 | SetOpColType::Int4 | SetOpColType::Int8 | SetOpColType::Int128,
        ) => Ok(SetOpColType::Numeric),
        (
            SetOpColType::Int2
            | SetOpColType::Int4
            | SetOpColType::Int8
            | SetOpColType::Int128
            | SetOpColType::Numeric,
            SetOpColType::Float,
        )
        | (
            SetOpColType::Float,
            SetOpColType::Int2
            | SetOpColType::Int4
            | SetOpColType::Int8
            | SetOpColType::Int128
            | SetOpColType::Numeric,
        ) => Ok(SetOpColType::Float),
        _ => Err(format!(
            "{op_name} types {} and {} cannot be matched",
            left.pg_type_name(),
            right.pg_type_name()
        )),
    }
}

const fn finalize_setop_col_type(ty: SetOpColType) -> SetOpColType {
    match ty {
        SetOpColType::Unknown => SetOpColType::Text,
        other => other,
    }
}

fn parse_bounded_setop_int<T>(raw: &str, type_name: &str) -> Result<String, String>
where
    T: std::str::FromStr + ToString,
{
    let trimmed = raw.trim();
    if let Ok(n) = trimmed.parse::<T>() {
        return Ok(n.to_string());
    }
    if crate::sql::is_unquoted_signed_digits(trimmed) {
        return Err(format!(
            "value \"{raw}\" is out of range for type {type_name}"
        ));
    }
    Err(format!(
        "invalid input syntax for type {type_name}: \"{raw}\""
    ))
}

// Keep the persisted spelling of legacy primary keys stable.
fn canonical_boolean(s: &str) -> String {
    crate::sql::parse_pg_bool_literal(s).map_or_else(|| s.to_owned(), |v| v.to_string())
}

fn canonical_numeric_setop_key(s: &str) -> Option<String> {
    let normalized = crate::sql::normalize_exact_numeric_literal(s.trim())?;
    let canonical = if normalized.contains('.') {
        let trimmed = normalized.trim_end_matches('0').trim_end_matches('.');
        if trimmed == "-0" || trimmed.is_empty() {
            "0"
        } else {
            trimmed
        }
    } else if normalized == "-0" {
        "0"
    } else {
        normalized.as_str()
    };
    Some(format!("num:{canonical}"))
}

fn canonical_setop_cell(cell: &Cell, ty: SetOpColType) -> Option<String> {
    let s = cell.as_deref()?;
    match ty {
        SetOpColType::Text
        | SetOpColType::Unknown
        | SetOpColType::Json
        | SetOpColType::Jsonb
        | SetOpColType::OtherOid(_) => Some(s.to_string()),
        SetOpColType::Uuid => {
            crate::sql::parse_pg_uuid_literal(s).or_else(|| Some(format!("raw:{s}")))
        }
        SetOpColType::Int2 | SetOpColType::Int4 | SetOpColType::Int8 => {
            s.trim().parse::<i128>().map_or_else(
                |_| canonical_numeric_setop_key(s).or_else(|| Some(format!("raw:{s}"))),
                |n| Some(n.to_string()),
            )
        }
        SetOpColType::Int128 | SetOpColType::Numeric => {
            canonical_numeric_setop_key(s).or_else(|| Some(format!("raw:{s}")))
        }
        SetOpColType::Float4 | SetOpColType::Float => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map_or_else(
                || Some(format!("raw:{s}")),
                |f| {
                    let c = if f == 0.0 { 0.0 } else { f };
                    Some(format!("f:{:016x}", c.to_bits()))
                },
            ),
        SetOpColType::Boolean => match crate::sql::parse_pg_bool_literal(s) {
            Some(true) => Some("b:1".to_string()),
            Some(false) => Some("b:0".to_string()),
            None => Some(format!("raw:{s}")),
        },
    }
}

fn canonical_setop_row_key(row: &[Cell], col_types: &[SetOpColType]) -> Vec<Option<String>> {
    row.iter()
        .enumerate()
        .map(|(i, cell)| {
            canonical_setop_cell(
                cell,
                col_types.get(i).copied().unwrap_or(SetOpColType::Text),
            )
        })
        .collect()
}

fn coerce_setop_row(
    executor: &SqlExecutor,
    row: Vec<Cell>,
    branch_types: &[SetOpColType],
    resolved_types: &[SetOpColType],
) -> Result<Vec<Cell>, String> {
    row.into_iter()
        .enumerate()
        .map(|(i, cell)| {
            let branch = branch_types.get(i).copied().unwrap_or(SetOpColType::Text);
            let resolved = resolved_types.get(i).copied().unwrap_or(SetOpColType::Text);
            if branch != SetOpColType::Unknown {
                return Ok(cell);
            }
            let Some(s) = cell else {
                return Ok(None);
            };
            let original = s.len();
            let output = match resolved {
                SetOpColType::Text | SetOpColType::Unknown | SetOpColType::OtherOid(_) => {
                    Ok(Some(s))
                }
                SetOpColType::Json | SetOpColType::Jsonb => {
                    serde_json::from_str::<serde_json::Value>(&s)
                        .map_err(|e| format!("invalid input syntax for type json: {e}"))?;
                    Ok(Some(s))
                }
                SetOpColType::Uuid => crate::sql::parse_pg_uuid_literal(&s)
                    .map(Some)
                    .ok_or_else(|| format!("invalid input syntax for type uuid: \"{s}\"")),
                SetOpColType::Int2 => parse_bounded_setop_int::<i16>(&s, "smallint").map(Some),
                SetOpColType::Int4 => parse_bounded_setop_int::<i32>(&s, "integer").map(Some),
                SetOpColType::Int8 => parse_bounded_setop_int::<i64>(&s, "bigint").map(Some),
                SetOpColType::Int128 | SetOpColType::Numeric => {
                    crate::sql::normalize_exact_numeric_literal(s.trim())
                        .map(Some)
                        .ok_or_else(|| format!("invalid input syntax for type numeric: \"{s}\""))
                }
                SetOpColType::Float4 => s
                    .trim()
                    .parse::<f32>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .map(|v| Some(f64::from(v).to_string()))
                    .ok_or_else(|| "invalid input syntax for type real".to_string()),
                SetOpColType::Float => s
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|f| f.is_finite())
                    .map(|f| Some(if f == 0.0 { 0.0 } else { f }.to_string()))
                    .ok_or_else(|| {
                        format!("invalid input syntax for type double precision: \"{s}\"")
                    }),
                SetOpColType::Boolean => crate::sql::parse_pg_bool_literal(&s)
                    .map(|b| Some(b.to_string()))
                    .ok_or_else(|| format!("invalid input syntax for type boolean: \"{s}\"")),
            }?;
            executor.charge(
                0,
                output
                    .as_ref()
                    .map_or(0, String::len)
                    .saturating_sub(original),
            )?;
            Ok(output)
        })
        .collect()
}

fn window_internal_key(col_idx: usize) -> String {
    format!("\x00__win_{col_idx}")
}

fn is_window_internal_key(reference: &str) -> bool {
    reference.starts_with("\x00__win_")
}

const fn window_default_label(func: &WindowFuncType) -> &'static str {
    match func {
        WindowFuncType::RowNumber => "row_number",
        WindowFuncType::Rank => "rank",
        WindowFuncType::DenseRank => "dense_rank",
    }
}

/// Add a reference to the internal aggregate projection once. The final
/// projection still uses the user's original SELECT list, so these entries
/// are execution-only state for HAVING, sorting, and grouping.
fn append_plan_column(columns: &mut Vec<SelectColumn>, reference: &str) {
    if is_window_internal_key(reference) {
        return;
    }
    let column = if let Some((func, target)) = parse_aggregate_reference(reference) {
        SelectColumn::Aggregate(func, target)
    } else if let Some((table, name)) = crate::sql::split_unquoted_dot(reference) {
        SelectColumn::Qualified(table.to_string(), name.to_string())
    } else {
        SelectColumn::Named(reference.to_string())
    };
    if !columns.iter().any(|existing| existing == &column) {
        columns.push(column);
    }
}

fn append_having_plan_columns(columns: &mut Vec<SelectColumn>, expr: &WhereExpr) {
    match expr {
        WhereExpr::Comparison { column, .. }
        | WhereExpr::IsNull(column)
        | WhereExpr::IsNotNull(column)
        | WhereExpr::In(column, _)
        | WhereExpr::InSubquery(column, _) => append_plan_column(columns, column),
        WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
            append_having_plan_columns(columns, left);
            append_having_plan_columns(columns, right);
        }
        WhereExpr::Not(inner) => append_having_plan_columns(columns, inner),
    }
}

fn same_column_reference(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let left_bare = crate::sql::bare_column_name(left);
    let right_bare = crate::sql::bare_column_name(right);
    let left_split = crate::sql::split_unquoted_dot(left);
    let right_split = crate::sql::split_unquoted_dot(right);
    left_bare == right_bare
        && (left_split.is_none()
            || right_split.is_none()
            || left_split
                .zip(right_split)
                .is_some_and(|((left_table, _), (right_table, _))| {
                    left_table.eq_ignore_ascii_case(right_table)
                }))
}

/// Resolve a user-supplied column name to the table's declared spelling.
/// Rows are keyed by the declared name; an unknown column is an error.
fn resolve_column_name<'t>(table: &'t TableDef, col: &str) -> Result<&'t str, String> {
    table
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(col))
        .map(|c| c.name.as_str())
        .ok_or_else(|| {
            format!(
                "column \"{}\" does not exist in table \"{}\"",
                col, table.name
            )
        })
}

/// Renders one result row as protocol strings. This is the boundary where
/// a SQL NULL becomes the text "NULL"; everything upstream keeps them apart.
pub fn render_row(row: &[Cell]) -> Vec<String> {
    row.iter()
        .map(|cell| cell.clone().unwrap_or_else(|| "NULL".into()))
        .collect()
}

fn eval_where(row: &Row, expr: &WhereExpr) -> bool {
    crate::volcano::eval_where(row, expr)
}

fn compute_aggregate(
    func: &AggFunc,
    target: &str,
    rows: &[&Row],
    col_type: Option<&ColumnType>,
) -> Result<(String, Option<String>), String> {
    crate::volcano::compute_aggregate(func, target, rows, col_type)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Column, RowFormat};
    use crate::sql::parse_sql;
    use std::sync::{Arc, Barrier, mpsc::channel};
    use std::time::Duration;

    fn legacy_table() -> TableDef {
        TableDef {
            name: "legacy_t".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    col_type: ColumnType::Integer,
                    nullable: false,
                    primary_key: true,
                    default: None,
                },
                Column {
                    name: "v".into(),
                    col_type: ColumnType::Text,
                    nullable: true,
                    primary_key: false,
                    default: None,
                },
            ],
            primary_key: "id".into(),
            created_at: 1,
            row_format: RowFormat::Legacy,
            table_uid: "legacy_t_1".into(),
        }
    }

    fn rows(executor: &SqlExecutor, sql: &str) -> Vec<Vec<Cell>> {
        match executor.execute(&parse_sql(sql).expect("parse test query")) {
            Ok(ExecResult::Rows { rows, .. }) => rows,
            _ => panic!("expected rows for {sql:?}"),
        }
    }

    fn sample_executor() -> (SqlExecutor, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, flag INTEGER)",
            "INSERT INTO t VALUES (1,1),(2,1),(3,0)",
        ] {
            exec.execute(&parse_sql(sql).unwrap()).unwrap();
        }
        (exec, dir)
    }

    #[test]
    #[ignore = "manual comparison of cold and cached EXPLAIN"]
    fn compare_cold_scan_planning() {
        use std::time::Instant;

        for (size, padding) in [(500, 0), (10000, 0), (10000, 1024)] {
            let (exec, _dir) = sample_executor();
            exec.execute(
                &parse_sql(
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER, payload TEXT)",
                )
                .unwrap(),
            )
            .unwrap();
            let prefix = exec.catalog.get_table("items").unwrap().row_prefix();
            let mut batch = crate::WriteBatch::new();
            for id in 1..=size {
                let row = serde_json::json!({"id": id.to_string(), "flag": (id%3).to_string(), "payload": "x".repeat(padding)});
                batch
                    .set(&format!("{prefix}{id}"), row.to_string())
                    .unwrap();
                if id % 250 == 0 {
                    exec.db.commit_batch(&batch).unwrap();
                    batch = crate::WriteBatch::new();
                }
            }
            exec.db.compact_sstables().unwrap();
            let fresh = || SqlExecutor::new(exec.db.clone(), exec.catalog.clone());
            let statements = [
                parse_sql("EXPLAIN SELECT id FROM items LIMIT 5").unwrap(),
                parse_sql("EXPLAIN SELECT id FROM items WHERE flag = 1 LIMIT 5").unwrap(),
            ];
            let measure = |executor: &SqlExecutor, i: usize| {
                let start = Instant::now();
                let ExecResult::Rows { rows, .. } = executor.execute(&statements[i]).unwrap()
                else {
                    panic!("expected an EXPLAIN plan");
                };
                (start.elapsed().as_nanos(), rows)
            };
            let expected = [measure(&fresh(), 0).1, measure(&fresh(), 1).1];
            let mut cold = [[0; 21]; 2];
            let mut warm = cold;
            let mut mixed = cold;
            let mut memory = [(0, 0); 2];
            let mut hits = [0; 2];
            for n in 0..21 {
                for first in [n % 2, 1 - n % 2] {
                    let executor = fresh();
                    let (time, plan) = measure(&executor, first);
                    assert_eq!(plan, expected[first]);
                    cold[first][n] = time;
                    memory[first] = executor.scan_samples.retained_bytes();
                    for next in [first, 1 - first] {
                        let (time, plan) = measure(&executor, next);
                        assert_eq!(plan, expected[next]);
                        if next == first {
                            warm[next][n] = time;
                        } else {
                            mixed[next][n] = time;
                        }
                    }
                    hits[first] += executor.scan_samples.hits.get();
                }
            }
            for i in 0..2 {
                assert_eq!(hits[i], 42);
                cold[i].sort_unstable();
                warm[i].sort_unstable();
                mixed[i].sort_unstable();
                println!(
                    "size={size} padding={padding} filtered={} cold_ns={} warm_ns={} switched_ns={} cache_bytes={} key_bytes={} hits={}",
                    i == 1,
                    cold[i][10],
                    warm[i][10],
                    mixed[i][10],
                    memory[i].0,
                    memory[i].1,
                    hits[i]
                );
            }
        }
    }

    #[test]
    fn samples_switch_filters_across_wide_row_updates() {
        let (exec, _dir) = sample_executor();
        let prefix = exec.catalog.get_table("t").unwrap().row_prefix();
        let mut batch = crate::WriteBatch::new();
        for id in 1000..1400 {
            let row =
                serde_json::json!({"id": id.to_string(), "flag": "0", "pad": "x".repeat(1024)});
            batch
                .set(&format!("{prefix}{id}"), row.to_string())
                .unwrap();
        }
        exec.db.commit_batch(&batch).unwrap();
        let unfiltered = "EXPLAIN SELECT id FROM t LIMIT 2";
        let filtered = "EXPLAIN SELECT id FROM t WHERE flag = 1";
        let compare = |sql| {
            let fresh = SqlExecutor::new(exec.db.clone(), exec.catalog.clone());
            assert_eq!(rows(&exec, sql), rows(&fresh, sql));
        };
        compare(unfiltered);
        compare(filtered);
        compare(unfiltered);
        assert_eq!(exec.scan_samples.hits.get(), 2);

        let mut batch = crate::WriteBatch::new();
        batch
            .set(&format!("{prefix}1"), r#"{"id":"1","flag":"0"}"#.into())
            .unwrap();
        exec.db.commit_batch(&batch).unwrap();
        compare(unfiltered);
        compare(filtered);
        assert_eq!(exec.scan_samples.refreshes.get(), 1);
        assert_eq!(
            rows(&exec, "SELECT id FROM t WHERE flag = 1"),
            [vec![Some("2".into())]]
        );
    }

    #[test]
    fn samples_recheck_predicates_and_follow_storage_changes() {
        let (exec, _dir) = sample_executor();
        let check = |flag, expected, hits| {
            let plan = rows(
                &exec,
                &format!("EXPLAIN SELECT id FROM t WHERE flag = {flag}"),
            );
            assert!(
                plan.iter()
                    .flatten()
                    .flatten()
                    .any(|line| line.contains("Scan on t ")
                        && line.contains(&format!("(rows={expected},"))),
                "{plan:?}"
            );
            assert_eq!(exec.scan_samples.hits.get(), hits);
        };
        check(1, 2, 0);
        check(0, 1, 1);
        assert_eq!(
            rows(&exec, "SELECT id FROM t WHERE flag = 0"),
            [vec![Some("3".into())]]
        );
        assert_eq!(exec.scan_samples.hits.get(), 2);
        exec.execute(&parse_sql("INSERT INTO t VALUES (4,0)").unwrap())
            .unwrap();
        check(0, 2, 2);
        check(1, 2, 3);
        exec.db.update_roots(Clone::clone);
        check(1, 2, 3);
        check(1, 2, 4);
        let next = exec.db.get_seq();
        exec.db.set_global_seq(next - 1);
        exec.db.set_global_seq(next);
        check(1, 2, 4);
        let key = format!("{}4", exec.catalog.get_table("t").unwrap().row_prefix());
        exec.db
            .try_insert_replica_record(key.into_bytes(), next - 1, u64::MAX, 1, 0, 0)
            .unwrap();
        assert_eq!(exec.db.get_seq(), next);
        let result = exec.execute(&parse_sql("EXPLAIN SELECT id FROM t WHERE flag = 0").unwrap());
        assert!(matches!(result, Err(e) if e.contains("storage statistics scan failed")));
        assert_eq!(exec.scan_samples.hits.get(), 4);
    }

    #[test]
    fn samples_survive_unrelated_commits_but_observe_updates_and_deletes() {
        let (exec, _dir) = sample_executor();
        let check = |expected: &[&str], hits| {
            let result = rows(&exec, "SELECT id FROM t WHERE flag = 1 ORDER BY id");
            assert_eq!(
                result,
                expected
                    .iter()
                    .map(|id| vec![Some(id.to_string())])
                    .collect::<Vec<_>>()
            );
            assert_eq!(exec.scan_samples.hits.get(), hits);
        };
        check(&["1", "2"], 0);
        for sql in [
            "CREATE TABLE other (id INTEGER PRIMARY KEY)",
            "INSERT INTO other VALUES (1)",
        ] {
            exec.execute(&parse_sql(sql).unwrap()).unwrap();
        }
        check(&["1", "2"], 1);
        exec.execute(&parse_sql("UPDATE t SET flag = 1 WHERE id = 3").unwrap())
            .unwrap();
        check(&["1", "2", "3"], 1);
        check(&["1", "2", "3"], 2);
        exec.execute(&parse_sql("DELETE FROM t WHERE id = 2").unwrap())
            .unwrap();
        check(&["1", "3"], 2);
        check(&["1", "3"], 3);
        {
            let snapshot = exec.db.snapshot_guard();
            let tx = SqlExecutor::with_transaction(
                exec.db.clone(),
                exec.catalog.clone(),
                snapshot.sequence(),
                &HashMap::new(),
            );
            tx.execute(&parse_sql("DELETE FROM t WHERE id = 1").unwrap())
                .unwrap();
            assert_eq!(
                rows(&tx, "SELECT id FROM t WHERE flag = 1"),
                [vec![Some("3".into())]]
            );
            assert_eq!(tx.scan_samples.hits.get(), 0);
        }
        check(&["1", "3"], 4);
        assert_eq!(exec.scan_samples.refreshes.get(), 2);
    }

    #[test]
    fn samples_skip_explicit_snapshots_ttl_and_oversized_prefixes() {
        let (exec, _dir) = sample_executor();
        let sql = "EXPLAIN SELECT id FROM t WHERE flag = 1";
        let snapshot = exec.db.snapshot_guard();
        let pinned =
            SqlExecutor::with_snapshot(exec.db.clone(), exec.catalog.clone(), snapshot.sequence());
        rows(&pinned, sql);
        rows(&pinned, sql);
        assert_eq!(pinned.scan_samples.hits.get(), 0);
        let key = format!("{}4", exec.catalog.get_table("t").unwrap().row_prefix());
        let mut batch = WriteBatch::new();
        batch
            .set_with_ttl(&key, r#"{"id":"4","flag":"1"}"#.into(), 3600)
            .unwrap();
        exec.db.commit_batch(&batch).unwrap();
        rows(&exec, sql);
        rows(&exec, sql);
        assert_eq!(exec.scan_samples.hits.get(), 0);
        let mut batch = WriteBatch::new();
        batch
            .set(
                &key,
                format!(
                    r#"{{"id":"4","flag":"1","pad":"{}"}}"#,
                    "x".repeat(256 * 1024)
                ),
            )
            .unwrap();
        exec.db.commit_batch(&batch).unwrap();
        rows(&exec, sql);
        rows(&exec, sql);
        assert_eq!(exec.scan_samples.hits.get(), 0);
    }

    #[test]
    fn sample_cache_evicts_the_oldest_table() {
        let (exec, _dir) = sample_executor();
        for name in ["a", "b"] {
            exec.execute(
                &parse_sql(&format!("CREATE TABLE {name} (id INTEGER PRIMARY KEY)")).unwrap(),
            )
            .unwrap();
        }
        for _ in 0..3 {
            for table in ["t", "a", "b"] {
                rows(&exec, &format!("EXPLAIN SELECT id FROM {table}"));
            }
        }
        assert_eq!(exec.scan_samples.hits.get(), 0);
        for (name, hits) in [("t", 0), ("a", 0), ("b", 0), ("a", 1), ("t", 1)] {
            rows(&exec, &format!("EXPLAIN SELECT id FROM {name}"));
            assert_eq!(exec.scan_samples.hits.get(), hits);
        }
    }

    #[test]
    fn pgwire_truncated_statistics_do_not_extrapolate_a_sorted_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        let values = (1000..1160)
            .map(|id| format!("({id}, {})", i32::from(id < 1128)))
            .collect::<Vec<_>>()
            .join(",");
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, flag INTEGER)".to_owned(),
            format!("INSERT INTO t VALUES {values}"),
        ] {
            exec.execute(&parse_sql(&sql).unwrap()).unwrap();
        }
        let sql = "EXPLAIN ANALYZE SELECT id FROM t WHERE flag = 1";
        let scan = |expected| {
            let plan = rows(&exec, sql);
            assert!(
                plan.iter()
                    .flatten()
                    .flatten()
                    .any(|line| line.contains(&format!(
                        "Scan on t (est. rows={expected}, actual rows=128,"
                    ))),
                "{plan:?}"
            );
        };
        scan(128);
        exec.set_result_budget(10000, 32 * 1024 * 1024);
        scan(100);
        assert_eq!(exec.scan_samples.hits.get(), 0);
    }

    #[test]
    fn pgwire_limit_stops_before_unrequested_heap_values() {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let catalog = Arc::new(Catalog::new(db.clone()));
        let exec = SqlExecutor::new(db.clone(), catalog.clone());
        for sql in [
            "CREATE TABLE lazy_t (id INTEGER PRIMARY KEY)",
            "INSERT INTO lazy_t VALUES (1)",
        ] {
            exec.execute(&parse_sql(sql).unwrap()).unwrap();
        }
        let prefix = catalog.get_table("lazy_t").unwrap().row_prefix();
        let seq = db.snapshot();
        db.unregister_snapshot(seq);
        db.insert_replica_record(format!("{prefix}9").into_bytes(), seq, u64::MAX, 1, 0, 0);
        exec.set_result_budget(10000, 32 * 1024 * 1024);
        assert_eq!(
            rows(&exec, "SELECT id FROM lazy_t LIMIT 1"),
            vec![vec![Some("1".into())]]
        );
        let full = exec.execute(&parse_sql("SELECT id FROM lazy_t").unwrap());
        assert!(matches!(full, Err(e) if e.contains("storage")));
    }

    #[test]
    fn pgwire_filters_stream_but_blocking_operators_share_memory() {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join("manifest").to_str().unwrap(),
            dir.path().join("wal").to_str().unwrap(),
        )
        .unwrap();
        let exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        exec.execute(&parse_sql("CREATE TABLE many (id INTEGER PRIMARY KEY, v INTEGER)").unwrap())
            .unwrap();
        exec.execute(&parse_sql("CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)").unwrap())
            .unwrap();
        for start in (0..2048).step_by(128) {
            let values = (start..start + 128)
                .map(|i| format!("({i},{i})"))
                .collect::<Vec<_>>()
                .join(",");
            for table in ["many", "other"] {
                exec.execute(&parse_sql(&format!("INSERT INTO {table} VALUES {values}")).unwrap())
                    .unwrap();
            }
        }
        db.compact_sstables().unwrap();
        for sql in [
            "SELECT id FROM many LIMIT 1",
            "SELECT id FROM many WHERE v = 999 LIMIT 1",
        ] {
            let _scope = crate::volcano::begin_work(64 * 1024);
            exec.set_result_budget(10000, 32 * 1024 * 1024);
            let result = rows(&exec, sql);
            assert_eq!(result.len(), 1);
            if sql.contains("WHERE") {
                assert_eq!(result[0][0].as_deref(), Some("999"));
            }
        }
        {
            let _scope = crate::volcano::begin_work(64 * 1024);
            exec.set_result_budget(10000, 32 * 1024 * 1024);
            assert_eq!(
                rows(&exec, "SELECT COUNT(*), COUNT(v) FROM many")[0],
                vec![Some("2048".into()), Some("2048".into())]
            );
        }
        for sql in [
            "SELECT id FROM many ORDER BY v LIMIT 1",
            "SELECT SUM(v) FROM many",
            "SELECT v, COUNT(*) FROM many GROUP BY v",
            "EXPLAIN ANALYZE SELECT id FROM many ORDER BY v",
            "SELECT many.id FROM many JOIN other ON many.v = other.v LIMIT 1",
        ] {
            let _scope = crate::volcano::begin_work(64 * 1024);
            exec.set_result_budget(10000, 32 * 1024 * 1024);
            let result = exec.execute(&parse_sql(sql).unwrap());
            assert!(
                matches!(result, Err(e) if e.contains("working memory budget")),
                "{sql}"
            );
        }
        assert!(!crate::volcano::work_limited());
        exec.set_result_budget(10000, 32 * 1024 * 1024);
        assert_eq!(
            rows(&exec, "SELECT COUNT(*) FROM many")[0][0].as_deref(),
            Some("2048")
        );
    }

    #[test]
    fn query_tree_shares_limits_and_writes_check_timeout_before_commit() {
        let dir = tempfile::tempdir().expect("database");
        let db = OmniKV::open(
            dir.path().join("manifest.json").to_str().expect("path"),
            dir.path().join("wal").to_str().expect("path"),
        )
        .expect("open");
        let mut exec = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        for sql in [
            "CREATE TABLE budget_t (id INTEGER PRIMARY KEY)",
            "INSERT INTO budget_t VALUES (1),(2)",
        ] {
            exec.execute(&parse_sql(sql).expect("parse"))
                .expect("setup");
        }
        for (sql, cap, bytes) in [
            (
                "SELECT id FROM budget_t UNION ALL SELECT 3 LIMIT 1",
                2,
                4096,
            ),
            (
                "SELECT id FROM budget_t WHERE id IN (SELECT id FROM budget_t)",
                3,
                4096,
            ),
            ("SELECT 'abc' UNION SELECT 'def'", 10, 120),
        ] {
            exec.set_result_budget(cap, bytes);
            let result = exec.execute(&parse_sql(sql).expect("parse"));
            assert!(
                matches!(result,Err(e) if e.contains("result budget")),
                "{sql}"
            );
        }
        exec.set_result_budget(10, 4096);
        exec.execute(&parse_sql("CREATE TABLE bool_t (id BOOLEAN PRIMARY KEY)").expect("parse"))
            .expect("setup");
        assert!(
            matches!(exec.execute(&parse_sql("INSERT INTO bool_t VALUES ('t'),(TRUE)").expect("parse")),Err(e) if e.contains("duplicate key"))
        );

        exec.set_query_timeout(Some(std::time::Duration::from_nanos(1)));
        assert!(
            exec.execute(&parse_sql("INSERT INTO budget_t VALUES (3)").expect("parse"))
                .is_err()
        );
        exec.set_query_timeout(None);
        assert_eq!(rows(&exec, "SELECT id FROM budget_t").len(), 2);
    }

    /// The catalog and row scan in one migration must use the same MVCC
    /// sequence. A commit that lands between them may contain typed rows;
    /// decoding those rows with legacy rules silently turns literal "NULL"
    /// text into SQL NULL.
    #[test]
    fn migration_uses_one_read_sequence_for_catalog_and_rows() {
        let _test_guard = migration_test_lock().lock().expect("migration test lock");
        let dir = tempfile::tempdir().expect("temporary database directory");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open database");

        let legacy = legacy_table();
        let typed = TableDef {
            row_format: RowFormat::Typed,
            ..legacy.clone()
        };
        let mut initial = WriteBatch::new();
        let (catalog_key, legacy_manifest) =
            Catalog::staged_create_entry(&legacy).expect("serialize legacy catalog");
        initial
            .set(&catalog_key, legacy_manifest)
            .expect("stage legacy catalog");
        initial
            .set(
                "\u{0}T\u{0}legacy_t\u{0}1",
                r#"{"id":"1","v":"NULL"}"#.to_string(),
            )
            .expect("stage legacy row");
        db.commit_batch(&initial).expect("commit legacy database");

        // Pause the migrating executor after it has read Legacy from the
        // catalog but before it scans rows. The direct batch below simulates
        // another executor completing the migration in that exact window.
        let (entered_tx, entered_rx) = channel();
        let (release_tx, release_rx) = channel();
        let hook = Arc::new(MigrationCatalogHook {
            table: "legacy_t".into(),
            armed: std::sync::atomic::AtomicBool::new(true),
            entered: entered_tx,
            release: std::sync::Mutex::new(release_rx),
        });
        *migration_catalog_hook_slot()
            .lock()
            .expect("migration hook lock") = Some(hook);

        let worker_db = db.clone();
        let worker = std::thread::spawn(move || {
            let executor =
                SqlExecutor::new(worker_db.clone(), Arc::new(Catalog::new(worker_db.clone())));
            executor.execute(
                &parse_sql("INSERT INTO legacy_t (id, v) VALUES (3, 'x')")
                    .expect("parse migration write"),
            )
        });

        let entered = entered_rx.recv_timeout(Duration::from_secs(1)).is_ok();

        // This is a fully typed row: under RowFormat::Typed, the literal
        // string "NULL" must remain text rather than becoming JSON null.
        if entered {
            let mut concurrent = WriteBatch::new();
            let (_, typed_manifest) =
                Catalog::staged_create_entry(&typed).expect("serialize typed catalog");
            concurrent
                .set(&catalog_key, typed_manifest)
                .expect("stage typed catalog");
            concurrent
                .set(
                    "\u{0}T\u{0}legacy_t\u{0}2",
                    r#"{"id":"2","v":"NULL"}"#.to_string(),
                )
                .expect("stage typed row");
            db.commit_batch(&concurrent)
                .expect("commit concurrent typed migration");
        }
        release_tx.send(()).expect("release migration worker");
        worker
            .join()
            .expect("migration worker did not panic")
            .expect("migration write failed");
        *migration_catalog_hook_slot()
            .lock()
            .expect("migration hook lock") = None;
        assert!(
            entered,
            "migration worker did not reach the synchronization hook"
        );

        let verifier = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        assert_eq!(
            rows(&verifier, "SELECT id FROM legacy_t WHERE v = 'NULL'"),
            vec![vec![Some("2".into())]],
            "the concurrent typed literal must not be decoded with legacy NULL rules"
        );
        assert_eq!(
            rows(&verifier, "SELECT id FROM legacy_t WHERE v IS NULL"),
            vec![vec![Some("1".into())]],
            "the original legacy NULL must remain SQL NULL after migration"
        );
    }

    /// Two SQL writers with stale legacy catalogs must serialize the first
    /// migration. The second writer waits for the table lock, refreshes its
    /// snapshot, and writes a typed literal instead of attempting a second
    /// legacy rewrite.
    #[test]
    fn concurrent_legacy_migrations_serialize_per_table() {
        let _test_guard = migration_test_lock().lock().expect("migration test lock");
        let dir = tempfile::tempdir().expect("temporary database directory");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open database");

        let legacy = legacy_table();
        let mut initial = WriteBatch::new();
        let (catalog_key, legacy_manifest) =
            Catalog::staged_create_entry(&legacy).expect("serialize legacy catalog");
        initial
            .set(&catalog_key, legacy_manifest)
            .expect("stage legacy catalog");
        initial
            .set(
                "\u{0}T\u{0}legacy_t\u{0}1",
                r#"{"id":"1","v":"NULL"}"#.to_string(),
            )
            .expect("stage legacy row");
        db.commit_batch(&initial).expect("commit legacy database");

        let first = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let second = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let (entered_tx, entered_rx) = channel();
        let (release_tx, release_rx) = channel();
        let hook = Arc::new(MigrationCatalogHook {
            table: "legacy_t".into(),
            armed: std::sync::atomic::AtomicBool::new(true),
            entered: entered_tx,
            release: std::sync::Mutex::new(release_rx),
        });
        *migration_catalog_hook_slot()
            .lock()
            .expect("migration hook lock") = Some(hook.clone());

        let first_thread = std::thread::spawn(move || {
            first.execute(
                &parse_sql("INSERT INTO legacy_t (id, v) VALUES (3, 'x')")
                    .expect("parse first migration"),
            )
        });
        let first_entered = entered_rx.recv_timeout(Duration::from_secs(1)).is_ok();

        let (ready_tx, ready_rx) = channel();
        let (done_tx, done_rx) = channel();
        let second_thread = std::thread::spawn(move || {
            ready_tx.send(()).expect("signal second writer");
            let result = second.execute(
                &parse_sql("INSERT INTO legacy_t (id, v) VALUES (4, 'NULL')")
                    .expect("parse second migration"),
            );
            done_tx.send(()).expect("signal second completion");
            result
        });
        ready_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("second writer did not start");
        let completed_before_release =
            first_entered && done_rx.recv_timeout(Duration::from_millis(100)).is_ok();

        release_tx.send(()).expect("release first migration");
        first_thread
            .join()
            .expect("first migration worker panicked")
            .expect("first migration failed");
        second_thread
            .join()
            .expect("second migration worker panicked")
            .expect("second migration failed");
        *migration_catalog_hook_slot()
            .lock()
            .expect("migration hook lock") = None;

        assert!(
            first_entered,
            "first migration worker did not reach the synchronization hook"
        );
        assert!(
            !completed_before_release,
            "the second writer completed while the first writer held the table lock"
        );
        let verifier = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        assert_eq!(
            rows(&verifier, "SELECT id FROM legacy_t WHERE v = 'NULL'"),
            vec![vec![Some("4".into())]],
            "the second writer must use typed NULL-literal semantics"
        );
        assert_eq!(
            rows(&verifier, "SELECT id FROM legacy_t WHERE v IS NULL"),
            vec![vec![Some("1".into())]],
            "the original legacy NULL must remain SQL NULL"
        );
    }

    /// Autocommit primary-key validation is serialized with the commit, so
    /// two concurrent inserts cannot both observe the key as unoccupied.
    #[test]
    fn concurrent_autocommit_inserts_reject_duplicate_primary_key() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open database");
        let setup = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        setup
            .execute(
                &parse_sql("CREATE TABLE unique_t (id INTEGER PRIMARY KEY, v TEXT)")
                    .expect("parse create"),
            )
            .expect("create table");

        let first = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let second = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let start = Arc::new(Barrier::new(3));
        let first_start = start.clone();
        let first_thread = std::thread::spawn(move || {
            first_start.wait();
            first.execute(
                &parse_sql("INSERT INTO unique_t (id, v) VALUES (1, 'a')")
                    .expect("parse first insert"),
            )
        });
        let second_start = start.clone();
        let second_thread = std::thread::spawn(move || {
            second_start.wait();
            second.execute(
                &parse_sql("INSERT INTO unique_t (id, v) VALUES (1, 'b')")
                    .expect("parse second insert"),
            )
        });
        start.wait();

        let first_result = first_thread
            .join()
            .expect("first duplicate insert worker panicked");
        let second_result = second_thread
            .join()
            .expect("second duplicate insert worker panicked");
        let error = match (first_result, second_result) {
            (Err(error), Ok(_)) | (Ok(_), Err(error)) => error,
            (Ok(_), Ok(_)) => panic!("both duplicate inserts committed"),
            (Err(first_error), Err(second_error)) => {
                panic!("both duplicate inserts failed: {first_error}; {second_error}")
            }
        };
        assert!(
            error.contains("duplicate key"),
            "the losing insert must report a duplicate key: {error}"
        );

        let verifier = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db)));
        assert_eq!(
            rows(&verifier, "SELECT id FROM unique_t"),
            vec![vec![Some("1".into())]],
            "the primary key must have one visible row"
        );
    }

    /// A storage failure after migration planning must not make the executor's
    /// cache claim that the legacy catalog was committed as typed.
    #[test]
    fn failed_migration_commit_does_not_update_catalog_cache() {
        let dir = tempfile::tempdir().expect("temporary database directory");
        let manifest = dir.path().join("manifest.json");
        let wal = dir.path().join("wal.bin");
        let db = OmniKV::open(
            manifest.to_str().expect("manifest path"),
            wal.to_str().expect("wal path"),
        )
        .expect("open database");

        let legacy = legacy_table();
        let mut initial = WriteBatch::new();
        let (catalog_key, legacy_manifest) =
            Catalog::staged_create_entry(&legacy).expect("serialize legacy catalog");
        initial
            .set(&catalog_key, legacy_manifest)
            .expect("stage legacy catalog");
        initial
            .set(
                "\u{0}T\u{0}legacy_t\u{0}1",
                r#"{"id":"1","v":"NULL"}"#.to_string(),
            )
            .expect("stage legacy row");
        for i in 0..3 {
            let mut batch = WriteBatch::new();
            batch
                .set(&format!("\u{0}ZSTALL\u{0}{i}"), format!("value-{i}"))
                .expect("stage stall marker");
            db.commit_batch(&batch).expect("commit stall marker");
            db.compact_sstables().expect("flush stall marker");
        }
        assert_eq!(db.sstable_count(), 3, "the test must reach write stall");
        db.set_compaction_policy(crate::CompactionPolicy {
            l0_compaction_trigger: 1,
            l1_compaction_trigger: 1,
            l0_write_stall_threshold: 4,
            write_stall_wait_attempts: 0,
            write_stall_wait_ms: 0,
        })
        .expect("set preflight write policy");
        db.commit_batch(&initial).expect("commit legacy database");
        db.set_compaction_policy(crate::CompactionPolicy {
            l0_compaction_trigger: 1,
            l1_compaction_trigger: 1,
            l0_write_stall_threshold: 3,
            write_stall_wait_attempts: 0,
            write_stall_wait_ms: 0,
        })
        .expect("set write-stall test policy");

        let executor = SqlExecutor::new(db.clone(), Arc::new(Catalog::new(db.clone())));
        let error = match executor.execute(
            &parse_sql("INSERT INTO legacy_t (id, v) VALUES (2, 'x')")
                .expect("parse failed migration"),
        ) {
            Err(error) => error,
            Ok(_) => panic!("the configured write stall must reject the migration commit"),
        };
        assert!(
            error.contains("WriteStall"),
            "unexpected storage error: {error}"
        );
        assert_eq!(
            executor
                .catalog
                .get_table("legacy_t")
                .expect("cached legacy table")
                .row_format,
            RowFormat::Legacy,
            "a failed commit must not update the catalog cache"
        );
    }
}
