//! Cost-Based Query Optimizer for OmniKV
//!
//! Transforms parsed SQL ASTs into optimized query plans by:
//! - Estimating table cardinality and selectivity
//! - Choosing between full-scan vs index-scan access paths
//! - Reordering JOIN operands by estimated cost (smaller table as build side)
//! - Pushing WHERE predicates down before JOINs
//! - Pruning unnecessary columns early
//!
//! The optimizer produces a `QueryPlan` tree that the executor walks.

use crate::catalog::{Catalog, ColumnType, RowFormat, TableDef};
use crate::secondary_index::{IndexCatalog, IndexDefinition};
use crate::sql::{
    AggFunc, CmpOp, FromClause, JoinType, OrderByItem, SelectColumn, SqlStatement, SqlValue,
    WhereExpr, parse_sql,
};
use crate::volcano::ColumnTypeMap;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

#[path = "scan_estimate.rs"]
mod scan_estimate;
pub(crate) use scan_estimate::SampleCache;
use scan_estimate::{ScanCounts, ScanStats, TableSample};

// ─── Table Statistics ───────────────────────────────────────────────────────

/// Per-column histogram for selectivity estimation.
#[derive(Debug, Clone)]
pub struct ColumnHistogram {
    pub column: String,
    pub distinct_count: u64,
    pub null_fraction: f64,
    pub most_common: Vec<(String, f64)>, // (value, frequency)
}

/// Lightweight statistics for cost estimation.
#[derive(Debug, Clone)]
pub struct TableStats {
    pub table_name: String,
    pub row_count: u64,
    pub avg_row_bytes: u64,
    pub indexes: Vec<IndexDefinition>,
    pub histograms: Vec<ColumnHistogram>,
    /// Declared primary key; decides whether an equality predicate can be
    /// answered by a single-row key lookup.
    pub primary_key: String,
    /// Declared primary key column type (when known from catalog).
    pub pk_type: Option<ColumnType>,
    /// Table NULL/key row format (when known from catalog).
    pub row_format: RowFormat,
}

impl TableStats {
    pub fn estimated_pages(&self) -> u64 {
        let total_bytes = self.row_count * self.avg_row_bytes;
        (total_bytes / 4096).max(1)
    }

    /// Get NDV (number of distinct values) for a column.
    pub fn ndv(&self, column: &str) -> Option<u64> {
        self.histograms
            .iter()
            .find(|h| h.column.eq_ignore_ascii_case(column))
            .map(|h| h.distinct_count)
    }
}

/// Collects table statistics from the catalog + storage engine.
pub fn gather_stats(
    catalog: &Catalog,
    index_catalog: Option<&IndexCatalog>,
    db: &crate::OmniKV,
) -> std::collections::HashMap<String, TableStats> {
    gather_stats_at(catalog, index_catalog, db, db.get_seq())
}

/// Collects table statistics from a caller-selected MVCC sequence. Query
/// planning must use the same read point as execution; otherwise a stale
/// catalog or a concurrent write can change estimates and row-format
/// decoding halfway through one statement.
pub fn gather_stats_at(
    catalog: &Catalog,
    index_catalog: Option<&IndexCatalog>,
    db: &crate::OmniKV,
    seq: u64,
) -> std::collections::HashMap<String, TableStats> {
    gather_stats_at_checked(catalog, index_catalog, db, seq).unwrap_or_default()
}

/// Collects statistics at a caller-selected MVCC sequence and preserves
/// storage/decode failures. SQL planning uses this checked form so a corrupt
/// table cannot be treated as an empty or default-sized table merely because
/// statistics collection failed.
pub fn gather_stats_at_checked(
    catalog: &Catalog,
    index_catalog: Option<&IndexCatalog>,
    db: &crate::OmniKV,
    seq: u64,
) -> Result<std::collections::HashMap<String, TableStats>, String> {
    let tables = catalog
        .list_tables()
        .into_iter()
        .filter_map(|name| catalog.get_table(&name));
    Ok(gather_table_stats_at(tables, index_catalog, db, seq, 128, None, None)?.stats)
}

const DEFAULT_ROW_ESTIMATE: u64 = 1000;

fn streaming_limit(stmt: &SqlStatement) -> Option<usize> {
    let SqlStatement::Select {
        columns,
        from: FromClause::Table(_),
        group_by,
        order_by,
        limit: Some(limit),
        offset,
        having: None,
        ..
    } = stmt
    else {
        return None;
    };
    (group_by.is_empty()
        && order_by.is_empty()
        && columns.iter().all(|column| {
            matches!(
                column.unwrap_alias(),
                SelectColumn::Star | SelectColumn::Named(_) | SelectColumn::Qualified(..)
            )
        }))
    .then(|| {
        if *limit == 0 {
            0
        } else {
            limit.saturating_add(offset.unwrap_or(0))
        }
    })
}

pub(crate) fn gather_table_stats_at(
    tables: impl IntoIterator<Item = TableDef>,
    index_catalog: Option<&IndexCatalog>,
    db: &crate::OmniKV,
    seq: u64,
    sample_limit: usize,
    query: Option<&SqlStatement>,
    cache: Option<&SampleCache>,
) -> Result<Optimizer, String> {
    let mut stats = HashMap::new();
    let mut estimates = HashMap::new();
    let scan_limit = query.and_then(streaming_limit);
    for table in tables {
        let table_name = table.name.to_lowercase();
        if let std::collections::hash_map::Entry::Vacant(entry) = stats.entry(table_name.clone()) {
            let filter = match query {
                Some(SqlStatement::Select {
                    from, where_clause, ..
                }) => scan_filter(from, &table.name, where_clause.as_ref()),
                _ => None,
            };
            let indexes: Vec<IndexDefinition> = if let Some(ic) = index_catalog {
                ic.indexes_for_namespace(
                    &table.name,
                    crate::secondary_index::IndexNamespace::Sql,
                )
                    .into_iter()
                    .filter(|definition| {
                        ic.is_ready(definition.id)
                            && table.row_format == crate::catalog::RowFormat::Typed
                            && definition
                                .fields
                                .first()
                                .is_some_and(|(field, field_type)| {
                                    table
                                        .columns
                                        .iter()
                                        .find(|col| col.name.eq_ignore_ascii_case(field))
                                        .is_some_and(|col| {
                                            matches!(
                                                (&col.col_type, field_type),
                                                (
                                                    crate::catalog::ColumnType::Integer,
                                                    crate::secondary_index::IndexFieldType::Integer,
                                                ) | (
                                                    crate::catalog::ColumnType::Float,
                                                    crate::secondary_index::IndexFieldType::Float,
                                                )
                                            ) || (!col.col_type.is_numeric()
                                                && *field_type
                                                    == crate::secondary_index::IndexFieldType::String)
                                        })
                                })
                    })
                    .cloned()
                    .collect()
            } else {
                vec![]
            };

            let pk_type = table
                .columns
                .iter()
                .find(|col| col.name.eq_ignore_ascii_case(&table.primary_key))
                .map(|col| col.col_type.clone());
            let filter = filter.filter(|predicate| {
                Optimizer::point_lookup(
                    &table.name,
                    &table.primary_key,
                    pk_type.as_ref(),
                    table.row_format,
                    predicate,
                )
                .is_none()
            });
            let candidates = filter
                .as_deref()
                .map(|expr| index_options(&indexes, &table.name, expr))
                .transpose()?
                .unwrap_or_default();
            let ScanStats {
                row_count,
                avg_row_bytes,
                histograms,
                counts,
            } = TableSample::load(
                &table,
                db,
                seq,
                sample_limit,
                cache,
                filter.is_some(),
                |sample| {
                    sample.estimate(
                        &table,
                        filter.as_deref(),
                        &candidates,
                        query.is_none(),
                        scan_limit,
                    )
                },
            )?;
            if let Some(counts) = counts {
                estimates.insert(table_name.clone(), counts);
            }
            entry.insert(TableStats {
                table_name,
                row_count,
                avg_row_bytes,
                indexes,
                histograms,
                primary_key: table.primary_key.clone(),
                pk_type,
                row_format: table.row_format,
            });
        }
    }
    Ok(Optimizer { stats, estimates })
}

// ─── Query Plan Nodes ───────────────────────────────────────────────────────

/// Physical access strategies.
#[derive(Debug, Clone)]
pub enum AccessMethod {
    /// Full sequential scan of the table.
    SeqScan,
    /// Index scan using a specific index.
    IndexScan { index_name: String, index_id: u32 },
    /// Primary key point lookup.
    PkLookup { key_value: String },
}

/// A physical query plan node.
#[derive(Debug, Clone)]
pub enum PlanNode {
    /// Scan a single table.
    Scan {
        table: String,
        access: AccessMethod,
        filter: Option<WhereExpr>,
        estimated_rows: u64,
        estimated_cost: f64,
    },
    /// Hash join two children.
    HashJoin {
        left: Box<PlanNode>,
        right: Box<PlanNode>,
        join_type: JoinType,
        on_left_col: String,
        on_right_col: String,
        left_table: String,
        right_table: String,
        estimated_rows: u64,
        estimated_cost: f64,
    },
    /// Filter rows from a child.
    Filter {
        child: Box<PlanNode>,
        predicate: WhereExpr,
        estimated_rows: u64,
        estimated_cost: f64,
    },
    /// Project columns from a child.
    Project {
        child: Box<PlanNode>,
        columns: Vec<SelectColumn>,
    },
    /// Sort rows.
    Sort {
        child: Box<PlanNode>,
        order_by: Vec<OrderByItem>,
        estimated_cost: f64,
    },
    /// Limit output rows.
    Limit { child: Box<PlanNode>, count: usize },
    /// Group + aggregate.
    Aggregate {
        child: Box<PlanNode>,
        group_by: Vec<String>,
        aggregates: Vec<SelectColumn>,
        estimated_rows: u64,
    },
}

impl PlanNode {
    pub(crate) fn can_skip_scan(&self, catalog: &Catalog) -> bool {
        matches!(self, Self::Scan { table, .. } if catalog.get_table(table).is_some())
    }

    pub fn estimated_rows(&self) -> u64 {
        match self {
            Self::Scan { estimated_rows, .. } => *estimated_rows,
            Self::HashJoin { estimated_rows, .. } => *estimated_rows,
            Self::Filter { estimated_rows, .. } => *estimated_rows,
            Self::Project { child, .. } => child.estimated_rows(),
            Self::Sort { child, .. } => child.estimated_rows(),
            Self::Limit { child, count } => child.estimated_rows().min(*count as u64),
            Self::Aggregate { estimated_rows, .. } => *estimated_rows,
        }
    }

    pub fn estimated_cost(&self) -> f64 {
        match self {
            Self::Scan { estimated_cost, .. } => *estimated_cost,
            Self::HashJoin { estimated_cost, .. } => *estimated_cost,
            Self::Filter { estimated_cost, .. } => *estimated_cost,
            Self::Project { child, .. } => child.estimated_cost(),
            Self::Sort { estimated_cost, .. } => *estimated_cost,
            Self::Limit { child, .. } => child.estimated_cost(),
            Self::Aggregate { child, .. } => child.estimated_cost() * 1.2,
        }
    }

    /// The column types this plan produces, keyed by both the bare name and
    /// `table.column`, so a predicate above a join compares by the column's
    /// affinity and a qualified name resolves to the table it names.
    pub fn output_types(&self, catalog: &Arc<Catalog>) -> ColumnTypeMap {
        let mut map = ColumnTypeMap::new();
        self.collect_types(catalog, &mut map);
        map
    }

    fn collect_types(&self, catalog: &Arc<Catalog>, map: &mut ColumnTypeMap) {
        match self {
            Self::Scan { table, .. } => {
                let Some(table) = catalog.get_table(table) else {
                    return;
                };
                for c in &table.columns {
                    // A bare clash keeps the leftmost (build) table's type,
                    // matching the row key the bare name resolves to.
                    map.entry(c.name.clone()).or_insert(c.col_type.clone());
                    map.insert(format!("{}.{}", table.name, c.name), c.col_type.clone());
                }
            }
            Self::HashJoin { left, right, .. } => {
                left.collect_types(catalog, map);
                right.collect_types(catalog, map);
            }
            Self::Filter { child, .. }
            | Self::Project { child, .. }
            | Self::Sort { child, .. }
            | Self::Limit { child, .. } => {
                child.collect_types(catalog, map);
            }
            // An aggregate keeps the grouped columns and emits one column
            // per aggregate, so a sort above it still sees real types
            // instead of falling back to the numeric-looking heuristic.
            Self::Aggregate {
                child, aggregates, ..
            } => {
                let mut child_types = ColumnTypeMap::new();
                child.collect_types(catalog, &mut child_types);
                for col in aggregates {
                    match col.unwrap_alias() {
                        SelectColumn::Named(n) => {
                            if let Some(t) = crate::volcano::type_lookup(&child_types, n) {
                                map.insert(n.clone(), t.clone());
                            }
                        }
                        SelectColumn::Qualified(t, n) => {
                            let key = format!("{t}.{n}");
                            if let Some(v) = crate::volcano::type_lookup(&child_types, &key)
                                .or_else(|| crate::volcano::type_lookup(&child_types, n))
                            {
                                map.insert(key, v.clone());
                                map.entry(n.clone()).or_insert_with(|| v.clone());
                            }
                        }
                        SelectColumn::Aggregate(func, target) => {
                            let name =
                                format!("{}({})", format!("{:?}", func).to_lowercase(), target);
                            let ty = match func {
                                AggFunc::Count => ColumnType::Integer,
                                AggFunc::Sum | AggFunc::Avg => {
                                    crate::volcano::type_lookup(&child_types, target)
                                        .cloned()
                                        .unwrap_or(ColumnType::Integer)
                                }
                                AggFunc::Min | AggFunc::Max => {
                                    crate::volcano::type_lookup(&child_types, target)
                                        .cloned()
                                        .unwrap_or(ColumnType::Text)
                                }
                            };
                            map.insert(name, ty);
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

// ─── Cost Model Constants ───────────────────────────────────────────────────

// Compare scan costs in hundredths so rounding cannot break ties.
const SEQ_SCAN_COST_PER_ROW: u128 = 100;
const INDEX_SEEK_COST: u128 = 100;
const INDEX_SCAN_COST_PER_ROW: u128 = 25;
const PK_LOOKUP_COST: u128 = 100;
const FILTER_COST_PER_ROW: u128 = 10;

fn cost_units(hundredths: u128) -> f64 {
    hundredths as f64 / 100.0
}

const HASH_BUILD_COST_PER_ROW: f64 = 2.0;
const HASH_PROBE_COST_PER_ROW: f64 = 0.1;
const SORT_COST_FACTOR: f64 = 2.0; // N * log2(N) * factor

// ─── Selectivity Estimation ─────────────────────────────────────────────────

/// Estimate selectivity, optionally using histogram data.
pub fn estimate_selectivity(expr: &WhereExpr) -> f64 {
    estimate_selectivity_with_stats(expr, None)
}

/// Estimate selectivity using histogram when available.
pub fn estimate_selectivity_with_stats(expr: &WhereExpr, stats: Option<&TableStats>) -> f64 {
    truth_fractions(expr, stats).0.clamp(0.0, 1.0)
}

// Track TRUE and FALSE separately. UNKNOWN stays UNKNOWN under NOT.
fn truth_fractions(expr: &WhereExpr, stats: Option<&TableStats>) -> (f64, f64) {
    let histogram = |column: &str| {
        stats.and_then(|st| st.histograms.iter().find(|h| h.column == bare_name(column)))
    };
    match expr {
        WhereExpr::Comparison { column, op, value } => {
            if matches!(value, SqlValue::Null) {
                return (0.0, 0.0);
            }
            let h = histogram(column);
            let present = h.map_or(1.0, |h| 1.0 - h.null_fraction);
            let frequency = h.map_or(0.1, |h| 1.0 / h.distinct_count.max(1) as f64);
            let fraction = match op {
                CmpOp::Eq => frequency,
                CmpOp::Ne => 1.0 - frequency,
                CmpOp::Lt | CmpOp::Gt | CmpOp::Lte | CmpOp::Gte => 0.33,
                CmpOp::Like => 0.25,
            };
            (present * fraction, present * (1.0 - fraction))
        }
        WhereExpr::And(a, b) => {
            let (at, af) = truth_fractions(a, stats);
            let (bt, bf) = truth_fractions(b, stats);
            (at * bt, af + bf - af * bf)
        }
        WhereExpr::Or(a, b) => {
            let (at, af) = truth_fractions(a, stats);
            let (bt, bf) = truth_fractions(b, stats);
            (at + bt - at * bt, af * bf)
        }
        WhereExpr::Not(inner) => {
            let (yes, no) = truth_fractions(inner, stats);
            (no, yes)
        }
        WhereExpr::IsNull(col) | WhereExpr::IsNotNull(col) => {
            let nulls = histogram(col).map_or(0.05, |h| h.null_fraction);
            if matches!(expr, WhereExpr::IsNull(_)) {
                (nulls, 1.0 - nulls)
            } else {
                (1.0 - nulls, nulls)
            }
        }
        WhereExpr::In(col, values) => {
            if values.is_empty() {
                return (0.0, 1.0);
            }
            let present = histogram(col).map_or(1.0, |h| 1.0 - h.null_fraction);
            let count = values
                .iter()
                .filter(|v| !matches!(v, SqlValue::Null))
                .count();
            let yes = present * (count as f64 * 0.1).min(0.8);
            (
                yes,
                if count == values.len() {
                    present - yes
                } else {
                    0.0
                },
            )
        }
        WhereExpr::InSubquery(_, _) => (0.5, 0.5),
    }
}

// ─── Column Extraction (for pruning) ────────────────────────────────────────

/// The column name without its `table.` qualifier.
fn bare_name(col: &str) -> &str {
    crate::sql::bare_column_name(col)
}

/// Split a WHERE clause into conjuncts (AND-separated predicates).
fn split_conjuncts(expr: &WhereExpr) -> Vec<WhereExpr> {
    match expr {
        WhereExpr::And(a, b) => {
            let mut parts = split_conjuncts(a);
            parts.extend(split_conjuncts(b));
            parts
        }
        other => vec![other.clone()],
    }
}

/// Rebuild a WHERE from conjuncts (ANDs them back together).
fn conjuncts_to_expr(parts: &[WhereExpr]) -> Option<WhereExpr> {
    if parts.is_empty() {
        return None;
    }
    let mut result = parts[0].clone();
    for part in &parts[1..] {
        result = WhereExpr::And(Box::new(result), Box::new(part.clone()));
    }
    Some(result)
}

/// The conjuncts of `where_clause` that a scan of `table` may evaluate
/// safely: every column is qualified to `table`. Unqualified conjuncts are
/// ambiguous across the join, so they ride above it and the combined row's
/// keys pick the binding there.
fn conjuncts_owned_by(where_clause: Option<&WhereExpr>, table: &str) -> Option<WhereExpr> {
    let expr = where_clause?;
    let owned = split_conjuncts(expr)
        .into_iter()
        .filter(|pred| {
            let cols = extract_where_columns(Some(pred));
            !cols.is_empty()
                && cols.iter().all(|c| {
                    crate::sql::split_unquoted_dot(c)
                        .is_some_and(|(qual, _)| qual.eq_ignore_ascii_case(table))
                })
        })
        .collect::<Vec<_>>();
    conjuncts_to_expr(&owned)
}

// Pushing a predicate into the nullable side of an outer join changes IS NULL results.
fn scan_filter<'a>(
    from: &FromClause,
    table: &str,
    filter: Option<&'a WhereExpr>,
) -> Option<Cow<'a, WhereExpr>> {
    match from {
        FromClause::Table(_) => filter.map(Cow::Borrowed),
        FromClause::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let preserved = match join_type {
                JoinType::Inner => true,
                JoinType::Left => table.eq_ignore_ascii_case(left),
                JoinType::Right => table.eq_ignore_ascii_case(right),
            };
            if preserved {
                conjuncts_owned_by(filter, table).map(Cow::Owned)
            } else {
                None
            }
        }
    }
}

/// Extract all column names needed by a SELECT query.
pub fn extract_needed_columns(
    columns: &[SelectColumn],
    where_clause: Option<&WhereExpr>,
    order_by: &[OrderByItem],
    group_by: &[String],
) -> Vec<String> {
    let mut needed = Vec::new();

    for col in columns {
        match col.unwrap_alias() {
            SelectColumn::Star => return vec![], // need all columns
            SelectColumn::Named(n) => needed.push(n.clone()),
            SelectColumn::Qualified(_, n) => needed.push(n.clone()),
            SelectColumn::Aggregate(_, target) => needed.push(target.clone()),
            SelectColumn::WindowFunc { order_by: ob, .. } => needed.push(ob.clone()),
            SelectColumn::Aliased(..) => unreachable!("unwrap_alias removes all alias layers"),
        }
    }

    if let Some(expr) = where_clause {
        needed.extend(extract_where_columns(Some(expr)));
    }
    for item in order_by {
        needed.push(item.column.clone());
    }
    needed.extend(group_by.iter().cloned());

    needed.sort();
    needed.dedup();
    needed
}

// ─── Optimizer ──────────────────────────────────────────────────────────────

/// The query optimizer. Transforms SQL ASTs into physical plans.
pub struct Optimizer {
    stats: std::collections::HashMap<String, TableStats>,
    estimates: HashMap<String, ScanCounts>,
}

impl Optimizer {
    pub fn new(stats: std::collections::HashMap<String, TableStats>) -> Self {
        Self {
            stats,
            estimates: HashMap::new(),
        }
    }

    /// Optimize a SELECT statement into a physical plan.
    pub fn optimize(&self, stmt: &SqlStatement) -> Result<PlanNode, String> {
        if let SqlStatement::Explain(inner) = stmt {
            return self.optimize(inner);
        }
        let SqlStatement::Select {
            columns,
            from,
            where_clause,
            group_by,
            order_by,
            limit,
            ..
        } = stmt
        else {
            return Err("Optimizer only handles SELECT queries".into());
        };
        let where_clause = where_clause.as_ref();
        let limit = *limit;
        let scan_limit = streaming_limit(stmt);
        let mut plan = self.plan_from(from, where_clause, scan_limit)?;

        // 2. Add filter if not already pushed into scan
        if let Some(expr) = where_clause
            && !self.filter_pushed_to_scan(from, expr)
        {
            let input_rows = plan.estimated_rows();
            let sel = estimate_selectivity(expr);
            let est_rows = (input_rows as f64 * sel) as u64;
            plan = PlanNode::Filter {
                estimated_cost: plan.estimated_cost()
                    + cost_units(u128::from(input_rows) * FILTER_COST_PER_ROW),
                child: Box::new(plan),
                predicate: expr.clone(),
                estimated_rows: est_rows.max(1),
            };
        }

        // 3. Aggregate
        if !group_by.is_empty()
            || columns
                .iter()
                .any(|c| matches!(c.unwrap_alias(), SelectColumn::Aggregate(..)))
        {
            let est_groups = if group_by.is_empty() {
                1
            } else {
                (plan.estimated_rows() as f64 * 0.1) as u64 // rough: 10% distinct groups
            };
            plan = PlanNode::Aggregate {
                child: Box::new(plan),
                group_by: group_by.clone(),
                aggregates: columns.clone(),
                estimated_rows: est_groups.max(1),
            };
        }

        // 4. Sort
        if !order_by.is_empty() {
            let n = plan.estimated_rows() as f64;
            let sort_cost = if n > 1.0 {
                n * n.log2() * SORT_COST_FACTOR
            } else {
                0.0
            };
            plan = PlanNode::Sort {
                estimated_cost: plan.estimated_cost() + sort_cost,
                child: Box::new(plan),
                order_by: order_by.clone(),
            };
        }

        // 5. Limit
        if let Some(lim) = limit {
            plan = PlanNode::Limit {
                child: Box::new(plan),
                count: lim,
            };
        }

        // 6. Project
        plan = PlanNode::Project {
            child: Box::new(plan),
            columns: columns.clone(),
        };

        Ok(plan)
    }

    /// Build access plan for FROM clause.
    fn plan_from(
        &self,
        from: &FromClause,
        where_clause: Option<&WhereExpr>,
        scan_limit: Option<usize>,
    ) -> Result<PlanNode, String> {
        match from {
            FromClause::Table(name) => self.plan_table_scan(name, where_clause, scan_limit),
            FromClause::Join {
                left,
                right,
                join_type,
                on_left,
                on_right,
            } => {
                let left_pred = scan_filter(from, left, where_clause);
                let right_pred = scan_filter(from, right, where_clause);
                let left_plan = self.plan_table_scan(left, left_pred.as_deref(), None)?;
                let right_plan = self.plan_table_scan(right, right_pred.as_deref(), None)?;

                // Cost-based join order: smaller table as build side (hash
                // table). The join iterator preserves the PROBE side's
                // unmatched rows for a LEFT join and the BUILD side's for a
                // RIGHT one, so swapping the operands must also swap the
                // join type or the preserved table silently changes.
                let (build, probe, build_col, probe_col, build_table, probe_table, join_type) =
                    if left_plan.estimated_rows() <= right_plan.estimated_rows() {
                        (
                            left_plan,
                            right_plan,
                            on_left.clone(),
                            on_right.clone(),
                            left.clone(),
                            right.clone(),
                            Self::flip_outer_join(join_type),
                        )
                    } else {
                        (
                            right_plan,
                            left_plan,
                            on_right.clone(),
                            on_left.clone(),
                            right.clone(),
                            left.clone(),
                            join_type.clone(),
                        )
                    };

                let build_rows = build.estimated_rows();
                let probe_rows = probe.estimated_rows();
                let est_rows = (build_rows as f64 * probe_rows as f64 * 0.1) as u64; // 10% match rate
                let cost = build.estimated_cost()
                    + probe.estimated_cost()
                    + build_rows as f64 * HASH_BUILD_COST_PER_ROW
                    + probe_rows as f64 * HASH_PROBE_COST_PER_ROW;

                Ok(PlanNode::HashJoin {
                    left: Box::new(build),
                    right: Box::new(probe),
                    join_type,
                    on_left_col: build_col,
                    on_right_col: probe_col,
                    left_table: build_table,
                    right_table: probe_table,
                    estimated_rows: est_rows.max(1),
                    estimated_cost: cost,
                })
            }
        }
    }

    /// Swap the preserved side of an outer join when the operands are
    /// exchanged; an inner join is unchanged.
    fn flip_outer_join(join_type: &JoinType) -> JoinType {
        match join_type {
            JoinType::Left => JoinType::Right,
            JoinType::Right => JoinType::Left,
            JoinType::Inner => JoinType::Inner,
        }
    }

    fn table_stats(&self, table_name: &str) -> Option<&TableStats> {
        self.stats
            .get(table_name)
            .or_else(|| self.stats.get(&table_name.to_lowercase()))
    }

    /// Choose access method for a single table.
    fn plan_table_scan(
        &self,
        table_name: &str,
        where_clause: Option<&WhereExpr>,
        scan_limit: Option<usize>,
    ) -> Result<PlanNode, String> {
        let stats = self.table_stats(table_name);
        let row_count = stats.map(|s| s.row_count).unwrap_or(DEFAULT_ROW_ESTIMATE);
        if scan_limit == Some(0) {
            return Ok(PlanNode::Scan {
                table: table_name.to_owned(),
                access: AccessMethod::SeqScan,
                filter: where_clause.cloned(),
                estimated_rows: 0,
                estimated_cost: 0.0,
            });
        }
        let counts = self.estimates.get(&table_name.to_lowercase());
        let estimate = |expr: &WhereExpr, measured: Option<u64>| {
            measured
                .unwrap_or_else(|| {
                    (row_count as f64 * estimate_selectivity_with_stats(expr, stats)).round() as u64
                })
                .max(1)
                .min(row_count)
        };
        let measured = counts.and_then(|c| {
            let (expr, hits) = c.filter.as_ref()?;
            (Some(expr) == where_clause).then_some((*hits, c.progress))
        });
        let output = where_clause.map_or(row_count, |expr| {
            estimate(expr, measured.map(|(hits, _)| hits))
        });
        let visits = scan_limit.map_or(u128::from(row_count), |limit| {
            let prefix = measured
                .and_then(|(_, progress)| progress)
                .filter(|(target, _)| *target == limit)
                .map(|(_, prefix)| prefix)
                .unwrap_or_default();
            prefix.visits(limit, row_count, measured.map_or(output, |(hits, _)| hits))
        });
        let seq_cost = visits
            * (SEQ_SCAN_COST_PER_ROW
                + if where_clause.is_some() {
                    FILTER_COST_PER_ROW
                } else {
                    0
                });

        if let Some(expr) = where_clause {
            if let Some(pk_val) = stats.and_then(|s| {
                Self::point_lookup(
                    table_name,
                    &s.primary_key,
                    s.pk_type.as_ref(),
                    s.row_format,
                    expr,
                )
            }) {
                return Ok(PlanNode::Scan {
                    table: table_name.to_string(),
                    access: AccessMethod::PkLookup { key_value: pk_val },
                    filter: Some(expr.clone()),
                    estimated_rows: row_count.min(1),
                    estimated_cost: cost_units(PK_LOOKUP_COST),
                });
            }

            if let Some(stats) = stats {
                let best = index_options(&stats.indexes, table_name, expr)?
                    .into_iter()
                    .filter(|(index, _)| !counts.is_some_and(|c| c.pruned.contains(&index.id)))
                    .map(|(index, bounds)| {
                        let measured = counts.and_then(|c| c.index_rows.get(&index.id)).copied();
                        (index, estimate(&bounds, measured))
                    })
                    .min_by_key(|(index, candidates)| (*candidates, &index.name, index.id));
                if let Some((idx, candidates)) = best {
                    let cost = INDEX_SEEK_COST
                        + u128::from(candidates)
                            * (INDEX_SCAN_COST_PER_ROW + PK_LOOKUP_COST + FILTER_COST_PER_ROW);
                    if cost < seq_cost {
                        return Ok(PlanNode::Scan {
                            table: table_name.to_owned(),
                            access: AccessMethod::IndexScan {
                                index_name: idx.name.clone(),
                                index_id: idx.id,
                            },
                            filter: Some(expr.clone()),
                            estimated_rows: output.min(candidates),
                            estimated_cost: cost_units(cost),
                        });
                    }
                }
            }
        }

        Ok(PlanNode::Scan {
            table: table_name.to_string(),
            access: AccessMethod::SeqScan,
            filter: where_clause.cloned(),
            estimated_rows: output,
            estimated_cost: cost_units(seq_cost),
        })
    }

    fn point_lookup(
        table_name: &str,
        pk: &str,
        pk_type: Option<&ColumnType>,
        format: RowFormat,
        expr: &WhereExpr,
    ) -> Option<String> {
        let value = Self::extract_pk_lookup(table_name, pk, expr)?;
        let canonical = pk_type?.canonicalize(&value);
        (!crate::volcano::pk_lookup_needs_scan_parts(format, pk_type, &canonical)).then_some(value)
    }

    fn extract_pk_lookup(table_name: &str, pk: &str, expr: &WhereExpr) -> Option<String> {
        match expr {
            WhereExpr::Comparison {
                column,
                op: CmpOp::Eq,
                value,
            } => {
                // A qualified name must name this table to claim the lookup.
                let qualifies = match crate::sql::split_unquoted_dot(column) {
                    Some((qual, _)) => qual.eq_ignore_ascii_case(table_name),
                    None => true,
                };
                if qualifies
                    && bare_name(column).eq_ignore_ascii_case(pk)
                    && !matches!(
                        value,
                        crate::sql::SqlValue::Null | crate::sql::SqlValue::Placeholder(_)
                    )
                {
                    Some(value.as_string())
                } else {
                    None
                }
            }
            WhereExpr::And(a, b) => Self::extract_pk_lookup(table_name, pk, a)
                .or_else(|| Self::extract_pk_lookup(table_name, pk, b)),
            _ => None,
        }
    }

    /// Check if filter was already pushed into scan node.
    fn filter_pushed_to_scan(&self, from: &FromClause, _expr: &WhereExpr) -> bool {
        matches!(from, FromClause::Table(_))
    }
}

type IndexOption<'a> = (&'a IndexDefinition, WhereExpr);

fn index_options<'a>(
    indexes: &'a [IndexDefinition],
    table: &str,
    predicate: &WhereExpr,
) -> Result<Vec<IndexOption<'a>>, String> {
    if indexes.is_empty() {
        return Ok(Vec::new());
    }
    // Only comparisons joined by AND can restrict an index scan.
    let mut fields = HashMap::<String, (&str, Vec<&WhereExpr>)>::new();
    let mut stack = vec![predicate];
    while let Some(expr) = stack.pop() {
        match expr {
            WhereExpr::And(a, b) => {
                stack.push(b);
                stack.push(a);
            }
            WhereExpr::Comparison { column, .. } => {
                if let Some((qualifier, _)) = crate::sql::split_unquoted_dot(column)
                    && !qualifier.eq_ignore_ascii_case(table)
                {
                    continue;
                }
                let field = bare_name(column);
                crate::volcano::charge_work(field.len().saturating_add(96))?;
                fields
                    .entry(field.to_ascii_lowercase())
                    .or_insert_with(|| (field, Vec::new()))
                    .1
                    .push(expr);
            }
            _ => {}
        }
    }
    // Equivalent indexes share one set of bounds and one sampling budget.
    let mut distinct = HashMap::new();
    for index in indexes {
        crate::volcano::check_query_deadline()?;
        let [(field, ty)] = index.fields.as_slice() else {
            continue;
        };
        let Some(&(field, ref comparisons)) = fields.get(&field.to_ascii_lowercase()) else {
            continue;
        };
        let key = (field, std::mem::discriminant(ty), index.encoding_version);
        let best = distinct.entry(key).or_insert((index, ty, comparisons));
        if (&index.name, index.id) < (&best.0.name, best.0.id) {
            best.0 = index;
        }
    }
    let mut options = Vec::with_capacity(distinct.len());
    for ((field, _, _), (index, ty, comparisons)) in distinct {
        crate::volcano::check_query_deadline()?;
        let (lower, upper) = crate::volcano::index_bounds(
            comparisons.iter().copied(),
            table,
            field,
            ty,
            index.encoding_version,
        );
        if crate::volcano::work_limited() {
            let bytes = [lower.as_ref(), upper.as_ref()]
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_str)
                .fold(256usize, |n, v| {
                    n.saturating_add(field.len()).saturating_add(v.len())
                });
            crate::volcano::charge_work(bytes)?;
        }
        let bound = |op, value: &str| WhereExpr::Comparison {
            column: field.to_owned(),
            op,
            value: SqlValue::Text(value.to_owned()),
        };
        let range = match (
            lower.as_ref().and_then(serde_json::Value::as_str),
            upper.as_ref().and_then(serde_json::Value::as_str),
        ) {
            (Some(lo), Some(hi)) if lo == hi => bound(CmpOp::Eq, lo),
            (Some(lo), Some(hi)) => WhereExpr::And(
                Box::new(bound(CmpOp::Gte, lo)),
                Box::new(bound(CmpOp::Lte, hi)),
            ),
            (Some(lo), None) => bound(CmpOp::Gte, lo),
            (None, Some(hi)) => bound(CmpOp::Lte, hi),
            (None, None) => continue,
        };
        options.push((index, range));
    }
    Ok(options)
}

/// Extract column names referenced in a WHERE expression.
pub fn extract_where_columns(expr: Option<&WhereExpr>) -> Vec<String> {
    let Some(expr) = expr else { return Vec::new() };
    extract_where_columns_inner(expr)
}

fn extract_where_columns_inner(expr: &WhereExpr) -> Vec<String> {
    match expr {
        WhereExpr::Comparison { column, .. } => vec![column.clone()],
        WhereExpr::And(a, b) | WhereExpr::Or(a, b) => {
            let mut cols = extract_where_columns_inner(a);
            cols.extend(extract_where_columns_inner(b));
            cols
        }
        WhereExpr::Not(inner) => extract_where_columns_inner(inner),
        WhereExpr::IsNull(c) | WhereExpr::IsNotNull(c) => vec![c.clone()],
        WhereExpr::In(c, _) | WhereExpr::InSubquery(c, _) => vec![c.clone()],
    }
}

// ─── EXPLAIN Output ─────────────────────────────────────────────────────────

impl fmt::Display for PlanNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_indent(f, 0)
    }
}

impl PlanNode {
    fn fmt_indent(&self, f: &mut fmt::Formatter<'_>, depth: usize) -> fmt::Result {
        let indent = "  ".repeat(depth);
        match self {
            Self::Scan {
                table,
                access,
                estimated_rows,
                estimated_cost,
                filter,
            } => {
                let method = match access {
                    AccessMethod::SeqScan => "Seq Scan".to_string(),
                    AccessMethod::IndexScan { index_name, .. } => {
                        format!("Index Scan ({})", index_name)
                    }
                    AccessMethod::PkLookup { key_value } => {
                        format!("PK Lookup (key={})", key_value)
                    }
                };
                write!(
                    f,
                    "{}→ {} on {}  (rows={}, cost={:.1})",
                    indent, method, table, estimated_rows, estimated_cost
                )?;
                if let Some(flt) = filter {
                    write!(f, "\n{}  Filter: {:?}", indent, flt)?;
                }
            }
            Self::HashJoin {
                left,
                right,
                join_type,
                on_left_col,
                on_right_col,
                left_table: _,
                right_table: _,
                estimated_rows,
                estimated_cost,
            } => {
                write!(
                    f,
                    "{}→ Hash {:?} Join on {} = {}  (rows={}, cost={:.1})",
                    indent, join_type, on_left_col, on_right_col, estimated_rows, estimated_cost
                )?;
                writeln!(f)?;
                left.fmt_indent(f, depth + 1)?;
                writeln!(f)?;
                right.fmt_indent(f, depth + 1)?;
            }
            Self::Filter {
                child,
                predicate,
                estimated_rows,
                estimated_cost,
            } => {
                write!(
                    f,
                    "{}→ Filter  (rows={}, cost={:.1})\n{}  Predicate: {:?}",
                    indent, estimated_rows, estimated_cost, indent, predicate
                )?;
                writeln!(f)?;
                child.fmt_indent(f, depth + 1)?;
            }
            Self::Project { child, columns } => {
                let cols: Vec<String> = columns.iter().map(|c| format!("{:?}", c)).collect();
                write!(f, "{}→ Project [{}]", indent, cols.join(", "))?;
                writeln!(f)?;
                child.fmt_indent(f, depth + 1)?;
            }
            Self::Sort {
                child,
                order_by,
                estimated_cost,
            } => {
                let keys: Vec<String> = order_by
                    .iter()
                    .map(|o| format!("{} {}", o.column, if o.desc { "DESC" } else { "ASC" }))
                    .collect();
                write!(
                    f,
                    "{}→ Sort [{}]  (cost={:.1})",
                    indent,
                    keys.join(", "),
                    estimated_cost
                )?;
                writeln!(f)?;
                child.fmt_indent(f, depth + 1)?;
            }
            Self::Limit { child, count } => {
                write!(f, "{}→ Limit {}", indent, count)?;
                writeln!(f)?;
                child.fmt_indent(f, depth + 1)?;
            }
            Self::Aggregate {
                child,
                group_by,
                estimated_rows,
                ..
            } => {
                write!(
                    f,
                    "{}→ Aggregate [GROUP BY {}]  (rows={})",
                    indent,
                    group_by.join(", "),
                    estimated_rows
                )?;
                writeln!(f)?;
                child.fmt_indent(f, depth + 1)?;
            }
        }
        Ok(())
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_stats() -> std::collections::HashMap<String, TableStats> {
        let mut m = std::collections::HashMap::new();
        m.insert(
            "users".into(),
            TableStats {
                table_name: "users".into(),
                row_count: 10000,
                avg_row_bytes: 256,
                indexes: vec![],
                histograms: vec![],
                primary_key: "id".into(),
                pk_type: Some(ColumnType::Text),
                row_format: RowFormat::Typed,
            },
        );
        m.insert(
            "orders".into(),
            TableStats {
                table_name: "orders".into(),
                row_count: 100000,
                avg_row_bytes: 128,
                indexes: vec![],
                histograms: vec![],
                primary_key: "id".into(),
                pk_type: Some(ColumnType::Text),
                row_format: RowFormat::Typed,
            },
        );
        m
    }

    #[test]
    fn every_eligible_index_reaches_the_estimator() {
        use crate::secondary_index::{
            CURRENT_INDEX_ENCODING_VERSION, IndexFieldType, IndexNamespace,
        };
        let mut indexes = (0..10)
            .map(|id| {
                let field = format!("c{id}");
                IndexDefinition {
                    id,
                    name: field.clone(),
                    collection: "events".into(),
                    fields: vec![(field, IndexFieldType::Integer)],
                    unique: false,
                    encoding_version: CURRENT_INDEX_ENCODING_VERSION,
                    namespace: IndexNamespace::Sql,
                }
            })
            .collect::<Vec<_>>();
        indexes.push(IndexDefinition {
            id: 10,
            name: "duplicate".into(),
            ..indexes[0].clone()
        });
        let ranges = (0..8)
            .map(|n| format!("c{n} >= 0"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!("SELECT * FROM events WHERE {ranges} AND c8 > 1 AND c8 < 9 AND c9 = 3");
        let SqlStatement::Select {
            where_clause: Some(predicate),
            ..
        } = parse_sql(&sql).unwrap()
        else {
            panic!("expected filtered SELECT");
        };
        for _ in 0..2 {
            let mut ids = index_options(&indexes, "events", &predicate)
                .unwrap()
                .into_iter()
                .map(|(idx, _)| idx.id)
                .collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, (0..10).collect::<Vec<_>>());
            indexes.reverse();
        }
    }

    #[test]
    fn test_simple_scan() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT * FROM users").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        assert!(plan.estimated_rows() <= 10000);
        let display = format!("{}", plan);
        assert!(display.contains("Seq Scan"));
        assert!(display.contains("users"));
    }

    #[test]
    fn test_pk_lookup() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT * FROM users WHERE id = 42").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(display.contains("PK Lookup"));
    }

    /// A PK lookup keeps the predicates it does not answer as a scan filter.
    #[test]
    fn test_pk_lookup_keeps_other_predicates() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT * FROM users WHERE id = 42 AND name = 'nobody'").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(display.contains("PK Lookup"), "plan: {display}");
        assert!(
            display.contains("name"),
            "the remaining predicate must be kept as a filter: {display}"
        );
    }

    /// Only the declared primary key gets a lookup, not any column named `id`.
    #[test]
    fn test_pk_lookup_requires_real_primary_key() {
        let mut stats = std::collections::HashMap::new();
        stats.insert(
            "orders".into(),
            TableStats {
                table_name: "orders".into(),
                row_count: 100,
                avg_row_bytes: 64,
                indexes: vec![],
                histograms: vec![],
                primary_key: "order_no".into(),
                pk_type: Some(ColumnType::Text),
                row_format: RowFormat::Typed,
            },
        );
        let opt = Optimizer::new(stats);
        // `id` is an ordinary column here, so no PK lookup.
        let stmt = parse_sql("SELECT * FROM orders WHERE id = 5").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(!display.contains("PK Lookup"), "plan: {display}");

        // The declared key does get the lookup.
        let stmt = parse_sql("SELECT * FROM orders WHERE order_no = 'K1'").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(display.contains("PK Lookup"), "plan: {display}");
    }

    /// A qualified predicate naming another table does not claim this
    /// table's primary key.
    #[test]
    fn test_pk_lookup_ignores_other_tables_column() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT * FROM users WHERE orders.id = 5").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(
            !display.contains("PK Lookup"),
            "orders.id must not become a users PK lookup: {display}"
        );
    }

    #[test]
    fn test_join_order_small_build() {
        let opt = Optimizer::new(empty_stats());
        let stmt =
            parse_sql("SELECT * FROM orders JOIN users ON orders.user_id = users.id").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        // users (10K) should be build side, orders (100K) probe side
        assert!(display.contains("Hash"));
        assert!(display.contains("Join"));
    }

    #[test]
    fn test_where_selectivity() {
        let expr = WhereExpr::Comparison {
            column: "status".into(),
            op: CmpOp::Eq,
            value: SqlValue::Text("active".into()),
        };
        let sel = estimate_selectivity(&expr);
        assert!(sel > 0.0 && sel < 1.0);
    }

    #[test]
    fn test_and_selectivity() {
        let expr = WhereExpr::And(
            Box::new(WhereExpr::Comparison {
                column: "a".into(),
                op: CmpOp::Eq,
                value: SqlValue::Integer(1),
            }),
            Box::new(WhereExpr::Comparison {
                column: "b".into(),
                op: CmpOp::Eq,
                value: SqlValue::Integer(2),
            }),
        );
        let sel = estimate_selectivity(&expr);
        assert!(sel < 0.1); // AND should be more selective
    }

    #[test]
    fn test_explain_output_format() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT name FROM users WHERE id = 1 ORDER BY name LIMIT 10").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(display.contains("Project"));
        assert!(display.contains("Limit"));
        assert!(display.contains("Sort"));
    }

    #[test]
    fn test_aggregate_plan() {
        let opt = Optimizer::new(empty_stats());
        let stmt = parse_sql("SELECT COUNT(*) FROM users").unwrap();
        let plan = opt.optimize(&stmt).unwrap();
        let display = format!("{}", plan);
        assert!(display.contains("Aggregate"));
    }

    #[test]
    fn test_integer_and_unknown_pk_types_plan_seq_scan_with_scan_cost() {
        for pk_type in [Some(ColumnType::Integer), None] {
            let mut stats = std::collections::HashMap::new();
            stats.insert(
                "users".into(),
                TableStats {
                    table_name: "users".into(),
                    row_count: 10_000,
                    avg_row_bytes: 256,
                    indexes: vec![],
                    histograms: vec![],
                    primary_key: "id".into(),
                    pk_type: pk_type.clone(),
                    row_format: RowFormat::Typed,
                },
            );
            let opt = Optimizer::new(stats);
            let stmt = parse_sql("SELECT * FROM users WHERE id = 42").unwrap();
            let plan = opt.optimize(&stmt).unwrap();
            let display = format!("{plan}");
            assert!(
                display.contains("Seq Scan") && !display.contains("PK Lookup"),
                "pk_type={pk_type:?} must not advertise PK Lookup: {display}"
            );
            assert!(
                plan.estimated_cost() >= cost_units(10_000 * SEQ_SCAN_COST_PER_ROW),
                "pk_type={pk_type:?} must carry Seq Scan cost, got {}",
                plan.estimated_cost()
            );
        }
    }

    #[test]
    fn test_float_pk_plans_pk_lookup_for_nonzero_and_seq_scan_for_zero() {
        let mut stats = std::collections::HashMap::new();
        stats.insert(
            "coords".into(),
            TableStats {
                table_name: "coords".into(),
                row_count: 1_000,
                avg_row_bytes: 64,
                indexes: vec![],
                histograms: vec![],
                primary_key: "x".into(),
                pk_type: Some(ColumnType::Float),
                row_format: RowFormat::Typed,
            },
        );
        let opt = Optimizer::new(stats);
        let nonzero = opt
            .optimize(&parse_sql("SELECT * FROM coords WHERE x = 1.5").unwrap())
            .unwrap();
        assert!(
            format!("{nonzero}").contains("PK Lookup"),
            "non-zero finite FLOAT PK should plan PK Lookup: {nonzero}"
        );
        let zero = opt
            .optimize(&parse_sql("SELECT * FROM coords WHERE x = 0.0").unwrap())
            .unwrap();
        assert!(
            format!("{zero}").contains("Seq Scan") && !format!("{zero}").contains("PK Lookup"),
            "zero FLOAT PK must plan Seq Scan: {zero}"
        );
    }
}
