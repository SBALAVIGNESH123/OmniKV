//! SQL Parser v2 — Full SQL support
//!
//! Supports: CREATE TABLE, DROP TABLE, INSERT INTO, SELECT with JOIN,
//! WHERE with AND/OR, GROUP BY, ORDER BY, LIMIT, aggregates.

use crate::catalog::ColumnType;

#[derive(Debug, Clone, PartialEq)]
pub enum SqlStatement {
    CreateTable {
        name: String,
        columns: Vec<SqlColumnDef>,
        if_not_exists: bool,
    },
    DropTable {
        name: String,
        if_exists: bool,
    },
    Insert {
        table: String,
        columns: Vec<String>,
        values: Vec<Vec<SqlValue>>,
    },
    Select {
        columns: Vec<SelectColumn>,
        from: FromClause,
        where_clause: Option<WhereExpr>,
        group_by: Vec<String>,
        having: Option<WhereExpr>,
        order_by: Vec<OrderByItem>,
        limit: Option<usize>,
        offset: Option<usize>,
    },
    /// Literal / parameter projection without a `FROM` clause
    /// (e.g. `SELECT 1`, `SELECT 'hello'`, `SELECT NULL`, `SELECT 1 AS health`).
    SelectValues {
        items: Vec<(SqlValue, Option<String>)>,
        type_oids: Vec<i32>,
        tail: QueryTail,
    },
    Update {
        table: String,
        assignments: Vec<(String, SqlValue)>,
        where_clause: Option<WhereExpr>,
    },
    Delete {
        table: String,
        where_clause: Option<WhereExpr>,
    },
    ShowTables,
    Explain(Box<SqlStatement>),
    ExplainAnalyze(Box<SqlStatement>),
    /// UNION / INTERSECT / EXCEPT
    SetOp {
        op: SetOpType,
        left: Box<SqlStatement>,
        right: Box<SqlStatement>,
        all: bool,
        tail: QueryTail,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryTail {
    pub order_by: Vec<OrderByItem>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    limit_param: Option<usize>,
    offset_param: Option<usize>,
}

impl QueryTail {
    fn bind(
        mut self,
        resolve: &dyn Fn(usize, BindPosition) -> Result<SqlValue, String>,
    ) -> Result<Self, String> {
        for (param, value) in [
            (&mut self.limit_param, &mut self.limit),
            (&mut self.offset_param, &mut self.offset),
        ] {
            if let Some(n) = param.take() {
                *value = match resolve(n, BindPosition::WrittenOrSetOp)? {
                    SqlValue::Null => None,
                    v => Some(
                        v.as_string()
                            .parse()
                            .map_err(|_| "Invalid LIMIT or OFFSET parameter")?,
                    ),
                };
            }
        }
        Ok(self)
    }

    pub(crate) fn sort_keys(&self, names: &[String]) -> Result<Vec<(usize, bool)>, String> {
        self.order_by
            .iter()
            .map(|item| {
                let key = &item.column;
                if split_unquoted_dot(key).is_some() {
                    return Err(format!("table reference {key} is not in the FROM clause"));
                }
                if key.bytes().all(|b| b.is_ascii_digit()) {
                    let pos = key.parse::<usize>().unwrap_or(0);
                    if pos == 0 || pos > names.len() {
                        return Err(format!("ORDER BY position {key} is not in select list"));
                    }
                    return Ok((pos - 1, item.desc));
                }
                let mut matches = names.iter().enumerate().filter(|(_, name)| {
                    let label = name
                        .split_once('(')
                        .filter(|_| name.ends_with(')'))
                        .map_or(name.as_str(), |(func, _)| func);
                    if key.starts_with('"') || label.starts_with('"') {
                        label == key
                    } else {
                        label.eq_ignore_ascii_case(key)
                    }
                });
                let (idx, _) = matches
                    .next()
                    .ok_or_else(|| format!("column \"{key}\" does not exist"))?;
                if matches.next().is_some() {
                    return Err(format!("ORDER BY \"{key}\" is ambiguous"));
                }
                Ok((idx, item.desc))
            })
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SetOpType {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SqlColumnDef {
    pub name: String,
    pub col_type: String,
    pub primary_key: bool,
    pub nullable: bool,
    pub default: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectColumn {
    Star,
    Named(String),
    Qualified(String, String), // table.column
    Aggregate(AggFunc, String),
    /// Window function: ROW_NUMBER() / RANK() / DENSE_RANK() OVER (ORDER BY col [ASC|DESC])
    WindowFunc {
        func: WindowFuncType,
        order_by: String,
        desc: bool,
    },
    /// Output alias: `<expr> AS <alias>`
    Aliased(Box<SelectColumn>, String),
}

impl SelectColumn {
    /// Returns the underlying expression without any outer `AS` alias wrapper.
    pub fn unwrap_alias(&self) -> &Self {
        match self {
            Self::Aliased(inner, _) => inner.unwrap_alias(),
            other => other,
        }
    }

    /// Returns the explicit `AS` alias if present.
    pub fn alias(&self) -> Option<&str> {
        match self {
            Self::Aliased(_, alias) => Some(alias.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WindowFuncType {
    RowNumber,
    Rank,
    DenseRank,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FromClause {
    Table(String),
    Join {
        left: String,
        right: String,
        join_type: JoinType,
        on_left: String,
        on_right: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
}

#[derive(Debug, Clone, PartialEq)]
pub enum WhereExpr {
    Comparison {
        column: String,
        op: CmpOp,
        value: SqlValue,
    },
    And(Box<WhereExpr>, Box<WhereExpr>),
    Or(Box<WhereExpr>, Box<WhereExpr>),
    Not(Box<WhereExpr>),
    IsNull(String),
    IsNotNull(String),
    In(String, Vec<SqlValue>),
    /// Subquery: WHERE column IN (SELECT ...)
    InSubquery(String, Box<SqlStatement>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum CmpOp {
    Eq,
    Ne,
    Gt,
    Lt,
    Gte,
    Lte,
    Like,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Text(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Null,
    /// Extended-protocol Bind parameter reference, resolved AFTER parsing
    /// so parameter data can never be re-parsed as SQL text. `$1` becomes
    /// this marker in the AST; the bound bytes are substituted as data at
    /// execution time (injection-proof by construction).
    Placeholder(usize),
}

impl SqlValue {
    pub fn as_string(&self) -> String {
        match self {
            Self::Text(s) => s.clone(),
            Self::Integer(i) => i.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Boolean(b) => b.to_string(),
            Self::Null => "NULL".to_string(),
            // An unresolved placeholder reaching string conversion means a
            // statement was executed without its parameters bound; surface
            // it as the marker rather than empty data.
            Self::Placeholder(n) => format!("${n}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderByItem {
    pub column: String,
    pub desc: bool,
}

/// A bound value's type when no column affinity is available. Typed columns
/// never reach here — `cmp_by_affinity` follows the declared `ColumnType` —
/// so this only governs untyped targets.
fn coerce_param(v: &str) -> SqlValue {
    // Parsed as i128 to match smart_cmp, so an integer above the i64 range
    // is still numeric instead of falling back to text. SqlValue carries
    // only i64, so an overflowing value keeps its string form there.
    if let Ok(i) = v.parse::<i128>()
        && i.to_string() == v
    {
        return i
            .try_into()
            .map(SqlValue::Integer)
            .unwrap_or_else(|_| SqlValue::Text(v.to_string()));
    }
    // The f64 parser accepts "NaN"/"inf", which are words here.
    if let Ok(f) = v.parse::<f64>()
        && f.is_finite()
        && f.to_string() == v
    {
        return SqlValue::Float(f);
    }
    SqlValue::Text(v.to_string())
}

#[derive(Clone, Copy)]
enum BindPosition {
    Predicate,
    WrittenOrSetOp,
    TopLevelSelectValue,
}

fn promote_float4_text(v: &str) -> Option<f64> {
    v.trim()
        .parse::<f32>()
        .ok()
        .filter(|f| f.is_finite())
        .map(|f| f64::from(if f == 0.0 { 0.0 } else { f }))
}

/// Substitutes extended-protocol Bind values into a parsed statement's
/// `Placeholder(n)` nodes, by position. Values are injected as AST data -
/// they are never re-parsed as SQL, so a bound value containing operators
/// or keywords (`x OR 1=1`) cannot alter the statement structure: it is a
/// value comparing against a column, exactly as the client intended.
/// Returns Err naming the first unbound parameter, mirroring PostgreSQL's
/// "there is no parameter $n" error.
pub fn bind_statement_params(
    stmt: SqlStatement,
    params: &[Option<String>],
) -> Result<SqlStatement, String> {
    bind_statement_params_with_oids(stmt, params, &[])
}

/// Substitutes extended-protocol Bind values using declared PostgreSQL
/// parameter OIDs when available, widening `FLOAT4` (`OID 700`) parameters
/// via exact IEEE-754 `f64::from(f32)` promotion in predicates, DML, and
/// `SetOp` contexts while preserving `float4out` text in top-level `SELECT $n`.
pub fn bind_statement_params_with_oids(
    stmt: SqlStatement,
    params: &[Option<String>],
    param_oids: &[u32],
) -> Result<SqlStatement, String> {
    let expanded = std::cell::Cell::new(0usize);
    let resolve = |n: usize, pos: BindPosition| -> Result<SqlValue, String> {
        let idx = n.checked_sub(1).ok_or("invalid parameter number")?;
        let size = params
            .get(idx)
            .and_then(|v| v.as_ref())
            .map_or(0, String::len);
        expanded.set(expanded.get().saturating_add(size));
        if expanded.get() > MAX_EXPANDED_SQL_BYTES {
            return Err("expanded parameters exceed query byte budget".into());
        }
        let is_float4 = param_oids.get(idx).copied() == Some(700);
        match params.get(idx) {
            Some(Some(v)) if is_float4 => match pos {
                BindPosition::TopLevelSelectValue => Ok(SqlValue::Text(v.clone())),
                BindPosition::Predicate => Ok(promote_float4_text(v)
                    .map(SqlValue::Float)
                    .unwrap_or_else(|| coerce_param(v))),
                BindPosition::WrittenOrSetOp => Ok(SqlValue::Text(
                    promote_float4_text(v)
                        .map(|f| f.to_string())
                        .unwrap_or_else(|| v.clone()),
                )),
            },
            Some(Some(v)) if matches!(pos, BindPosition::Predicate) => Ok(coerce_param(v)),
            Some(Some(v)) => Ok(SqlValue::Text(v.clone())),
            Some(None) => Ok(SqlValue::Null),
            None => Err(format!("no value specified for parameter ${n}")),
        }
    };
    bind_walk(stmt, &resolve, true)
}

/// The highest `$n` position a statement references — its Bind
/// parameter count, which Describe(statement) reports in
/// ParameterDescription. Walks exactly the AST positions
/// `bind_statement_params` walks (with a dummy resolver that just
/// records the maximum), so the reported count can never disagree with
/// what the binder demands. Statements the SQL grammar cannot parse
/// (legacy KV grammar, transaction keywords) declare zero parameters —
/// the SQL grammar is the only path that accepts parameters at all.
pub fn count_statement_params(sql: &str) -> usize {
    let trimmed = sql.trim().trim_end_matches(';');
    let Ok(stmt) = parse_sql(trimmed) else {
        return 0;
    };
    let max_seen = std::cell::Cell::new(0usize);
    let resolve = |n: usize, _pos: BindPosition| {
        max_seen.set(max_seen.get().max(n));
        Ok(SqlValue::Null)
    };
    // The resolver never errors, so the walk always succeeds; only the
    // recorded maximum matters.
    let _ = bind_walk(stmt, &resolve, true);
    max_seen.get()
}

/// The recursive AST walk behind `bind_statement_params`: every position
/// that holds a `SqlValue` (INSERT rows, WHERE comparisons, IN lists,
/// UPDATE assignments, nested SetOp branches) gets its placeholders
/// resolved to bound data.
fn bind_walk(
    stmt: SqlStatement,
    resolve: &dyn Fn(usize, BindPosition) -> Result<SqlValue, String>,
    is_top_level: bool,
) -> Result<SqlStatement, String> {
    // Written values resolve as text so the binder never guesses a type; the
    // column's declared type canonicalizes them at write time ("007" -> "7").
    let bind_written = |v: SqlValue| -> Result<SqlValue, String> {
        match v {
            SqlValue::Placeholder(n) => resolve(n, BindPosition::WrittenOrSetOp),
            other => Ok(other),
        }
    };
    let bind_select_val = |v: SqlValue| -> Result<SqlValue, String> {
        let pos = if is_top_level {
            BindPosition::TopLevelSelectValue
        } else {
            BindPosition::WrittenOrSetOp
        };
        match v {
            SqlValue::Placeholder(n) => resolve(n, pos),
            other => Ok(other),
        }
    };
    let bind_expr = |e: Option<WhereExpr>| -> Result<Option<WhereExpr>, String> {
        match e {
            None => Ok(None),
            Some(expr) => Ok(Some(bind_where(expr, resolve)?)),
        }
    };

    Ok(match stmt {
        SqlStatement::Insert {
            table,
            columns,
            values,
        } => {
            let mut bound_rows = Vec::with_capacity(values.len());
            for row in values {
                let mut bound_row = Vec::with_capacity(row.len());
                for v in row {
                    bound_row.push(bind_written(v)?);
                }
                bound_rows.push(bound_row);
            }
            SqlStatement::Insert {
                table,
                columns,
                values: bound_rows,
            }
        }
        SqlStatement::Select {
            columns,
            from,
            where_clause,
            group_by,
            having,
            order_by,
            limit,
            offset,
        } => SqlStatement::Select {
            columns,
            from,
            where_clause: bind_expr(where_clause)?,
            group_by,
            having: bind_expr(having)?,
            order_by,
            limit,
            offset,
        },
        SqlStatement::SelectValues {
            items,
            type_oids,
            tail,
        } => {
            let mut bound_items = Vec::with_capacity(items.len());
            for (v, alias) in items {
                bound_items.push((bind_select_val(v)?, alias));
            }
            SqlStatement::SelectValues {
                items: bound_items,
                tail: tail.bind(resolve)?,
                type_oids,
            }
        }
        SqlStatement::Update {
            table,
            assignments,
            where_clause,
        } => {
            let mut bound_assignments = Vec::with_capacity(assignments.len());
            for (col, v) in assignments {
                bound_assignments.push((col, bind_written(v)?));
            }
            SqlStatement::Update {
                table,
                assignments: bound_assignments,
                where_clause: bind_expr(where_clause)?,
            }
        }
        SqlStatement::Delete {
            table,
            where_clause,
        } => SqlStatement::Delete {
            table,
            where_clause: bind_expr(where_clause)?,
        },
        SqlStatement::SetOp {
            op,
            left,
            right,
            all,
            tail,
        } => SqlStatement::SetOp {
            tail: tail.bind(resolve)?,
            op,
            left: Box::new(bind_walk(*left, resolve, false)?),
            right: Box::new(bind_walk(*right, resolve, false)?),
            all,
        },
        // EXPLAIN wraps an inner statement that CAN carry value positions.
        SqlStatement::Explain(inner) => {
            SqlStatement::Explain(Box::new(bind_walk(*inner, resolve, is_top_level)?))
        }
        SqlStatement::ExplainAnalyze(inner) => {
            SqlStatement::ExplainAnalyze(Box::new(bind_walk(*inner, resolve, is_top_level)?))
        }
        // SHOW TABLES, CREATE, and DROP never carry value positions.
        other => other,
    })
}

fn bind_where(
    expr: WhereExpr,
    resolve: &dyn Fn(usize, BindPosition) -> Result<SqlValue, String>,
) -> Result<WhereExpr, String> {
    // Predicate values may be coerced to a number so ranges order numerically.
    Ok(match expr {
        WhereExpr::Comparison { column, op, value } => {
            let value = match value {
                SqlValue::Placeholder(n) => resolve(n, BindPosition::Predicate)?,
                other => other,
            };
            WhereExpr::Comparison { column, op, value }
        }
        WhereExpr::And(l, r) => WhereExpr::And(
            Box::new(bind_where(*l, resolve)?),
            Box::new(bind_where(*r, resolve)?),
        ),
        WhereExpr::Or(l, r) => WhereExpr::Or(
            Box::new(bind_where(*l, resolve)?),
            Box::new(bind_where(*r, resolve)?),
        ),
        WhereExpr::Not(inner) => WhereExpr::Not(Box::new(bind_where(*inner, resolve)?)),
        WhereExpr::In(column, values) => {
            let mut bound = Vec::with_capacity(values.len());
            for v in values {
                bound.push(match v {
                    SqlValue::Placeholder(n) => resolve(n, BindPosition::Predicate)?,
                    other => other,
                });
            }
            WhereExpr::In(column, bound)
        }
        WhereExpr::InSubquery(column, inner) => {
            WhereExpr::InSubquery(column, Box::new(bind_walk(*inner, resolve, false)?))
        }
        other => other,
    })
}

const MAX_SQL_PARSE_DEPTH: usize = 64;
const MAX_SQL_BOOLEAN_CHAIN_TERMS: usize = 4096;
const MAX_SQL_PLACEHOLDER_INDEX: usize = i16::MAX as usize;
const MAX_SQL_SELECT_COLUMNS: usize = i16::MAX as usize;
const MAX_NUMERIC_LITERAL_LEN: usize = 2048;
const MAX_NUMERIC_LITERAL_EXP: i32 = 1000;
/// PostgreSQL `UNKNOWNOID` (`705`) assigned initially to quoted `'...'` and `NULL`
/// literals before `SetOp` type resolution (finalized to `TEXT` `25` at output).
pub(crate) const PG_UNKNOWN_OID: i32 = 705;
/// PostgreSQL `InvalidOid` (`0`) assigned initially to `$n` placeholders without
/// an explicit `Parse` parameter OID.
pub(crate) const PG_UNSPECIFIED_OID: i32 = 0;

/// Applies `Parse`-declared parameter OIDs to `$n` slots in `SelectValues`
/// projections (including nested `SetOp`, `Explain`, and `InSubquery` nodes)
/// so both `Describe` and `SetOp` type resolution use the declared parameter types.
pub fn apply_declared_param_oids(stmt: &mut SqlStatement, param_oids: &[u32]) {
    if param_oids.is_empty() {
        return;
    }
    match stmt {
        SqlStatement::SelectValues {
            items, type_oids, ..
        } => {
            for (idx, (val, _)) in items.iter().enumerate() {
                if let SqlValue::Placeholder(n) = val
                    && let Some(&decl) = param_oids.get(n.saturating_sub(1))
                    && decl != 0
                    && let Ok(oid_i32) = i32::try_from(decl)
                    && let Some(slot) = type_oids.get_mut(idx)
                {
                    *slot = oid_i32;
                }
            }
        }
        SqlStatement::SetOp { left, right, .. } => {
            apply_declared_param_oids(left, param_oids);
            apply_declared_param_oids(right, param_oids);
        }
        SqlStatement::Explain(inner) | SqlStatement::ExplainAnalyze(inner) => {
            apply_declared_param_oids(inner, param_oids);
        }
        SqlStatement::Select {
            where_clause,
            having,
            ..
        } => {
            if let Some(expr) = where_clause {
                apply_declared_param_oids_where(expr, param_oids);
            }
            if let Some(expr) = having {
                apply_declared_param_oids_where(expr, param_oids);
            }
        }
        SqlStatement::Update { where_clause, .. } | SqlStatement::Delete { where_clause, .. } => {
            if let Some(expr) = where_clause {
                apply_declared_param_oids_where(expr, param_oids);
            }
        }
        SqlStatement::CreateTable { .. }
        | SqlStatement::DropTable { .. }
        | SqlStatement::Insert { .. }
        | SqlStatement::ShowTables => {}
    }
}

fn apply_declared_param_oids_where(expr: &mut WhereExpr, param_oids: &[u32]) {
    match expr {
        WhereExpr::And(l, r) | WhereExpr::Or(l, r) => {
            apply_declared_param_oids_where(l, param_oids);
            apply_declared_param_oids_where(r, param_oids);
        }
        WhereExpr::Not(inner) => apply_declared_param_oids_where(inner, param_oids),
        WhereExpr::InSubquery(_, inner) => apply_declared_param_oids(inner, param_oids),
        WhereExpr::Comparison { .. }
        | WhereExpr::IsNull(_)
        | WhereExpr::IsNotNull(_)
        | WhereExpr::In(_, _) => {}
    }
}

/// Parses PostgreSQL boolean text literals (`boolin` standard inputs).
pub(crate) fn parse_pg_bool_literal(s: &str) -> Option<bool> {
    let trimmed = s.trim();
    if trimmed.eq_ignore_ascii_case("true")
        || trimmed.eq_ignore_ascii_case("t")
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("y")
        || trimmed.eq_ignore_ascii_case("on")
        || trimmed == "1"
    {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false")
        || trimmed.eq_ignore_ascii_case("f")
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("n")
        || trimmed.eq_ignore_ascii_case("off")
        || trimmed == "0"
    {
        Some(false)
    } else {
        None
    }
}

/// Validates and canonicalizes a PostgreSQL UUID text literal (`uuid_in`),
/// accepting optional balanced `{...}` braces and hyphenated or unhyphenated
/// 32-hex-digit representations and returning canonical lowercase `8-4-4-4-12`.
pub(crate) fn parse_pg_uuid_literal(raw: &str) -> Option<String> {
    let inner = if let Some(rest) = raw.strip_prefix('{') {
        rest.strip_suffix('}')?
    } else if raw.ends_with('}') {
        return None;
    } else {
        raw
    };
    let mut hex = [0u8; 32];
    let mut count = 0usize;
    let mut prev_hyphen = false;
    for b in inner.bytes() {
        if b == b'-' {
            if prev_hyphen || count == 0 || count >= 32 || count.trailing_zeros() < 2 {
                return None;
            }
            prev_hyphen = true;
        } else if b.is_ascii_hexdigit() {
            if count >= 32 {
                return None;
            }
            hex[count] = b.to_ascii_lowercase();
            count += 1;
            prev_hyphen = false;
        } else {
            return None;
        }
    }
    if count != 32 || prev_hyphen {
        return None;
    }
    let s = std::str::from_utf8(&hex).ok()?;
    Some(format!(
        "{}-{}-{}-{}-{}",
        &s[0..8],
        &s[8..12],
        &s[12..16],
        &s[16..20],
        &s[20..32]
    ))
}

fn find_top_level_setop(tokens: &[String]) -> Option<usize> {
    let mut paren_depth = 0usize;
    let mut last_union_except = None;
    let mut last_intersect = None;
    for (idx, tok) in tokens.iter().enumerate() {
        if tok == "(" {
            paren_depth += 1;
        } else if tok == ")" {
            paren_depth = paren_depth.saturating_sub(1);
        } else if paren_depth == 0 {
            if tok.eq_ignore_ascii_case("UNION") || tok.eq_ignore_ascii_case("EXCEPT") {
                last_union_except = Some(idx);
            } else if tok.eq_ignore_ascii_case("INTERSECT") {
                last_intersect = Some(idx);
            }
        }
    }
    last_union_except.or(last_intersect)
}

fn find_top_level_from(tokens: &[String]) -> Option<usize> {
    let mut paren_depth = 0usize;
    for (idx, tok) in tokens.iter().enumerate().skip(1) {
        if tok == "(" {
            paren_depth += 1;
        } else if tok == ")" {
            paren_depth = paren_depth.saturating_sub(1);
        } else if paren_depth == 0 && tok.eq_ignore_ascii_case("FROM") {
            return Some(idx);
        }
    }
    None
}

/// Splits a qualified SQL column reference at the first `.` outside double
/// quotes so `"a.b"` stays a single identifier while `"my table"."my col"`
/// splits cleanly into qualifier and column.
pub(crate) fn split_unquoted_dot(s: &str) -> Option<(&str, &str)> {
    let mut in_quotes = false;
    for (idx, b) in s.bytes().enumerate() {
        if b == b'"' {
            in_quotes = !in_quotes;
        } else if b == b'.' && !in_quotes {
            return Some((&s[..idx], &s[idx + 1..]));
        }
    }
    None
}

/// Returns the bare column name from a possibly table-qualified reference,
/// preserving dots inside double-quoted identifiers.
pub(crate) fn bare_column_name(s: &str) -> &str {
    split_unquoted_dot(s).map_or(s, |(_, bare)| bare)
}

const MAX_EXPANDED_SQL_BYTES: usize = 32 * 1024 * 1024;

// Parentheses hide both branch-local clauses and window ORDER BY keys.
fn query_tail_start(tokens: &[String]) -> usize {
    let mut nesting = 0usize;
    for (i, t) in tokens.iter().enumerate() {
        match t.as_str() {
            "(" => nesting += 1,
            ")" => nesting = nesting.saturating_sub(1),
            _ if nesting == 0
                && ["ORDER", "LIMIT", "OFFSET"]
                    .iter()
                    .any(|k| t.eq_ignore_ascii_case(k)) =>
            {
                return i;
            }
            _ => {}
        }
    }
    tokens.len()
}

/// Parse a SQL string into a structured statement.
pub fn parse_sql(input: &str) -> Result<SqlStatement, String> {
    let trimmed = input.trim().trim_end_matches(';');
    let tokens = tokenize_checked(trimmed)?;
    // Bound exponent expansion before the AST can contain thousands of
    // copies of a long normalized decimal.
    let mut expanded = input.len();
    for token in &tokens {
        if token.contains(['e', 'E'])
            && let Some(number) = normalize_exact_numeric_literal(token)
        {
            expanded = expanded.saturating_add(number.len().saturating_sub(token.len()));
            if expanded > MAX_EXPANDED_SQL_BYTES {
                return Err("expanded literals exceed query byte budget".into());
            }
        }
    }
    parse_sql_tokens(&tokens, 0)
}

fn parse_sql_tokens(tokens: &[String], depth: usize) -> Result<SqlStatement, String> {
    if depth > MAX_SQL_PARSE_DEPTH {
        return Err("Syntax error: query nesting depth limit exceeded".into());
    }
    if tokens.is_empty() {
        return Err("Empty query".into());
    }

    match tokens[0].to_uppercase().as_str() {
        "CREATE" => parse_create_table(tokens),
        "DROP" => parse_drop_table(tokens),
        "INSERT" => parse_insert_sql(tokens),
        "SELECT" | "(" => {
            // Check for UNION / INTERSECT / EXCEPT at top level.
            // Scan left-to-right recording the *last* occurrence so chained
            // set operations associate left-to-right per SQL/PostgreSQL, with
            // INTERSECT binding tighter than UNION / EXCEPT.
            if let Some(pos) = find_top_level_setop(tokens) {
                let tail_start = query_tail_start(tokens);
                if tail_start < pos {
                    return Err("Syntax error: parenthesize branch ORDER BY/LIMIT/OFFSET".into());
                }
                let tail = parse_query_tail(&tokens[tail_start..], true)?;
                let tokens = &tokens[..tail_start];
                let op_token = tokens[pos].to_uppercase();
                let mut right_start = pos + 1;
                let all = if right_start < tokens.len()
                    && tokens[right_start].eq_ignore_ascii_case("ALL")
                {
                    right_start += 1;
                    true
                } else {
                    false
                };

                let left = parse_sql_tokens(&tokens[..pos], depth + 1)?;
                let right = parse_sql_tokens(&tokens[right_start..], depth + 1)?;
                let is_query = |s: &SqlStatement| {
                    matches!(
                        s,
                        SqlStatement::Select { .. }
                            | SqlStatement::SelectValues { .. }
                            | SqlStatement::SetOp { .. }
                    )
                };
                if !is_query(&left) || !is_query(&right) {
                    return Err("Syntax error: SET operation requires SELECT operands".into());
                }

                let op = match op_token.as_str() {
                    "UNION" => SetOpType::Union,
                    "INTERSECT" => SetOpType::Intersect,
                    "EXCEPT" => SetOpType::Except,
                    _ => unreachable!(),
                };

                Ok(SqlStatement::SetOp {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                    all,
                    tail,
                })
            } else if tokens[0] == "(" {
                let pos = query_tail_start(tokens);
                let (tokens, outer) = tokens.split_at(pos);
                if tokens.last().is_none_or(|t| t != ")") {
                    return Err("Syntax error: expected ')'".into());
                }
                let mut inner = parse_sql_tokens(&tokens[1..tokens.len() - 1], depth + 1)?;
                if !outer.is_empty() {
                    match &mut inner {
                        SqlStatement::SetOp { tail, .. }
                        | SqlStatement::SelectValues { tail, .. }
                            if tail.order_by.is_empty()
                                && tail.limit.is_none()
                                && tail.offset.is_none()
                                && tail.limit_param.is_none()
                                && tail.offset_param.is_none() =>
                        {
                            *tail = parse_query_tail(outer, true)?;
                        }
                        _ => return Err("Unsupported nested query clauses".into()),
                    }
                }
                if !matches!(
                    inner,
                    SqlStatement::Select { .. }
                        | SqlStatement::SelectValues { .. }
                        | SqlStatement::SetOp { .. }
                ) {
                    return Err("Syntax error: expected SELECT".into());
                }
                Ok(inner)
            } else {
                parse_select_sql(tokens, depth)
            }
        }
        "UPDATE" => parse_update_sql(tokens, depth),
        "DELETE" => parse_delete_sql(tokens, depth),
        "SHOW" => {
            if tokens.len() == 2 && tokens[1].eq_ignore_ascii_case("TABLES") {
                Ok(SqlStatement::ShowTables)
            } else {
                Err("Syntax error: expected SHOW TABLES".into())
            }
        }
        "EXPLAIN" => {
            if tokens
                .get(1)
                .is_some_and(|t| t.eq_ignore_ascii_case("ANALYZE"))
            {
                let inner = parse_sql_tokens(&tokens[2..], depth + 1)?;
                Ok(SqlStatement::ExplainAnalyze(Box::new(inner)))
            } else {
                let inner = parse_sql_tokens(&tokens[1..], depth + 1)?;
                Ok(SqlStatement::Explain(Box::new(inner)))
            }
        }
        _ => Err(format!("Unsupported: {}", tokens[0])),
    }
}

fn tokenize_checked(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_string = false;
    let mut in_ident_quote = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        if in_string {
            if ch == '\'' {
                if chars.peek() == Some(&'\'') {
                    // Tokens are re-joined into SQL and re-parsed by
                    // UNION/EXPLAIN, so the escape must round-trip.
                    chars.next();
                    current.push_str("''");
                } else {
                    tokens.push(format!("'{}'", current));
                    current.clear();
                    in_string = false;
                }
            } else {
                current.push(ch);
            }
        } else if in_ident_quote {
            if ch == '\0' {
                return Err("Syntax error: NUL character in quoted identifier".into());
            }
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push_str("\"\"");
                } else {
                    current.push('"');
                    in_ident_quote = false;
                    if chars.peek() != Some(&'.') {
                        tokens.push(std::mem::take(&mut current));
                    }
                }
            } else {
                current.push(ch);
            }
        } else if ch == '\'' {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            in_string = true;
        } else if ch == '"' {
            if !current.is_empty() && !current.ends_with('.') {
                tokens.push(std::mem::take(&mut current));
            }
            current.push('"');
            in_ident_quote = true;
        } else if ch == '(' || ch == ')' || ch == ',' || ch == '*' {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            tokens.push(ch.to_string());
        } else if ch == '!' && chars.peek() == Some(&'=') {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            chars.next();
            tokens.push("!=".to_string());
        } else if ch == '<' || ch == '>' {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            match chars.peek() {
                Some('=') => {
                    chars.next();
                    tokens.push(format!("{}=", ch));
                }
                Some('>') if ch == '<' => {
                    chars.next();
                    tokens.push("<>".to_string());
                }
                _ => tokens.push(ch.to_string()),
            }
        } else if ch == '=' {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
            tokens.push("=".to_string());
        } else if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }
    if in_string {
        return Err("Syntax error: unterminated string literal".into());
    }
    if in_ident_quote {
        return Err("Syntax error: unterminated quoted identifier".into());
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

#[cfg(test)]
fn tokenize(input: &str) -> Vec<String> {
    tokenize_checked(input).unwrap_or_default()
}

fn is_reserved_sql_keyword(token: &str) -> bool {
    matches!(
        token.to_uppercase().as_str(),
        "SELECT"
            | "FROM"
            | "WHERE"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "ON"
            | "GROUP"
            | "BY"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "INSERT"
            | "INTO"
            | "VALUES"
            | "UPDATE"
            | "SET"
            | "DELETE"
            | "CREATE"
            | "DROP"
            | "TABLE"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "AND"
            | "OR"
            | "NOT"
            | "AS"
    )
}

fn is_valid_unquoted_identifier(token: &str) -> bool {
    if token.is_empty()
        || is_reserved_sql_keyword(token)
        || token.eq_ignore_ascii_case("NULL")
        || token.eq_ignore_ascii_case("TRUE")
        || token.eq_ignore_ascii_case("FALSE")
    {
        return false;
    }
    let mut chars = token.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// Accepts well-formed delimited identifiers (`"t"`, `"my table"`, `"a,b"`,
/// `"a""b"`) containing any non-NUL characters while rejecting empty `""`,
/// unclosed quotes, lone internal quotes, and NUL bytes.
fn is_valid_double_quoted_identifier(token: &str) -> bool {
    if token.len() < 3 || !token.starts_with('"') || !token.ends_with('"') {
        return false;
    }
    let mut chars = token[1..token.len() - 1].chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\0' {
            return false;
        }
        if c == '"' {
            if chars.peek() == Some(&'"') {
                chars.next();
            } else {
                return false;
            }
        }
    }
    true
}

fn is_valid_identifier(token: &str) -> bool {
    is_valid_unquoted_identifier(token) || is_valid_double_quoted_identifier(token)
}

fn is_valid_column_ref(token: &str) -> bool {
    if let Some((qual, col)) = split_unquoted_dot(token) {
        split_unquoted_dot(col).is_none() && is_valid_identifier(qual) && is_valid_identifier(col)
    } else {
        is_valid_identifier(token)
    }
}

fn is_valid_value_token(token: &str) -> bool {
    if token.is_empty() {
        return false;
    }
    if token.len() >= 2 && token.starts_with('\'') && token.ends_with('\'') {
        return true;
    }
    if let Some(rest) = token.strip_prefix('$')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return rest
            .parse::<usize>()
            .is_ok_and(|n| (1..=MAX_SQL_PLACEHOLDER_INDEX).contains(&n));
    }
    !matches!(
        token,
        "," | "(" | ")" | "*" | "=" | "!=" | "<>" | "<" | ">" | "<=" | ">="
    ) && !is_reserved_sql_keyword(token)
}

/// Parses `COUNT|SUM|AVG|MIN|MAX ( <arg> )`, validating argument rules once for
/// SELECT lists, HAVING predicates, and ORDER BY clauses.
fn parse_aggregate_expr(
    tokens: &[String],
    start: usize,
) -> Result<(AggFunc, String, usize), String> {
    let upper = tokens[start].to_uppercase();
    let func = match upper.as_str() {
        "COUNT" => AggFunc::Count,
        "SUM" => AggFunc::Sum,
        "AVG" => AggFunc::Avg,
        "MIN" => AggFunc::Min,
        "MAX" => AggFunc::Max,
        _ => {
            return Err(format!(
                "Syntax error: unknown aggregate '{}'",
                tokens[start]
            ));
        }
    };
    let mut i = start + 2; // skip func and '('
    let arg = tokens
        .get(i)
        .filter(|t| *t != ")")
        .ok_or_else(|| "Syntax error: missing aggregate argument".to_string())?
        .clone();
    if arg == "*" {
        if func != AggFunc::Count {
            return Err("Syntax error: '*' is only valid in COUNT(*)".into());
        }
    } else if !is_valid_column_ref(&arg) {
        return Err(format!("Syntax error: invalid aggregate argument '{arg}'"));
    }
    i += 1;
    if tokens.get(i).map(String::as_str) != Some(")") {
        return Err("Syntax error: expected ')' after aggregate argument".into());
    }
    i += 1;
    Ok((func, arg, i))
}

pub(crate) fn is_unquoted_signed_digits(token: &str) -> bool {
    let digits = token
        .strip_prefix('+')
        .or_else(|| token.strip_prefix('-'))
        .unwrap_or(token);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn normalize_exact_integer_digits(token: &str) -> Option<String> {
    if token.len() > MAX_NUMERIC_LITERAL_LEN || !is_unquoted_signed_digits(token) {
        return None;
    }
    let (negative, digits) = if let Some(rest) = token.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = token.strip_prefix('+') {
        (false, rest)
    } else {
        (false, token)
    };
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        Some("0".to_string())
    } else if negative {
        Some(format!("-{trimmed}"))
    } else {
        Some(trimmed.to_string())
    }
}

/// Parses and normalizes an exact SQL numeric constant (integer, decimal, or
/// scientific notation with bounded exponent) into a canonical PostgreSQL
/// `NUMERIC` text string without ever converting through lossy `f64`.
pub(crate) fn normalize_exact_numeric_literal(token: &str) -> Option<String> {
    if token.is_empty() || token.len() > MAX_NUMERIC_LITERAL_LEN {
        return None;
    }
    let (negative, rest) = if let Some(s) = token.strip_prefix('-') {
        (true, s)
    } else if let Some(s) = token.strip_prefix('+') {
        (false, s)
    } else {
        (false, token)
    };
    if rest.is_empty() {
        return None;
    }

    let (mantissa, exp) = if let Some(e_pos) = rest.find(['e', 'E']) {
        let mant = &rest[..e_pos];
        let exp_str = &rest[e_pos + 1..];
        if !is_unquoted_signed_digits(exp_str) {
            return None;
        }
        let parsed_exp: i32 = exp_str.parse().ok()?;
        if !(-MAX_NUMERIC_LITERAL_EXP..=MAX_NUMERIC_LITERAL_EXP).contains(&parsed_exp) {
            return None;
        }
        (mant, parsed_exp)
    } else {
        (rest, 0)
    };

    let (int_part, frac_part) = if let Some((i_part, f_part)) = mantissa.split_once('.') {
        if f_part.contains('.') {
            return None;
        }
        (i_part, f_part)
    } else {
        (mantissa, "")
    };

    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }

    let mut all_digits = String::with_capacity(int_part.len() + frac_part.len());
    all_digits.push_str(int_part);
    all_digits.push_str(frac_part);

    let frac_len = i32::try_from(frac_part.len()).ok()?;
    let new_frac_len = frac_len.checked_sub(exp)?;

    if new_frac_len <= 0 {
        let extra_zeros = usize::try_from(-new_frac_len).ok()?;
        all_digits.extend(std::iter::repeat_n('0', extra_zeros));
        let trimmed = all_digits.trim_start_matches('0');
        if trimmed.is_empty() {
            Some("0".to_string())
        } else if negative {
            Some(format!("-{trimmed}"))
        } else {
            Some(trimmed.to_string())
        }
    } else {
        let nf = usize::try_from(new_frac_len).ok()?;
        let (int_digits, frac_digits) = if all_digits.len() <= nf {
            let lead = "0".repeat(nf - all_digits.len());
            ("0", format!("{lead}{all_digits}"))
        } else {
            let split_at = all_digits.len() - nf;
            let raw_int = all_digits[..split_at].trim_start_matches('0');
            let int_d = if raw_int.is_empty() { "0" } else { raw_int };
            (int_d, all_digits[split_at..].to_string())
        };
        let is_zero = int_digits == "0" && frac_digits.bytes().all(|b| b == b'0');
        if negative && !is_zero {
            Some(format!("-{int_digits}.{frac_digits}"))
        } else {
            Some(format!("{int_digits}.{frac_digits}"))
        }
    }
}

/// Parses a standalone SQL literal or `$n` placeholder for `SELECT` without `FROM`,
/// returning both its `SqlValue` and its PostgreSQL wire type OID:
/// `INT4` (`23`) for `i32`, `INT8` (`20`) for `i64`, `NUMERIC` (`1700`) for
/// larger integers and decimal/exponent literals, `BOOL` (`16`), or `TEXT` (`25`).
/// Bare identifiers (e.g. `SELECT id users`) return `None` so callers keep
/// reporting `Expected FROM` rather than treating them as string literals.
fn parse_literal_select_value(token: &str) -> Option<(SqlValue, i32)> {
    if let Some(rest) = token.strip_prefix('$')
        && let Ok(n) = rest.parse::<usize>()
        && (1..=MAX_SQL_PLACEHOLDER_INDEX).contains(&n)
    {
        return Some((SqlValue::Placeholder(n), PG_UNSPECIFIED_OID));
    }
    if token.len() >= 2 && token.starts_with('\'') && token.ends_with('\'') {
        return Some((
            SqlValue::Text(token[1..token.len() - 1].replace("''", "'")),
            PG_UNKNOWN_OID,
        ));
    }
    let upper = token.to_uppercase();
    if upper == "NULL" {
        return Some((SqlValue::Null, PG_UNKNOWN_OID));
    }
    if upper == "TRUE" {
        return Some((SqlValue::Boolean(true), 16));
    }
    if upper == "FALSE" {
        return Some((SqlValue::Boolean(false), 16));
    }
    if is_unquoted_signed_digits(token) {
        if let Ok(i) = token.parse::<i32>() {
            return Some((SqlValue::Integer(i64::from(i)), 23));
        }
        if let Ok(i) = token.parse::<i64>() {
            return Some((SqlValue::Integer(i), 20));
        }
        return normalize_exact_integer_digits(token).map(|s| (SqlValue::Text(s), 1700));
    }
    if let Some(exact_dec) = normalize_exact_numeric_literal(token) {
        return Some((SqlValue::Text(exact_dec), 1700));
    }
    None
}

fn parse_value(token: &str) -> SqlValue {
    // `$n` positional parameter: a value-position marker, never data. A
    // quoted string is one opaque token to the tokenizer, so parameter
    // bytes arriving in a Bind value cannot forge this marker.
    if let Some(rest) = token.strip_prefix('$')
        && let Ok(n) = rest.parse::<usize>()
        && (1..=MAX_SQL_PLACEHOLDER_INDEX).contains(&n)
    {
        return SqlValue::Placeholder(n);
    }

    if token.len() >= 2 && token.starts_with('\'') && token.ends_with('\'') {
        // '' is the SQL escape for '.
        return SqlValue::Text(token[1..token.len() - 1].replace("''", "'"));
    }
    let upper = token.to_uppercase();
    if upper == "NULL" {
        return SqlValue::Null;
    }
    if upper == "TRUE" {
        return SqlValue::Boolean(true);
    }
    if upper == "FALSE" {
        return SqlValue::Boolean(false);
    }
    if is_unquoted_signed_digits(token) {
        if let Ok(i) = token.parse::<i64>() {
            return SqlValue::Integer(i);
        }
        // Any integer above i64 (including > i128) retains its exact decimal
        // digits rather than falling back to lossy f64.
        if let Some(exact_int) = normalize_exact_integer_digits(token) {
            return SqlValue::Text(exact_int);
        }
    }
    if let Some(exact_dec) = normalize_exact_numeric_literal(token) {
        if let Ok(f) = token.parse::<f64>()
            && f.is_finite()
            && f.to_string() == exact_dec
        {
            return SqlValue::Float(f);
        }
        return SqlValue::Text(exact_dec);
    }
    SqlValue::Text(token.to_string())
}

fn parse_create_table(tokens: &[String]) -> Result<SqlStatement, String> {
    let mut i = 1;
    if tokens.get(i).map(|t| t.to_uppercase()) != Some("TABLE".into()) {
        return Err("Expected TABLE after CREATE".into());
    }
    i += 1;

    let if_not_exists = if i + 2 < tokens.len()
        && tokens[i].to_uppercase() == "IF"
        && tokens[i + 1].to_uppercase() == "NOT"
        && tokens[i + 2].to_uppercase() == "EXISTS"
    {
        i += 3;
        true
    } else {
        false
    };

    let name = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&name) {
        return Err(format!("Syntax error: invalid table name '{name}'"));
    }
    i += 1;

    if tokens.get(i).map(|t| t.as_str()) != Some("(") {
        return Err("Expected ( after table name".into());
    }
    i += 1;

    let mut columns = Vec::new();
    while i < tokens.len() && tokens[i] != ")" {
        if !columns.is_empty() {
            if tokens[i] != "," {
                return Err(format!(
                    "Syntax error: expected ',' before '{}' in CREATE TABLE",
                    tokens[i]
                ));
            }
            i += 1;
            if i >= tokens.len() || tokens[i] == ")" {
                return Err("Syntax error: trailing ',' in CREATE TABLE column list".into());
            }
        }
        let col_name = tokens[i].clone();
        if !is_valid_identifier(&col_name) {
            return Err(format!("Syntax error: invalid column name '{col_name}'"));
        }
        i += 1;
        let col_type = tokens.get(i).ok_or("Missing column type")?.clone();
        if !is_valid_identifier(&col_type) {
            return Err(format!("Syntax error: invalid column type '{col_type}'"));
        }
        i += 1;

        let mut pk = false;
        let mut nullable = true;
        let mut default = None;

        while i < tokens.len() && tokens[i] != "," && tokens[i] != ")" {
            let upper = tokens[i].to_uppercase();
            if upper == "PRIMARY" {
                i += 1; // skip KEY
                if tokens.get(i).map(|t| t.to_uppercase()) == Some("KEY".into()) {
                    i += 1;
                }
                pk = true;
                nullable = false;
            } else if upper == "NOT" {
                i += 1; // skip NULL
                if tokens.get(i).map(|t| t.to_uppercase()) == Some("NULL".into()) {
                    i += 1;
                }
                nullable = false;
            } else if upper == "DEFAULT" {
                i += 1;
                default = tokens.get(i).cloned();
                i += 1;
            } else {
                i += 1;
            }
        }

        columns.push(SqlColumnDef {
            name: col_name,
            col_type,
            primary_key: pk,
            nullable,
            default,
        });
    }

    if tokens.get(i).map(String::as_str) != Some(")") {
        return Err("Expected ) closing CREATE TABLE column list".into());
    }
    i += 1;
    if columns.is_empty() {
        return Err("CREATE TABLE requires at least one column".into());
    }
    if i < tokens.len() {
        return Err(format!("Syntax error: unexpected token '{}'", tokens[i]));
    }

    Ok(SqlStatement::CreateTable {
        name,
        columns,
        if_not_exists,
    })
}

fn parse_drop_table(tokens: &[String]) -> Result<SqlStatement, String> {
    let mut i = 1;
    if tokens.get(i).map(|t| t.to_uppercase()) != Some("TABLE".into()) {
        return Err("Expected TABLE after DROP".into());
    }
    i += 1;
    let if_exists = if tokens.get(i).map(|t| t.to_uppercase()) == Some("IF".into())
        && tokens.get(i + 1).map(|t| t.to_uppercase()) == Some("EXISTS".into())
    {
        i += 2;
        true
    } else {
        false
    };

    let name = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&name) {
        return Err(format!("Syntax error: invalid table name '{name}'"));
    }
    i += 1;
    if i < tokens.len() {
        return Err(format!("Syntax error: unexpected token '{}'", tokens[i]));
    }
    Ok(SqlStatement::DropTable { name, if_exists })
}

fn parse_insert_sql(tokens: &[String]) -> Result<SqlStatement, String> {
    // INSERT INTO table (cols) VALUES (vals), (vals)
    let mut i = 1;
    if tokens.get(i).map(|t| t.to_uppercase()) != Some("INTO".into()) {
        return Err("Expected INTO after INSERT".into());
    }
    i += 1;
    let table = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&table) {
        return Err(format!("Syntax error: invalid table name '{table}'"));
    }
    i += 1;

    let mut columns = Vec::new();
    if tokens.get(i).map(|t| t.as_str()) == Some("(") {
        i += 1;
        while i < tokens.len() && tokens[i] != ")" {
            if !columns.is_empty() {
                if tokens[i] != "," {
                    return Err(format!(
                        "Syntax error: expected ',' before '{}' in INSERT column list",
                        tokens[i]
                    ));
                }
                i += 1;
                if i >= tokens.len() || tokens[i] == ")" {
                    return Err("Syntax error: trailing ',' in INSERT column list".into());
                }
            }
            if !is_valid_identifier(&tokens[i]) {
                return Err(format!(
                    "Syntax error: invalid INSERT column '{}'",
                    tokens[i]
                ));
            }
            columns.push(tokens[i].clone());
            i += 1;
        }
        if tokens.get(i).map(String::as_str) != Some(")") {
            return Err("Expected ) closing INSERT column list".into());
        }
        if columns.is_empty() {
            return Err("Syntax error: INSERT column list cannot be empty".into());
        }
        i += 1; // skip )
    }

    if tokens.get(i).map(|t| t.to_uppercase()) != Some("VALUES".into()) {
        return Err("Expected VALUES".into());
    }
    i += 1;

    let mut all_values = Vec::new();
    while i < tokens.len() {
        if !all_values.is_empty() {
            if tokens[i] != "," {
                return Err(format!(
                    "Syntax error: expected ',' before '{}' in INSERT VALUES",
                    tokens[i]
                ));
            }
            i += 1;
            if tokens.get(i).map(String::as_str) != Some("(") {
                return Err("Expected '(' after ',' in VALUES".into());
            }
        }
        if tokens[i] == "(" {
            i += 1;
            let mut row = Vec::new();
            while i < tokens.len() && tokens[i] != ")" {
                if !row.is_empty() {
                    if tokens[i] != "," {
                        return Err(format!(
                            "Syntax error: expected ',' before '{}' in VALUES",
                            tokens[i]
                        ));
                    }
                    i += 1;
                    if i >= tokens.len() || tokens[i] == ")" {
                        return Err("Syntax error: trailing ',' in VALUES tuple".into());
                    }
                }
                if !is_valid_value_token(&tokens[i]) {
                    return Err(format!(
                        "Syntax error: unexpected token '{}' in VALUES",
                        tokens[i]
                    ));
                }
                row.push(parse_value(&tokens[i]));
                i += 1;
            }
            if tokens.get(i).map(String::as_str) != Some(")") {
                return Err("Expected ) closing VALUES tuple".into());
            }
            i += 1; // skip )
            if row.is_empty() {
                return Err("VALUES tuple cannot be empty".into());
            }
            all_values.push(row);
        } else {
            return Err(format!(
                "Syntax error: unexpected token '{}' in INSERT VALUES",
                tokens[i]
            ));
        }
    }
    if all_values.is_empty() {
        return Err("INSERT VALUES requires at least one row".into());
    }

    Ok(SqlStatement::Insert {
        table,
        columns,
        values: all_values,
    })
}

fn parse_select_values(tokens: &[String]) -> Result<SqlStatement, String> {
    let tail_start = query_tail_start(tokens);
    let tail = parse_query_tail(&tokens[tail_start..], true)?;
    let tokens = &tokens[..tail_start];
    if tokens.len() <= 1 {
        return Err("Syntax error: empty SELECT list".into());
    }
    if parse_literal_select_value(&tokens[1]).is_none() {
        return Err("Expected FROM".into());
    }

    let mut i = 1;
    let mut items = Vec::new();
    let mut type_oids = Vec::new();
    while i < tokens.len() {
        if !items.is_empty() {
            if tokens[i] != "," {
                return Err(format!(
                    "Syntax error: expected ',' before '{}' in SELECT",
                    tokens[i]
                ));
            }
            i += 1;
            if i >= tokens.len() {
                return Err("Syntax error: trailing ',' in SELECT list".into());
            }
        }
        let (val, oid) = parse_literal_select_value(&tokens[i])
            .ok_or_else(|| format!("Syntax error: unexpected token '{}' in SELECT", tokens[i]))?;
        i += 1;

        let alias = if i < tokens.len() && tokens[i].eq_ignore_ascii_case("AS") {
            i += 1;
            let name = tokens
                .get(i)
                .ok_or_else(|| "Syntax error: expected alias after AS".to_string())?;
            if !is_valid_identifier(name) {
                return Err(format!("Syntax error: invalid alias '{name}'"));
            }
            i += 1;
            Some(name.clone())
        } else {
            None
        };

        items.push((val, alias));
        type_oids.push(oid);
        if items.len() > MAX_SQL_SELECT_COLUMNS {
            return Err("Syntax error: SELECT list exceeds maximum column count".into());
        }
    }

    Ok(SqlStatement::SelectValues {
        items,
        type_oids,
        tail,
    })
}

fn parse_select_columns(tokens: &[String], from_idx: usize) -> Result<Vec<SelectColumn>, String> {
    if from_idx <= 1 {
        return Err("Syntax error: empty SELECT column list".into());
    }

    let mut i = 1;
    let mut columns = Vec::new();
    while i < from_idx {
        if !columns.is_empty() {
            if tokens[i] != "," {
                return Err(format!(
                    "Syntax error: expected ',' before '{}' in SELECT list",
                    tokens[i]
                ));
            }
            i += 1;
            if i >= from_idx {
                return Err("Syntax error: trailing ',' in SELECT list".into());
            }
        }

        let upper = tokens[i].to_uppercase();
        let col = if tokens[i] == "*" {
            i += 1;
            columns.push(SelectColumn::Star);
            if columns.len() > MAX_SQL_SELECT_COLUMNS {
                return Err("Syntax error: SELECT list exceeds maximum column count".into());
            }
            continue;
        } else if (upper == "ROW_NUMBER" || upper == "RANK" || upper == "DENSE_RANK")
            && tokens.get(i + 1).map(String::as_str) == Some("(")
        {
            let func = match upper.as_str() {
                "ROW_NUMBER" => WindowFuncType::RowNumber,
                "RANK" => WindowFuncType::Rank,
                "DENSE_RANK" => WindowFuncType::DenseRank,
                _ => unreachable!(),
            };
            i += 2; // skip func and '('
            if tokens.get(i).map(String::as_str) != Some(")") {
                return Err("Syntax error: expected ')' after window function name".into());
            }
            i += 1;
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("OVER") {
                return Err("Syntax error: expected OVER after window function".into());
            }
            i += 1;
            if tokens.get(i).map(String::as_str) != Some("(") {
                return Err("Syntax error: expected '(' after OVER".into());
            }
            i += 1;
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("ORDER")
                || tokens.get(i + 1).map(|t| t.to_uppercase()).as_deref() != Some("BY")
            {
                return Err("Syntax error: expected ORDER BY in window specification".into());
            }
            i += 2;
            let order_col = tokens
                .get(i)
                .filter(|t| is_valid_column_ref(t))
                .ok_or_else(|| "Syntax error: missing window ORDER BY column".to_string())?
                .clone();
            i += 1;
            let desc = if tokens.get(i).map(|t| t.to_uppercase()).as_deref() == Some("DESC") {
                i += 1;
                true
            } else {
                if tokens.get(i).map(|t| t.to_uppercase()).as_deref() == Some("ASC") {
                    i += 1;
                }
                false
            };
            if tokens.get(i).map(String::as_str) != Some(")") {
                return Err("Syntax error: expected ')' closing window OVER clause".into());
            }
            i += 1;
            SelectColumn::WindowFunc {
                func,
                order_by: order_col,
                desc,
            }
        } else if matches!(upper.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
            && tokens.get(i + 1).map(String::as_str) == Some("(")
        {
            let (func, col, next_i) = parse_aggregate_expr(tokens, i)?;
            i = next_i;
            SelectColumn::Aggregate(func, col)
        } else if let Some((table, col)) = split_unquoted_dot(&tokens[i]) {
            if !is_valid_column_ref(&tokens[i]) {
                return Err(format!(
                    "Syntax error: invalid qualified column '{}'",
                    tokens[i]
                ));
            }
            i += 1;
            SelectColumn::Qualified(table.into(), col.into())
        } else if is_valid_identifier(&tokens[i]) {
            let name = tokens[i].clone();
            i += 1;
            SelectColumn::Named(name)
        } else {
            return Err(format!(
                "Syntax error: unexpected token '{}' in SELECT list",
                tokens[i]
            ));
        };

        let col = if i < from_idx && tokens[i].eq_ignore_ascii_case("AS") {
            i += 1;
            if i >= from_idx {
                return Err("Syntax error: expected alias after AS".into());
            }
            let alias = &tokens[i];
            if !is_valid_identifier(alias) {
                return Err(format!("Syntax error: invalid alias '{alias}'"));
            }
            i += 1;
            SelectColumn::Aliased(Box::new(col), alias.clone())
        } else {
            col
        };
        columns.push(col);
        if columns.len() > MAX_SQL_SELECT_COLUMNS {
            return Err("Syntax error: SELECT list exceeds maximum column count".into());
        }
    }

    Ok(columns)
}

fn parse_select_sql(tokens: &[String], depth: usize) -> Result<SqlStatement, String> {
    // Locate top-level FROM (outside parentheses) so literal SELECT queries
    // without FROM (`SELECT 1`, `SELECT 'hello'`, `SELECT NULL`) parse cleanly.
    let from_pos = find_top_level_from(tokens);

    let Some(from_idx) = from_pos else {
        return parse_select_values(tokens);
    };

    let columns = parse_select_columns(tokens, from_idx)?;
    let mut i = from_idx + 1;

    let left_table = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&left_table) {
        return Err(format!("Syntax error: invalid table name '{left_table}'"));
    }
    i += 1;

    // Check for JOIN
    let from = if i < tokens.len() {
        let upper = tokens.get(i).map(|t| t.to_uppercase()).unwrap_or_default();
        if upper == "JOIN" || upper == "INNER" || upper == "LEFT" || upper == "RIGHT" {
            let join_type = match upper.as_str() {
                "LEFT" => {
                    i += 1;
                    JoinType::Left
                }
                "RIGHT" => {
                    i += 1;
                    JoinType::Right
                }
                "INNER" => {
                    i += 1;
                    JoinType::Inner
                }
                _ => JoinType::Inner,
            };
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("JOIN") {
                return Err("Expected JOIN".into());
            }
            i += 1;
            let right = tokens.get(i).ok_or("Missing right table")?.clone();
            if !is_valid_identifier(&right) {
                return Err(format!("Syntax error: invalid table name '{right}'"));
            }
            i += 1;
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("ON") {
                return Err("Expected ON after JOIN table".into());
            }
            i += 1;
            let on_left_full = tokens.get(i).ok_or("Missing join condition")?.clone();
            if !is_valid_column_ref(&on_left_full) {
                return Err(format!(
                    "Syntax error: invalid join column '{on_left_full}'"
                ));
            }
            i += 1;
            if tokens.get(i).map(String::as_str) != Some("=") {
                return Err("Expected '=' in JOIN ON condition".into());
            }
            i += 1;
            let on_right_full = tokens.get(i).ok_or("Missing join right col")?.clone();
            if !is_valid_column_ref(&on_right_full) {
                return Err(format!(
                    "Syntax error: invalid join column '{on_right_full}'"
                ));
            }
            i += 1;

            let lhs = split_unquoted_dot(&on_left_full).map(|v| v.0);
            let rhs = split_unquoted_dot(&on_right_full).map(|v| v.0);
            for q in [lhs, rhs].into_iter().flatten() {
                if q != left_table && q != right {
                    return Err(format!("table {q} is not in the FROM clause"));
                }
            }
            if lhs.is_some() && lhs == rhs && left_table != right {
                return Err("JOIN condition must reference both tables".into());
            }
            let (on_left_full, on_right_full) = if lhs == Some(&right) || rhs == Some(&left_table) {
                (on_right_full, on_left_full)
            } else {
                (on_left_full, on_right_full)
            };
            let on_left = bare_column_name(&on_left_full).to_string();
            let on_right = bare_column_name(&on_right_full).to_string();

            FromClause::Join {
                left: left_table,
                right,
                join_type,
                on_left,
                on_right,
            }
        } else {
            FromClause::Table(left_table)
        }
    } else {
        FromClause::Table(left_table)
    };

    // WHERE
    let where_clause = if i < tokens.len() && tokens[i].to_uppercase() == "WHERE" {
        i += 1;
        let (expr, new_i) = parse_where_expr(tokens, i, depth)?;
        i = new_i;
        Some(expr)
    } else {
        None
    };

    // GROUP BY
    let mut group_by = Vec::new();
    if i < tokens.len() && tokens[i].to_uppercase() == "GROUP" {
        i += 1;
        if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("BY") {
            return Err("Expected BY after GROUP".into());
        }
        i += 1;
        while i < tokens.len() {
            let upper = tokens[i].to_uppercase();
            if upper == "ORDER" || upper == "LIMIT" || upper == "OFFSET" || upper == "HAVING" {
                break;
            }
            if !group_by.is_empty() {
                if tokens[i] != "," {
                    return Err(format!(
                        "Syntax error: expected ',' before '{}' in GROUP BY",
                        tokens[i]
                    ));
                }
                i += 1;
                if i >= tokens.len() {
                    return Err("Syntax error: trailing ',' in GROUP BY".into());
                }
            }
            if !is_valid_column_ref(&tokens[i]) {
                return Err(format!(
                    "Syntax error: invalid GROUP BY column '{}'",
                    tokens[i]
                ));
            }
            group_by.push(tokens[i].clone());
            i += 1;
        }
        if group_by.is_empty() {
            return Err("Syntax error: expected column after GROUP BY".into());
        }
    }

    // HAVING (post-aggregate filter)
    let having = if i < tokens.len() && tokens[i].to_uppercase() == "HAVING" {
        i += 1;
        let (expr, new_i) = parse_where_expr(tokens, i, depth)?;
        i = new_i;
        Some(expr)
    } else {
        None
    };

    let QueryTail {
        order_by,
        limit,
        offset,
        ..
    } = parse_query_tail(&tokens[i..], false)?;
    Ok(SqlStatement::Select {
        columns,
        from,
        where_clause,
        group_by,
        having,
        order_by,
        limit,
        offset,
    })
}

fn parse_query_tail(tokens: &[String], output_only: bool) -> Result<QueryTail, String> {
    let mut i = 0;
    let mut order_by = Vec::new();
    if i < tokens.len() && tokens[i].to_uppercase() == "ORDER" {
        i += 1;
        if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("BY") {
            return Err("Expected BY after ORDER".into());
        }
        i += 1;
        while i < tokens.len() {
            let upper = tokens[i].to_uppercase();
            if upper == "LIMIT" || upper == "OFFSET" {
                break;
            }
            if !order_by.is_empty() {
                if tokens[i] != "," {
                    return Err(format!(
                        "Syntax error: expected ',' before '{}' in ORDER BY",
                        tokens[i]
                    ));
                }
                i += 1;
                if i >= tokens.len() {
                    return Err("Syntax error: trailing ',' in ORDER BY".into());
                }
            }
            let item_upper = tokens[i].to_uppercase();
            let col = if !output_only
                && matches!(item_upper.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
                && tokens.get(i + 1).map(String::as_str) == Some("(")
            {
                let (func, arg, next_i) = parse_aggregate_expr(tokens, i)?;
                i = next_i;
                format!("{}({arg})", format!("{func:?}").to_lowercase())
            } else {
                if !(is_valid_column_ref(&tokens[i])
                    || output_only && tokens[i].bytes().all(|b| b.is_ascii_digit()))
                {
                    return Err(format!(
                        "Syntax error: invalid ORDER BY column '{}'",
                        tokens[i]
                    ));
                }
                let col = tokens[i].clone();
                i += 1;
                col
            };
            let desc = if i < tokens.len() && tokens[i].to_uppercase() == "DESC" {
                i += 1;
                true
            } else {
                if i < tokens.len() && tokens[i].to_uppercase() == "ASC" {
                    i += 1;
                }
                false
            };
            order_by.push(OrderByItem { column: col, desc });
        }
        if order_by.is_empty() {
            return Err("Syntax error: expected column after ORDER BY".into());
        }
    }

    let mut tail = QueryTail {
        order_by,
        limit: None,
        offset: None,
        limit_param: None,
        offset_param: None,
    };
    while i < tokens.len() {
        let (value, param) = match tokens[i].to_ascii_uppercase().as_str() {
            "LIMIT" => (&mut tail.limit, &mut tail.limit_param),
            "OFFSET" => (&mut tail.offset, &mut tail.offset_param),
            _ => return Err(format!("Syntax error: unexpected token '{}'", tokens[i])),
        };
        if value.is_some() || param.is_some() {
            return Err("Duplicate LIMIT or OFFSET".into());
        }
        let raw = tokens.get(i + 1).ok_or("Missing LIMIT or OFFSET value")?;
        if output_only && let Some((SqlValue::Placeholder(n), _)) = parse_literal_select_value(raw)
        {
            *param = Some(n);
        } else {
            *value = Some(raw.parse().map_err(|_| "Invalid LIMIT or OFFSET")?);
        }
        i += 2;
    }
    Ok(tail)
}

fn fold_balanced_where(terms: &mut [Option<WhereExpr>], is_or: bool) -> WhereExpr {
    debug_assert_ne!(terms.len(), 0);
    if terms.len() == 1 {
        return terms[0].take().expect("single boolean term present");
    }
    let mid = terms.len() / 2;
    let (left_slice, right_slice) = terms.split_at_mut(mid);
    let left = fold_balanced_where(left_slice, is_or);
    let right = fold_balanced_where(right_slice, is_or);
    if is_or {
        WhereExpr::Or(Box::new(left), Box::new(right))
    } else {
        WhereExpr::And(Box::new(left), Box::new(right))
    }
}

fn parse_where_expr(
    tokens: &[String],
    start: usize,
    depth: usize,
) -> Result<(WhereExpr, usize), String> {
    if depth > MAX_SQL_PARSE_DEPTH {
        return Err("Syntax error: query nesting depth limit exceeded".into());
    }
    // OR has LOWEST precedence — this is the top-level entry point.
    // SQL standard: AND binds tighter than OR (`a AND b OR c` = `(a AND b) OR c`).
    // Fold associative OR chains into a balanced binary tree (height <= 12) so
    // long boolean chains never blow the worker thread stack during recursive
    // AST traversal or Drop.
    let (first, mut i) = parse_where_and(tokens, start, depth)?;
    let mut terms = vec![Some(first)];

    while i < tokens.len() {
        let upper = tokens[i].to_uppercase();
        if upper == "OR" {
            if terms.len() >= MAX_SQL_BOOLEAN_CHAIN_TERMS {
                return Err("Syntax error: boolean expression exceeds maximum term count".into());
            }
            i += 1;
            let (right, ni) = parse_where_and(tokens, i, depth)?;
            i = ni;
            terms.push(Some(right));
        } else {
            break;
        }
    }
    Ok((fold_balanced_where(&mut terms, true), i))
}

fn parse_where_and(
    tokens: &[String],
    start: usize,
    depth: usize,
) -> Result<(WhereExpr, usize), String> {
    // AND has HIGHER precedence than OR. Fold associative AND chains into a
    // balanced binary tree so AST height stays logarithmic.
    let (first, mut i) = parse_where_atom(tokens, start, depth)?;
    let mut terms = vec![Some(first)];

    while i < tokens.len() {
        let upper = tokens[i].to_uppercase();
        if upper == "AND" {
            if terms.len() >= MAX_SQL_BOOLEAN_CHAIN_TERMS {
                return Err("Syntax error: boolean expression exceeds maximum term count".into());
            }
            i += 1;
            let (right, ni) = parse_where_atom(tokens, i, depth)?;
            i = ni;
            terms.push(Some(right));
        } else {
            break;
        }
    }
    Ok((fold_balanced_where(&mut terms, false), i))
}

fn parse_where_atom(
    tokens: &[String],
    start: usize,
    depth: usize,
) -> Result<(WhereExpr, usize), String> {
    if depth > MAX_SQL_PARSE_DEPTH {
        return Err("Syntax error: query nesting depth limit exceeded".into());
    }
    if start >= tokens.len() {
        return Err("Unexpected end in WHERE".into());
    }

    let mut i = start;
    if tokens[i].to_uppercase() == "NOT" {
        i += 1;
        let (inner, ni) = parse_where_atom(tokens, i, depth + 1)?;
        return Ok((WhereExpr::Not(Box::new(inner)), ni));
    }

    if tokens[i] == "(" {
        i += 1;
        let (expr, ni) = parse_where_expr(tokens, i, depth + 1)?;
        i = ni;
        if tokens.get(i).map(String::as_str) != Some(")") {
            return Err("Syntax error: expected ')' in WHERE".into());
        }
        i += 1;
        return Ok((expr, i));
    }

    // Handle aggregate function references in HAVING: COUNT(*), SUM(col), etc.
    let agg_funcs = ["COUNT", "SUM", "AVG", "MIN", "MAX"];
    let col_upper = tokens[i].to_uppercase();
    let (col_name, mut i) = if agg_funcs.contains(&col_upper.as_str())
        && i + 1 < tokens.len()
        && tokens[i + 1] == "("
    {
        let (func, arg, next_i) = parse_aggregate_expr(tokens, i)?;
        (
            format!("{}({arg})", format!("{func:?}").to_lowercase()),
            next_i,
        )
    } else {
        if !is_valid_column_ref(&tokens[i]) {
            return Err(format!(
                "Syntax error: unexpected token '{}' in WHERE",
                tokens[i]
            ));
        }
        // Keep a qualified name intact: `orders.id` must reach validation
        // and evaluation still qualified, so a bogus qualifier is an error
        // and the name binds to the right table on a column clash.
        (tokens[i].clone(), i + 1)
    };

    if i < tokens.len() && tokens[i].to_uppercase() == "IS" {
        i += 1;
        if i < tokens.len() && tokens[i].to_uppercase() == "NOT" {
            i += 1;
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("NULL") {
                return Err("Syntax error: expected NULL after IS NOT".into());
            }
            i += 1;
            return Ok((WhereExpr::IsNotNull(col_name), i));
        } else {
            if tokens.get(i).map(|t| t.to_uppercase()).as_deref() != Some("NULL") {
                return Err("Syntax error: expected NULL after IS".into());
            }
            i += 1;
            return Ok((WhereExpr::IsNull(col_name), i));
        }
    }

    if i < tokens.len() && tokens[i].to_uppercase() == "IN" {
        i += 1;
        if tokens.get(i).map(String::as_str) != Some("(") {
            return Err("Syntax error: expected '(' after IN".into());
        }
        i += 1;
        // Check if this is a subquery: IN (SELECT ...)
        if i < tokens.len() && (tokens[i].eq_ignore_ascii_case("SELECT") || tokens[i] == "(") {
            // Collect all tokens until matching )
            let mut paren_depth = 1usize;
            let sub_start = i;
            let mut sub_end = i;
            while sub_end < tokens.len() {
                if tokens[sub_end] == "(" {
                    paren_depth += 1;
                }
                if tokens[sub_end] == ")" {
                    paren_depth -= 1;
                    if paren_depth == 0 {
                        break;
                    }
                }
                sub_end += 1;
            }
            if paren_depth != 0 {
                return Err("Syntax error: unclosed '(' in IN subquery".into());
            }
            let sub_stmt = parse_sql_tokens(&tokens[sub_start..sub_end], depth + 1)?;
            i = sub_end + 1;
            return Ok((WhereExpr::InSubquery(col_name, Box::new(sub_stmt)), i));
        }
        // Regular IN (val1, val2, ...)
        let mut vals = Vec::new();
        while i < tokens.len() && tokens[i] != ")" {
            if !vals.is_empty() {
                if tokens[i] != "," {
                    return Err(format!(
                        "Syntax error: expected ',' before '{}' in IN list",
                        tokens[i]
                    ));
                }
                i += 1;
                if i >= tokens.len() || tokens[i] == ")" {
                    return Err("Syntax error: trailing ',' in IN list".into());
                }
            }
            if !is_valid_value_token(&tokens[i]) {
                return Err(format!(
                    "Syntax error: unexpected token '{}' in IN list",
                    tokens[i]
                ));
            }
            vals.push(parse_value(&tokens[i]));
            i += 1;
        }
        if tokens.get(i).map(String::as_str) != Some(")") {
            return Err("Syntax error: expected ')' closing IN list".into());
        }
        if vals.is_empty() {
            return Err("Syntax error: IN list cannot be empty".into());
        }
        i += 1; // skip )
        return Ok((WhereExpr::In(col_name, vals), i));
    }

    let op = if i >= tokens.len() {
        return Err("Missing operator".into());
    } else {
        match tokens[i].as_str() {
            "=" => CmpOp::Eq,
            "!=" | "<>" => CmpOp::Ne,
            ">" => CmpOp::Gt,
            "<" => CmpOp::Lt,
            ">=" => CmpOp::Gte,
            "<=" => CmpOp::Lte,
            "LIKE" | "like" => CmpOp::Like,
            other => return Err(format!("Unknown operator: {}", other)),
        }
    };
    i += 1;

    let value = if i >= tokens.len() {
        return Err("Missing value".into());
    } else if !is_valid_value_token(&tokens[i]) {
        return Err(format!(
            "Syntax error: unexpected token '{}' as value",
            tokens[i]
        ));
    } else {
        parse_value(&tokens[i])
    };
    i += 1;

    Ok((
        WhereExpr::Comparison {
            column: col_name,
            op,
            value,
        },
        i,
    ))
}

fn parse_update_sql(tokens: &[String], depth: usize) -> Result<SqlStatement, String> {
    let mut i = 1;
    let table = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&table) {
        return Err(format!("Syntax error: invalid table name '{table}'"));
    }
    i += 1;
    if tokens.get(i).map(|t| t.to_uppercase()) != Some("SET".into()) {
        return Err("Expected SET after table name".into());
    }
    i += 1;

    let mut assignments = Vec::new();
    while i < tokens.len() {
        let upper = tokens[i].to_uppercase();
        if upper == "WHERE" {
            break;
        }
        if !assignments.is_empty() {
            if tokens[i] != "," {
                return Err(format!(
                    "Syntax error: expected ',' before '{}' in UPDATE SET",
                    tokens[i]
                ));
            }
            i += 1;
            if i >= tokens.len() || tokens[i].eq_ignore_ascii_case("WHERE") {
                return Err("Syntax error: trailing ',' in UPDATE SET".into());
            }
        }
        let col = tokens[i].clone();
        if !is_valid_identifier(&col) {
            return Err(format!("Syntax error: invalid assignment column '{col}'"));
        }
        i += 1;
        if tokens.get(i).map(String::as_str) != Some("=") {
            return Err("Expected '=' in UPDATE SET assignment".into());
        }
        i += 1;
        let val_tok = tokens.get(i).ok_or("Missing value")?;
        if !is_valid_value_token(val_tok) {
            return Err(format!(
                "Syntax error: unexpected token '{val_tok}' in UPDATE SET"
            ));
        }
        let val = parse_value(val_tok);
        i += 1;
        assignments.push((col, val));
    }
    if assignments.is_empty() {
        return Err("Syntax error: expected assignment after SET".into());
    }

    let where_clause = if i < tokens.len() && tokens[i].to_uppercase() == "WHERE" {
        i += 1;
        let (expr, new_i) = parse_where_expr(tokens, i, depth)?;
        i = new_i;
        Some(expr)
    } else {
        None
    };

    if i < tokens.len() {
        return Err(format!("Syntax error: unexpected token '{}'", tokens[i]));
    }

    Ok(SqlStatement::Update {
        table,
        assignments,
        where_clause,
    })
}

fn parse_delete_sql(tokens: &[String], depth: usize) -> Result<SqlStatement, String> {
    let mut i = 1;
    if tokens.get(i).map(|t| t.to_uppercase()) != Some("FROM".into()) {
        return Err("Expected FROM after DELETE".into());
    }
    i += 1;
    let table = tokens.get(i).ok_or("Missing table name")?.clone();
    if !is_valid_identifier(&table) {
        return Err(format!("Syntax error: invalid table name '{table}'"));
    }
    i += 1;

    let where_clause = if i < tokens.len() && tokens[i].to_uppercase() == "WHERE" {
        i += 1;
        let (expr, new_i) = parse_where_expr(tokens, i, depth)?;
        i = new_i;
        Some(expr)
    } else {
        None
    };

    if i < tokens.len() {
        return Err(format!("Syntax error: unexpected token '{}'", tokens[i]));
    }

    Ok(SqlStatement::Delete {
        table,
        where_clause,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prop_assert_eq;

    #[test]
    fn test_create_table() {
        let stmt = parse_sql(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT)",
        )
        .unwrap();
        match stmt {
            SqlStatement::CreateTable { name, columns, .. } => {
                assert_eq!(name, "users");
                assert_eq!(columns.len(), 3);
                assert!(columns[0].primary_key);
                assert!(!columns[1].nullable);
            }
            _ => panic!("Expected CreateTable"),
        }
    }

    #[test]
    fn test_insert() {
        let stmt = parse_sql("INSERT INTO users (id, name) VALUES (1, 'Alice')").unwrap();
        match stmt {
            SqlStatement::Insert {
                table,
                columns,
                values,
            } => {
                assert_eq!(table, "users");
                assert_eq!(columns, vec!["id", "name"]);
                assert_eq!(values[0][0], SqlValue::Integer(1));
            }
            _ => panic!("Expected Insert"),
        }
    }

    #[test]
    fn test_select_join() {
        let stmt = parse_sql("SELECT * FROM users JOIN orders ON users.id = orders.user_id WHERE users.name = 'Alice'").unwrap();
        match stmt {
            SqlStatement::Select {
                from: FromClause::Join { left, right, .. },
                ..
            } => {
                assert_eq!(left, "users");
                assert_eq!(right, "orders");
            }
            _ => panic!("Expected Select with Join"),
        }
    }

    #[test]
    fn test_where_or() {
        let stmt = parse_sql("SELECT * FROM users WHERE name = 'Alice' OR name = 'Bob'").unwrap();
        match stmt {
            SqlStatement::Select {
                where_clause: Some(WhereExpr::Or(..)),
                ..
            } => {}
            _ => panic!("Expected OR clause"),
        }
    }

    #[test]
    fn test_aggregates() {
        let stmt = parse_sql("SELECT COUNT(*), SUM(amount) FROM orders GROUP BY user_id").unwrap();
        match stmt {
            SqlStatement::Select {
                columns, group_by, ..
            } => {
                assert_eq!(columns.len(), 2);
                assert_eq!(group_by, vec!["user_id"]);
            }
            _ => panic!("Expected Select"),
        }
    }

    #[test]
    fn test_full_lowercase_statement_parses_identically() {
        // SQL keywords are case-insensitive per the SQL standard.
        let stmt = parse_sql(
            "create table if not exists users (id integer primary key, name text not null)",
        )
        .expect("lowercase DDL must parse");
        match stmt {
            SqlStatement::CreateTable { name, columns, .. } => {
                assert_eq!(name, "users");
                assert!(columns[0].primary_key);
                assert!(!columns[1].nullable);
            }
            _ => panic!("Expected CreateTable"),
        }
    }

    #[test]
    fn test_mixed_case_dml_parses_identically() {
        let plain = parse_sql("Insert Into users (id, name) Values (1, 'Bala')")
            .expect("mixed-case INSERT must parse");
        match plain {
            SqlStatement::Insert {
                table,
                columns,
                values,
            } => {
                assert_eq!(table, "users");
                assert_eq!(columns, vec!["id", "name"]);
                assert_eq!(values.len(), 1);
            }
            _ => panic!("Expected Insert"),
        }
    }

    #[test]
    fn test_lowercase_select_with_join_group_order_limit() {
        // Note: the parser does not support table aliases; the case matrix
        // below uses fully qualified names like the existing join tests.
        let stmt = parse_sql(
            "select users.id, count(*) from users join orders on users.id = orders.user_id where users.id > 5 group by users.id having count(*) > 2 order by users.id desc limit 10 offset 2",
        )
        .expect("lowercase SELECT must parse");
        match stmt {
            SqlStatement::Select {
                from,
                where_clause,
                group_by,
                having,
                order_by,
                limit,
                offset,
                ..
            } => {
                assert!(matches!(from, FromClause::Join { .. }));
                assert!(where_clause.is_some());
                assert_eq!(group_by, vec!["users.id"]);
                assert!(having.is_some());
                assert_eq!(order_by.len(), 1);
                assert!(order_by[0].desc);
                assert_eq!(limit, Some(10));
                assert_eq!(offset, Some(2));
            }
            _ => panic!("Expected Select"),
        }
    }

    #[test]
    fn test_negative_number_literal_round_trip() {
        let tokens = tokenize("SELECT * FROM t WHERE x > -1 AND y < -5");
        let joined = tokens.join(" ");
        assert_eq!(
            joined, "SELECT * FROM t WHERE x > -1 AND y < -5",
            "negative numbers must re-join verbatim for a UNION/EXPLAIN re-parse"
        );
        assert_eq!(parse_value("-5"), SqlValue::Integer(-5));
    }

    #[test]
    fn test_quoted_quote_escape_chain() {
        // Four quotes = an empty string containing one escaped quote -> "'".
        assert_eq!(parse_value("''''"), SqlValue::Text("'".into()));
        // O''Brien round-trips through tokenize without losing the escape.
        let tokens = tokenize("SELECT 'O''Brien'");
        assert_eq!(tokens, vec!["SELECT", "'O''Brien'"]);
        assert_eq!(parse_value(&tokens[1]), SqlValue::Text("O'Brien".into()));
    }

    proptest::proptest! {
        #[test]
        fn quoted_string_round_trips(s in ".*") {
            let escaped = s.replace('\'', "''");
            let tokens = tokenize(&format!("'{}'", escaped));
            prop_assert_eq!(tokens.len(), 1);
            prop_assert_eq!(parse_value(&tokens[0]), SqlValue::Text(s));
        }
    }

    #[test]
    fn test_lowercase_update_delete_and_show_tables() {
        parse_sql("update users set name = 'bala' where id = 1").expect("lowercase UPDATE");
        parse_sql("delete from users where id = 1").expect("lowercase DELETE");
        parse_sql("show tables").expect("lowercase SHOW TABLES");
        parse_sql("Explain Select * From users").expect("mixed-case EXPLAIN");
    }

    #[test]
    fn coerce_param_keeps_exact_digits_past_i64() {
        // In range: numeric.
        assert!(matches!(coerce_param("42"), SqlValue::Integer(42)));
        // i64 max, still Integer.
        assert!(matches!(
            coerce_param("9223372036854775807"),
            SqlValue::Integer(9223372036854775807)
        ));
        // One past i64 max: i128 parses it, SqlValue cannot hold it, so the
        // exact text survives rather than becoming a lossy Float.
        assert_eq!(
            coerce_param("9223372036854775808"),
            SqlValue::Text("9223372036854775808".to_string())
        );
        // A round-tripping float stays a float; a word stays text.
        assert!(matches!(coerce_param("1.5"), SqlValue::Float(_)));
        assert_eq!(coerce_param("abc"), SqlValue::Text("abc".to_string()));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]
        #[test]
        fn sql_and_kv_parsers_never_panic_on_arbitrary_input(s in "\\PC{0,128}") {
            let _ = parse_sql(&s);
            let _ = crate::query::parse_query(&s);
        }

        #[test]
        fn sql_and_kv_parsers_never_panic_on_keyword_soup(
            parts in proptest::collection::vec(
                proptest::sample::select(vec![
                    "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT",
                    "OFFSET", "JOIN", "INNER", "LEFT", "RIGHT", "ON", "UNION", "ALL",
                    "INTERSECT", "EXCEPT", "INSERT", "INTO", "VALUES", "UPDATE", "SET",
                    "DELETE", "CREATE", "DROP", "TABLE", "SHOW", "TABLES", "EXPLAIN",
                    "ANALYZE", "COUNT", "SUM", "AVG", "MIN", "MAX", "AS", "IS", "NOT",
                    "NULL", "TRUE", "FALSE", "IN", "AND", "OR", "ROW_NUMBER", "OVER",
                    "(", ")", ",", "*", "=", "!=", "<>", ">=", "<=", "'abc'", "'unterm",
                    "1", "-42", "3.5", "$1", "users", "id", "a.b", "version", "VERSION()",
                ]),
                0..16,
            )
        ) {
            let sql = parts.join(" ");
            let _ = parse_sql(&sql);
            let _ = crate::query::parse_query(&sql);
        }
    }
}
