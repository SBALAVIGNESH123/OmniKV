//! SQLancer-style randomized SQL & `PgWire` correctness oracle suite.
//!
//! Implements eight automated SQL and `PgWire` bug-finding test suites against `OmniKV`:
//! 1. **TLP (Ternary Logic Partitioning):** verifies 3-valued logic partitioning
//!    (`WHERE P` and `WHERE NOT (P)` disjointness and exact match against an independent
//!    3VL reference model) plus `COUNT`/`SUM`/`MIN`/`MAX` aggregate invariants across
//!    NULLs, integers (including > 2^53), floats (-0.0 vs 0.0), booleans, and edge-case
//!    text (`\n`, `%`, `_`, `\`, `'`, `""`).
//! 2. **`NoREC` (Non-Optimizing Reference Engine Construction):** mirrors identical
//!    schemas, rows, and DML mutations onto a secondary-indexed table (verified via
//!    `EXPLAIN` to hit `IndexScan`) and an unindexed reference table, asserting identical
//!    results across 120 randomized `WHERE`/`ORDER BY`/`LIMIT`/`OFFSET` queries plus
//!    `GROUP BY`/`HAVING`, `JOIN`, and `UNION`/`INTERSECT`/`EXCEPT` queries.
//! 3. **PQS (Pivoted Query Synthesis):** synthesizes nested random predicates
//!    guaranteed to evaluate to `TRUE` on a chosen pivot row (including rows
//!    containing NULLs) and asserts the pivot row is returned over BOTH the
//!    embedded `SqlExecutor` and a live `PgWire` TCP connection.
//! 4. **Live `PgWire` No-Panic Session Recovery Fuzzing:** fires 38 explicitly invalid
//!    SQL statements (asserting each returns an error) plus empty and randomized token
//!    soups over both Simple Query and Extended Query protocols on a single persistent
//!    `PgWire` TCP session, asserting zero disconnects/panics and `SELECT 1` recovery.
//! 5. **Subquery `IN` 3VL, Randomized DML + Secondary-Index + Live `PgWire` `BEGIN`/
//!    `COMMIT`/`ROLLBACK` Equivalence, Aggregates/Windows + `$1` Injection Fuzz, and
//!    Targeted Regressions.**

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;

use omni_engine::catalog::{Catalog, Column, ColumnType, RowFormat, TableDef};
use omni_engine::hardening::RateLimiter;
use omni_engine::pgwire::PgWireServer;
use omni_engine::secondary_index::IndexFieldType;
use omni_engine::sql::{SqlValue, parse_sql};
use omni_engine::sql_exec::{ExecResult, SqlExecutor};
use omni_engine::{OmniKV, WriteBatch};
use tempfile::TempDir;

// ═══════════════════════════════════════════════════════════════════════════
// Deterministic Seeded PRNG + Test Environment Helpers
// ═══════════════════════════════════════════════════════════════════════════

struct Lcg(u64);

impl Lcg {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    const fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    fn range(&mut self, bound: usize) -> usize {
        // Use the upper 32 bits of the 64-bit LCG output so consecutive draws
        // (such as `order_col` mod 4 followed by `dir_kw` mod 2) never suffer
        // from mod-2^64 low-bit parity alternation.
        let high = self.next_u64() >> 32;
        usize::try_from(high % u64::try_from(bound).expect("bound fits u64"))
            .expect("remainder fits usize")
    }

    fn chance(&mut self, num: usize, den: usize) -> bool {
        self.range(den) < num
    }
}

fn engine_path(dir: &Path, name: &str) -> String {
    dir.join(name)
        .to_str()
        .expect("utf-8 temp path")
        .to_string()
}

fn create_sql_env() -> (TempDir, Arc<OmniKV>, SqlExecutor) {
    let dir = TempDir::new().expect("tempdir");
    let db = OmniKV::open(
        &engine_path(dir.path(), "manifest.json"),
        &engine_path(dir.path(), "wal.log"),
    )
    .expect("open db");
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog);
    (dir, db, exec)
}

fn run_sql(exec: &SqlExecutor, sql: &str) -> ExecResult {
    let stmt = parse_sql(sql).unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
    exec.execute(&stmt)
        .unwrap_or_else(|e| panic!("execute failed for `{sql}`: {e}"))
}

fn query_rows(exec: &SqlExecutor, sql: &str) -> Vec<Vec<Option<String>>> {
    match run_sql(exec, sql) {
        ExecResult::Rows { rows, .. } => rows,
        _ => panic!("expected Rows for `{sql}`"),
    }
}

fn query_ids_sorted(exec: &SqlExecutor, sql: &str) -> Vec<i64> {
    let mut ids: Vec<i64> = query_rows(exec, sql)
        .into_iter()
        .map(|row| {
            row[0]
                .as_deref()
                .unwrap_or_else(|| panic!("unexpected NULL id in `{sql}`"))
                .parse::<i64>()
                .unwrap_or_else(|e| panic!("bad id '{:?}' in `{sql}`: {e}", row[0]))
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn escape_sql_str(s: &str) -> String {
    s.replace('\'', "''")
}

// ═══════════════════════════════════════════════════════════════════════════
// Reference 3-Valued Logic Evaluator (Independent Oracle Model)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Clone, Debug)]
struct OracleRow {
    id: i64,
    ival: Option<i64>,
    fval: Option<f64>,
    tval: Option<String>,
    bval: Option<bool>,
}

#[derive(Clone, Debug)]
enum RefPred {
    IntCmp(&'static str, &'static str, Option<i64>),
    FloatCmp(&'static str, &'static str, Option<f64>),
    TextCmp(&'static str, &'static str, Option<String>),
    TextLike(&'static str, Option<String>),
    BoolEq(&'static str, Option<bool>),
    IsNull(&'static str),
    IsNotNull(&'static str),
    IntIn(&'static str, Vec<Option<i64>>),
    TextIn(&'static str, Vec<Option<String>>),
    Not(Box<Self>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
}

fn ref_like(text: &str, pattern: &str) -> bool {
    #[derive(Clone, Copy)]
    enum Tok {
        Star,
        Any,
        Lit(char),
    }
    let mut toks = Vec::new();
    let mut it = pattern.chars();
    while let Some(c) = it.next() {
        match c {
            '\\' => toks.push(Tok::Lit(it.next().unwrap_or('\\'))),
            '%' => {
                if !matches!(toks.last(), Some(Tok::Star)) {
                    toks.push(Tok::Star);
                }
            }
            '_' => toks.push(Tok::Any),
            other => toks.push(Tok::Lit(other)),
        }
    }
    let tc: Vec<char> = text.chars().collect();
    let (mut text_idx, mut pat_idx) = (0usize, 0usize);
    let mut wildcard_pat_idx = None;
    let mut wildcard_text_idx = 0usize;
    while text_idx < tc.len() {
        match toks.get(pat_idx) {
            Some(Tok::Star) => {
                wildcard_pat_idx = Some(pat_idx);
                wildcard_text_idx = text_idx;
                pat_idx += 1;
            }
            Some(Tok::Any) => {
                text_idx += 1;
                pat_idx += 1;
            }
            Some(Tok::Lit(c)) if *c == tc[text_idx] => {
                text_idx += 1;
                pat_idx += 1;
            }
            _ => {
                if let Some(saved_pat) = wildcard_pat_idx {
                    wildcard_text_idx += 1;
                    text_idx = wildcard_text_idx;
                    pat_idx = saved_pat + 1;
                } else {
                    return false;
                }
            }
        }
    }
    while matches!(toks.get(pat_idx), Some(Tok::Star)) {
        pat_idx += 1;
    }
    pat_idx == toks.len()
}

fn cmp_ord(ord: std::cmp::Ordering, op: &str) -> bool {
    match op {
        "=" => ord == std::cmp::Ordering::Equal,
        "!=" => ord != std::cmp::Ordering::Equal,
        "<" => ord == std::cmp::Ordering::Less,
        "<=" => ord != std::cmp::Ordering::Greater,
        ">" => ord == std::cmp::Ordering::Greater,
        ">=" => ord != std::cmp::Ordering::Less,
        other => panic!("unexpected op {other}"),
    }
}

impl RefPred {
    fn eval(&self, r: &OracleRow) -> Option<bool> {
        match self {
            Self::IntCmp(col, op, rhs) => {
                let rhs = (*rhs)?;
                let lhs = match *col {
                    "id" => Some(r.id),
                    "ival" => r.ival,
                    _ => unreachable!(),
                }?;
                Some(cmp_ord(lhs.cmp(&rhs), op))
            }
            Self::FloatCmp(_col, op, rhs) => {
                let rhs = (*rhs)?;
                let lhs = r.fval?;
                let ord = lhs.total_cmp(&rhs);
                // Normalize -0.0 == 0.0 per SQL float semantics.
                let ord = if lhs == 0.0 && rhs == 0.0 {
                    std::cmp::Ordering::Equal
                } else {
                    ord
                };
                Some(cmp_ord(ord, op))
            }
            Self::TextCmp(_col, op, rhs) => {
                let rhs = rhs.as_deref()?;
                let lhs = r.tval.as_deref()?;
                Some(cmp_ord(lhs.cmp(rhs), op))
            }
            Self::TextLike(_col, pat) => {
                let pat = pat.as_deref()?;
                let lhs = r.tval.as_deref()?;
                Some(ref_like(lhs, pat))
            }
            Self::BoolEq(_col, rhs) => {
                let rhs = (*rhs)?;
                let lhs = r.bval?;
                Some(lhs == rhs)
            }
            Self::IsNull(col) => Some(match *col {
                "ival" => r.ival.is_none(),
                "fval" => r.fval.is_none(),
                "tval" => r.tval.is_none(),
                "bval" => r.bval.is_none(),
                _ => false,
            }),
            Self::IsNotNull(col) => Some(match *col {
                "ival" => r.ival.is_some(),
                "fval" => r.fval.is_some(),
                "tval" => r.tval.is_some(),
                "bval" => r.bval.is_some(),
                _ => true,
            }),
            Self::IntIn(col, list) => {
                if list.is_empty() {
                    return Some(false);
                }
                let lhs = match *col {
                    "id" => Some(r.id),
                    "ival" => r.ival,
                    _ => unreachable!(),
                }?;
                let mut saw_null = false;
                for item in list {
                    match item {
                        None => saw_null = true,
                        Some(v) if *v == lhs => return Some(true),
                        Some(_) => {}
                    }
                }
                if saw_null { None } else { Some(false) }
            }
            Self::TextIn(_col, list) => {
                if list.is_empty() {
                    return Some(false);
                }
                let lhs = r.tval.as_deref()?;
                let mut saw_null = false;
                for item in list {
                    match item {
                        None => saw_null = true,
                        Some(v) if v == lhs => return Some(true),
                        Some(_) => {}
                    }
                }
                if saw_null { None } else { Some(false) }
            }
            Self::Not(inner) => inner.eval(r).map(|b| !b),
            Self::And(a, b) => match (a.eval(r), b.eval(r)) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (None, _) | (_, None) => None,
                _ => Some(true),
            },
            Self::Or(a, b) => match (a.eval(r), b.eval(r)) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (None, _) | (_, None) => None,
                _ => Some(false),
            },
        }
    }

    fn to_sql(&self) -> String {
        match self {
            Self::IntCmp(col, op, None)
            | Self::FloatCmp(col, op, None)
            | Self::TextCmp(col, op, None) => format!("{col} {op} NULL"),
            Self::IntCmp(col, op, Some(v)) => format!("{col} {op} {v}"),
            Self::FloatCmp(col, op, Some(v)) => format_float_cmp(col, op, *v),
            Self::TextCmp(col, op, Some(v)) => format!("{col} {op} '{}'", escape_sql_str(v)),
            Self::TextLike(col, None) => format!("{col} LIKE NULL"),
            Self::TextLike(col, Some(p)) => format!("{col} LIKE '{}'", escape_sql_str(p)),
            Self::BoolEq(col, None) => format!("{col} = NULL"),
            Self::BoolEq(col, Some(b)) => format!("{col} = {}", if *b { "true" } else { "false" }),
            Self::IsNull(col) => format!("{col} IS NULL"),
            Self::IsNotNull(col) => format!("{col} IS NOT NULL"),
            Self::IntIn(col, list) => {
                let items: Vec<String> = list
                    .iter()
                    .map(|x| x.map_or_else(|| "NULL".into(), |v| v.to_string()))
                    .collect();
                format!("{col} IN ({})", items.join(", "))
            }
            Self::TextIn(col, list) => {
                let items: Vec<String> = list
                    .iter()
                    .map(|x| {
                        x.as_ref()
                            .map_or_else(|| "NULL".into(), |v| format!("'{}'", escape_sql_str(v)))
                    })
                    .collect();
                format!("{col} IN ({})", items.join(", "))
            }
            Self::Not(inner) => format!("NOT ({})", inner.to_sql()),
            Self::And(a, b) => format!("({} AND {})", a.to_sql(), b.to_sql()),
            Self::Or(a, b) => format!("({} OR {})", a.to_sql(), b.to_sql()),
        }
    }
}

fn format_float_cmp(col: &str, op: &str, v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{col} {op} {v:.1}")
    } else {
        format!("{col} {op} {v}")
    }
}

const INT_POOL: &[i64] = &[
    -100,
    -1,
    0,
    1,
    2,
    5,
    10,
    42,
    9_007_199_254_740_993, // 2^53 + 1
    9_007_199_254_740_994, // 2^53 + 2
];
const FLOAT_POOL: &[f64] = &[-2.5, -0.0, 0.0, 0.5, 1.5, 10.25];
const TEXT_POOL: &[&str] = &[
    "", "alpha", "beta", "a.b", "axb", "a\nb", "100%", "100x", "a_b", "it's", "NULL", "007",
];
const LIKE_POOL: &[&str] = &[
    "%", "_", "a%b", "a_b", "a.b", "100\\%", "a\\_b", "%ta", "al%", "it's",
];
const CMP_OPS: &[&str] = &["=", "!=", "<", "<=", ">", ">="];

fn generate_dataset(rng: &mut Lcg, n: usize) -> Vec<OracleRow> {
    let mut rows = Vec::with_capacity(n);
    let max_id = i64::try_from(n).expect("dataset size fits i64");
    for i in 1..=max_id {
        let ival = if rng.chance(1, 5) {
            None
        } else {
            Some(INT_POOL[rng.range(INT_POOL.len())])
        };
        let fval = if rng.chance(1, 5) {
            None
        } else {
            Some(FLOAT_POOL[rng.range(FLOAT_POOL.len())])
        };
        let tval = if rng.chance(1, 5) {
            None
        } else {
            Some(TEXT_POOL[rng.range(TEXT_POOL.len())].to_string())
        };
        let bval = if rng.chance(1, 5) {
            None
        } else {
            Some(rng.chance(1, 2))
        };
        rows.push(OracleRow {
            id: i,
            ival,
            fval,
            tval,
            bval,
        });
    }
    rows
}

fn insert_row(exec: &SqlExecutor, table: &str, r: &OracleRow) {
    let iv = r.ival.map_or_else(|| "NULL".to_string(), |v| v.to_string());
    let fv = r.fval.map_or_else(
        || "NULL".to_string(),
        |v| {
            if v.fract() == 0.0 {
                format!("{v:.1}")
            } else {
                format!("{v}")
            }
        },
    );
    let tv = r.tval.as_ref().map_or_else(
        || "NULL".to_string(),
        |v| format!("'{}'", escape_sql_str(v)),
    );
    let bv = r.bval.map_or_else(|| "NULL".to_string(), |b| b.to_string());
    let sql = format!(
        "INSERT INTO {table} (id, ival, fval, tval, bval) VALUES ({}, {iv}, {fv}, {tv}, {bv})",
        r.id
    );
    run_sql(exec, &sql);
}

fn gen_atom(rng: &mut Lcg) -> RefPred {
    match rng.range(9) {
        0 => {
            let op = CMP_OPS[rng.range(CMP_OPS.len())];
            let rhs = if rng.chance(1, 7) {
                None
            } else {
                Some(INT_POOL[rng.range(INT_POOL.len())])
            };
            RefPred::IntCmp("ival", op, rhs)
        }
        1 => {
            let op = CMP_OPS[rng.range(CMP_OPS.len())];
            let rhs = if rng.chance(1, 7) {
                None
            } else {
                Some(FLOAT_POOL[rng.range(FLOAT_POOL.len())])
            };
            RefPred::FloatCmp("fval", op, rhs)
        }
        2 => {
            let op = CMP_OPS[rng.range(CMP_OPS.len())];
            let rhs = if rng.chance(1, 7) {
                None
            } else {
                Some(TEXT_POOL[rng.range(TEXT_POOL.len())].to_string())
            };
            RefPred::TextCmp("tval", op, rhs)
        }
        3 => {
            let pat = if rng.chance(1, 7) {
                None
            } else {
                Some(LIKE_POOL[rng.range(LIKE_POOL.len())].to_string())
            };
            RefPred::TextLike("tval", pat)
        }
        4 => {
            let rhs = if rng.chance(1, 5) {
                None
            } else {
                Some(rng.chance(1, 2))
            };
            RefPred::BoolEq("bval", rhs)
        }
        5 => {
            let cols = ["ival", "fval", "tval", "bval"];
            RefPred::IsNull(cols[rng.range(cols.len())])
        }
        6 => {
            let cols = ["ival", "fval", "tval", "bval"];
            RefPred::IsNotNull(cols[rng.range(cols.len())])
        }
        7 => {
            let len = 1 + rng.range(4);
            let list = (0..len)
                .map(|_| {
                    if rng.chance(1, 4) {
                        None
                    } else {
                        Some(INT_POOL[rng.range(INT_POOL.len())])
                    }
                })
                .collect();
            RefPred::IntIn("ival", list)
        }
        _ => {
            let len = 1 + rng.range(4);
            let list = (0..len)
                .map(|_| {
                    if rng.chance(1, 4) {
                        None
                    } else {
                        Some(TEXT_POOL[rng.range(TEXT_POOL.len())].to_string())
                    }
                })
                .collect();
            RefPred::TextIn("tval", list)
        }
    }
}

fn gen_pred(rng: &mut Lcg, depth: usize) -> RefPred {
    if depth == 0 || rng.chance(1, 3) {
        return gen_atom(rng);
    }
    match rng.range(3) {
        0 => RefPred::Not(Box::new(gen_pred(rng, depth - 1))),
        1 => RefPred::And(
            Box::new(gen_pred(rng, depth - 1)),
            Box::new(gen_pred(rng, depth - 1)),
        ),
        _ => RefPred::Or(
            Box::new(gen_pred(rng, depth - 1)),
            Box::new(gen_pred(rng, depth - 1)),
        ),
    }
}

/// Synthesizes a nested predicate guaranteed to evaluate to `Some(true)` on `pivot`.
fn synthesize_true_pred(rng: &mut Lcg, pivot: &OracleRow, depth: usize) -> RefPred {
    if depth == 0 {
        return synthesize_true_atom(rng, pivot);
    }
    match rng.range(4) {
        0 => RefPred::And(
            Box::new(synthesize_true_pred(rng, pivot, depth - 1)),
            Box::new(synthesize_true_pred(rng, pivot, depth - 1)),
        ),
        1 => {
            let t = synthesize_true_pred(rng, pivot, depth - 1);
            let any = gen_pred(rng, depth - 1);
            if rng.chance(1, 2) {
                RefPred::Or(Box::new(t), Box::new(any))
            } else {
                RefPred::Or(Box::new(any), Box::new(t))
            }
        }
        2 => RefPred::Not(Box::new(synthesize_false_pred(rng, pivot, depth - 1))),
        _ => synthesize_true_atom(rng, pivot),
    }
}

fn synthesize_false_pred(rng: &mut Lcg, pivot: &OracleRow, depth: usize) -> RefPred {
    if depth == 0 {
        return synthesize_false_atom(rng, pivot);
    }
    match rng.range(3) {
        0 => RefPred::Not(Box::new(synthesize_true_pred(rng, pivot, depth - 1))),
        1 => {
            let f = synthesize_false_pred(rng, pivot, depth - 1);
            let any = gen_pred(rng, depth - 1);
            if rng.chance(1, 2) {
                RefPred::And(Box::new(f), Box::new(any))
            } else {
                RefPred::And(Box::new(any), Box::new(f))
            }
        }
        _ => RefPred::Or(
            Box::new(synthesize_false_pred(rng, pivot, depth - 1)),
            Box::new(synthesize_false_pred(rng, pivot, depth - 1)),
        ),
    }
}

fn synthesize_true_atom(rng: &mut Lcg, pivot: &OracleRow) -> RefPred {
    match rng.range(6) {
        0 => pivot.ival.map_or(RefPred::IsNull("ival"), |v| {
            RefPred::IntCmp("ival", "=", Some(v))
        }),
        1 => pivot.fval.map_or(RefPred::IsNull("fval"), |v| {
            RefPred::FloatCmp("fval", "<=", Some(v))
        }),
        2 => pivot.tval.as_ref().map_or(RefPred::IsNull("tval"), |v| {
            RefPred::TextCmp("tval", "=", Some(v.clone()))
        }),
        3 => pivot.bval.map_or(RefPred::IsNull("bval"), |b| {
            RefPred::BoolEq("bval", Some(b))
        }),
        4 => pivot.ival.map_or(RefPred::IsNull("ival"), |v| {
            RefPred::IntIn("ival", vec![None, Some(v), Some(v.wrapping_add(7))])
        }),
        _ => pivot.tval.as_ref().map_or(RefPred::IsNull("tval"), |_| {
            RefPred::TextLike("tval", Some("%".into()))
        }),
    }
}

fn synthesize_false_atom(rng: &mut Lcg, pivot: &OracleRow) -> RefPred {
    match rng.range(5) {
        0 => pivot.ival.map_or(RefPred::IsNotNull("ival"), |v| {
            RefPred::IntCmp("ival", "!=", Some(v))
        }),
        1 => pivot.fval.map_or(RefPred::IsNotNull("fval"), |v| {
            RefPred::FloatCmp("fval", ">", Some(v))
        }),
        2 => pivot.tval.as_ref().map_or(RefPred::IsNotNull("tval"), |v| {
            RefPred::TextCmp("tval", "!=", Some(v.clone()))
        }),
        3 => pivot.bval.map_or(RefPred::IsNotNull("bval"), |b| {
            RefPred::BoolEq("bval", Some(!b))
        }),
        _ => RefPred::IntCmp("id", "=", Some(-999_999)),
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Minimal Live PgWire TCP Client (Simple Query + Session Recovery)
// ═══════════════════════════════════════════════════════════════════════════

const TEST_PW: &str = "sqlancer-oracle-pw";
type ExtendedRowsResult = Result<(Vec<String>, Vec<Vec<Option<String>>>), String>;

struct LivePgClient {
    stream: TcpStream,
}

impl LivePgClient {
    fn connect(addr: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect pgwire");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .expect("read timeout");

        // StartupMessage v3.0
        let mut body = Vec::new();
        body.extend_from_slice(&196_608u32.to_be_bytes());
        body.extend_from_slice(b"user\0postgres\0database\0omnikv\0\0");
        let len = u32::try_from(body.len() + 4).expect("startup len fits u32");
        stream.write_all(&len.to_be_bytes()).expect("write len");
        stream.write_all(&body).expect("write startup");
        stream.flush().expect("flush");

        loop {
            let (tag, payload) = Self::read_msg(&mut stream);
            match tag {
                b'R' => {
                    let auth = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                    if auth == 3 {
                        let mut p = Vec::new();
                        p.extend_from_slice(TEST_PW.as_bytes());
                        p.push(0);
                        let plen = u32::try_from(p.len() + 4).expect("pw len fits u32");
                        stream.write_all(b"p").expect("pw tag");
                        stream.write_all(&plen.to_be_bytes()).expect("pw len");
                        stream.write_all(&p).expect("pw body");
                        stream.flush().expect("flush pw");
                    }
                }
                b'Z' => break,
                b'E' => panic!(
                    "pgwire startup error: {}",
                    String::from_utf8_lossy(&payload)
                ),
                _ => {}
            }
        }
        Self { stream }
    }

    fn read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).expect("read pgwire header");
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        assert!(len >= 4, "invalid pgwire length {len}");
        let mut payload = vec![0u8; len - 4];
        if !payload.is_empty() {
            stream.read_exact(&mut payload).expect("read pgwire body");
        }
        (tag, payload)
    }

    fn decode_data_row(payload: &[u8]) -> Vec<Option<String>> {
        let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2usize;
        let mut row = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let clen = i32::from_be_bytes([
                payload[pos],
                payload[pos + 1],
                payload[pos + 2],
                payload[pos + 3],
            ]);
            pos += 4;
            if clen == -1 {
                row.push(None);
            } else {
                let ulen = usize::try_from(clen)
                    .unwrap_or_else(|_| panic!("invalid negative DataRow cell length: {clen}"));
                let val = String::from_utf8_lossy(&payload[pos..pos + ulen]).into_owned();
                pos += ulen;
                row.push(Some(val));
            }
        }
        row
    }

    fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        let mut q = Vec::with_capacity(sql.len() + 1);
        q.extend_from_slice(sql.as_bytes());
        q.push(0);
        let len = u32::try_from(q.len() + 4).expect("query len fits u32");
        self.stream.write_all(b"Q").expect("Q tag");
        self.stream.write_all(&len.to_be_bytes()).expect("Q len");
        self.stream.write_all(&q).expect("Q body");
        self.stream.flush().expect("flush Q");

        let mut rows = Vec::new();
        let mut err_msg: Option<String> = None;
        loop {
            let (tag, payload) = Self::read_msg(&mut self.stream);
            match tag {
                b'D' => rows.push(Self::decode_data_row(&payload)),
                b'E' => err_msg = Some(String::from_utf8_lossy(&payload).into_owned()),
                b'Z' => break,
                _ => {}
            }
        }
        err_msg.map_or(Ok(rows), Err)
    }

    fn extended_query(&mut self, sql: &str, params: &[Option<&str>]) -> ExtendedRowsResult {
        let mut buf = Vec::new();
        // Parse ('P'): unnamed stmt "", query, 0 param types
        let mut p_body = Vec::new();
        p_body.push(0);
        p_body.extend_from_slice(sql.as_bytes());
        p_body.push(0);
        p_body.extend_from_slice(&0i16.to_be_bytes());
        buf.push(b'P');
        buf.extend_from_slice(
            &u32::try_from(p_body.len() + 4)
                .expect("parse len fits u32")
                .to_be_bytes(),
        );
        buf.extend_from_slice(&p_body);

        // Bind ('B'): unnamed portal "", unnamed stmt "", 0 format codes, N params, 0 result formats
        let mut b_body = Vec::new();
        b_body.push(0);
        b_body.push(0);
        b_body.extend_from_slice(&0i16.to_be_bytes());
        b_body.extend_from_slice(
            &i16::try_from(params.len())
                .expect("param count fits i16")
                .to_be_bytes(),
        );
        for p in params {
            match p {
                None => b_body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    b_body.extend_from_slice(
                        &i32::try_from(s.len())
                            .expect("param len fits i32")
                            .to_be_bytes(),
                    );
                    b_body.extend_from_slice(s.as_bytes());
                }
            }
        }
        b_body.extend_from_slice(&0i16.to_be_bytes());
        buf.push(b'B');
        buf.extend_from_slice(
            &u32::try_from(b_body.len() + 4)
                .expect("bind len fits u32")
                .to_be_bytes(),
        );
        buf.extend_from_slice(&b_body);

        // Describe ('D') portal ""
        let d_body = [b'P', 0u8];
        buf.push(b'D');
        buf.extend_from_slice(
            &u32::try_from(d_body.len() + 4)
                .expect("describe len fits u32")
                .to_be_bytes(),
        );
        buf.extend_from_slice(&d_body);

        // Execute ('E') portal "", max_rows = 0 (unlimited)
        let e_body = [0u8, 0, 0, 0, 0];
        buf.push(b'E');
        buf.extend_from_slice(
            &u32::try_from(e_body.len() + 4)
                .expect("execute len fits u32")
                .to_be_bytes(),
        );
        buf.extend_from_slice(&e_body);

        // Sync ('S')
        buf.push(b'S');
        buf.extend_from_slice(&4u32.to_be_bytes());

        self.stream.write_all(&buf).expect("write extended");
        self.stream.flush().expect("flush extended");

        let mut cols = Vec::new();
        let mut rows = Vec::new();
        let mut err_msg = None;
        loop {
            let (tag, payload) = Self::read_msg(&mut self.stream);
            match tag {
                b'T' => {
                    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                    let mut pos = 2usize;
                    cols.clear();
                    for _ in 0..ncols {
                        let end = payload[pos..]
                            .iter()
                            .position(|&b| b == 0)
                            .expect("col nul");
                        let name = String::from_utf8_lossy(&payload[pos..pos + end]).into_owned();
                        pos += end + 1 + 18;
                        cols.push(name);
                    }
                }
                b'D' => rows.push(Self::decode_data_row(&payload)),
                b'E' => err_msg = Some(String::from_utf8_lossy(&payload).into_owned()),
                b'Z' => break,
                _ => {}
            }
        }
        err_msg.map_or(Ok((cols, rows)), Err)
    }
}

fn spawn_pgwire(db: Arc<OmniKV>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("local_addr").to_string();
    let limiter = Arc::new(RateLimiter::new(100_000.0, 100_000, 1000));
    let server = PgWireServer::with_password_and_rate_limiter(db, &addr, TEST_PW, limiter);
    std::thread::spawn(move || {
        let _ = server.serve(listener);
    });
    addr
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 1: SQLancer TLP (Ternary Logic Partitioning) + Aggregate Partition
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end TLP randomized oracle keeps table setup, 3VL predicate loop, and aggregate invariants in one deterministic test"
)]
fn sqlancer_tlp_three_valued_logic_and_aggregate_partitioning() {
    let (_dir, db, exec) = create_sql_env();
    run_sql(
        &exec,
        "CREATE TABLE tlp_t (id INTEGER PRIMARY KEY, ival INTEGER, fval FLOAT, tval TEXT, bval BOOLEAN)",
    );
    // Attach secondary indexes so TLP exercises BOTH indexed and seq-scan paths.
    let idx_mgr = exec.catalog.index_manager();
    idx_mgr
        .create_sql_index(
            "idx_tlp_ival",
            "tlp_t",
            vec![("ival".into(), IndexFieldType::Integer)],
            false,
        )
        .expect("create idx_tlp_ival");
    idx_mgr
        .create_sql_index(
            "idx_tlp_tval",
            "tlp_t",
            vec![("tval".into(), IndexFieldType::String)],
            false,
        )
        .expect("create idx_tlp_tval");
    let _ = db;

    let mut rng = Lcg::new(0x51A0_CE11_2026_0001);
    let rows = generate_dataset(&mut rng, 45);
    for r in &rows {
        insert_row(&exec, "tlp_t", r);
    }

    for trial in 0..160 {
        let pred = gen_pred(&mut rng, 3);
        let pred_sql = pred.to_sql();

        let mut exp_true: Vec<i64> = Vec::new();
        let mut exp_false: Vec<i64> = Vec::new();
        let mut exp_unknown: Vec<i64> = Vec::new();
        for r in &rows {
            match pred.eval(r) {
                Some(true) => exp_true.push(r.id),
                Some(false) => exp_false.push(r.id),
                None => exp_unknown.push(r.id),
            }
        }
        exp_true.sort_unstable();
        exp_false.sort_unstable();

        let sql_true = format!("SELECT id FROM tlp_t WHERE {pred_sql}");
        let sql_false = format!("SELECT id FROM tlp_t WHERE NOT ({pred_sql})");
        let got_true = query_ids_sorted(&exec, &sql_true);
        let got_false = query_ids_sorted(&exec, &sql_false);

        assert_eq!(
            got_true, exp_true,
            "TLP trial {trial}: TRUE mismatch for `{sql_true}`"
        );
        assert_eq!(
            got_false, exp_false,
            "TLP trial {trial}: FALSE mismatch for `{sql_false}`"
        );
        // TRUE and FALSE result sets must be strictly disjoint.
        assert!(
            got_true.iter().all(|id| !got_false.contains(id)),
            "TLP trial {trial}: TRUE and FALSE sets overlapped for `{pred_sql}`"
        );
        assert_eq!(
            exp_true.len() + exp_false.len() + exp_unknown.len(),
            rows.len()
        );

        // Full aggregate (COUNT(*), COUNT(ival), SUM, MIN, MAX) invariance on every 4th trial.
        if trial % 4 == 0 {
            let expected_agg = |ids: &[i64]| -> Vec<Option<String>> {
                let matching: Vec<i64> = rows
                    .iter()
                    .filter(|r| ids.contains(&r.id))
                    .filter_map(|r| r.ival)
                    .collect();
                let sum = if matching.is_empty() {
                    None
                } else {
                    Some(
                        matching
                            .iter()
                            .map(|&v| i128::from(v))
                            .sum::<i128>()
                            .to_string(),
                    )
                };
                let min = matching.iter().min().map(ToString::to_string);
                let max = matching.iter().max().map(ToString::to_string);
                vec![
                    Some(ids.len().to_string()),
                    Some(matching.len().to_string()),
                    sum,
                    min,
                    max,
                ]
            };
            let agg_t = query_rows(
                &exec,
                &format!(
                    "SELECT COUNT(*), COUNT(ival), SUM(ival), MIN(ival), MAX(ival) FROM tlp_t WHERE {pred_sql}"
                ),
            );
            let agg_f = query_rows(
                &exec,
                &format!(
                    "SELECT COUNT(*), COUNT(ival), SUM(ival), MIN(ival), MAX(ival) FROM tlp_t WHERE NOT ({pred_sql})"
                ),
            );
            assert_eq!(
                agg_t[0],
                expected_agg(&exp_true),
                "TLP aggregate TRUE mismatch for `{pred_sql}`"
            );
            assert_eq!(
                agg_f[0],
                expected_agg(&exp_false),
                "TLP aggregate FALSE mismatch for `{pred_sql}`"
            );
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 2: SQLancer NoREC (Secondary-Indexed vs Unindexed Mirror Table)
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "NoREC mirror oracle keeps indexed vs unindexed schema setup, EXPLAIN checks, DML mutations, joins, and set-op trials together"
)]
fn sqlancer_norec_indexed_vs_unindexed_mirror_with_dml_joins_and_setops() {
    let (_dir, _db, exec) = create_sql_env();
    run_sql(
        &exec,
        "CREATE TABLE idx_t (id INTEGER PRIMARY KEY, ival INTEGER, fval FLOAT, tval TEXT, bval BOOLEAN)",
    );
    run_sql(
        &exec,
        "CREATE TABLE raw_t (id INTEGER PRIMARY KEY, ival INTEGER, fval FLOAT, tval TEXT, bval BOOLEAN)",
    );
    run_sql(
        &exec,
        "CREATE TABLE aux_t (aid INTEGER PRIMARY KEY, ref_i INTEGER, tag TEXT)",
    );

    let idx_mgr = exec.catalog.index_manager();
    for (name, field, ftype) in [
        ("idx_norec_ival", "ival", IndexFieldType::Integer),
        ("idx_norec_fval", "fval", IndexFieldType::Float),
        ("idx_norec_tval", "tval", IndexFieldType::String),
    ] {
        idx_mgr
            .create_sql_index(name, "idx_t", vec![(field.into(), ftype)], false)
            .expect("create secondary index");
    }

    let mut rng = Lcg::new(0x51A0_CE11_2026_0002);
    let rows = generate_dataset(&mut rng, 40);
    for r in &rows {
        insert_row(&exec, "idx_t", r);
        insert_row(&exec, "raw_t", r);
    }
    for aid in 1..=12usize {
        let ref_i = if aid % 4 == 0 {
            "NULL".to_string()
        } else {
            INT_POOL[aid % INT_POOL.len()].to_string()
        };
        run_sql(
            &exec,
            &format!("INSERT INTO aux_t (aid, ref_i, tag) VALUES ({aid}, {ref_i}, 'tag_{aid}')"),
        );
    }

    // Apply mirrored UPDATE + DELETE mutations to verify secondary-index maintenance.
    for step in 0..20 {
        let target_id = 1 + i64::try_from(rng.range(40)).expect("id fits i64");
        if step % 3 == 0 {
            run_sql(&exec, &format!("DELETE FROM idx_t WHERE id = {target_id}"));
            run_sql(&exec, &format!("DELETE FROM raw_t WHERE id = {target_id}"));
        } else {
            let new_i = if rng.chance(1, 4) {
                "NULL".to_string()
            } else {
                INT_POOL[rng.range(INT_POOL.len())].to_string()
            };
            let new_t = if rng.chance(1, 4) {
                "NULL".to_string()
            } else {
                format!(
                    "'{}'",
                    escape_sql_str(TEXT_POOL[rng.range(TEXT_POOL.len())])
                )
            };
            run_sql(
                &exec,
                &format!("UPDATE idx_t SET ival = {new_i}, tval = {new_t} WHERE id = {target_id}"),
            );
            run_sql(
                &exec,
                &format!("UPDATE raw_t SET ival = {new_i}, tval = {new_t} WHERE id = {target_id}"),
            );
        }
    }

    // 0. Prove secondary indexes are actually selected by the optimizer on idx_t
    //    (so NoREC cannot silently degrade into SeqScan vs SeqScan).
    let explain_idx = query_rows(&exec, "EXPLAIN SELECT id FROM idx_t WHERE ival = 1")
        .into_iter()
        .flatten()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n");
    let explain_raw = query_rows(&exec, "EXPLAIN SELECT id FROM raw_t WHERE ival = 1")
        .into_iter()
        .flatten()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_idx.contains("Index Scan (idx_norec_ival)"),
        "expected optimizer to select Index Scan (idx_norec_ival) on idx_t, got:\n{explain_idx}"
    );
    assert!(
        !explain_raw.contains("Index Scan"),
        "unindexed raw_t must not plan Index Scan, got:\n{explain_raw}"
    );

    // 1. Random WHERE + ORDER BY + LIMIT + OFFSET parity.
    for trial in 0..120 {
        let pred_sql = gen_pred(&mut rng, 2).to_sql();
        let order_col = ["id", "ival", "fval", "tval"][rng.range(4)];
        let dir_kw = if rng.chance(1, 2) { "ASC" } else { "DESC" };
        let limit = 1 + rng.range(15);
        let offset = rng.range(5);
        let q_idx = format!(
            "SELECT id, ival, tval FROM idx_t WHERE {pred_sql} ORDER BY {order_col} {dir_kw}, id ASC LIMIT {limit} OFFSET {offset}"
        );
        let q_raw = format!(
            "SELECT id, ival, tval FROM raw_t WHERE {pred_sql} ORDER BY {order_col} {dir_kw}, id ASC LIMIT {limit} OFFSET {offset}"
        );
        assert_eq!(
            query_rows(&exec, &q_idx),
            query_rows(&exec, &q_raw),
            "NoREC trial {trial}: indexed vs unindexed mismatch for `{q_idx}`"
        );
    }

    // 2. GROUP BY + aggregates + HAVING parity (including indexed WHERE filters).
    for (group_col, filter, having) in [
        ("bval", "ival >= 0", "COUNT(*) >= 1"),
        ("ival", "ival >= -100", "COUNT(*) > 1"),
        ("tval", "tval >= 'a'", "COUNT(*) >= 1"),
    ] {
        let q_idx = format!(
            "SELECT {group_col}, COUNT(*), SUM(ival), MIN(ival), MAX(ival) FROM idx_t WHERE {filter} GROUP BY {group_col} HAVING {having} ORDER BY {group_col} ASC"
        );
        let q_raw = format!(
            "SELECT {group_col}, COUNT(*), SUM(ival), MIN(ival), MAX(ival) FROM raw_t WHERE {filter} GROUP BY {group_col} HAVING {having} ORDER BY {group_col} ASC"
        );
        assert_eq!(
            query_rows(&exec, &q_idx),
            query_rows(&exec, &q_raw),
            "NoREC GROUP BY mismatch on `{group_col}`"
        );
    }

    // 3. INNER / LEFT / RIGHT JOIN (including indexed WHERE) and SetOp parity.
    for join_kw in ["INNER JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        let q_idx = format!(
            "SELECT idx_t.id, aux_t.aid FROM idx_t {join_kw} aux_t ON idx_t.ival = aux_t.ref_i ORDER BY idx_t.id ASC, aux_t.aid ASC"
        );
        let q_raw = format!(
            "SELECT raw_t.id, aux_t.aid FROM raw_t {join_kw} aux_t ON raw_t.ival = aux_t.ref_i ORDER BY raw_t.id ASC, aux_t.aid ASC"
        );
        assert_eq!(
            query_rows(&exec, &q_idx),
            query_rows(&exec, &q_raw),
            "NoREC {join_kw} mismatch"
        );
    }
    assert_eq!(
        query_rows(
            &exec,
            "SELECT idx_t.id, aux_t.aid FROM idx_t INNER JOIN aux_t ON idx_t.ival = aux_t.ref_i WHERE idx_t.ival >= 0 ORDER BY idx_t.id ASC, aux_t.aid ASC"
        ),
        query_rows(
            &exec,
            "SELECT raw_t.id, aux_t.aid FROM raw_t INNER JOIN aux_t ON raw_t.ival = aux_t.ref_i WHERE raw_t.ival >= 0 ORDER BY raw_t.id ASC, aux_t.aid ASC"
        ),
        "NoREC filtered INNER JOIN mismatch"
    );
    for set_op in ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"] {
        let q_idx = format!(
            "SELECT id FROM idx_t WHERE ival >= 0 {set_op} SELECT id FROM idx_t WHERE bval = true"
        );
        let q_raw = format!(
            "SELECT id FROM raw_t WHERE ival >= 0 {set_op} SELECT id FROM raw_t WHERE bval = true"
        );
        assert_eq!(
            query_ids_sorted(&exec, &q_idx),
            query_ids_sorted(&exec, &q_raw),
            "NoREC {set_op} mismatch"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 3: SQLancer PQS (Pivoted Query Synthesis) — Embedded + Live PgWire
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn sqlancer_pqs_pivoted_query_synthesis_embedded_and_live_pgwire() {
    let dir = TempDir::new().expect("tempdir");
    let base = dir.keep(); // PgWire server thread holds db open for test process
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open db");
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog);
    let addr = spawn_pgwire(db);
    let mut pg = LivePgClient::connect(&addr);

    pg.query(
        "CREATE TABLE pqs_t (id INTEGER PRIMARY KEY, ival INTEGER, fval FLOAT, tval TEXT, bval BOOLEAN)",
    )
    .expect("create pqs_t via pgwire");

    let mut rng = Lcg::new(0x51A0_CE11_2026_0003);
    let rows = generate_dataset(&mut rng, 30);
    for r in &rows {
        let iv = r.ival.map_or_else(|| "NULL".to_string(), |v| v.to_string());
        let fv = r.fval.map_or_else(
            || "NULL".to_string(),
            |v| {
                if v.fract() == 0.0 {
                    format!("{v:.1}")
                } else {
                    format!("{v}")
                }
            },
        );
        let tv = r.tval.as_ref().map_or_else(
            || "NULL".to_string(),
            |v| format!("'{}'", escape_sql_str(v)),
        );
        let bv = r.bval.map_or_else(|| "NULL".to_string(), |b| b.to_string());
        pg.query(&format!(
            "INSERT INTO pqs_t (id, ival, fval, tval, bval) VALUES ({}, {iv}, {fv}, {tv}, {bv})",
            r.id
        ))
        .expect("insert pqs_t via pgwire");
    }

    for trial in 0..80 {
        let pivot = &rows[rng.range(rows.len())];
        let pred = synthesize_true_pred(&mut rng, pivot, 3);
        assert_eq!(
            pred.eval(pivot),
            Some(true),
            "PQS generator bug: synthesized predicate not true on pivot {pivot:?}"
        );
        let sql = format!("SELECT id FROM pqs_t WHERE {}", pred.to_sql());

        // 1. Embedded SQL executor must return pivot.
        let embedded_ids = query_ids_sorted(&exec, &sql);
        assert!(
            embedded_ids.contains(&pivot.id),
            "PQS embedded trial {trial}: pivot {} missing from `{sql}` (got {embedded_ids:?})",
            pivot.id
        );

        // 2. Live PgWire TCP path must return the exact same set including pivot.
        let wire_rows = pg
            .query(&sql)
            .unwrap_or_else(|e| panic!("PQS pgwire trial {trial} failed on `{sql}`: {e}"));
        let mut wire_ids: Vec<i64> = wire_rows
            .into_iter()
            .map(|r| {
                r[0].as_deref()
                    .expect("non-null id")
                    .parse::<i64>()
                    .expect("parse id")
            })
            .collect();
        wire_ids.sort_unstable();
        assert_eq!(
            wire_ids, embedded_ids,
            "PQS trial {trial}: PgWire vs embedded divergence on `{sql}`"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 4: Live PgWire No-Panic & Session-Recovery Fuzz Oracle
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "live PgWire malformed SQL fuzz corpus keeps all invalid cases, random token soup, and session-recovery assertions together"
)]
fn sqlancer_live_pgwire_malformed_fuzz_never_panics_and_preserves_session() {
    let dir = TempDir::new().expect("tempdir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open db");
    let addr = spawn_pgwire(db);
    let mut pg = LivePgClient::connect(&addr);

    pg.query("CREATE TABLE fz (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)")
        .expect("create fz");
    pg.query("INSERT INTO fz (id, a, b) VALUES (1, 10, 'ok')")
        .expect("insert fz");

    let empty_corpus: &[&str] = &["", "   ; ;  "];
    let invalid_corpus: &[&str] = &[
        "SELECT",
        "SELECT FROM",
        "SELECT FROM WHERE",
        "SELECT * FROM",
        "SELECT * FROM missing_tbl",
        "SELECT missing_col FROM fz",
        "SELECT a, COUNT(*) FROM fz",
        "SELECT id FROM fz GROUP BY missing_col",
        "SELECT id FROM fz ORDER BY missing_col",
        "SELECT id FROM fz WHERE (",
        "SELECT id FROM fz WHERE ((a = 1)",
        "SELECT id FROM fz WHERE a = 'unterminated",
        "SELECT id FROM fz WHERE a IN ()",
        "SELECT id FROM fz WHERE a IN (1, 2",
        "SELECT id FROM fz WHERE a IS",
        "SELECT id FROM fz WHERE a IS NOT",
        "SELECT id FROM fz LIMIT -1",
        "SELECT id FROM fz LIMIT abc",
        "SELECT id FROM fz OFFSET -5",
        "SELECT 1 UNION SELECT 1, 2",
        "SELECT 1 UNION INSERT INTO fz (id) VALUES (9)",
        "INSERT INTO",
        "INSERT INTO fz VALUES",
        "INSERT INTO fz (id, a) VALUES (2)",
        "INSERT INTO missing_tbl (id) VALUES (1)",
        "UPDATE",
        "UPDATE fz SET",
        "UPDATE fz SET missing_col = 1",
        "DELETE FROM",
        "DELETE FROM missing_tbl WHERE id = 1",
        "CREATE TABLE",
        "CREATE TABLE bad ()",
        "DROP TABLE",
        "DROP TABLE missing_tbl",
        "EXPLAIN SELECT FROM WHERE",
        "EXPLAIN ANALYZE SELECT * FROM missing_tbl",
        "SELECT id AS x, a AS x FROM fz ORDER BY x",
        "SELECT id FROM fz JOIN missing_tbl ON fz.id = missing_tbl.id",
        "SELECT $32768",
        "SELECT $10000000000",
        "SELECT id FROM fz WHERE b LIKE 'abc\\'",
    ];

    let tokens = [
        "SELECT",
        "FROM",
        "WHERE",
        "GROUP",
        "BY",
        "HAVING",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "INSERT",
        "INTO",
        "VALUES",
        "UPDATE",
        "SET",
        "DELETE",
        "CREATE",
        "TABLE",
        "DROP",
        "JOIN",
        "ON",
        "AS",
        "AND",
        "OR",
        "NOT",
        "IN",
        "IS",
        "NULL",
        "LIKE",
        "COUNT(*)",
        "(",
        ")",
        ",",
        "=",
        "!=",
        "<",
        ">",
        "'x'",
        "'unclosed",
        "fz",
        "id",
        "a",
        "b",
        "missing",
        "0",
        "-1",
        ";",
    ];

    // Every explicitly invalid corpus statement must return an ErrorResponse on
    // BOTH Simple Query and Extended Query protocols, and immediately recover.
    for (idx, q) in invalid_corpus.iter().enumerate() {
        assert!(
            pg.query(q).is_err(),
            "Simple Query unexpectedly accepted invalid SQL #{idx}: `{q}`"
        );
        assert!(
            pg.extended_query(q, &[]).is_err(),
            "Extended Query unexpectedly accepted invalid SQL #{idx}: `{q}`"
        );
        let health = pg
            .query("SELECT 1")
            .unwrap_or_else(|e| panic!("session unhealthy after invalid SQL #{idx} `{q}`: {e}"));
        assert_eq!(health, vec![vec![Some("1".to_string())]]);
    }

    let mut rng = Lcg::new(0x51A0_CE11_2026_0004);
    let mut random_queries: Vec<String> = empty_corpus.iter().map(|s| (*s).to_string()).collect();
    for _ in 0..220 {
        let len = 1 + rng.range(10);
        let mut parts = Vec::with_capacity(len);
        for _ in 0..len {
            parts.push(tokens[rng.range(tokens.len())]);
        }
        random_queries.push(parts.join(" "));
    }

    for (idx, q) in random_queries.iter().enumerate() {
        // Random token soups may legitimately succeed or error, but must NEVER
        // panic or sever the live TCP connection (Simple or Extended protocol).
        let _ = pg.query(q);
        if idx % 4 == 0 {
            let _ = pg.extended_query(q, &[]);
        }
        let health = pg
            .query("SELECT 1")
            .unwrap_or_else(|e| panic!("session unhealthy after fuzz query #{idx} `{q}`: {e}"));
        assert_eq!(
            health,
            vec![vec![Some("1".to_string())]],
            "SELECT 1 returned wrong payload after fuzz query #{idx} `{q}`"
        );
    }

    // Verify original data was never corrupted by malformed INSERT INTO / DML.
    let rows = pg.query("SELECT id, a, b FROM fz").expect("select fz");
    assert_eq!(
        rows,
        vec![vec![
            Some("1".to_string()),
            Some("10".to_string()),
            Some("ok".to_string()),
        ]]
    );
}

// ═══════════════════════════════════════════════════════════════════════════
// Targeted Regressions: NULL IN (), LIKE \n & Escapes, Transactional INSERTs
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn sqlancer_regressions_empty_subquery_null_like_escapes_and_transactional_inserts() {
    let (_dir, db, exec) = create_sql_env();
    run_sql(&exec, "CREATE TABLE empty_sub (x INTEGER PRIMARY KEY)");
    run_sql(
        &exec,
        "CREATE TABLE reg_t (id INTEGER PRIMARY KEY, ival INTEGER, tval TEXT)",
    );
    run_sql(
        &exec,
        "INSERT INTO reg_t (id, ival, tval) VALUES (1, NULL, 'a\nb'), (2, 5, '100%'), (3, 6, '100x'), (4, NULL, 'a_b')",
    );

    // 1. NULL IN (empty subquery) is FALSE, so NOT (ival IN (SELECT x FROM empty_sub))
    //    must include rows where ival IS NULL.
    assert_eq!(
        query_ids_sorted(
            &exec,
            "SELECT id FROM reg_t WHERE ival IN (SELECT x FROM empty_sub)"
        ),
        Vec::<i64>::new()
    );
    assert_eq!(
        query_ids_sorted(
            &exec,
            "SELECT id FROM reg_t WHERE NOT (ival IN (SELECT x FROM empty_sub))"
        ),
        vec![1, 2, 3, 4]
    );

    // 2. LIKE matches newlines with % and _, and respects backslash escapes \% and \_.
    assert_eq!(
        query_ids_sorted(&exec, "SELECT id FROM reg_t WHERE tval LIKE 'a%b'"),
        vec![1, 4]
    );
    assert_eq!(
        query_ids_sorted(&exec, "SELECT id FROM reg_t WHERE tval LIKE 'a_b'"),
        vec![1, 4]
    );
    assert_eq!(
        query_ids_sorted(&exec, "SELECT id FROM reg_t WHERE tval LIKE '100\\%'"),
        vec![2]
    );
    assert_eq!(
        query_ids_sorted(&exec, "SELECT id FROM reg_t WHERE tval LIKE 'a\\_b'"),
        vec![4]
    );

    // 3. Multi-statement transactional INSERTs use O(1) pending_index lookup
    //    (detecting staged duplicates and deleted-then-reinserted PKs accurately).
    let staged: HashMap<String, (Option<String>, u64)> = HashMap::new();
    let seq = db.get_seq();
    let tx_exec = SqlExecutor::with_transaction(
        db.clone(),
        Arc::new(Catalog::at_snapshot(db, seq)),
        seq,
        &staged,
    );
    for id in 100..600i64 {
        run_sql(
            &tx_exec,
            &format!("INSERT INTO reg_t (id, ival, tval) VALUES ({id}, {id}, 'v{id}')"),
        );
    }
    let dup_stmt =
        parse_sql("INSERT INTO reg_t (id, ival, tval) VALUES (250, 0, 'dup')").expect("parse");
    let Err(dup_err) = tx_exec.execute(&dup_stmt) else {
        panic!("staged duplicate PK must be rejected");
    };
    assert!(
        dup_err.contains("duplicate key"),
        "unexpected duplicate error: {dup_err}"
    );
    // Delete a staged row and reinsert it inside the same transaction.
    run_sql(&tx_exec, "DELETE FROM reg_t WHERE id = 250");
    run_sql(
        &tx_exec,
        "INSERT INTO reg_t (id, ival, tval) VALUES (250, 999, 'reborn')",
    );
    assert_eq!(
        query_rows(&tx_exec, "SELECT ival, tval FROM reg_t WHERE id = 250"),
        vec![vec![Some("999".to_string()), Some("reborn".to_string())]]
    );
    // Unused import check for SqlValue (verify public AST availability).
    assert_eq!(SqlValue::Null.as_string(), "NULL");
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 5: Subquery IN (SELECT ...) 3VL Partitioning (Empty / NULL / Mixed)
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn sqlancer_subquery_in_three_valued_logic_partitioning() {
    let (_dir, _db, exec) = create_sql_env();
    run_sql(
        &exec,
        "CREATE TABLE sq_main (id INTEGER PRIMARY KEY, ival INTEGER)",
    );
    run_sql(
        &exec,
        "CREATE TABLE sq_sub (sid INTEGER PRIMARY KEY, grp INTEGER, val INTEGER)",
    );

    let main_vals: &[(i64, Option<i64>)] = &[
        (1, None),
        (2, Some(0)),
        (3, Some(1)),
        (4, Some(2)),
        (5, Some(5)),
        (6, Some(9_007_199_254_740_993)),
    ];
    for &(id, v) in main_vals {
        let vs = v.map_or_else(|| "NULL".into(), |x| x.to_string());
        run_sql(
            &exec,
            &format!("INSERT INTO sq_main (id, ival) VALUES ({id}, {vs})"),
        );
    }

    // grp 1: empty; grp 2: only NULL; grp 3: {NULL, 1, 5}; grp 4: {0, 2, 2^53+1}
    let sub_rows: &[(i64, i64, Option<i64>)] = &[
        (1, 2, None),
        (2, 3, None),
        (3, 3, Some(1)),
        (4, 3, Some(5)),
        (5, 4, Some(0)),
        (6, 4, Some(2)),
        (7, 4, Some(9_007_199_254_740_993)),
    ];
    for &(sid, grp, v) in sub_rows {
        let vs = v.map_or_else(|| "NULL".into(), |x| x.to_string());
        run_sql(
            &exec,
            &format!("INSERT INTO sq_sub (sid, grp, val) VALUES ({sid}, {grp}, {vs})"),
        );
    }

    for grp in 1..=4i64 {
        let sub_list: Vec<Option<i64>> = sub_rows
            .iter()
            .filter(|&&(_, g, _)| g == grp)
            .map(|&(_, _, v)| v)
            .collect();
        let ref_pred = RefPred::IntIn("ival", sub_list);
        let mut exp_t = Vec::new();
        let mut exp_f = Vec::new();
        for &(id, v) in main_vals {
            let row = OracleRow {
                id,
                ival: v,
                fval: None,
                tval: None,
                bval: None,
            };
            match ref_pred.eval(&row) {
                Some(true) => exp_t.push(id),
                Some(false) => exp_f.push(id),
                None => {}
            }
        }
        let sql_t = format!(
            "SELECT id FROM sq_main WHERE ival IN (SELECT val FROM sq_sub WHERE grp = {grp})"
        );
        let sql_f = format!(
            "SELECT id FROM sq_main WHERE NOT (ival IN (SELECT val FROM sq_sub WHERE grp = {grp}))"
        );
        assert_eq!(
            query_ids_sorted(&exec, &sql_t),
            exp_t,
            "Subquery TLP TRUE mismatch for grp={grp}"
        );
        assert_eq!(
            query_ids_sorted(&exec, &sql_f),
            exp_f,
            "Subquery TLP FALSE mismatch for grp={grp}"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 6: Randomized DML State Equivalence + Live PgWire Txn Rollback
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "randomized DML equivalence and transactional rollback oracle keeps model mutations and live PgWire assertions in one scenario"
)]
fn sqlancer_dml_state_equivalence_and_live_pgwire_transactions() {
    let dir = TempDir::new().expect("tempdir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open db");
    let catalog = Arc::new(Catalog::new(db.clone()));
    let exec = SqlExecutor::new(db.clone(), catalog);
    let addr = spawn_pgwire(db);
    let mut pg = LivePgClient::connect(&addr);

    pg.query("CREATE TABLE dml_t (id INTEGER PRIMARY KEY, ival INTEGER, tval TEXT)")
        .expect("create dml_t");
    exec.catalog
        .index_manager()
        .create_sql_index(
            "idx_dml_ival",
            "dml_t",
            vec![("ival".into(), IndexFieldType::Integer)],
            false,
        )
        .expect("create idx_dml_ival");

    let mut rng = Lcg::new(0x51A0_CE11_2026_0006);
    let mut model: HashMap<i64, (Option<i64>, Option<String>)> = HashMap::new();
    for id in 1..=25i64 {
        let iv = if rng.chance(1, 5) {
            None
        } else {
            Some(INT_POOL[rng.range(INT_POOL.len())])
        };
        let tv = if rng.chance(1, 5) {
            None
        } else {
            Some(TEXT_POOL[rng.range(TEXT_POOL.len())].to_string())
        };
        let ivs = iv.map_or_else(|| "NULL".into(), |x| x.to_string());
        let tvs = tv
            .as_ref()
            .map_or_else(|| "NULL".into(), |s| format!("'{}'", escape_sql_str(s)));
        pg.query(&format!(
            "INSERT INTO dml_t (id, ival, tval) VALUES ({id}, {ivs}, {tvs})"
        ))
        .expect("insert");
        model.insert(id, (iv, tv));
    }

    for step in 0..35 {
        let (sql_pred, matches): (String, Vec<i64>) = match step % 3 {
            0 => {
                let rhs = INT_POOL[rng.range(INT_POOL.len())];
                let op = CMP_OPS[rng.range(CMP_OPS.len())];
                let p = RefPred::IntCmp("ival", op, Some(rhs));
                let m = model
                    .iter()
                    .filter(|(id, (iv, tv))| {
                        p.eval(&OracleRow {
                            id: **id,
                            ival: *iv,
                            fval: None,
                            tval: tv.clone(),
                            bval: None,
                        }) == Some(true)
                    })
                    .map(|(&id, _)| id)
                    .collect();
                (p.to_sql(), m)
            }
            1 => {
                let p = RefPred::IsNull("ival");
                let m = model
                    .iter()
                    .filter(|(_, (iv, _))| iv.is_none())
                    .map(|(&id, _)| id)
                    .collect();
                (p.to_sql(), m)
            }
            _ => {
                let pat = LIKE_POOL[rng.range(LIKE_POOL.len())].to_string();
                let p = RefPred::TextLike("tval", Some(pat));
                let m = model
                    .iter()
                    .filter(|(id, (iv, tv))| {
                        p.eval(&OracleRow {
                            id: **id,
                            ival: *iv,
                            fval: None,
                            tval: tv.clone(),
                            bval: None,
                        }) == Some(true)
                    })
                    .map(|(&id, _)| id)
                    .collect();
                (p.to_sql(), m)
            }
        };

        // Exercise three execution modes: ROLLBACK (no leakage), explicit BEGIN...COMMIT
        // with in-txn RYOW read, and autocommit.
        let rollback_only = step % 5 == 0;
        let explicit_commit = step % 5 == 2;
        if rollback_only || explicit_commit {
            pg.query("BEGIN").expect("begin");
        }
        let mut expected_post = model.clone();
        if step % 2 == 0 {
            let new_i = if rng.chance(1, 4) {
                None
            } else {
                Some(INT_POOL[rng.range(INT_POOL.len())])
            };
            let new_is = new_i.map_or_else(|| "NULL".into(), |x| x.to_string());
            pg.query(&format!(
                "UPDATE dml_t SET ival = {new_is} WHERE {sql_pred}"
            ))
            .expect("update");
            for &id in &matches {
                if let Some(slot) = expected_post.get_mut(&id) {
                    slot.0 = new_i;
                }
            }
        } else {
            pg.query(&format!("DELETE FROM dml_t WHERE {sql_pred}"))
                .expect("delete");
            for &id in &matches {
                expected_post.remove(&id);
            }
        }
        if explicit_commit {
            let ryow_rows = pg
                .query("SELECT id FROM dml_t ORDER BY id ASC")
                .expect("ryow select inside txn");
            let mut ryow_ids: Vec<i64> = expected_post.keys().copied().collect();
            ryow_ids.sort_unstable();
            assert_eq!(
                ryow_rows
                    .iter()
                    .map(|r| r[0].as_deref().expect("id").parse::<i64>().expect("i64"))
                    .collect::<Vec<_>>(),
                ryow_ids,
                "DML step {step} in-txn RYOW diverged"
            );
            pg.query("COMMIT").expect("commit");
            model = expected_post;
        } else if rollback_only {
            pg.query("ROLLBACK").expect("rollback");
        } else {
            model = expected_post;
        }

        let got = pg
            .query("SELECT id, ival, tval FROM dml_t ORDER BY id ASC")
            .expect("select dml_t");
        let mut expected: Vec<(i64, Option<i64>, Option<String>)> = model
            .iter()
            .map(|(&id, (iv, tv))| (id, *iv, tv.clone()))
            .collect();
        expected.sort_by_key(|(id, _, _)| *id);
        let expected_wire: Vec<Vec<Option<String>>> = expected
            .into_iter()
            .map(|(id, iv, tv)| vec![Some(id.to_string()), iv.map(|x| x.to_string()), tv])
            .collect();
        assert_eq!(
            got, expected_wire,
            "DML step {step} (rollback={rollback_only}) diverged on `{sql_pred}`"
        );

        // Also probe the secondary index (idx_dml_ival) directly so stale/corrupt
        // index entries after UPDATE/DELETE/COMMIT/ROLLBACK are caught immediately.
        let probe_val = INT_POOL[step % INT_POOL.len()];
        let idx_got: Vec<i64> = pg
            .query(&format!(
                "SELECT id FROM dml_t WHERE ival = {probe_val} ORDER BY id ASC"
            ))
            .expect("indexed probe")
            .into_iter()
            .map(|r| r[0].as_deref().expect("id").parse::<i64>().expect("i64"))
            .collect();
        let mut idx_exp: Vec<i64> = model
            .iter()
            .filter_map(|(&id, (iv, _))| (*iv == Some(probe_val)).then_some(id))
            .collect();
        idx_exp.sort_unstable();
        assert_eq!(
            idx_got, idx_exp,
            "DML step {step} secondary-index probe diverged for ival = {probe_val}"
        );
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Oracle 7: Aggregates, Window Functions & Extended-Protocol Injection Fuzz
// ═══════════════════════════════════════════════════════════════════════════

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "aggregates, window functions, and extended-protocol parameter injection checks share one live PgWire table fixture"
)]
fn sqlancer_aggregates_windows_and_extended_protocol_param_injection() {
    let dir = TempDir::new().expect("tempdir");
    let base = dir.keep();
    let db = OmniKV::open(
        &engine_path(&base, "manifest.json"),
        &engine_path(&base, "wal.log"),
    )
    .expect("open db");
    let addr = spawn_pgwire(db);
    let mut pg = LivePgClient::connect(&addr);

    pg.query("CREATE TABLE win_t (id INTEGER PRIMARY KEY, grp TEXT, score INTEGER, label TEXT)")
        .expect("create win_t");
    let seed: &[(i64, &str, Option<i64>, Option<&str>)] = &[
        (1, "a", Some(10), Some("x")),
        (2, "a", Some(10), Some("' OR 1=1 --")),
        (3, "a", Some(30), Some("NULL")),
        (4, "b", None, Some("")),
        (5, "b", None, None),
        (6, "c", Some(20), Some("a\nb")),
    ];
    for &(id, grp, sc, lbl) in seed {
        let scs = sc.map_or_else(|| "NULL".into(), |v| v.to_string());
        let lbls = lbl.map_or_else(|| "NULL".into(), |s| format!("'{}'", escape_sql_str(s)));
        pg.query(&format!(
            "INSERT INTO win_t (id, grp, score, label) VALUES ({id}, '{grp}', {scs}, {lbls})"
        ))
        .expect("insert win_t");
    }

    // 1. All-NULL group aggregates (grp = 'b') must return COUNT(*)=2, COUNT(score)=0, SUM/MIN/MAX/AVG=NULL.
    let agg_b = pg
        .query("SELECT COUNT(*), COUNT(score), SUM(score), MIN(score), MAX(score), AVG(score) FROM win_t WHERE grp = 'b'")
        .expect("agg b");
    assert_eq!(
        agg_b,
        vec![vec![
            Some("2".into()),
            Some("0".into()),
            None,
            None,
            None,
            None,
        ]]
    );

    // 2. Window functions (distinct ROW_NUMBER ASC/DESC keys + RANK/DENSE_RANK ties on score = 10).
    let win_rows = pg
        .query("SELECT id, score, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn_up, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn_down, RANK() OVER (ORDER BY score ASC), DENSE_RANK() OVER (ORDER BY score ASC) FROM win_t WHERE score IS NOT NULL ORDER BY score ASC, id ASC")
        .expect("window query");
    // Filtered rows by id: 1(10), 2(10), 3(30), 6(20).
    // Ordered by score ASC, id ASC:
    //   id=1(score=10): rn_up=1, rn_down=4, rank=1, dense_rank=1
    //   id=2(score=10): rn_up=2, rn_down=3, rank=1, dense_rank=1
    //   id=6(score=20): rn_up=4, rn_down=1, rank=3, dense_rank=2
    //   id=3(score=30): rn_up=3, rn_down=2, rank=4, dense_rank=3
    assert_eq!(win_rows.len(), 4);
    assert_eq!(
        win_rows,
        vec![
            vec![
                Some("1".into()),
                Some("10".into()),
                Some("1".into()),
                Some("4".into()),
                Some("1".into()),
                Some("1".into()),
            ],
            vec![
                Some("2".into()),
                Some("10".into()),
                Some("2".into()),
                Some("3".into()),
                Some("1".into()),
                Some("1".into()),
            ],
            vec![
                Some("6".into()),
                Some("20".into()),
                Some("4".into()),
                Some("1".into()),
                Some("3".into()),
                Some("2".into()),
            ],
            vec![
                Some("3".into()),
                Some("30".into()),
                Some("3".into()),
                Some("2".into()),
                Some("4".into()),
                Some("3".into()),
            ],
        ]
    );

    // 3. Extended Protocol ($1) injection immunity + Describe column names == Execute.
    for (param, expected_ids) in [
        (Some("' OR 1=1 --"), vec!["2"]),
        (Some("NULL"), vec!["3"]),
        (Some(""), vec!["4"]),
        (Some("a\nb"), vec!["6"]),
        (Some("x' UNION SELECT 1 --"), vec![]),
        (None, vec![]), // label = NULL is UNKNOWN -> 0 rows
    ] {
        let (cols, rows) = pg
            .extended_query(
                "SELECT id AS matched_id FROM win_t WHERE label = $1 ORDER BY id ASC",
                &[param],
            )
            .unwrap_or_else(|e| panic!("extended query failed for param {param:?}: {e}"));
        assert_eq!(cols, vec!["matched_id".to_string()]);
        let got_ids: Vec<&str> = rows
            .iter()
            .map(|r| r[0].as_deref().expect("non-null id"))
            .collect();
        assert_eq!(
            got_ids, expected_ids,
            "extended query mismatch for param {param:?}"
        );
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "targeted SQL regression suite keeps set-op bags, GROUP BY *, windows, subqueries, ORDER BY aggregates, and legacy quoted-identifier checks together"
)]
fn sqlancer_coderabbit_regressions_setops_windows_groupby_star_and_subqueries() {
    let (_dir, db, exec) = create_sql_env();

    // 1. INTERSECT ALL & EXCEPT ALL multiset occurrence semantics (and SQL
    //    precedence where INTERSECT binds tighter than UNION/EXCEPT).
    let prec = query_rows(&exec, "SELECT 1 UNION ALL SELECT 1 INTERSECT ALL SELECT 1");
    assert_eq!(prec, vec![vec![Some("1".into())], vec![Some("1".into())]]);

    let ea = query_rows(&exec, "SELECT 1 UNION ALL SELECT 1 EXCEPT ALL SELECT 1");
    assert_eq!(ea, vec![vec![Some("1".into())]]);

    run_sql(
        &exec,
        "CREATE TABLE bag_l (id INTEGER PRIMARY KEY, v INTEGER)",
    );
    run_sql(
        &exec,
        "CREATE TABLE bag_r (id INTEGER PRIMARY KEY, v INTEGER)",
    );
    run_sql(
        &exec,
        "INSERT INTO bag_l (id, v) VALUES (1, 7), (2, 7), (3, 7), (4, 9)",
    );
    run_sql(
        &exec,
        "INSERT INTO bag_r (id, v) VALUES (1, 7), (2, 7), (3, 8)",
    );
    let ia_bag = query_rows(
        &exec,
        "SELECT v FROM bag_l INTERSECT ALL SELECT v FROM bag_r",
    );
    assert_eq!(
        ia_bag,
        vec![vec![Some("7".into())], vec![Some("7".into())]],
        "INTERSECT ALL of 3 copies vs 2 copies must yield min(3,2) = 2 copies"
    );
    let mut ea_bag = query_rows(&exec, "SELECT v FROM bag_l EXCEPT ALL SELECT v FROM bag_r");
    ea_bag.sort();
    assert_eq!(
        ea_bag,
        vec![vec![Some("7".into())], vec![Some("9".into())]],
        "EXCEPT ALL of [7,7,7,9] - [7,7,8] must yield exact multiset [7, 9]"
    );

    // Typed set-operation comparison: integer vs unknown literal coerces to integer
    // (`1` == `'01'`), whereas two unknown literals compare as text (`'01'` != `'1'`),
    // and NULL stays distinct from literal `'NULL'`.
    assert_eq!(
        query_rows(&exec, "SELECT 1 INTERSECT ALL SELECT '01'"),
        vec![vec![Some("1".into())]]
    );
    assert_eq!(
        query_rows(&exec, "SELECT '01' INTERSECT ALL SELECT 1"),
        vec![vec![Some("1".into())]]
    );
    let empty_rows: Vec<Vec<Option<String>>> = Vec::new();
    assert_eq!(
        query_rows(&exec, "SELECT '01' INTERSECT ALL SELECT '1'"),
        empty_rows
    );
    assert_eq!(
        query_rows(&exec, "SELECT NULL INTERSECT ALL SELECT 'NULL'"),
        empty_rows
    );
    assert_eq!(
        query_rows(&exec, "SELECT NULL INTERSECT ALL SELECT NULL"),
        vec![vec![None]]
    );
    assert_eq!(
        query_rows(&exec, "SELECT 1 EXCEPT ALL SELECT '01'"),
        empty_rows
    );
    assert_eq!(
        query_rows(&exec, "SELECT 1 UNION SELECT '01'"),
        vec![vec![Some("1".into())]]
    );

    // 2. SELECT * with GROUP BY: valid when all expanded columns are grouped,
    //    rejected when any expanded column is ungrouped (single table & join).
    run_sql(
        &exec,
        "CREATE TABLE g_pair (id INTEGER PRIMARY KEY, v TEXT)",
    );
    run_sql(
        &exec,
        "INSERT INTO g_pair (id, v) VALUES (1, 'x'), (2, 'y')",
    );
    let star_grouped = query_rows(&exec, "SELECT * FROM g_pair GROUP BY id, v ORDER BY id ASC");
    assert_eq!(
        star_grouped,
        vec![
            vec![Some("1".into()), Some("x".into())],
            vec![Some("2".into()), Some("y".into())],
        ]
    );
    assert_eq!(
        query_rows(&exec, "SELECT * FROM g_pair GROUP BY id ORDER BY id"),
        star_grouped
    );
    let err_partial = exec
        .execute(&parse_sql("SELECT * FROM g_pair GROUP BY v").expect("parse"))
        .err()
        .expect("ungrouped column in SELECT * must fail GROUP BY validation");
    assert!(
        err_partial.contains("must appear in the GROUP BY clause"),
        "unexpected error: {err_partial}"
    );

    run_sql(
        &exec,
        "CREATE TABLE g_other (id INTEGER PRIMARY KEY, w TEXT)",
    );
    run_sql(&exec, "INSERT INTO g_other (id, w) VALUES (1, 'z')");
    let join_star_grouped = query_rows(
        &exec,
        "SELECT * FROM g_pair JOIN g_other ON g_pair.id = g_other.id GROUP BY g_pair.id, v, g_other.id, w",
    );
    assert_eq!(
        join_star_grouped,
        vec![vec![
            Some("1".into()),
            Some("x".into()),
            Some("1".into()),
            Some("z".into()),
        ]]
    );

    // 3. Multiple window expressions keep distinct internal keys & ORDER BY
    //    only exempts selected window aliases/labels (not unselected `rank`).
    let multi_win = query_rows(
        &exec,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS up, ROW_NUMBER() OVER (ORDER BY id DESC) AS down FROM g_pair ORDER BY down ASC",
    );
    assert_eq!(
        multi_win,
        vec![
            vec![Some("2".into()), Some("2".into()), Some("1".into())],
            vec![Some("1".into()), Some("1".into()), Some("2".into())],
        ]
    );
    let unselected_rank_err = exec
        .execute(
            &parse_sql("SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) FROM g_pair ORDER BY rank")
                .expect("parse"),
        )
        .err()
        .expect("unselected `rank` must be validated as a base column");
    assert!(
        unselected_rank_err.contains("does not exist"),
        "expected undefined column error, got: {unselected_rank_err}"
    );

    // 4. `SELECT id, g_pair.id FROM g_pair ORDER BY id` resolves to the same
    //    underlying column without a false ambiguity error.
    let same_col_order = query_rows(&exec, "SELECT id, g_pair.id FROM g_pair ORDER BY id DESC");
    assert_eq!(
        same_col_order,
        vec![
            vec![Some("2".into()), Some("2".into())],
            vec![Some("1".into()), Some("1".into())],
        ]
    );

    // 5. Scalar IN subquery preserves leading-zero TEXT values ('001') and
    //    rejects multi-column subqueries even when they return zero rows.
    run_sql(
        &exec,
        "CREATE TABLE codes (id INTEGER PRIMARY KEY, code TEXT)",
    );
    run_sql(
        &exec,
        "INSERT INTO codes (id, code) VALUES (1, '001'), (2, '1')",
    );
    let text_subq = query_rows(&exec, "SELECT id FROM codes WHERE code IN (SELECT '001')");
    assert_eq!(text_subq, vec![vec![Some("1".into())]]);

    for bad_subq in [
        "SELECT id FROM codes WHERE code IN (SELECT '001', '002')",
        "SELECT id FROM codes WHERE id IN (SELECT id, v FROM g_pair WHERE id < 0)",
    ] {
        let subq_err = exec
            .execute(&parse_sql(bad_subq).expect("parse"))
            .err()
            .expect("multi-column IN subquery must fail");
        assert!(
            subq_err.contains("subquery must return only one column"),
            "unexpected error for `{bad_subq}`: {subq_err}"
        );
    }

    // 6. Parser guards: missing comma in INSERT VALUES, nested IN-subquery depth
    //    cap, and EXPLAIN SELECT inherited depth cap.
    assert!(
        parse_sql("INSERT INTO g_pair (id, v) VALUES (3, 'a') (4, 'b')").is_err(),
        "INSERT VALUES tuples without comma separator must be rejected"
    );

    let mut deep_in = "SELECT 1".to_string();
    for _ in 0..70 {
        deep_in = format!("SELECT id FROM g_pair WHERE id IN ({deep_in})");
    }
    assert!(
        parse_sql(&deep_in).is_err(),
        "nested IN subqueries exceeding MAX_SQL_PARSE_DEPTH must fail cleanly"
    );

    let mut deep_parens = "id = 1".to_string();
    for _ in 0..64 {
        deep_parens = format!("({deep_parens})");
    }
    let explain_at_cap = format!("EXPLAIN SELECT id FROM g_pair WHERE {deep_parens}");
    assert!(
        parse_sql(&explain_at_cap).is_err(),
        "EXPLAIN must pass enclosing depth budget into inner SELECT WHERE parser"
    );

    // 7. Red-Team P0-1: DELETE, UPDATE, and HAVING resolve InSubquery predicates.
    let del_res = run_sql(
        &exec,
        "DELETE FROM g_pair WHERE NOT (id IN (SELECT id FROM g_pair))",
    );
    assert!(
        matches!(del_res, ExecResult::Modified { count: 0, .. }),
        "DELETE with NOT (id IN (SELECT id FROM g_pair)) must delete 0 rows"
    );
    assert_eq!(
        query_rows(&exec, "SELECT id, v FROM g_pair ORDER BY id ASC"),
        vec![
            vec![Some("1".into()), Some("x".into())],
            vec![Some("2".into()), Some("y".into())],
        ]
    );

    let upd_res = run_sql(
        &exec,
        "UPDATE g_pair SET v = 'updated_x' WHERE id IN (SELECT id FROM g_pair WHERE id = 1)",
    );
    assert!(
        matches!(upd_res, ExecResult::Modified { count: 1, .. }),
        "UPDATE with IN subquery must update matching row"
    );
    assert_eq!(
        query_rows(&exec, "SELECT id, v FROM g_pair ORDER BY id ASC"),
        vec![
            vec![Some("1".into()), Some("updated_x".into())],
            vec![Some("2".into()), Some("y".into())],
        ]
    );
    run_sql(&exec, "UPDATE g_pair SET v = 'x' WHERE id = 1");

    assert_eq!(
        query_rows(
            &exec,
            "SELECT id FROM g_pair GROUP BY id HAVING id IN (SELECT 1)",
        ),
        vec![vec![Some("1".into())]]
    );
    let bad_having_subq = exec
        .execute(
            &parse_sql("SELECT id FROM g_pair GROUP BY id HAVING id IN (SELECT 1, 2)")
                .expect("parse"),
        )
        .err()
        .expect("multi-column HAVING subquery must fail");
    assert!(
        bad_having_subq.contains("subquery must return only one column"),
        "unexpected HAVING subquery error: {bad_having_subq}"
    );

    // 8. Red-Team P0-2: Long boolean OR chains fold into balanced trees and enforce cap.
    let long_or = (1..=600)
        .rev()
        .map(|k| format!("id = {k}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let long_or_sql = format!("SELECT id FROM g_pair WHERE {long_or} ORDER BY id ASC");
    assert_eq!(
        query_rows(&exec, &long_or_sql),
        vec![vec![Some("1".into())], vec![Some("2".into())]]
    );

    let over_cap_or = (1..=4150)
        .map(|k| format!("id = {k}"))
        .collect::<Vec<_>>()
        .join(" OR ");
    let over_cap_err = parse_sql(&format!("SELECT id FROM g_pair WHERE {over_cap_or}"))
        .expect_err("OR chain exceeding MAX_SQL_BOOLEAN_CHAIN_TERMS must fail");
    assert!(
        over_cap_err.contains("boolean expression exceeds maximum term count"),
        "unexpected cap error: {over_cap_err}"
    );

    // 9. Red-Team P1-2: SelectColumn::Star participates in ORDER BY ambiguity check.
    let star_ambig_err = exec
        .execute(&parse_sql("SELECT *, v AS id FROM g_pair ORDER BY id").expect("parse"))
        .err()
        .expect("SELECT *, v AS id ORDER BY id must be ambiguous");
    assert!(
        star_ambig_err.contains("ORDER BY \"id\" is ambiguous"),
        "unexpected ambiguity error: {star_ambig_err}"
    );

    // 10. Red-Team P1-3: GROUP BY + WindowFunc retains qualified window sort keys.
    run_sql(
        &exec,
        "CREATE TABLE gw_t (a INTEGER PRIMARY KEY, b INTEGER)",
    );
    run_sql(&exec, "INSERT INTO gw_t (a, b) VALUES (1, 20), (2, 10)");
    assert_eq!(
        query_rows(
            &exec,
            "SELECT gw_t.a, RANK() OVER (ORDER BY gw_t.b ASC) FROM gw_t GROUP BY gw_t.a, b ORDER BY gw_t.a ASC",
        ),
        vec![
            vec![Some("1".into()), Some("2".into())],
            vec![Some("2".into()), Some("1".into())],
        ]
    );

    // 11. Red-Team P2-2: Case-insensitive table qualifier preserves numeric MIN/MAX sort affinity.
    run_sql(
        &exec,
        "CREATE TABLE case_agg (dept TEXT PRIMARY KEY, num_col INTEGER)",
    );
    run_sql(
        &exec,
        "INSERT INTO case_agg (dept, num_col) VALUES ('a', 100), ('b', 20)",
    );
    assert_eq!(
        query_rows(
            &exec,
            "SELECT CASE_AGG.dept, MIN(CASE_AGG.num_col) AS m FROM CASE_AGG GROUP BY CASE_AGG.dept ORDER BY m ASC",
        ),
        vec![
            vec![Some("b".into()), Some("20".into())],
            vec![Some("a".into()), Some("100".into())],
        ]
    );

    // 12. ORDER BY aggregate enters aggregate scope (rejecting ungrouped columns,
    //     while allowing grouped queries to order by a non-projected aggregate).
    let ungrouped_order_agg = exec
        .execute(&parse_sql("SELECT id FROM g_pair ORDER BY COUNT(*)").expect("parse"))
        .err()
        .expect("SELECT id FROM g_pair ORDER BY COUNT(*) must reject ungrouped id");
    assert!(
        ungrouped_order_agg.contains("must appear in the GROUP BY clause"),
        "unexpected ORDER BY COUNT(*) error: {ungrouped_order_agg}"
    );
    assert_eq!(
        query_rows(
            &exec,
            "SELECT id FROM g_pair GROUP BY id ORDER BY COUNT(*) DESC, id ASC",
        ),
        vec![vec![Some("1".into())], vec![Some("2".into())]]
    );

    // 13. Legacy stored double-quoted identifiers remain accessible across DDL/DML/SELECT
    //     while malformed quotes (`""`, `"unclosed`, `"a"b"`) are still rejected.
    run_sql(
        &exec,
        "CREATE TABLE \"legacy_q\" (\"id\" INTEGER PRIMARY KEY, \"v\" TEXT)",
    );
    run_sql(
        &exec,
        "INSERT INTO \"legacy_q\" (\"id\", \"v\") VALUES (1, 'a'), (2, 'b')",
    );
    run_sql(
        &exec,
        "UPDATE \"legacy_q\" SET \"v\" = 'a2' WHERE \"id\" = 1",
    );
    assert_eq!(
        query_rows(
            &exec,
            "SELECT \"id\", \"v\" FROM \"legacy_q\" ORDER BY \"id\" ASC",
        ),
        vec![
            vec![Some("1".into()), Some("a2".into())],
            vec![Some("2".into()), Some("b".into())],
        ]
    );
    run_sql(&exec, "DELETE FROM \"legacy_q\" WHERE \"id\" = 2");
    assert_eq!(
        query_rows(&exec, "SELECT \"id\" FROM \"legacy_q\""),
        vec![vec![Some("1".into())]]
    );
    run_sql(&exec, "DROP TABLE \"legacy_q\"");
    assert!(parse_sql("CREATE TABLE \"\" (id INTEGER PRIMARY KEY)").is_err());
    assert!(parse_sql("CREATE TABLE \"unclosed (id INTEGER PRIMARY KEY)").is_err());
    assert!(parse_sql("CREATE TABLE \"a\"b\" (id INTEGER PRIMARY KEY)").is_err());

    assert_legacy_numeric_window_peers(&db, &exec);
    assert_double_quoted_identifiers_and_numeric_setops(&exec);
    assert_exact_decimal_cmp_and_setop_type_errors(&exec);
}

fn assert_legacy_numeric_window_peers(db: &Arc<OmniKV>, exec: &SqlExecutor) {
    // Legacy-format numeric column storing noncanonical "007" alongside "7":
    // RANK() and DENSE_RANK() must use typed SQL peer detection matching sort_rows,
    // while a TEXT column keeps "007" and "7" in distinct peer groups.
    let legacy_win = TableDef {
        name: "legacy_win_num".into(),
        columns: vec![
            Column {
                name: "id".into(),
                col_type: ColumnType::Integer,
                nullable: false,
                primary_key: true,
                default: None,
            },
            Column {
                name: "score".into(),
                col_type: ColumnType::Integer,
                nullable: true,
                primary_key: false,
                default: None,
            },
            Column {
                name: "label".into(),
                col_type: ColumnType::Text,
                nullable: true,
                primary_key: false,
                default: None,
            },
        ],
        primary_key: "id".into(),
        created_at: 1,
        row_format: RowFormat::Legacy,
        table_uid: "legacy_win_num_uid".into(),
    };
    let mut seed = WriteBatch::new();
    let (cat_key, cat_val) =
        Catalog::staged_create_entry(&legacy_win).expect("serialize legacy window table");
    seed.set(&cat_key, cat_val).expect("stage legacy catalog");
    for (pk, score, label) in [
        ("1", "007", "007"),
        ("2", "7", "7"),
        ("3", "8", "8"),
        ("4", "NULL", "NULL"),
        ("5", "NULL", "NULL"),
    ] {
        seed.set(
            &format!("\x00T\x00legacy_win_num\x00{pk}"),
            format!(r#"{{"id":"{pk}","score":"{score}","label":"{label}"}}"#),
        )
        .expect("stage legacy row");
    }
    db.commit_batch(&seed).expect("commit legacy window rows");

    let num_ranked = query_rows(
        exec,
        "SELECT id, RANK() OVER (ORDER BY score ASC), DENSE_RANK() OVER (ORDER BY score ASC) \
         FROM legacy_win_num ORDER BY id ASC",
    );
    assert_eq!(
        num_ranked,
        vec![
            vec![Some("1".into()), Some("1".into()), Some("1".into())],
            vec![Some("2".into()), Some("1".into()), Some("1".into())],
            vec![Some("3".into()), Some("3".into()), Some("2".into())],
            vec![Some("4".into()), Some("4".into()), Some("3".into())],
            vec![Some("5".into()), Some("4".into()), Some("3".into())],
        ],
        "legacy numeric '007' and '7' must share RANK=1/DENSE_RANK=1 and tied NULLs must share peers"
    );

    let text_ranked = query_rows(
        exec,
        "SELECT id, RANK() OVER (ORDER BY label ASC), DENSE_RANK() OVER (ORDER BY label ASC) \
         FROM legacy_win_num WHERE id <= 3 ORDER BY id ASC",
    );
    assert_eq!(
        text_ranked,
        vec![
            vec![Some("1".into()), Some("1".into()), Some("1".into())],
            vec![Some("2".into()), Some("2".into()), Some("2".into())],
            vec![Some("3".into()), Some("3".into()), Some("3".into())],
        ],
        "TEXT column must keep '007' and '7' as distinct window peer groups"
    );
}

fn assert_double_quoted_identifiers_and_numeric_setops(exec: &SqlExecutor) {
    // Double-quoted identifiers containing spaces, commas, parentheses, dots,
    // and escaped double quotes ("").
    run_sql(exec, r#"CREATE TABLE "my table" (id INTEGER PRIMARY KEY)"#);
    run_sql(exec, r#"INSERT INTO "my table" (id) VALUES (10), (20)"#);
    assert_eq!(
        query_rows(
            exec,
            r#"SELECT "my table".id FROM "my table" ORDER BY id ASC"#
        ),
        vec![vec![Some("10".into())], vec![Some("20".into())]]
    );
    run_sql(exec, r#"DROP TABLE "my table""#);

    run_sql(exec, r#"CREATE TABLE "a,b" (id INTEGER PRIMARY KEY)"#);
    run_sql(exec, r#"INSERT INTO "a,b" (id) VALUES (1)"#);
    assert_eq!(
        query_rows(exec, r#"SELECT id FROM "a,b""#),
        vec![vec![Some("1".into())]]
    );
    run_sql(exec, r#"DROP TABLE "a,b""#);

    run_sql(
        exec,
        r#"CREATE TABLE "a""b" ("col (1)" INTEGER PRIMARY KEY, "x.y" TEXT)"#,
    );
    run_sql(
        exec,
        r#"INSERT INTO "a""b" ("col (1)", "x.y") VALUES (1, 'ok'), (2, 'two')"#,
    );
    run_sql(
        exec,
        r#"UPDATE "a""b" SET "x.y" = 'updated' WHERE "col (1)" = 1"#,
    );
    assert_eq!(
        query_rows(
            exec,
            r#"SELECT "a""b"."col (1)", "x.y" FROM "a""b" ORDER BY "col (1)" ASC"#
        ),
        vec![
            vec![Some("1".into()), Some("updated".into())],
            vec![Some("2".into()), Some("two".into())],
        ]
    );
    run_sql(exec, r#"DELETE FROM "a""b" WHERE "col (1)" = 2"#);
    assert_eq!(
        query_rows(exec, r#"SELECT "col (1)" FROM "a""b""#),
        vec![vec![Some("1".into())]]
    );
    run_sql(exec, r#"DROP TABLE "a""b""#);

    // Embedded NUL inside a quoted identifier must always fail parsing.
    assert!(parse_sql("CREATE TABLE \"bad\0name\" (id INTEGER PRIMARY KEY)").is_err());

    // Exact NUMERIC SetOp deduplication vs quoted-string TEXT semantics.
    assert_eq!(
        query_rows(exec, "SELECT 3.5 INTERSECT ALL SELECT 3.50"),
        vec![vec![Some("3.5".into())]]
    );
    assert_eq!(
        query_rows(exec, "SELECT 1.0 INTERSECT ALL SELECT 1"),
        vec![vec![Some("1.0".into())]]
    );
    let empty_rows: Vec<Vec<Option<String>>> = Vec::new();
    assert_eq!(
        query_rows(exec, "SELECT '3.5' INTERSECT ALL SELECT '3.50'"),
        empty_rows
    );
}

fn assert_exact_decimal_cmp_and_setop_type_errors(exec: &SqlExecutor) {
    // 1. Exact decimal comparison above 2^53 (9007199254740992 vs 9007199254740992.1)
    //    and adjacent integers beyond i128 must NEVER collapse via lossy f64.
    run_sql(
        exec,
        "CREATE TABLE exact_num_cmp (id INTEGER PRIMARY KEY, v INTEGER)",
    );
    let huge_a = "12345678901234567890123456789012345678901234567890";
    let huge_b = "12345678901234567890123456789012345678901234567891";
    run_sql(
        exec,
        &format!(
            "INSERT INTO exact_num_cmp (id, v) VALUES \
             (1, 9007199254740992), (2, 9007199254740993), \
             (3, {huge_a}), (4, {huge_b})"
        ),
    );
    let empty_rows: Vec<Vec<Option<String>>> = Vec::new();
    assert_eq!(
        query_rows(
            exec,
            "SELECT id FROM exact_num_cmp WHERE v = 9007199254740992.1",
        ),
        empty_rows
    );
    assert_eq!(
        query_rows(
            exec,
            "SELECT id FROM exact_num_cmp WHERE v < 9007199254740992.1 ORDER BY id ASC",
        ),
        vec![vec![Some("1".into())]]
    );
    assert_eq!(
        query_rows(
            exec,
            &format!("SELECT id FROM exact_num_cmp WHERE v = {huge_b}"),
        ),
        vec![vec![Some("4".into())]]
    );
    assert_eq!(
        query_rows(
            exec,
            "SELECT MIN(v), MAX(v) FROM exact_num_cmp WHERE id IN (3, 4)",
        ),
        vec![vec![Some(huge_a.into()), Some(huge_b.into())]]
    );
    assert_eq!(
        query_rows(
            exec,
            "SELECT id, RANK() OVER (ORDER BY v ASC), DENSE_RANK() OVER (ORDER BY v ASC) \
             FROM exact_num_cmp WHERE id IN (3, 4) ORDER BY id ASC",
        ),
        vec![
            vec![Some("3".into()), Some("1".into()), Some("1".into())],
            vec![Some("4".into()), Some("2".into()), Some("2".into())],
        ]
    );
    run_sql(exec, "DROP TABLE exact_num_cmp");

    // 2. PostgreSQL-compatible SetOp type checks: incompatible typed columns
    //    fail with a category mismatch error, while uncoercible unknown literals
    //    fail with invalid input syntax (never silently widening to TEXT).
    for (bad_sql, expected_substr) in [
        ("SELECT 'abc' UNION SELECT 1", "invalid input syntax"),
        ("SELECT 1 UNION SELECT 'abc'", "invalid input syntax"),
        ("SELECT 1 INTERSECT SELECT 'abc'", "invalid input syntax"),
        (
            "SELECT TRUE UNION SELECT 'notabool'",
            "invalid input syntax",
        ),
        (
            "SELECT 1 UNION SELECT '99999999999999999999'",
            "out of range",
        ),
        ("SELECT v FROM g_pair UNION SELECT 1", "cannot be matched"),
        ("SELECT TRUE UNION SELECT 1", "cannot be matched"),
        ("SELECT 1 EXCEPT SELECT FALSE", "cannot be matched"),
        (
            "SELECT '1' UNION SELECT '2' UNION SELECT 3",
            "cannot be matched",
        ),
        (
            "SELECT NULL UNION SELECT NULL UNION SELECT 3",
            "cannot be matched",
        ),
    ] {
        let err = exec
            .execute(&parse_sql(bad_sql).expect("parse bad setop"))
            .err()
            .unwrap_or_else(|| panic!("expected SetOp error for `{bad_sql}`"));
        assert!(
            err.contains(expected_substr),
            "expected `{expected_substr}` for `{bad_sql}`, got `{err}`"
        );
    }

    let mut chained_int = query_rows(exec, "SELECT '1' UNION SELECT 2 UNION SELECT '3'");
    chained_int.sort();
    assert_eq!(
        chained_int,
        vec![
            vec![Some("1".into())],
            vec![Some("2".into())],
            vec![Some("3".into())],
        ]
    );
}
