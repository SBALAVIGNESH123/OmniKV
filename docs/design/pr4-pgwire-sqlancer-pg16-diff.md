# PR 4 Design Spec: PgWire Compatibility (#110/#111/#112), SQLancer Oracles & Live PostgreSQL 16 Differential CI

## 1. User-Facing Bugs Fixed

### Issue #110 — Literal `SELECT` without `FROM` (`SELECT 1`, `'hello'`, `NULL`, aliases, `UNION`, `$1`)
- Added `SqlStatement::SelectValues { items: Vec<(SqlValue, Option<String>)> }` in `crates/omnikv-engine/src/query/sql.rs` and execution support in `crates/omnikv-engine/src/query/sql_exec.rs`.
- Replaced the hardcoded `SELECT 1` / prefix-matching `SELECT VERSION*` shortcuts in `crates/omnikv-engine/src/query/pgwire.rs` with strict `SELECT VERSION()` matching so queries like `SELECT version FROM releases` execute against the actual table.
- Added output column aliases (`SelectColumn::Aliased`), `ORDER BY` alias resolution (detecting ambiguous aliases with SQLSTATE `42702`), and `SetOp` arity validation (`42601`).

### Issue #111 — Aggregates Returning `NULL` Over Live PgWire
- Updated `optimizer.rs`, `plan_exec.rs`, `volcano.rs`, `sql_exec.rs`, and `pgwire.rs` to unwrap `SelectColumn::Aliased`, enforce SQL `GROUP BY` rules (PostgreSQL SQLSTATE `42803`, including expanding `*` when all columns are grouped), assign unique internal keys per selected window expression, implement multiset occurrence semantics for `INTERSECT ALL` and `EXCEPT ALL`, and pin `RowDescription` signatures between Extended Protocol `Describe` and `Execute`.
- Advertised typed PostgreSQL wire OIDs for `RowFormat::Typed` tables and expressions (`NUMERIC` `1700` for `INTEGER` columns and `SUM`/`MIN`/`MAX` over `INTEGER` so OmniKV's `i128`-capable integers never overflow client `i64` decoders, `INT8` `20` for `COUNT(*)`/`ROW_NUMBER`/`RANK`/`DENSE_RANK`/literal `i64`, `FLOAT8` `701` for `FLOAT`/`AVG`, `BOOL` `16` with `"t"`/`"f"` wire encoding, `TEXT` `25` for text and legacy tables). In Simple Query (`Q`), `RowDescription` is emitted after execution and safely widens an untyped column cell (e.g. `typed_bin.bi` holding legacy text) to `TEXT` (`25`); in Extended Protocol (`Describe` + `Execute`), `Execute` pins the advertised `Describe` signature, rejecting concurrent DDL result-shape drift with `0A000` (`cached plan must not change result type`) and rejecting cells incompatible with an already-advertised decoder OID with `22P02` before streaming any `DataRow`.

### Issue #112 — Malformed SQL Panicking `volcano.rs` and Severing Live PgWire Sessions
- Hardened `tokenize_checked` and every SQL clause parser in `crates/omnikv-engine/src/query/sql.rs` (unterminated strings, strict SQL identifiers, reserved keywords, trailing commas, missing/extra tokens, `SHOW`, `SetOp`, `INSERT`, `UPDATE ... SET`, `DELETE`, `CREATE`, `DROP`, `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, window and aggregate arguments), bounded recursive parsing depth (`MAX_SQL_PARSE_DEPTH = 64`) on token slices without quadratic re-joining, capped `$n` placeholder indices and select column counts to PostgreSQL's `i16::MAX` wire limit, fixed left-associative `UNION`/`EXCEPT`/`INTERSECT` precedence, and fixed exact `i128` literal parsing (`+9223372036854775809`).
- Hardened the legacy KV parser in `crates/omnikv-engine/src/query/query.rs` (`WHERE` without predicates, trailing tokens after `LIMIT`/`UPDATE`, and refusing to reinterpret malformed SQL `INSERT INTO ...` as a KV write to key `"INTO"`).
- Replaced panicking `.expect("Table not found in catalog")` in `crates/omnikv-engine/src/query/volcano.rs` with fallible `try_compile_plan` / `try_compile_plan_with_scan` and `ErrorIter` for backwards-compatible entry points, enforced by `panic_policy_audit::volcano_plan_compilation_has_no_expect_or_unwrap`.

---

## 2. Additional Real Bugs Uncovered by SQLancer & Live PostgreSQL Differential Testing

1. **Empty-subquery `NULL IN ()` three-valued logic (`volcano.rs`):**
   - `eval_tri` previously returned `UNKNOWN` (`None`) for `NULL IN ()` because it looked up `row_val?` before checking `vals.is_empty()`. In SQL 3VL and PostgreSQL 16, `NULL IN ()` is always `FALSE`, so `NOT (NULL IN (SELECT ... FROM empty_table))` evaluates to `TRUE`. Fixed by checking `vals.is_empty()` first.
2. **`LIKE` newline, escape, and regex-metacharacter semantics (`volcano.rs`, `sql_exec.rs`, `pgwire.rs`):**
   - `CmpOp::Like` previously compiled a regex via `regex::RegexBuilder` without dot-matches-newline or backslash-escape support, failing on `'\n'` values (`'a\nb' LIKE 'a%b'` / `'a_b'`) and PostgreSQL default escapes (`'100%' LIKE '100\%'`, `'a_b' LIKE 'a\_b'`).
   - Replaced with a pure-Rust two-pointer `sql_like_match` (`O(|text| * |pattern|)`, Unicode scalar aware, matches `\n`, supports PostgreSQL backslash escapes, zero regex compilation / ReDoS exposure), and rejected patterns ending with an unescaped trailing `\` with PostgreSQL SQLSTATE `22025`.
3. **`O(N^2)` transactional `INSERT` overlay copies (`sql_exec.rs`):**
   - `execute_insert` previously called `pending_overlay()`, cloning the entire staged batch into a fresh `HashMap` on every `INSERT` statement inside an explicit transaction.
   - Added an incrementally maintained `pending_index` (`HashMap<String, Option<String>>`) synchronized with `pending_batch` across `with_transaction`, `stage_or_commit`, and `flush_batch`, turning transactional PK existence probes into `O(1)` lookups.
4. **PostgreSQL `DEALLOCATE [PREPARE] { name | ALL }` lifecycle (`pgwire.rs`):**
   - Discovered immediately when running real `psycopg` v3 `conn.rollback()`: `psycopg` automatically caches prepared statements and issues `DEALLOCATE ALL` on rollback and `DEALLOCATE "<name>"` on cache eviction, which previously failed with `42601`.
   - Added PostgreSQL-compatible `DEALLOCATE [PREPARE] { name | ALL }` parsing (case-folding unquoted identifiers, preserving quoted identifiers with `""` unescaping, cascading portals, returning `26000` for nonexistent statement names, `25P02` inside aborted transactions, and `42601` for malformed syntax).
5. **Extended Query Protocol binary parameter decoding (`pgwire.rs`):**
   - Discovered immediately when running real `psycopg` v3 parameterized `INSERT`/`SELECT` with Python `int`, `float`, `bool`, and `Decimal` values: `psycopg` v3 transmits typed parameters using wire format code `1` (binary).
   - Implemented big-endian binary parameter decoding in `handle_bind` for `BOOL` (`16`), `INT2` (`21`), `INT4` (`23`), `INT8` (`20`), `FLOAT4` (`700`), `FLOAT8` (`701`), `NUMERIC` (`1700`, base-10000 wire encoding with bounds checks), `TEXT`/`VARCHAR`/`BPCHAR`/`NAME`/`JSON` (`25`/`1043`/`1042`/`19`/`114`), `JSONB` (`3802`), and `UUID` (`2950`), returning `22P03` for malformed payloads and `08P01` for invalid format codes or unsupported OIDs (binary result format remains explicitly rejected at `Bind` with `08P01`).

---

## 3. Automated Oracles Added to CI

1. **SQLancer 9-Suite Oracle (`crates/omnikv-engine/tests/sqlancer_oracle.rs`)** — runs in `test-sql` and `test-all-integration`:
   - **TLP (Ternary Logic Partitioning):** 160 randomized trials verifying `WHERE P` and `WHERE NOT (P)` disjointness and exact match against an independent 3VL reference model, plus `COUNT(*)`/`COUNT(col)`/`SUM`/`MIN`/`MAX` aggregate invariance across NULLs, `> 2^53` integers, `-0.0`/`0.0`, booleans, edge-case strings, and secondary indexes.
   - **NoREC (Non-Optimizing Reference Engine Construction):** verifies via `EXPLAIN` that the indexed mirror hits `IndexScan` while the unindexed mirror does not, then compares both tables across 120 randomized `WHERE`/`ORDER BY`/`LIMIT`/`OFFSET` trials plus `GROUP BY`/`HAVING` (with indexed `WHERE` filters), `INNER`/`LEFT`/`RIGHT JOIN` (including filtered join), and `UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT`.
   - **PQS (Pivoted Query Synthesis):** 80 randomized trials synthesizing nested predicates guaranteed `TRUE` on chosen pivot rows and asserting retrieval across both embedded `SqlExecutor` and live PgWire TCP.
   - **Subquery `IN` 3VL, Randomized DML + Secondary-Index + Live PgWire `BEGIN`/`COMMIT`/`ROLLBACK` Equivalence, Aggregates/Windows + Extended-Protocol `$1` Injection Immunity, Targeted Regressions (empty-subquery `NULL IN ()`, `LIKE` escapes, transactional `INSERT` overlay), Targeted Set-Op/Window/Grouping/Subquery Regressions (`INTERSECT ALL`/`EXCEPT ALL` typed bags, `SELECT *` `GROUP BY`, `ORDER BY` aggregates/ambiguity, `UPDATE`/`DELETE`/`HAVING` subqueries, balanced boolean chains, legacy double-quoted identifiers), and Live PgWire Malformed-Query Fuzzing** (41 explicitly invalid corpus statements asserted to return errors on both Simple and Extended protocols plus 222 empty/random token soups verifying zero disconnects and immediate `SELECT 1` recovery).
2. **Live PostgreSQL 16 Differential Oracle (`scripts/pg16_diff_oracle.py`)** — runs in dedicated CI job `PostgreSQL 16 Differential Oracle` (`test-pg16-differential`) against an official `postgres:16` service container (`--locale=C.UTF-8`) and live `omnikv-server` over real `psycopg` v3:
   - Executes 10 differential suites (Issues `#110`/`#111`/`#112`, 3VL/NULLs/`LIKE`/`IN`/subqueries/`> 2^53`/`-0.0`, `ORDER BY` NULLs/`LIMIT`/`OFFSET`, `INNER`/`LEFT`/`RIGHT JOIN` + `LEFT JOIN GROUP BY`, set operations, window functions, multi-type Extended Protocol binary/text parameters + transactions + `DEALLOCATE`, empty-table edge cases, and a seeded 200-query SQLancer randomized differential fuzzer) and uploads `target/pg16-diff-scorecard.json`.

---

## 4. Explicit Scope Boundaries

- **Binary result format (`Bind` result format code `1`)** remains intentionally rejected with `08P01`; clients using text result format (the default in `psql`, `psycopg`, `libpq`, and JDBC) receive full typed OID metadata.
- **Strict DDL type rejection on `INSERT`/`UPDATE`** is unchanged in PR 4 to preserve existing SQL compatibility; in Simple Query (`Q`) mode PgWire safely widens an advertised column OID to `TEXT` (`25`) if an untyped value is present in a typed column, while in Extended Query Protocol (`Describe` + `Execute`) PgWire pins the advertised `Describe` signature and rejects concurrent DDL shape drift with `0A000` or incompatible untyped cells with `22P02` before streaming any `DataRow`.
- **Clustered Raft consensus, ReadIndex/leases (`#158`/`#160`/`#164`), clustered apply-time SSI, and Porcupine multi-process linearizability** remain scoped to PR 5.
