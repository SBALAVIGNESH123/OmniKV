# OmniKV SQL support matrix

OmniKV includes a hand-written SQL parser, a cost-aware physical planner, an
execution layer, and a separate prepared-query engine for key-oriented embedded
workloads. This page is the public contract for what the project currently
supports and what must return clear errors until it is implemented.

Status: beta. The SQL layer is suitable for experiments, demos, and regression
testing. It is not yet a complete PostgreSQL, MySQL, or SQLite replacement.

## Supported SQL statements

| Area | Supported today | Notes |
| --- | --- | --- |
| Table DDL | `CREATE TABLE`, `CREATE TABLE IF NOT EXISTS`, `DROP TABLE`, `DROP TABLE IF EXISTS`, `SHOW TABLES` | Table definitions are stored through the catalog layer. |
| Inserts | `INSERT INTO table (...) VALUES (...)` | Single-row and multi-row `VALUES` are supported by the parser and executor. |
| Reads | `SELECT *`, named columns, qualified columns, `FROM table` | Single-table reads are the most mature path. |
| Predicates | `=`, `!=`, `<>`, `>`, `<`, `>=`, `<=`, `LIKE`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `IN (...)` | Execution tests check typed comparisons, escaped patterns and three-valued logic. Only TRUE passes a filter. |
| Ordering and pagination | `ORDER BY`, `ORDER BY ... DESC`, `LIMIT`, `OFFSET` | Pagination behavior is covered by integration tests. |
| Aggregates | `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `GROUP BY`, `HAVING` | Execution tests check NULL handling, integer sums, typed extrema and HAVING before LIMIT. |
| Joins | `INNER JOIN`, `LEFT JOIN`, `RIGHT JOIN` | Two-table hash joins. Execution tests check qualified columns and unmatched rows with either build side. |
| Set operations | `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT` | Parsed into the SQL AST and covered by SQL feature tests. |
| Window functions | `ROW_NUMBER`, `RANK`, `DENSE_RANK` with `OVER (ORDER BY ...)` | Execution tests check ties, multiple window orderings and the final query ordering. |
| Explain | `EXPLAIN`, `EXPLAIN ANALYZE` | Supports table queries, literal projections and set operations. Only queries may be analyzed. |
| Mutations | `UPDATE ... SET ... WHERE ...`, `DELETE FROM ... WHERE ...` | Common single-table mutation paths are covered by integration tests. |

### Reading an analyzed plan

`EXPLAIN SELECT 1` produces a `Result` plan without evaluating the query.
`EXPLAIN ANALYZE` executes the query once using the transaction snapshot and pending writes.
Operator counts show rows requested by the parent, so a limit can stop a scan early.
Timing includes work in child operators. The final line reports the result count
after HAVING, window evaluation, OFFSET and LIMIT. Set operations report a single
summary for the combined result. Unsupported statement types return `0A000` over PgWire.

## Keyword case

Per the SQL standard, keywords in OmniKV are case-insensitive, and whitespace
between them does not change meaning: `select ... from ... where ...`,
`SELECT ... FROM ... WHERE ...`, and `SeLeCt ... FrOm ... WhErE ...` all parse
identically. Identifiers (table and column names) keep their case as written,
matching PostgreSQL. Transaction statements over the PgWire protocol accept the
full PostgreSQL variant set in any case and spacing combination — `BEGIN`,
`BEGIN WORK`, `BEGIN TRANSACTION`, `START TRANSACTION`; `COMMIT`, `COMMIT
WORK`, `COMMIT TRANSACTION`, `END`, `END WORK`, `END TRANSACTION`; `ROLLBACK`,
`ROLLBACK WORK`, `ROLLBACK TRANSACTION`, `ABORT`, `ABORT WORK`, `ABORT
TRANSACTION` — because DBAPI drivers implicitly send lowercase `begin
transaction` when autocommit is off. The `AND CHAIN` / `AND NO
CHAIN` suffix is part of the termination commands' grammar (COMMIT, END,
ROLLBACK, ABORT): `AND CHAIN` opens a new transaction immediately after the
commit or rollback, and is a hard error (25P01) when no transaction is open,
where the plain forms only warn. It is not valid on `BEGIN` / `START
TRANSACTION`, which reject it as a syntax error (42601) like PostgreSQL.
Client `SET` statements are accepted (and ignored) in any case.

## Prepared query support

The embedded prepared-query engine intentionally supports a smaller,
key-oriented query language than the full SQL parser. It is designed for
low-overhead application calls where stable templates and parameter binding are
more important than full SQL grammar coverage.

Supported prepared forms include:

- `SELECT * WHERE key = $1`
- `SELECT * WHERE key >= $1 AND key <= $2`
- `SELECT COUNT WHERE key >= $1 AND key <= $2`
- `INSERT key value`
- `UPDATE key value`
- `DELETE key`
- positional placeholders such as `$1`
- named placeholders such as `:user_id`

The prepared-query plan cache is explicit. `clear_cache()` invalidates all
cached prepared plans and resets cache statistics. DDL-driven automatic
invalidation is not yet part of the public contract.

### Parameter binding over PgWire

DBAPI drivers and other PostgreSQL clients bind parameters through the
extended query protocol (Parse/Bind/Execute/Sync), which the PgWire server
implements with the same positional `$1`..`$n` placeholders. Bound values are
substituted into the parsed statement AS DATA — never re-parsed as SQL — so
parameter bytes cannot alter statement structure. An explicitly NULL Bind
value binds as `NULL`; a placeholder with no bound value is a `08P01` error
— missing is not NULL (full NULL comparison support is not implemented yet).
Float parameters accept finite values only. PostgreSQL special values
(`NaN`, `Infinity` and `-Infinity`) are unsupported in text and binary Bind.
See [protocol-limits.md](protocol-limits.md) for the full extended-protocol
contract, including named statements, portals, `ParameterDescription`,
`PortalSuspended` row capping, and the skip-until-Sync error rule.

### DML inside explicit transactions

`INSERT`/`UPDATE`/`DELETE` inside a `BEGIN ... COMMIT|ROLLBACK` block are
transactional: staged in the open transaction, visible to the block's own
later statements (read-your-own-writes), invisible to other connections
until `COMMIT`, and fully discarded by `ROLLBACK`. Both wire protocols
share this path. DDL is transactional too — `CREATE`/`DROP TABLE`
inside a block stage with the rows and commit or roll back with the
transaction, exactly like PostgreSQL's transactional DDL.

## Planner contract

The optimizer prefers a compatible primary-key lookup. For other filtered
scans it compares a sequential scan with ready, single-column SQL indexes.
It groups comparisons joined by AND by column. Equivalent indexes on the
same column with the same field type and encoding share one candidate.

The planner budgets 10,048 sampled index range checks per table. When
the retained rows and ranges fit, it measures all eligible ranges on
every retained row. Otherwise it ranks ranges on a repeatable selection
of up to 32 rows each from the prefix and tail, weighting each part by
its population. It reserves enough checks for as many full samples as
will fit. When equally ranked ranges straddle this cutoff, it spends
only the leftover checks on a second comparison of the tied ranges.
They share the same additional rows, up to 32 previously unused draws
from each part. Only this tie can change order. Remaining ties use
index name and ID.

For example, with 12 eligible ranges and a 1,000-row prefix alone,
the first pass costs 384 checks. Nine full samples cost 9,000 checks.
The remaining 664 checks allow a further 32 rows per tied range if
all 12 tie. A rare value can still escape both passes. The budget
covers range evaluations per sampling attempt. Catalog reads, bound
construction, the full filter, table counting and a possible retry
are separate work.

When even one initial draw per part exceeds the first-pass allocation,
the planner skips range sampling. Unsampled bounds use column statistics
or default selectivity. Ties favor a sequential scan, then the first
index by name and ID. An empty table has zero estimated scan rows and
zero sequential scan cost.

The executor can fall back to a sequential scan when a transaction has
staged writes or an index is unavailable at the read snapshot. Check the
scan line in `EXPLAIN ANALYZE` for the path actually used.

Each scan reports `rows examined` alongside `actual rows`. The first
counts visible rows decoded before the scan filter. The second counts
rows the scan returned to its parent. A sequential scan stops counting
when its parent stops asking for rows. An index scan counts all decoded
candidates, even under LIMIT. A primary-key lookup counts zero or one.
Staged replacements count once and staged deletes do not count. These
figures exclude planning, invisible versions, missing keys and physical
I/O. Non-scan nodes and plain EXPLAIN omit this counter.

A direct primary-key lookup estimates one row on a nonempty table.
If the key needs a compatibility scan, the planner estimates the filter
like any other scan. This includes integer keys, where different stored
representations can compare equal.

For a secondary index, the scan cost includes a seek, walking the matching
index entries, fetching candidate rows and checking the filter. Index bounds
are inclusive, so even a strict comparison such as `qty > 4` can fetch rows
with `qty = 4` and discard them. The row estimate used to size a join counts
only the expected output. A filtered sequential scan costs 1.1 units per
table row. An index scan costs 1 unit plus 1.35 per candidate. For example,
on a 100-row table a range covering 99 rows costs more than a sequential
scan, even if another condition leaves one result.

For a simple streaming SELECT with LIMIT, the planner prices a sequential
scan by the expected rows visited to produce LIMIT plus OFFSET matches.
When the planner samples the filter, it counts rows in key order up to
the requested match in the initial sample. If the prefix has too few
matches, it charges for the entire prefix and estimates how much of
the remaining table to read. Only this remaining estimate assumes evenly
distributed matches. Without a sampled filter, that assumption applies
to the whole table. Index scans fetch all candidates up front. Sorts,
joins, groups, aggregates, HAVING and windows receive no discount.
The costs are relative weights.

For an unobserved suffix with N rows and M estimated matches, the
planner prices the Kth match at position `ceil(K * (N + 1) / (M + 1))`.
It charges the entire suffix if K exceeds M. An observed stopping
position in the ordered prefix takes precedence over this estimate.

A direct scan under `LIMIT 0` returns no rows without opening an execution
cursor or fetching a primary key, even with OFFSET. EXPLAIN ANALYZE
omits the skipped scan. Planning still validates the query and reads
statistics, so heap errors and malformed rows in the required statistics
sample can still surface.

To compare forced paths on local data, run

```sh
cargo test --locked --release -p omnikv-engine --test sql_maturity_matrix compare_scan_costs -- --ignored --nocapture
```

The diagnostic checks result IDs and rows examined on 48 combinations
of match position, row width, LIMIT and OFFSET. The fixtures use
equal-width primary keys and a single matching index value, so both
paths visit matching IDs in the same order. SQL without ORDER BY does
not guarantee that order in general.

Times are medians of seven runs in microseconds. The cold and warm
columns time EXPLAIN with a fresh or reused executor, including
statistics collection. Storage and OS caches can stay warm in both
cases. The scan columns time each forced path through the last
requested match, including skipped matches. They exclude planning
and final projection. The first match and sequential stopping position
are one-based. There is no timing threshold.

### Filtered row estimates

The planner estimates each scan at the statement's read sequence. For
simple comparisons, NULL checks, short IN lists and boolean combinations,
it evaluates the whole scan predicate on the same rows. This accounts for
correlation between columns, such as a region and its postal codes. The
estimated sizes help choose which input to build a hash table from.

The statistics scan keeps an initial sample until it reaches 1,000 rows
or 256 KiB of keys and values. The last row can cross the byte threshold.
When the scan continues to count the table, it also samples up to 256
later rows with a separate 64 KiB limit on retained encoded values.
The widest row seen after the initial sample determines how many slots
fit. All rows in that part compete for the same slots by random priority,
regardless of their own size. A single wide row can reduce the sample.
The planner adds the observed matches in the first part to an estimate
for the remaining rows. A fixed seed makes repeated plans reproducible
for the same input order on the same build.

A conjunction of simple comparisons can use up to 128 terms if the
retained sample fits a separate budget of 40,192 comparison checks.
Other supported expressions use a 32-node limit.

If fewer than 32 later rows fit and some were omitted, the planner
falls back to heuristics. It does the same for complex filters, LIKE
and an optional sample that cannot be decoded. The fallback uses
distinct counts for equality and NULL fractions from the initial
sample, which can reflect key ordering. It estimates a single range
comparison at 33% of non-NULL rows, so rare ranges can be overestimated.

### Reusing samples

A reused embedded `SqlExecutor` keeps samples for up to two tables
during autocommit reads. It evicts the oldest entry first. Each sample
holds up to 384 KiB of keys and values, plus the last key (up to
256 bytes), metadata and allocation overhead. Cycling through three
tables can evict each sample before reuse.

The 256 KiB prefix threshold determines where sampling stops. If the
last row crosses it, the cache can use unused space from the 64 KiB
tail key budget. Prefix values alone must still fit in 256 KiB, and
the prefix together with the sampled tail keys must fit in 320 KiB.
The separate 64 KiB allowance for tail values stays fixed. A refresh
that would move the prefix boundary triggers a recount.

When planning needs only a row count and average width, the planner
checks that each prefix row is a JSON object with string or null values.
It can reuse that check while the prefix is unchanged. Predicates and
histograms still use the row decoder. A later filtered query can use the
tail sample even when the first query had no filter.

Reuse requires the same table identity, storage roots and history revision.
To advance a sample taken at the head, the planner inspects up to 1,024
versions for the table in the active memtable, including older versions.
It takes the newest change for each key between the two snapshots, up to
32 keys and 16 KiB of key bytes. Before loading values, the planner
checks a separate 256 KiB budget for the whole set of changes. It counts
the larger of the stored and decoded sizes for each value. For compressed
rows this requires reading the four-byte LZ4 size header. Tombstones cost
no value bytes. This budget limits the extra work of a refresh. A full
scan can still read more.

Within these limits, unrelated writes leave the sample intact if the
storage roots stay the same.
A replica backfill or sequence rewind disables cross-sequence reuse until
the database is reopened. Same-sequence hits remain possible.

When the whole table fits in the prefix, the planner can apply inserts,
updates and deletes in key order. With a sampled tail, it can replace
prefix values if the boundary stays fixed, extend the sample for keys
above the previous maximum, and update existing tail rows when both the
old and new widths allow all 256 slots. An interior insert or delete can
shift every later sampling position, so the planner recounts instead.
Exceeding a budget, encountering a changed key with an expiry or losing
the key metadata needed to refresh also triggers a full scan.

After evaluating a reused or refreshed sample, the planner tries to
acquire the storage write mutex without waiting to verify the roots
and history revision. If the lock is busy or validation fails, it
discards the estimate. On a full scan, the planner discards a fresh
estimate only if the roots or history changed or a backfill is in progress.

The planner retries at most once and never caches the retry. It starts
the reread only on an even history revision. After evaluation it checks
the roots and revision again under the same nonblocking lock. If a
backfill is already in progress or the final check fails, the planner
uses its default row estimate without sampled counts or histograms.
Errors from the reread or its evaluation still propagate. Neither
scanning nor evaluation holds the write mutex.

The planner checks each new predicate against the retained values. It
does not cache result rows or a selected access path. A miss still needs
a full counting pass for unrestricted queries. Reuse and refresh skip
that pass and can miss new I/O faults on unread rows. Explicit snapshots,
transactions and PgWire work budgets bypass the cache. A scan that sees
an expiring value or exceeds the cache limits cannot populate it.

Storage read failures, malformed rows in the initial sample and malformed
rows reached during execution still return errors.

To compare planning after writes, run the following from the workspace
root. The test flushes each seeded table, then compares the same
`EXPLAIN` on a reused executor and a fresh one after each write. It
checks that the plans match and prints median times in microseconds.
Both executors share the database and may benefit from warm storage
caches. The timings exclude the write and query execution.

```sh
cargo test --release -p omnikv-engine --test sql_maturity_matrix compare_statistics_refresh -- --ignored --nocapture
```

To compare the first plan with repeated plans, run

```sh
cargo test --release -p omnikv-engine --lib compare_cold_scan_planning -- --ignored --nocapture --test-threads=1
```

The test alternates filtered and unfiltered plans on fresh executors.
For each query it reports median nanoseconds over 21 trials with an
empty sample cache (`cold_ns`), after the same query (`warm_ns`) and
after the other query (`switched_ns`). Storage caches can stay warm.
The test checks the plans against a fresh executor. `cache_bytes`
estimates retained space after the first plan from struct sizes and
collection capacities in the test build. `key_bytes` counts key buffers
and the prefix key vector within that total. These estimates exclude
allocator overhead, temporary allocations and shared database memory.

PgWire limits statistics reads to at most 128 rows and can stop earlier
for a small LIMIT or the byte threshold. If that budget stops the scan,
the planner uses the default table size of 1,000 and heuristic selectivity.
It does not extrapolate from the first keys. Estimates have a one-row floor.
They can miss rare values and exclude staged writes. Execution still
checks the predicate on the transaction's visible rows.

Compare estimated and actual scan rows without LIMIT when testing accuracy.
The join output and number of groups still use separate heuristics.

## Unsupported or limited SQL

Unsupported syntax must return a clear parser or optimizer error instead of
silently producing an ambiguous plan.

| Feature | Current behavior |
| --- | --- |
| `ALTER TABLE` | Unsupported; parser returns an `Unsupported: ALTER` error. |
| SQL `CREATE INDEX` / `DROP INDEX` | Use the secondary-index manager API; SQL DDL is not exposed yet. |
| Transactions through SQL text | Over the PgWire protocol, `BEGIN`/`COMMIT`/`ROLLBACK` (with the full PostgreSQL variant set above) are handled by the connection dispatcher. The embedded SQL parser API itself does not expose transaction grammar — use the transaction manager API directly. |
| Foreign keys and constraints beyond primary-key column metadata | Not part of the current SQL contract. |
| Recursive CTEs, common table expressions, triggers, stored procedures | Not implemented. |
| Full PostgreSQL dialect compatibility | Not a current goal. OmniKV exposes a focused embedded-database SQL subset. |

## Regression policy

The SQL contract is guarded by:

- parser golden-output tests for common `SELECT`, `INSERT`, `UPDATE`, and
  `DELETE` statements
- planner tests for primary-key lookup, secondary-index scan, range/index
  choice, and sequential-scan fallback
- prepared plan-cache invalidation tests
- SQL integration tests for pagination, aggregation, joins, window functions,
  mutations, and set operations

The [SQL maturity tests](../crates/omnikv-engine/tests/sql_maturity_matrix.rs)
compare plans and results across skewed data, snapshots and access paths.
The [SQL oracle](../crates/omnikv-engine/tests/sqlancer_oracle.rs) checks
generated predicates and indexed queries against independent expectations.

Every new SQL feature should update this matrix and add either an execution
test or an explicit parser/planner regression test.
