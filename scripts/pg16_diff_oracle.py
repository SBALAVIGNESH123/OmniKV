#!/usr/bin/env python3
"""Live PostgreSQL 16 vs OmniKV PgWire Differential Oracle + SQLancer Fuzzer.

Connects with real `psycopg` v3 to BOTH a live PostgreSQL server (postgres:16 in CI)
and a live `omnikv-server` PgWire port, executing identical SQL workloads (both Simple
Query and Extended Query Protocol with bound parameters) and asserting exact semantic
equivalence on column names, NULLs, typed cell values, transaction visibility, and
error-recovery session liveness.
"""

from __future__ import annotations

import argparse
import decimal
import json
import math
import os
import random
import secrets
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

try:
    import psycopg
    from psycopg.pq import TransactionStatus
except ImportError:  # pragma: no cover - allows standalone comparator unit tests without psycopg
    psycopg = None  # type: ignore[assignment]
    TransactionStatus = None  # type: ignore[assignment]


# ---------------------------------------------------------------------------
# Normalization & Comparison
# ---------------------------------------------------------------------------


def normalize_cell(val: Any) -> Any:
    """Normalize PostgreSQL and OmniKV cell values while preserving SQL types.

    - None stays None (never confused with "NULL" or "").
    - bool stays bool (checked before int since bool subclasses int in Python).
    - int stays ("int", int) with exact arbitrary precision (> 2^53 safe).
    - Decimal stays ("dec", Decimal) with exact precision (safe on NaN/Inf).
    - float stays ("float", float) (with -0.0 canonicalized to 0.0).
    - str stays ("str", str) verbatim.
    """
    if val is None:
        return None
    if isinstance(val, bool):
        return ("bool", val)
    if isinstance(val, int):
        return ("int", val)
    if isinstance(val, decimal.Decimal):
        if val.is_nan():
            return ("nan", "NaN")
        if not val.is_finite():
            return ("inf", -1 if val.is_signed() else 1)
        # Keep the exact Decimal (including its scale): PostgreSQL's NUMERIC
        # text keeps trailing zeros (AVG -> 2.0000000000000000), and a client
        # printing the value sees them, so the oracle must compare them too.
        return ("dec", val)
    if isinstance(val, float):
        if math.isnan(val):
            return ("nan", "NaN")
        if math.isinf(val):
            return ("inf", -1 if val < 0 else 1)
        if val == 0.0:
            return ("float", 0.0)
        return ("float", val)
    return ("str", str(val))


def col_names_match(
    pg_cols: list[str],
    om_cols: list[str],
    *,
    allow_agg_label_arg: bool = False,
) -> bool:
    if len(pg_cols) != len(om_cols):
        return False
    for pg_c, om_c in zip(pg_cols, om_cols):
        if pg_c == om_c:
            continue
        if (
            allow_agg_label_arg
            and pg_c in ("count", "sum", "avg", "min", "max")
            and om_c.startswith(f"{pg_c}(")
            and om_c.endswith(")")
        ):
            continue
        return False
    return True


def check_oids_match(
    pg_oids: list[int],
    omni_oids: list[int],
    *,
    int_widened_cols: set[int] | None = None,
) -> bool:
    """Compare PostgreSQL and OmniKV wire type OIDs (`d.type_code`).

    Requires exact `pg_oid == omni_oid` on every output column by default.
    Only columns explicitly listed in `int_widened_cols` may use OmniKV's
    documented `i128` table-integer widening (PG INT2/INT4/INT8 = 21/23/20 ->
    OmniKV NUMERIC = 1700), and every listed column must actually be a
    widened integer column (rejecting out-of-range or unnecessary exemptions).
    """
    if len(pg_oids) != len(omni_oids):
        return False
    widened = int_widened_cols or set()
    if any(idx < 0 or idx >= len(pg_oids) for idx in widened):
        return False
    for idx, (pg_oid, omni_oid) in enumerate(zip(pg_oids, omni_oids)):
        if idx in widened:
            if not (pg_oid in (21, 23, 20) and omni_oid == 1700):
                return False
        elif pg_oid != omni_oid:
            return False
    return True


def cells_equal(pg_cell: Any, omni_cell: Any, *, allow_float_tol: bool = False) -> bool:
    a = normalize_cell(pg_cell)
    b = normalize_cell(omni_cell)
    if a is None or b is None:
        return a is None and b is None
    ta, va = a
    tb, vb = b
    if ta == tb:
        if ta == "float":
            if allow_float_tol:
                return math.isclose(va, vb, rel_tol=1e-9, abs_tol=1e-9)
            return va == vb
        if ta == "dec":
            # Same value AND same display scale: Decimal('2') == Decimal('2.0000')
            # in Python, but the NUMERIC wire text differs.
            return va == vb and va.as_tuple().exponent == vb.as_tuple().exponent
        return va == vb
    # Exact int <-> Decimal equality (PG INT8/BIGINT vs OmniKV i128-safe NUMERIC OID 1700).
    if {ta, tb} == {"int", "dec"}:
        iv = va if ta == "int" else vb
        dv = vb if ta == "int" else va
        return decimal.Decimal(iv) == dv
    # Tolerant Decimal <-> float equality ONLY for explicitly marked approximate
    # columns (`approx_cols`), never for non-approximate columns.
    if allow_float_tol and {ta, tb} == {"dec", "float"}:
        dv = va if ta == "dec" else vb
        fv = vb if ta == "dec" else va
        try:
            f_dv = float(dv)
        except OverflowError:
            return False
        if not math.isfinite(f_dv):
            return False
        return math.isclose(f_dv, fv, rel_tol=1e-9, abs_tol=1e-9)
    # Never equate int with float (would mask INTEGER advertised as FLOAT8 or >2^53 rounding).
    return False


def rows_equal(
    pg_rows: list[tuple[Any, ...]],
    omni_rows: list[tuple[Any, ...]],
    *,
    approx_cols: set[int] | None = None,
    num_cols: int | None = None,
) -> bool:
    if len(pg_rows) != len(omni_rows):
        return False
    approx = approx_cols or set()
    if any(idx < 0 for idx in approx):
        return False
    if num_cols is not None and any(idx >= num_cols for idx in approx):
        return False
    for r_pg, r_om in zip(pg_rows, omni_rows):
        if len(r_pg) != len(r_om):
            return False
        if any(idx >= len(r_pg) for idx in approx):
            return False
        if not all(
            cells_equal(c1, c2, allow_float_tol=(idx in approx))
            for idx, (c1, c2) in enumerate(zip(r_pg, r_om))
        ):
            return False
    return True


def sort_rows_canonical(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    def key_fn(row: tuple[Any, ...]) -> tuple[Any, ...]:
        parts = []
        for c in row:
            n = normalize_cell(c)
            if n is None:
                parts.append((0, 0))
            elif n[0] == "inf" and n[1] < 0:
                parts.append((1, 0))
            elif n[0] in ("int", "dec", "float"):
                parts.append((2, decimal.Decimal(n[1])))
            elif n[0] == "inf" and n[1] > 0:
                parts.append((3, 0))
            elif n[0] == "nan":
                parts.append((4, 0))
            elif n[0] == "bool":
                parts.append((5, 1 if n[1] else 0))
            else:
                parts.append((6, str(n[1])))
        return tuple(parts)

    return sorted(rows, key=key_fn)


# ---------------------------------------------------------------------------
# Dual-Engine Harness
# ---------------------------------------------------------------------------


@dataclass
class SuiteStats:
    name: str
    queries: int = 0
    passed: int = 0
    failures: list[dict[str, Any]] = field(default_factory=list)


class RecordedOracleFailure(RuntimeError):
    """Raised when an error has already been recorded on the active SuiteStats."""


class DiffOracle:
    def __init__(self, pg_dsn: str, omni_dsn: str) -> None:
        if psycopg is None:
            raise RuntimeError("psycopg v3 is required to connect to live servers")
        self.pg_dsn = pg_dsn
        self.omni_dsn = omni_dsn
        self.pg = psycopg.connect(pg_dsn, autocommit=True)
        try:
            self.omni = psycopg.connect(omni_dsn, autocommit=True)
        except Exception:
            try:
                self.pg.close()
            except Exception:
                pass
            raise
        self.suites: list[SuiteStats] = []
        self.current: SuiteStats | None = None
        self._pg_ephemeral_schema: str | None = None

    def ensure_disposable_targets(self, *, allow_destructive: bool) -> None:
        """Fail closed on non-empty databases unless --allow-destructive is set, and
        always isolate PostgreSQL tables inside a freshly created ephemeral schema."""
        if not allow_destructive:
            pg_dbname = (self.pg.info.dbname or "").lower()
            if pg_dbname in ("", "postgres", "template0", "template1"):
                raise RuntimeError(
                    f"Refusing destructive DDL against system/default PostgreSQL database "
                    f"{self.pg.info.dbname!r}: use a dedicated empty database or pass "
                    "--allow-destructive."
                )
            with self.pg.cursor() as cur:
                cur.execute(
                    "SELECT n.nspname, c.relname "
                    "FROM pg_catalog.pg_class c "
                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') "
                    "  AND n.nspname NOT LIKE 'pg_toast%' "
                    "  AND n.nspname NOT LIKE 'pg_temp%' "
                    "  AND c.relkind IN ('r', 'p', 'v', 'm', 'f') "
                    "ORDER BY n.nspname, c.relname"
                )
                pg_existing = [f"{schema}.{tbl}" for schema, tbl in cur.fetchall()]
            if pg_existing:
                raise RuntimeError(
                    f"Refusing destructive DDL: PostgreSQL database {self.pg.info.dbname!r} "
                    f"is not empty (existing relations: {pg_existing!r}); use an empty "
                    "dedicated database or pass --allow-destructive."
                )
            with self.omni.cursor() as cur:
                cur.execute("SHOW TABLES")
                omni_existing = [r[0] for r in cur.fetchall()]
            if omni_existing:
                raise RuntimeError(
                    f"Refusing destructive DDL: OmniKV instance is not empty "
                    f"(existing tables: {omni_existing!r}); use an empty disposable "
                    "instance or pass --allow-destructive."
                )

        # Always create a fresh, uniquely named schema on PostgreSQL and restrict
        # search_path solely to it (no `public` fallback) so DROP TABLE IF EXISTS
        # can never touch pre-existing PostgreSQL tables even with --allow-destructive.
        schema_name = f"omnikv_pg16_diff_{int(time.time() * 1000)}_{os.getpid()}_{secrets.token_hex(4)}"
        with self.pg.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
            self._pg_ephemeral_schema = schema_name
            cur.execute(f'SET search_path TO "{schema_name}"')
            cur.execute("SELECT current_schema()")
            active_row = cur.fetchone()
            active = active_row[0] if active_row else None
            if active != schema_name:
                raise RuntimeError(
                    f"Failed to isolate PostgreSQL search_path to {schema_name!r} "
                    f"(current_schema() returned {active!r})."
                )

    def close(self) -> None:
        if self._pg_ephemeral_schema is not None:
            schema = self._pg_ephemeral_schema
            self._pg_ephemeral_schema = None
            try:
                if self.pg.info.transaction_status != TransactionStatus.IDLE:
                    self.pg.rollback()
                self.pg.autocommit = True
                with self.pg.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            except Exception:
                pass
        for conn in (self.pg, self.omni):
            try:
                conn.close()
            except Exception:
                pass

    def begin_suite(self, name: str) -> SuiteStats:
        st = SuiteStats(name=name)
        self.suites.append(st)
        self.current = st
        return st

    def _record_pass(self) -> None:
        assert self.current is not None
        self.current.queries += 1
        self.current.passed += 1

    def _record_fail(self, sql: str, reason: str, pg_val: Any = None, omni_val: Any = None) -> None:
        assert self.current is not None
        self.current.queries += 1
        self.current.failures.append(
            {
                "suite": self.current.name,
                "sql": sql,
                "reason": reason,
                "pg": repr(pg_val),
                "omnikv": repr(omni_val),
            }
        )
        print(
            f"  [FAIL] [{self.current.name}] {sql}\n"
            f"         reason: {reason}\n"
            f"         pg16  : {pg_val!r}\n"
            f"         omnikv: {omni_val!r}",
            flush=True,
        )

    def exec_both(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        """Execute DDL/DML statement on both engines and assert both succeed."""
        pg_err = None
        om_err = None
        try:
            with self.pg.cursor() as cur:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params)
        except Exception as exc:
            pg_err = exc
        try:
            with self.omni.cursor() as cur:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params)
        except Exception as exc:
            om_err = exc
        if pg_err is not None or om_err is not None:
            self._record_fail(sql, "DDL/DML execution failed", pg_err, om_err)
            raise RecordedOracleFailure(
                f"DDL/DML failed on `{sql}`: pg={pg_err!r}, omni={om_err!r}"
            )
        self._record_pass()

    def check_query(
        self,
        sql: str,
        *,
        params: tuple[Any, ...] | None = None,
        ordered: bool = True,
        check_col_names: bool = True,
        allow_agg_label_arg: bool = False,
        approx_cols: set[int] | None = None,
        int_widened_cols: set[int] | None = None,
    ) -> None:
        """Run query on both servers and assert identical wire names, OIDs, and rows."""
        pg_cols: list[str] = []
        om_cols: list[str] = []
        pg_oids: list[int] = []
        om_oids: list[int] = []
        try:
            with self.pg.cursor() as cur:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params)
                pg_cols = [d.name for d in (cur.description or [])]
                pg_oids = [d.type_code for d in (cur.description or [])]
                pg_rows = cur.fetchall()
        except Exception as exc:
            self._record_fail(sql, f"PostgreSQL unexpectedly errored: {exc}", exc, None)
            return

        try:
            with self.omni.cursor() as cur:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params)
                om_cols = [d.name for d in (cur.description or [])]
                om_oids = [d.type_code for d in (cur.description or [])]
                om_rows = cur.fetchall()
        except Exception as exc:
            self._record_fail(sql, f"OmniKV unexpectedly errored: {exc}", pg_rows, exc)
            return

        if check_col_names and not col_names_match(
            pg_cols, om_cols, allow_agg_label_arg=allow_agg_label_arg
        ):
            self._record_fail(sql, "column name mismatch", pg_cols, om_cols)
            return

        if not check_oids_match(pg_oids, om_oids, int_widened_cols=int_widened_cols):
            self._record_fail(
                sql if params is None else f"{sql}  [params={params!r}]",
                "wire type OID mismatch",
                pg_oids,
                om_oids,
            )
            return

        cmp_pg = pg_rows if ordered else sort_rows_canonical(pg_rows)
        cmp_om = om_rows if ordered else sort_rows_canonical(om_rows)
        if not rows_equal(cmp_pg, cmp_om, approx_cols=approx_cols, num_cols=len(pg_cols)):
            self._record_fail(
                sql if params is None else f"{sql}  [params={params!r}]",
                "result row mismatch",
                cmp_pg,
                cmp_om,
            )
            return
        self._record_pass()

    def check_both_error_and_recover(self, bad_sql: str, *, check_sqlstate: bool = True) -> None:
        """Assert both servers reject `bad_sql` with matching SQLSTATE AND recover cleanly."""
        pg_err: psycopg.DatabaseError | None = None
        om_err: psycopg.DatabaseError | None = None
        try:
            with self.pg.cursor() as cur:
                cur.execute(bad_sql)
        except psycopg.DatabaseError as exc:
            pg_err = exc
        try:
            with self.omni.cursor() as cur:
                cur.execute(bad_sql)
        except psycopg.DatabaseError as exc:
            om_err = exc

        if pg_err is None or om_err is None:
            self._record_fail(
                bad_sql,
                "expected SQL DatabaseError on both engines",
                f"sqlstate={getattr(pg_err, 'sqlstate', None)}",
                f"sqlstate={getattr(om_err, 'sqlstate', None)}",
            )
            return

        if check_sqlstate and pg_err.sqlstate != om_err.sqlstate:
            self._record_fail(
                bad_sql,
                "SQLSTATE mismatch",
                f"{pg_err.sqlstate}: {pg_err}",
                f"{om_err.sqlstate}: {om_err}",
            )
            return

        if (
            self.pg.info.transaction_status != TransactionStatus.IDLE
            or self.omni.info.transaction_status != TransactionStatus.IDLE
        ):
            self._record_fail(
                bad_sql,
                "connection did not return to IDLE after autocommit error",
                self.pg.info.transaction_status,
                self.omni.info.transaction_status,
            )
            return

        # Verify the exact same connections remain usable immediately after error.
        try:
            with self.pg.cursor() as cur:
                cur.execute("SELECT 1")
                pg_probe = cur.fetchall()
            with self.omni.cursor() as cur:
                cur.execute("SELECT 1")
                om_probe = cur.fetchall()
            if not rows_equal(pg_probe, om_probe) or not rows_equal(om_probe, [(1,)]):
                self._record_fail(bad_sql, "post-error SELECT 1 mismatch", pg_probe, om_probe)
                return
        except Exception as exc:
            self._record_fail(bad_sql, f"session failed to recover after error: {exc}", "[(1,)]", exc)
            return

        self._record_pass()


# ---------------------------------------------------------------------------
# Differential Test Suites (1 - 10)
# ---------------------------------------------------------------------------


def escape_sql(s: str) -> str:
    return s.replace("'", "''")


def run_suite_1_issue_110_literal_select(oracle: DiffOracle) -> None:
    oracle.begin_suite("1_issue_110_literal_select")
    oracle.check_query("SELECT 1")
    oracle.check_query("SELECT 'hello'")
    oracle.check_query("SELECT NULL")
    oracle.check_query("SELECT 1 AS health", check_col_names=True)
    oracle.check_query("SELECT 1 AS a, 'ok' AS b, NULL AS c", check_col_names=True)
    oracle.check_query("SELECT true AS flag_t, false AS flag_f", check_col_names=True)
    oracle.check_query("SELECT -42 AS neg, 3.5 AS frac", check_col_names=True)
    oracle.check_query(
        "SELECT 2147483647 AS max_i32, -2147483648 AS min_i32, "
        "2147483648 AS min_i64_hi, -2147483649 AS min_i64_lo",
        check_col_names=True,
    )
    oracle.check_query("SELECT 9007199254740993 AS big_i64", check_col_names=True)
    oracle.check_query(
        "SELECT 9223372036854775809 AS big_pos, -9223372036854775809 AS big_neg, "
        "'9223372036854775809' AS big_txt",
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT 12345678901234567890123456789012345678901234567890 AS huge_50d, "
        "1.2345678901234567890123456789 AS exact_dec, 1e-5 AS sci_small, "
        ".5 AS lead_dot, 5. AS trail_dot, +3.50 AS plus_scale",
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT 1 AS n UNION ALL SELECT 2147483648 AS n",
        ordered=False,
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT 1 AS n UNION ALL SELECT 9223372036854775809 AS n",
        ordered=False,
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT NULL AS n UNION ALL SELECT 9223372036854775809 AS n",
        ordered=False,
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT %s AS echoed",
        params=("hello_param",),
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT %s AS echoed_null",
        params=(None,),
        check_col_names=True,
    )
    # Typed Parse parameter OID propagation into SELECT $1 RowDescription & Execute.
    for val, alias in [
        (42, "p_i16"),
        (2147483648, "p_i64"),
        (True, "p_bool"),
        (1.5, "p_f64"),
        (decimal.Decimal("123.45"), "p_num"),
    ]:
        oracle.check_query(
            f"SELECT %s AS {alias}",
            params=(val,),
        )
    oracle.check_query(
        "SELECT TRUE UNION SELECT %s",
        params=(None,),
        ordered=False,
    )
    oracle.check_query(
        "SELECT TRUE UNION SELECT %s",
        params=(False,),
        ordered=False,
    )


def run_suite_2_issue_111_aggregates(oracle: DiffOracle) -> None:
    oracle.begin_suite("2_issue_111_aggregates_group_by")
    oracle.exec_both("DROP TABLE IF EXISTS diff_users")
    oracle.exec_both(
        "CREATE TABLE diff_users ("
        "id INTEGER PRIMARY KEY, name TEXT, dept TEXT, score INTEGER, rating DOUBLE PRECISION"
        ")"
    )
    rows = [
        "(1, 'Alice', 'eng', 100, 4.5)",
        "(2, 'Bob', 'eng', 80, 3.5)",
        "(3, 'Cara', 'sales', 90, 4.0)",
        "(4, 'Dan', 'sales', NULL, NULL)",
        "(5, 'Eve', 'empty_scores', NULL, NULL)",
        "(6, 'Frank', 'empty_scores', NULL, NULL)",
    ]
    for r in rows:
        oracle.exec_both(f"INSERT INTO diff_users (id, name, dept, score, rating) VALUES {r}")

    oracle.check_query(
        "SELECT COUNT(*) FROM diff_users",
        allow_agg_label_arg=True,
    )
    oracle.check_query(
        "SELECT COUNT(*), AVG(score) FROM diff_users",
        allow_agg_label_arg=True,
    )
    oracle.check_query(
        "SELECT AVG(score) AS avg_i, AVG(rating) AS avg_f FROM diff_users",
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT COUNT(*) AS cnt, COUNT(score) AS scored, SUM(score) AS total, "
        "MIN(score) AS lo, MAX(score) AS hi, AVG(score) AS avg_s FROM diff_users",
        check_col_names=True,
        int_widened_cols={2, 3, 4},
    )
    oracle.check_query(
        "SELECT COUNT(*), COUNT(score), SUM(score), MIN(score), MAX(score), AVG(score) "
        "FROM diff_users WHERE dept = 'empty_scores'",
        allow_agg_label_arg=True,
        int_widened_cols={2, 3, 4},
    )
    oracle.check_query(
        "SELECT COUNT(*), COUNT(score), SUM(score), MIN(score), MAX(score), AVG(score) "
        "FROM diff_users WHERE id < 0",
        allow_agg_label_arg=True,
        int_widened_cols={2, 3, 4},
    )
    oracle.check_query(
        "SELECT dept, COUNT(*) AS cnt, SUM(score) AS total, AVG(score) AS mean "
        "FROM diff_users GROUP BY dept ORDER BY dept ASC",
        check_col_names=True,
        int_widened_cols={2},
    )
    oracle.check_query(
        "SELECT dept AS d, COUNT(*) AS c FROM diff_users "
        "GROUP BY dept HAVING COUNT(*) >= 2 ORDER BY c DESC, d ASC",
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT DIFF_USERS.dept, MIN(DIFF_USERS.score) AS m FROM DIFF_USERS "
        "WHERE score IS NOT NULL GROUP BY DIFF_USERS.dept ORDER BY m ASC, DIFF_USERS.dept ASC",
        check_col_names=True,
        int_widened_cols={1},
    )
    oracle.check_query(
        "SELECT dept FROM diff_users GROUP BY dept HAVING dept IN (SELECT 'eng') ORDER BY dept ASC",
    )
    oracle.check_query(
        "SELECT dept FROM diff_users GROUP BY dept ORDER BY COUNT(*) DESC, dept ASC",
    )
    oracle.exec_both("DELETE FROM diff_users WHERE id = 2")
    oracle.check_query(
        "SELECT COUNT(*), SUM(score) FROM diff_users",
        allow_agg_label_arg=True,
        int_widened_cols={1},
    )

    # Exact AVG(BIGINT) precision above 2^53 (cannot fit IEEE-754 double) AND
    # PostgreSQL select_div_scale repeating integer averages (16-20 fractional digits):
    # must match PostgreSQL OID 1700 (NUMERIC) and exact Decimal equality (no approx_cols).
    oracle.exec_both("DROP TABLE IF EXISTS diff_avg_prec")
    oracle.exec_both("CREATE TABLE diff_avg_prec (id INTEGER PRIMARY KEY, bi BIGINT, fl DOUBLE PRECISION)")
    oracle.exec_both(
        "INSERT INTO diff_avg_prec (id, bi, fl) VALUES "
        "(1, 9007199254740993, 1.5), (2, 9007199254740994, 2.5)"
    )
    oracle.check_query(
        "SELECT AVG(bi) AS avg_bi, AVG(fl) AS avg_fl FROM diff_avg_prec",
        check_col_names=True,
    )
    oracle.check_query(
        "SELECT AVG(bi) AS avg_bi, AVG(fl) AS avg_fl FROM diff_avg_prec WHERE id < 0",
        check_col_names=True,
    )
    oracle.exec_both(
        "INSERT INTO diff_avg_prec (id, bi, fl) VALUES (3, 2, 2.0), (4, 2, 2.0)"
    )
    oracle.check_query(
        "SELECT AVG(fl) AS avg_whole_fl FROM diff_avg_prec WHERE id >= 3",
        check_col_names=True,
    )
    oracle.exec_both("DROP TABLE IF EXISTS diff_avg_div")
    oracle.exec_both("CREATE TABLE diff_avg_div (id INTEGER PRIMARY KEY, grp INTEGER, v BIGINT)")
    oracle.exec_both(
        "INSERT INTO diff_avg_div (id, grp, v) VALUES "
        "(1, 1, 1), (2, 1, 0), (3, 1, 0), "
        "(4, 2, -1), (5, 2, 0), (6, 2, 0), "
        "(7, 3, 2), (8, 3, 0), (9, 3, 0), (10, 3, 0), (11, 3, 0), (12, 3, 0), (13, 3, 0), "
        "(14, 4, 1), (15, 4, 2), (16, 4, 2), "
        "(17, 5, 100000), (18, 5, 0), (19, 5, 0), "
        "(20, 6, 1), (21, 6, 0), (22, 6, 0), (23, 6, 0), "
        "(24, 7, -1), (25, 7, 1), "
        "(26, 8, 2), (27, 8, 2), (28, 8, 2)"
    )
    oracle.check_query(
        "SELECT grp, AVG(v) AS mean FROM diff_avg_div GROUP BY grp ORDER BY grp ASC",
        int_widened_cols={0},
    )
    for grp_id in (1, 2, 3, 4, 5, 6, 7, 8):
        oracle.check_query(
            f"SELECT AVG(v) AS mean FROM diff_avg_div WHERE grp = {grp_id}",
        )


def run_suite_3_issue_112_error_recovery(oracle: DiffOracle) -> None:
    oracle.begin_suite("3_issue_112_error_recovery")
    for bad_sql in [
        "SELECT FROM WHERE",
        "SELECT * FROM table_that_does_not_exist",
        "SELECT nonexistent_col FROM diff_users",
        "SELECT dept, COUNT(*) FROM diff_users",
        "SELECT id FROM diff_users ORDER BY COUNT(*)",
        "SELECT dept, COUNT(*), RANK() OVER (ORDER BY score) FROM diff_users GROUP BY dept",
        "SELECT id, score AS id FROM diff_users ORDER BY id",
        "SELECT *, score AS id FROM diff_users ORDER BY id",
        "SELECT id FROM diff_users WHERE id IN (SELECT id, score FROM diff_users)",
        "SELECT id FROM diff_users WHERE name LIKE '%\\'",
        "SELECT 1 UNION SELECT 1, 2",
        "SELECT 'abc' UNION SELECT 1",
        "SELECT 1 UNION SELECT 'abc'",
        "SELECT dept FROM diff_users UNION SELECT 1",
        "SELECT TRUE UNION SELECT 1",
        "SELECT TRUE UNION SELECT 'notabool'",
        "SELECT '1' UNION SELECT '2' UNION SELECT 3",
        "SELECT NULL UNION SELECT NULL UNION SELECT 3",
        "INSERT INTO",
        "INSERT INTO diff_users (id, name) VALUES (1, 'dup_pk')",
        "SELECT id FROM diff_users WHERE (",
        "SELECT id FROM diff_users ORDER BY nonexistent_col",
        "SELECT SUM(name) FROM diff_users",
        "SELECT AVG(dept) FROM diff_users",
    ]:
        oracle.check_both_error_and_recover(bad_sql)

    # Also verify transactional error -> 25P02 aborted state -> ROLLBACK recovery.
    txn_failures: list[tuple[str, str, Any, Any]] = []
    for name, conn in [("pg16", oracle.pg), ("omnikv", oracle.omni)]:
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                got_init = cur.fetchall()
                if not rows_equal(got_init, [(1,)]):
                    txn_failures.append(
                        ("SELECT 1 (txn)", f"{name} initial txn probe failed", [(1,)], got_init)
                    )
                err1: psycopg.DatabaseError | None = None
                try:
                    cur.execute("SELECT FROM WHERE")
                except psycopg.DatabaseError as exc:
                    err1 = exc
                if err1 is None or err1.sqlstate != "42601":
                    txn_failures.append(
                        (
                            "SELECT FROM WHERE (txn)",
                            f"{name} expected 42601 inside txn",
                            "42601",
                            getattr(err1, "sqlstate", None),
                        )
                    )
                err2: psycopg.DatabaseError | None = None
                try:
                    cur.execute("SELECT 1")
                except psycopg.DatabaseError as exc:
                    err2 = exc
                if err2 is None or err2.sqlstate != "25P02":
                    txn_failures.append(
                        (
                            "SELECT 1 (aborted txn)",
                            f"{name} expected 25P02 in aborted txn",
                            "25P02",
                            getattr(err2, "sqlstate", None),
                        )
                    )
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                got_post = cur.fetchall()
                if not rows_equal(got_post, [(1,)]):
                    txn_failures.append(
                        (
                            "SELECT 1 (post-rollback)",
                            f"{name} post-rollback failed",
                            [(1,)],
                            got_post,
                        )
                    )
            conn.commit()
        finally:
            if conn.info.transaction_status != TransactionStatus.IDLE:
                conn.rollback()
            conn.autocommit = True
    if not txn_failures:
        oracle._record_pass()
    else:
        first = txn_failures[0]
        oracle._record_fail(first[0], "; ".join(f[1] for f in txn_failures), first[2], first[3])


def run_suite_4_3vl_nulls_like_in(oracle: DiffOracle) -> None:
    oracle.begin_suite("4_three_valued_logic_nulls_like_in")
    oracle.exec_both("DROP TABLE IF EXISTS diff_3vl")
    oracle.exec_both("DROP TABLE IF EXISTS diff_sub")
    oracle.exec_both(
        "CREATE TABLE diff_3vl ("
        "id INTEGER PRIMARY KEY, ival BIGINT, fval DOUBLE PRECISION, tval TEXT, bval BOOLEAN"
        ")"
    )
    oracle.exec_both("CREATE TABLE diff_sub (sid INTEGER PRIMARY KEY, grp INTEGER, val BIGINT)")

    seed = [
        "(1, NULL, NULL, 'a\nb', NULL)",
        "(2, 0, -0.0, '100%', true)",
        "(3, 1, 0.0, '100x', false)",
        "(4, 5, 1.5, 'a_b', true)",
        "(5, 9007199254740993, -2.5, 'a.b', false)",
        "(6, 9007199254740994, 10.25, 'axb', true)",
        "(7, -1, 0.5, '', NULL)",
        "(8, NULL, 0.0, 'NULL', false)",
        "(9, 2, NULL, 'it''s', true)",
    ]
    for r in seed:
        oracle.exec_both(f"INSERT INTO diff_3vl (id, ival, fval, tval, bval) VALUES {r}")

    sub_seed = [
        "(1, 2, NULL)",
        "(2, 3, NULL)",
        "(3, 3, 1)",
        "(4, 3, 5)",
        "(5, 4, 0)",
        "(6, 4, 9007199254740993)",
    ]
    for r in sub_seed:
        oracle.exec_both(f"INSERT INTO diff_sub (sid, grp, val) VALUES {r}")

    queries = [
        "SELECT id FROM diff_3vl WHERE ival = NULL ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival = NULL) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IS NULL ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IS NOT NULL ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival = 9007199254740993 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival > 9007199254740993 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival = 9007199254740993.1 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival < 9007199254740993.1 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival > 9007199254740993.1 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE fval = 0.0 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE fval = -0.0 ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval = '' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval = 'NULL' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval = 'it''s' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval LIKE 'a%b' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval LIKE 'a_b' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval LIKE 'a.b' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval LIKE '100\\%' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE tval LIKE 'a\\_b' ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (1, NULL) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (1, NULL)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (1, 5) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (1, 5)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (SELECT val FROM diff_sub WHERE grp = 1) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (SELECT val FROM diff_sub WHERE grp = 1)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (SELECT val FROM diff_sub WHERE grp = 2) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (SELECT val FROM diff_sub WHERE grp = 2)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (SELECT val FROM diff_sub WHERE grp = 3) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (SELECT val FROM diff_sub WHERE grp = 3)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE ival IN (SELECT val FROM diff_sub WHERE grp = 4) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE NOT (ival IN (SELECT val FROM diff_sub WHERE grp = 4)) ORDER BY id ASC",
        "SELECT id FROM diff_3vl WHERE (bval = true OR ival > 2) AND NOT (tval IS NULL) ORDER BY id ASC",
    ]
    for q in queries:
        oracle.check_query(q, int_widened_cols={0})
    oracle.check_both_error_and_recover("SELECT SUM(bval) FROM diff_3vl")
    oracle.exec_both("DROP TABLE IF EXISTS diff_like_long")
    oracle.exec_both("CREATE TABLE diff_like_long (id INTEGER PRIMARY KEY, body TEXT)")
    long_a = "a" * 2000
    pat_a = "a" * 1000
    oracle.exec_both(f"INSERT INTO diff_like_long (id, body) VALUES (1, '{long_a}')")
    for q in [
        f"SELECT id FROM diff_like_long WHERE body LIKE '%{pat_a}b'",
        f"SELECT id FROM diff_like_long WHERE body LIKE '%{pat_a}b%'",
        f"SELECT id FROM diff_like_long WHERE body LIKE '%{pat_a}%'",
    ]:
        oracle.check_query(q, int_widened_cols={0})


def run_suite_5_order_limit_offset(oracle: DiffOracle) -> None:
    oracle.begin_suite("5_order_by_nulls_limit_offset")
    for q, widened in [
        ("SELECT id, ival FROM diff_3vl ORDER BY ival ASC, id ASC", {0, 1}),
        ("SELECT id, ival FROM diff_3vl ORDER BY ival DESC, id ASC", {0, 1}),
        ("SELECT id, fval FROM diff_3vl ORDER BY fval ASC, id ASC", {0}),
        ("SELECT id, fval FROM diff_3vl ORDER BY fval DESC, id ASC", {0}),
        ("SELECT id, tval FROM diff_3vl ORDER BY tval ASC, id ASC LIMIT 4 OFFSET 2", {0}),
        ("SELECT id FROM diff_3vl ORDER BY id ASC LIMIT 0", {0}),
        ("SELECT id FROM diff_3vl ORDER BY id ASC LIMIT 5 OFFSET 50", {0}),
    ]:
        oracle.check_query(q, int_widened_cols=widened)


def run_suite_6_joins(oracle: DiffOracle) -> None:
    oracle.begin_suite("6_joins_inner_left_right")
    oracle.exec_both("DROP TABLE IF EXISTS diff_jl")
    oracle.exec_both("DROP TABLE IF EXISTS diff_jr")
    oracle.exec_both("CREATE TABLE diff_jl (id INTEGER PRIMARY KEY, k INTEGER, lval TEXT)")
    oracle.exec_both("CREATE TABLE diff_jr (id INTEGER PRIMARY KEY, k INTEGER, rval TEXT)")
    for r in ["(1, 10, 'L1')", "(2, 10, 'L2')", "(3, 20, 'L3')", "(4, NULL, 'L4')"]:
        oracle.exec_both(f"INSERT INTO diff_jl (id, k, lval) VALUES {r}")
    for r in ["(101, 10, 'R1')", "(102, 30, 'R2')", "(103, NULL, 'R3')"]:
        oracle.exec_both(f"INSERT INTO diff_jr (id, k, rval) VALUES {r}")

    for join_kw in ["INNER JOIN", "LEFT JOIN", "RIGHT JOIN"]:
        oracle.check_query(
            f"SELECT diff_jl.id, diff_jl.lval, diff_jr.id, diff_jr.rval "
            f"FROM diff_jl {join_kw} diff_jr ON diff_jl.k = diff_jr.k "
            f"ORDER BY diff_jl.id ASC, diff_jr.id ASC",
            int_widened_cols={0, 2},
        )
    oracle.check_query(
        "SELECT diff_jl.k, COUNT(*), COUNT(diff_jr.id) "
        "FROM diff_jl LEFT JOIN diff_jr ON diff_jl.k = diff_jr.k "
        "GROUP BY diff_jl.k ORDER BY diff_jl.k ASC",
        allow_agg_label_arg=True,
        int_widened_cols={0},
    )


def run_suite_7_set_operations(oracle: DiffOracle) -> None:
    oracle.begin_suite("7_set_operations")
    for op in ["UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"]:
        oracle.check_query(
            f"SELECT ival FROM diff_3vl WHERE id <= 5 {op} SELECT ival FROM diff_3vl WHERE id >= 4",
            ordered=False,
            int_widened_cols={0},
        )
    # Bag multiset occurrence limits & left-associativity & mixed numeric OID widening.
    oracle.check_query(
        "SELECT dept FROM diff_users WHERE id <= 4 INTERSECT ALL SELECT dept FROM diff_users WHERE id <= 1",
        ordered=False,
    )
    oracle.check_query(
        "SELECT dept FROM diff_users WHERE id <= 4 EXCEPT ALL SELECT dept FROM diff_users WHERE id <= 1",
        ordered=False,
    )
    oracle.check_query("SELECT 1 UNION ALL SELECT 1 INTERSECT ALL SELECT 1", ordered=False)
    oracle.check_query("SELECT 1 UNION ALL SELECT 1 EXCEPT ALL SELECT 1", ordered=False)
    oracle.check_query("SELECT 1 EXCEPT SELECT 1 EXCEPT SELECT 1", ordered=False)
    oracle.check_query("SELECT 1 EXCEPT SELECT 2 UNION SELECT 2", ordered=False)
    oracle.check_query("SELECT 1 INTERSECT ALL SELECT '01'", ordered=False)
    oracle.check_query("SELECT '01' INTERSECT ALL SELECT '1'", ordered=False)
    oracle.check_query("SELECT 1 UNION SELECT 1.5", ordered=False)
    oracle.check_query("SELECT 3.5 INTERSECT ALL SELECT 3.50", ordered=False)
    oracle.check_query("SELECT 1.0 INTERSECT ALL SELECT 1", ordered=False)
    oracle.check_query("SELECT '3.5' INTERSECT ALL SELECT '3.50'", ordered=False)
    oracle.check_query("SELECT '1' UNION SELECT 2 UNION SELECT '3'", ordered=False)


def run_suite_8_window_functions(oracle: DiffOracle) -> None:
    oracle.begin_suite("8_window_functions")
    oracle.exec_both("DROP TABLE IF EXISTS diff_win")
    oracle.exec_both("CREATE TABLE diff_win (id INTEGER PRIMARY KEY, score INTEGER)")
    for r in ["(1, 10)", "(2, 10)", "(3, 20)", "(4, 30)", "(5, 30)"]:
        oracle.exec_both(f"INSERT INTO diff_win (id, score) VALUES {r}")

    oracle.check_query(
        "SELECT score, RANK() OVER (ORDER BY score ASC), DENSE_RANK() OVER (ORDER BY score ASC) "
        "FROM diff_win ORDER BY score ASC, id ASC",
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT score, RANK() OVER (ORDER BY score DESC), DENSE_RANK() OVER (ORDER BY score DESC) "
        "FROM diff_win ORDER BY score DESC, id ASC",
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) FROM diff_win ORDER BY id ASC",
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS up, "
        "ROW_NUMBER() OVER (ORDER BY id DESC) AS down "
        "FROM diff_win ORDER BY down ASC",
        check_col_names=True,
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT * FROM diff_win GROUP BY id ORDER BY id ASC",
        int_widened_cols={0, 1},
    )
    for op in ("UNION", "UNION ALL", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"):
        oracle.check_query(
            f"SELECT score AS x FROM diff_win {op} SELECT id FROM diff_win ORDER BY x DESC LIMIT 2 OFFSET 1",
            int_widened_cols={0},
        )
        oracle.check_query(
            f"(SELECT 10 AS x LIMIT 1) {op} (SELECT 2 LIMIT 0) ORDER BY 1"
        )
        oracle.check_query(
            f"SELECT %s AS x {op} SELECT %s ORDER BY x LIMIT %s OFFSET %s",
            params=(10, 2, 1, 0),
        )
        oracle.check_query(
            f"SELECT id FROM diff_win WHERE id IN (SELECT score FROM diff_win {op} "
            "SELECT id FROM diff_win ORDER BY 1 LIMIT 1) ORDER BY id",
            int_widened_cols={0},
        )
        oracle.check_query(
            f"SELECT COUNT(*) AS x FROM diff_win GROUP BY score HAVING COUNT(*) > 1 {op} "
            "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM diff_win ORDER BY x DESC LIMIT 2"
        )
    for order in ("other_name", "diff_win.id", "2"):
        oracle.check_both_error_and_recover(
            f"SELECT id AS x FROM diff_win UNION SELECT score AS other_name FROM diff_win ORDER BY {order}"
        )
    oracle.check_query(
        "SELECT * FROM diff_win GROUP BY id, score ORDER BY id ASC",
        check_col_names=True,
        int_widened_cols={0, 1},
    )
    oracle.check_query(
        "SELECT id, diff_win.id FROM diff_win ORDER BY id DESC",
        check_col_names=True,
        int_widened_cols={0, 1},
    )
    oracle.check_query(
        "SELECT diff_win.id, RANK() OVER (ORDER BY diff_win.score ASC) "
        "FROM diff_win GROUP BY diff_win.id, score ORDER BY diff_win.id ASC",
        int_widened_cols={0},
    )


def run_suite_9_transactions_and_params(oracle: DiffOracle) -> None:
    oracle.begin_suite("9_transactions_and_extended_protocol")
    oracle.exec_both("DROP TABLE IF EXISTS diff_tx")
    oracle.exec_both("CREATE TABLE diff_tx (id INTEGER PRIMARY KEY, val TEXT, n INTEGER)")
    oracle.exec_both("INSERT INTO diff_tx (id, val, n) VALUES (1, 'init', 10)")

    # Extended Protocol injection resistance & NULL binding.
    oracle.exec_both(
        "INSERT INTO diff_tx (id, val, n) VALUES (%s, %s, %s)",
        params=(2, "' OR 1=1 --", 20),
    )
    oracle.exec_both(
        "INSERT INTO diff_tx (id, val, n) VALUES (%s, %s, %s)",
        params=(3, "NULL", None),
    )
    oracle.exec_both(
        "INSERT INTO diff_tx (id, val, n) VALUES (%s, %s, %s)",
        params=(4, "line1\nline2", 40),
    )
    oracle.exec_both(
        "INSERT INTO diff_tx (id, val, n) VALUES (%s, %s, %s)",
        params=(77, "001", 1),
    )
    oracle.check_query(
        "SELECT id, val FROM diff_tx WHERE val IN (SELECT '001') ORDER BY id ASC",
        int_widened_cols={0},
    )
    oracle.exec_both("UPDATE diff_tx SET n = 111 WHERE id IN (SELECT id FROM diff_tx WHERE val = '001')")
    oracle.exec_both("DELETE FROM diff_tx WHERE NOT (id IN (SELECT id FROM diff_tx))")
    oracle.check_query("SELECT id, val, n FROM diff_tx WHERE id = 77", int_widened_cols={0, 2})

    for p in ["' OR 1=1 --", "NULL", "line1\nline2", "x' UNION SELECT 1 --", None]:
        oracle.check_query(
            "SELECT id AS matched_id, val FROM diff_tx WHERE val = %s ORDER BY id ASC",
            params=(p,),
            check_col_names=True,
            int_widened_cols={0},
        )

    # Extended Protocol multi-type binary + text parameter binding & injection immunity.
    oracle.exec_both("DROP TABLE IF EXISTS diff_tx_types")
    oracle.exec_both(
        "CREATE TABLE diff_tx_types ("
        "id INTEGER PRIMARY KEY, bi BIGINT, fl DOUBLE PRECISION, bl BOOLEAN, tx TEXT"
        ")"
    )
    oracle.exec_both(
        "INSERT INTO diff_tx_types (id, bi, fl, bl, tx) VALUES (%s, %s, %s, %s, %s)",
        params=(1, 9007199254740993, -2.5, True, "héllo"),
    )
    oracle.exec_both(
        "INSERT INTO diff_tx_types (id, bi, fl, bl, tx) VALUES (%s, %s, %s, %s, %s)",
        params=(2, -42, decimal.Decimal("123.45"), False, "a\\b"),
    )
    oracle.exec_both(
        "INSERT INTO diff_tx_types (id, bi, fl, bl, tx) VALUES (%s, %s, %s, %s, %s)",
        params=(3, None, None, None, None),
    )
    oracle.check_query(
        "SELECT id, bi, fl, bl, tx FROM diff_tx_types ORDER BY id ASC",
        int_widened_cols={0, 1},
    )
    oracle.check_query(
        "SELECT id FROM diff_tx_types WHERE bi = %s AND bl = %s ORDER BY id ASC",
        params=(9007199254740993, True),
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT id FROM diff_tx_types WHERE tx LIKE 'h_llo' ORDER BY id ASC",
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT id FROM diff_tx_types WHERE tx LIKE 'a\\\\b' ORDER BY id ASC",
        int_widened_cols={0},
    )

    # Empty-table aggregates, GROUP BY, windows, and set ops.
    oracle.exec_both("DROP TABLE IF EXISTS diff_empty")
    oracle.exec_both("CREATE TABLE diff_empty (id INTEGER PRIMARY KEY, grp TEXT, v INTEGER)")
    oracle.check_both_error_and_recover("SELECT SUM(grp) FROM diff_empty")
    oracle.check_query(
        "SELECT COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v), AVG(v) FROM diff_empty",
        allow_agg_label_arg=True,
        int_widened_cols={2, 3, 4},
    )
    oracle.check_query(
        "SELECT grp, COUNT(*) FROM diff_empty GROUP BY grp",
        allow_agg_label_arg=True,
    )
    oracle.check_query(
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) FROM diff_empty ORDER BY id ASC",
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT id FROM diff_empty UNION SELECT id FROM diff_empty",
        int_widened_cols={0},
    )

    # Transaction COMMIT vs ROLLBACK + RYOW + transactional DDL rollback parity.
    oracle.exec_both("DROP TABLE IF EXISTS diff_tx_ephemeral")
    ryow_failures: list[tuple[str, str, Any, Any]] = []
    for name, conn in [("pg16", oracle.pg), ("omnikv", oracle.omni)]:
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO diff_tx (id, val, n) VALUES (99, 'rolled_back', 99)")
                cur.execute("UPDATE diff_tx SET n = 777 WHERE id = 1")
                cur.execute("SELECT id, n FROM diff_tx WHERE id IN (1, 99) ORDER BY id ASC")
                ryow = cur.fetchall()
                if not rows_equal(ryow, [(1, 777), (99, 99)]):
                    ryow_failures.append(
                        (
                            "RYOW SELECT inside txn",
                            f"{name} RYOW mismatch",
                            [(1, 777), (99, 99)],
                            ryow,
                        )
                    )
                cur.execute("CREATE TABLE diff_tx_ephemeral (id INTEGER PRIMARY KEY)")
                cur.execute("INSERT INTO diff_tx_ephemeral (id) VALUES (1)")
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute("INSERT INTO diff_tx (id, val, n) VALUES (5, 'committed', 50)")
            conn.commit()
        finally:
            if conn.info.transaction_status != TransactionStatus.IDLE:
                conn.rollback()
            conn.autocommit = True
    if not ryow_failures:
        oracle._record_pass()
    else:
        first = ryow_failures[0]
        oracle._record_fail(first[0], "; ".join(f[1] for f in ryow_failures), first[2], first[3])

    oracle.check_query("SELECT id, val, n FROM diff_tx ORDER BY id ASC", int_widened_cols={0, 2})
    oracle.check_both_error_and_recover("SELECT * FROM diff_tx_ephemeral")
    oracle.check_both_error_and_recover("DEALLOCATE no_such_prepared_stmt")
    oracle.exec_both("DEALLOCATE ALL")

    # Double-quoted identifiers with spaces, commas, and escaped quotes.
    for q_table in ['"diff_my table"', '"diff_a,b"', '"diff_a""b"']:
        oracle.exec_both(f"DROP TABLE IF EXISTS {q_table}")
        oracle.exec_both(f"CREATE TABLE {q_table} (id INTEGER PRIMARY KEY)")
        oracle.exec_both(f"INSERT INTO {q_table} (id) VALUES (1), (2)")
        oracle.check_query(
            f"SELECT id FROM {q_table} ORDER BY id ASC",
            check_col_names=True,
            int_widened_cols={0},
        )
        oracle.exec_both(f"DROP TABLE {q_table}")


def run_suite_10_sqlancer_live_diff_fuzzer(
    oracle: DiffOracle, seed: int, num_queries: int
) -> None:
    oracle.begin_suite("10_sqlancer_live_differential_fuzzer")
    rng = random.Random(seed)
    oracle.exec_both("DROP TABLE IF EXISTS fz_t")
    oracle.exec_both(
        "CREATE TABLE fz_t ("
        "id INTEGER PRIMARY KEY, ival BIGINT, fval DOUBLE PRECISION, tval TEXT, bval BOOLEAN"
        ")"
    )
    int_pool = [-100, -1, 0, 1, 2, 5, 42, 9007199254740993, 9007199254740994]
    float_pool = [-2.5, -0.0, 0.0, 0.5, 1.5, 10.25]
    text_pool = ["", "alpha", "beta", "a.b", "axb", "a\nb", "100%", "a_b", "it's", "NULL"]
    like_pool = ["%", "_", "a%b", "a_b", "a.b", "100\\%", "a\\_b", "%ta", "al%"]
    ops = ["=", "!=", "<", "<=", ">", ">="]

    for row_id in range(1, 36):
        iv = "NULL" if rng.random() < 0.2 else str(rng.choice(int_pool))
        fv = "NULL" if rng.random() < 0.2 else repr(rng.choice(float_pool))
        tv = "NULL" if rng.random() < 0.2 else f"'{escape_sql(rng.choice(text_pool))}'"
        bv = "NULL" if rng.random() < 0.2 else ("true" if rng.random() < 0.5 else "false")
        oracle.exec_both(
            f"INSERT INTO fz_t (id, ival, fval, tval, bval) VALUES ({row_id}, {iv}, {fv}, {tv}, {bv})"
        )

    # Randomized DML mutations executed identically on both engines.
    for step in range(15):
        tid = rng.randint(1, 35)
        if step % 3 == 0:
            oracle.exec_both(f"DELETE FROM fz_t WHERE id = {tid}")
        else:
            iv = "NULL" if rng.random() < 0.25 else str(rng.choice(int_pool))
            tv = "NULL" if rng.random() < 0.25 else f"'{escape_sql(rng.choice(text_pool))}'"
            oracle.exec_both(f"UPDATE fz_t SET ival = {iv}, tval = {tv} WHERE id = {tid}")

    def gen_atom() -> str:
        kind = rng.randrange(8)
        if kind == 0:
            rhs = "NULL" if rng.random() < 0.15 else str(rng.choice(int_pool))
            return f"ival {rng.choice(ops)} {rhs}"
        if kind == 1:
            rhs = "NULL" if rng.random() < 0.15 else repr(rng.choice(float_pool))
            return f"fval {rng.choice(ops)} {rhs}"
        if kind == 2:
            rhs = "NULL" if rng.random() < 0.15 else f"'{escape_sql(rng.choice(text_pool))}'"
            return f"tval {rng.choice(ops)} {rhs}"
        if kind == 3:
            pat = "NULL" if rng.random() < 0.15 else f"'{escape_sql(rng.choice(like_pool))}'"
            return f"tval LIKE {pat}"
        if kind == 4:
            rhs = "NULL" if rng.random() < 0.2 else ("true" if rng.random() < 0.5 else "false")
            return f"bval = {rhs}"
        if kind == 5:
            return f"{rng.choice(['ival', 'fval', 'tval', 'bval'])} IS NULL"
        if kind == 6:
            return f"{rng.choice(['ival', 'fval', 'tval', 'bval'])} IS NOT NULL"
        items = [
            "NULL" if rng.random() < 0.25 else str(rng.choice(int_pool))
            for _ in range(rng.randint(1, 4))
        ]
        return f"ival IN ({', '.join(items)})"

    def gen_pred(depth: int) -> str:
        if depth <= 0 or rng.random() < 0.35:
            return gen_atom()
        k = rng.randrange(3)
        if k == 0:
            return f"NOT ({gen_pred(depth - 1)})"
        if k == 1:
            return f"({gen_pred(depth - 1)} AND {gen_pred(depth - 1)})"
        return f"({gen_pred(depth - 1)} OR {gen_pred(depth - 1)})"

    for i in range(num_queries):
        pred = gen_pred(2)
        if i % 5 == 0:
            # TLP pair: both P and NOT (P) compared directly against PostgreSQL 16.
            oracle.check_query(
                f"SELECT id, ival, tval FROM fz_t WHERE {pred} ORDER BY id ASC",
                int_widened_cols={0, 1},
            )
            oracle.check_query(
                f"SELECT id, ival, tval FROM fz_t WHERE NOT ({pred}) ORDER BY id ASC",
                int_widened_cols={0, 1},
            )
        elif i % 5 == 1:
            oracle.check_query(
                f"SELECT COUNT(*), COUNT(ival), SUM(ival), MIN(ival), MAX(ival) "
                f"FROM fz_t WHERE {pred}",
                allow_agg_label_arg=True,
                int_widened_cols={3, 4},
            )
        elif i % 5 == 2:
            col = rng.choice(["id", "ival", "fval", "tval"])
            direction = rng.choice(["ASC", "DESC"])
            lim = rng.randint(1, 12)
            off = rng.randint(0, 4)
            oracle.check_query(
                f"SELECT id, ival, tval FROM fz_t WHERE {pred} "
                f"ORDER BY {col} {direction}, id ASC LIMIT {lim} OFFSET {off}",
                int_widened_cols={0, 1},
            )
        elif i % 5 == 3:
            grp = rng.choice(["bval", "ival"])
            oracle.check_query(
                f"SELECT {grp}, COUNT(*), SUM(ival) FROM fz_t WHERE {pred} "
                f"GROUP BY {grp} ORDER BY {grp} ASC",
                allow_agg_label_arg=True,
                int_widened_cols={0} if grp == "ival" else None,
            )
        else:
            op = rng.choice(["UNION", "UNION ALL", "INTERSECT", "EXCEPT"])
            pred2 = gen_pred(1)
            oracle.check_query(
                f"SELECT id FROM fz_t WHERE {pred} {op} SELECT id FROM fz_t WHERE {pred2}",
                ordered=False,
                int_widened_cols={0},
            )


def run_suite_11_type_operator_wire_matrix(oracle: DiffOracle) -> None:
    oracle.begin_suite("11_type_operator_wire_matrix")
    for tbl in ("diff_matrix", "diff_matrix_nulls", "diff_matrix_empty"):
        oracle.exec_both(f"DROP TABLE IF EXISTS {tbl}")
        oracle.exec_both(
            f"CREATE TABLE {tbl} ("
            "id INTEGER PRIMARY KEY, c_i4 INTEGER, c_i8 BIGINT, "
            "c_f8 DOUBLE PRECISION, c_bl BOOLEAN, c_tx TEXT"
            ")"
        )
    oracle.exec_both(
        "INSERT INTO diff_matrix (id, c_i4, c_i8, c_f8, c_bl, c_tx) VALUES "
        "(1, -42, 9007199254740993, -0.0, true, '1'), "
        "(2, 0, 9007199254740994, 2.5, false, '01'), "
        "(3, 100, -5, 1.5, true, 'alpha'), "
        "(4, NULL, NULL, NULL, NULL, NULL)"
    )
    oracle.exec_both(
        "INSERT INTO diff_matrix_nulls (id, c_i4, c_i8, c_f8, c_bl, c_tx) VALUES "
        "(1, NULL, NULL, NULL, NULL, NULL), (2, NULL, NULL, NULL, NULL, NULL)"
    )

    # Matrix A: Aggregates x Column Types across populated, NULL-only, and empty tables.
    for tbl in ("diff_matrix", "diff_matrix_nulls", "diff_matrix_empty"):
        oracle.check_query(
            f"SELECT COUNT(*), COUNT(c_i4), SUM(c_i4), AVG(c_i4), MIN(c_i4), MAX(c_i4) FROM {tbl}",
            allow_agg_label_arg=True,
            int_widened_cols={2, 4, 5},
        )
        oracle.check_query(
            f"SELECT COUNT(c_i8), SUM(c_i8), AVG(c_i8), MIN(c_i8), MAX(c_i8) FROM {tbl}",
            allow_agg_label_arg=True,
            int_widened_cols={3, 4},
        )
        oracle.check_query(
            f"SELECT COUNT(c_f8), SUM(c_f8), AVG(c_f8), MIN(c_f8), MAX(c_f8) FROM {tbl}",
            allow_agg_label_arg=True,
        )
        oracle.check_query(
            f"SELECT COUNT(c_tx), MIN(c_tx), MAX(c_tx) FROM {tbl}",
            allow_agg_label_arg=True,
        )
        oracle.check_query(
            f"SELECT COUNT(c_bl) FROM {tbl}",
            allow_agg_label_arg=True,
        )
        for bad_agg in (
            f"SELECT SUM(c_tx) FROM {tbl}",
            f"SELECT AVG(c_tx) FROM {tbl}",
            f"SELECT SUM(c_bl) FROM {tbl}",
            f"SELECT AVG(c_bl) FROM {tbl}",
        ):
            oracle.check_both_error_and_recover(bad_agg)

    # Matrix B: Cross-type SetOp positive coercions and negative 42804 / 22P02 / 22003 parity.
    oracle.check_query(
        "SELECT c_i4 FROM diff_matrix UNION SELECT c_i8 FROM diff_matrix",
        ordered=False,
        int_widened_cols={0},
    )
    oracle.check_query(
        "SELECT c_i4 FROM diff_matrix UNION SELECT c_f8 FROM diff_matrix",
        ordered=False,
    )
    oracle.check_query(
        "SELECT c_i8 FROM diff_matrix INTERSECT SELECT c_f8 FROM diff_matrix",
        ordered=False,
    )
    oracle.check_query(
        "SELECT c_i8 FROM diff_matrix EXCEPT SELECT c_i4 FROM diff_matrix",
        ordered=False,
        int_widened_cols={0},
    )
    for bad_setop in (
        "SELECT c_i4 FROM diff_matrix UNION SELECT c_tx FROM diff_matrix",
        "SELECT c_i4 FROM diff_matrix UNION SELECT c_bl FROM diff_matrix",
        "SELECT c_f8 FROM diff_matrix UNION SELECT c_tx FROM diff_matrix",
        "SELECT c_f8 FROM diff_matrix UNION SELECT c_bl FROM diff_matrix",
        "SELECT c_bl FROM diff_matrix UNION SELECT c_tx FROM diff_matrix",
        "SELECT c_i8 FROM diff_matrix INTERSECT SELECT c_tx FROM diff_matrix",
        "SELECT c_tx FROM diff_matrix EXCEPT SELECT c_i4 FROM diff_matrix",
        "SELECT 1 UNION SELECT '999999999999999999999'",
        "SELECT 1.5e0 UNION SELECT 'not_float'",
        "SELECT c_i8 FROM diff_matrix UNION SELECT 'not_num'",
        "SELECT c_bl FROM diff_matrix UNION SELECT 'not_bool'",
    ):
        oracle.check_both_error_and_recover(bad_setop)

    # Matrix C: GROUP BY, ORDER BY, and Window functions across all 5 declared types.
    for col, widened in (
        ("c_i4", {0}),
        ("c_i8", {0}),
        ("c_f8", None),
        ("c_bl", None),
        ("c_tx", None),
    ):
        oracle.check_query(
            f"SELECT {col}, COUNT(*) AS cnt FROM diff_matrix GROUP BY {col} ORDER BY {col} ASC",
            int_widened_cols=widened,
        )
        oracle.check_query(
            f"SELECT {col}, RANK() OVER (ORDER BY {col} ASC), DENSE_RANK() OVER (ORDER BY {col} ASC) "
            f"FROM diff_matrix ORDER BY {col} ASC, id ASC",
            int_widened_cols=widened,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description="PostgreSQL 16 vs OmniKV Differential Oracle")
    parser.add_argument("--pg-dsn", required=True, help="PostgreSQL 16 DSN")
    parser.add_argument("--omnikv-dsn", required=True, help="OmniKV PgWire DSN")
    parser.add_argument("--seed", type=int, default=20260401, help="Fuzzer PRNG seed")
    parser.add_argument(
        "--fuzz-queries",
        type=int,
        default=120,
        help="Number of randomized SQLancer differential trials",
    )
    parser.add_argument("--report-json", default="", help="Optional JSON scorecard output path")
    parser.add_argument(
        "--allow-destructive",
        action="store_true",
        help=(
            "Allow destructive DROP/CREATE DDL when target PostgreSQL/OmniKV instances "
            "are non-empty (PostgreSQL still runs inside an isolated ephemeral schema)"
        ),
    )
    args = parser.parse_args()

    start = time.monotonic()
    oracle: DiffOracle | None = None
    preflight_suite = SuiteStats(name="0_preflight_and_connection")
    fatal_error: str | None = None
    try:
        oracle = DiffOracle(args.pg_dsn, args.omnikv_dsn)
        oracle.ensure_disposable_targets(allow_destructive=args.allow_destructive)
        preflight_suite.queries = 1
        preflight_suite.passed = 1
        oracle.suites.insert(0, preflight_suite)
        run_suite_1_issue_110_literal_select(oracle)
        run_suite_2_issue_111_aggregates(oracle)
        run_suite_3_issue_112_error_recovery(oracle)
        run_suite_4_3vl_nulls_like_in(oracle)
        run_suite_5_order_limit_offset(oracle)
        run_suite_6_joins(oracle)
        run_suite_7_set_operations(oracle)
        run_suite_8_window_functions(oracle)
        run_suite_9_transactions_and_params(oracle)
        run_suite_10_sqlancer_live_diff_fuzzer(oracle, args.seed, args.fuzz_queries)
        run_suite_11_type_operator_wire_matrix(oracle)
    except Exception as exc:
        fatal_error = repr(exc)
        if not isinstance(exc, RecordedOracleFailure):
            if oracle is not None and oracle.current is not None:
                target = oracle.current
            else:
                target = preflight_suite
                if oracle is not None and preflight_suite not in oracle.suites:
                    oracle.suites.insert(0, preflight_suite)
            target.queries += 1
            target.failures.append(
                {
                    "suite": target.name,
                    "sql": "<fatal>",
                    "reason": fatal_error,
                    "pg": None,
                    "omnikv": None,
                }
            )
    finally:
        if oracle is not None:
            suites = oracle.suites
            oracle.close()
        else:
            suites = [preflight_suite]
        elapsed = round(time.monotonic() - start, 2)
        total_q = sum(s.queries for s in suites)
        total_pass = sum(s.passed for s in suites)
        total_fail = sum(len(s.failures) for s in suites)

        print("\n=== PostgreSQL vs OmniKV Differential Oracle Scorecard ===")
        for s in suites:
            status = "PASS" if not s.failures else f"FAIL ({len(s.failures)})"
            print(f"  {s.name:<40} {s.passed:>4}/{s.queries:<4}  {status}")
        if fatal_error is not None:
            print(f"  FATAL ERROR: {fatal_error}")
        print(f"  TOTAL: {total_pass}/{total_q} checks passed in {elapsed}s (seed={args.seed})")

        if args.report_json:
            report_path = Path(args.report_json)
            if report_path.parent:
                report_path.parent.mkdir(parents=True, exist_ok=True)
            report = {
                "seed": args.seed,
                "elapsed_secs": elapsed,
                "status": "PASS" if (total_fail == 0 and fatal_error is None) else "FAIL",
                "total_queries": total_q,
                "total_passed": total_pass,
                "total_failed": total_fail,
                "fatal_error": fatal_error,
                "suites": [
                    {
                        "name": s.name,
                        "status": "PASS" if not s.failures else "FAIL",
                        "queries": s.queries,
                        "passed": s.passed,
                        "failures": s.failures,
                    }
                    for s in suites
                ],
            }
            with open(report_path, "w", encoding="utf-8") as fh:
                json.dump(report, fh, indent=2)

    return 0 if (total_fail == 0 and fatal_error is None) else 1


if __name__ == "__main__":
    sys.exit(main())
