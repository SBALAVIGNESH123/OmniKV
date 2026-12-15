#!/usr/bin/env python3
"""Unit tests for the PostgreSQL 16 vs OmniKV differential oracle comparators."""

from __future__ import annotations

import decimal
import math
import sys
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import pg16_diff_oracle as oracle  # noqa: E402


class DifferentialOracleComparatorTests(unittest.TestCase):
    def test_float_columns_require_exact_equality_by_default(self) -> None:
        self.assertTrue(oracle.cells_equal(1.0, 1.0))
        self.assertTrue(oracle.cells_equal(-0.0, 0.0))
        self.assertFalse(oracle.cells_equal(1.0, 1.0000005))
        self.assertFalse(oracle.cells_equal(1.0, 1.0 + 1e-12))
        self.assertFalse(oracle.cells_equal(1.0, math.nextafter(1.0, 2.0)))
        self.assertFalse(oracle.cells_equal(1e12, 1e12 + 100.0))

    def test_explicit_approx_cols_is_scoped_per_column_and_bounds_checked(self) -> None:
        self.assertFalse(
            oracle.rows_equal([(1.0, 2.0)], [(1.0 + 1e-10, 2.0)], approx_cols=None)
        )
        self.assertTrue(
            oracle.rows_equal([(1.0, 2.0)], [(1.0 + 1e-10, 2.0)], approx_cols={0})
        )
        # Non-approximate sibling column stays exact even when column 0 is approximate.
        self.assertFalse(
            oracle.rows_equal(
                [(1.0, 2.0)],
                [(1.0 + 1e-10, 2.0 + 1e-10)],
                approx_cols={0},
            )
        )
        # Meaningful drift (> 1e-9) is still rejected even when explicitly approximate.
        self.assertFalse(
            oracle.rows_equal([(1.0,)], [(1.0000005,)], approx_cols={0})
        )
        # Out-of-bounds approx_cols are rejected on both populated and empty results.
        self.assertFalse(
            oracle.rows_equal([(1.0,)], [(1.0,)], approx_cols={-1})
        )
        self.assertFalse(
            oracle.rows_equal([(1.0,)], [(1.0,)], approx_cols={2})
        )
        self.assertFalse(
            oracle.rows_equal([], [], approx_cols={1}, num_cols=1)
        )
        self.assertTrue(
            oracle.rows_equal([], [], approx_cols={0}, num_cols=1)
        )

    def test_decimal_scale_and_int_vs_float_strictness(self) -> None:
        self.assertFalse(
            oracle.cells_equal(decimal.Decimal("2.0000"), decimal.Decimal("2"))
        )
        self.assertTrue(
            oracle.cells_equal(decimal.Decimal("2.0000"), decimal.Decimal("2.0000"))
        )
        self.assertFalse(oracle.cells_equal(1, 1.0))
        self.assertFalse(oracle.cells_equal(1, 1.0, allow_float_tol=True))
        self.assertTrue(
            oracle.cells_equal(9007199254740993, decimal.Decimal("9007199254740993"))
        )
        self.assertFalse(oracle.cells_equal(None, "NULL"))
        self.assertFalse(oracle.cells_equal(None, ""))
        self.assertTrue(oracle.cells_equal(None, None))

    def test_per_column_oid_widening_strictness(self) -> None:
        self.assertTrue(oracle.check_oids_match([23, 25], [23, 25]))
        self.assertFalse(oracle.check_oids_match([23, 25], [1700, 25]))
        self.assertTrue(
            oracle.check_oids_match([23, 25], [1700, 25], int_widened_cols={0})
        )
        self.assertFalse(
            oracle.check_oids_match([23, 25], [1700, 25], int_widened_cols={0, 1})
        )
        self.assertFalse(
            oracle.check_oids_match([1700, 20], [1700, 20], int_widened_cols={0})
        )
        self.assertFalse(
            oracle.check_oids_match([23], [1700], int_widened_cols={5})
        )
        self.assertFalse(
            oracle.check_oids_match([23], [1700], int_widened_cols={-1})
        )


if __name__ == "__main__":
    unittest.main()
