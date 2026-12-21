"""Exercise group accounting without depending on a particular thread schedule."""

import unittest

from .check_group_commit import check


def smoke():
    calls = []
    for i in range(512):
        leader = i != 2
        epoch = i + 1 if i < 2 else i
        calls.append({
            "writer": i % 2, "key_index": i,
            "start_ns": epoch * 100, "end_ns": epoch * 100 + 100,
            "group": {"epoch": epoch, "leader": leader},
            "phases_ns": {
                "reserve_lock": 2, "group_join": 4 if leader else 60,
                "heap_sync": 30 if leader else None,
                "wal_sync": 25 if leader else None, "publish_lock": 2,
            },
        })
    return {
        "name": "group-commit", "schema_version": 1, "metadata": {"profile": "smoke"},
        "writers": 2, "calls": calls, "sync_groups": 511, "followers": 1,
        "verified_after_reopen": 512, "elapsed_ns": 51_200,
        "writes_per_group": 512 / 511, "writes_per_sec": 10_000_000,
        "commit_us": {"samples": 512, "p50": .1, "p95": .1, "p99": .1, "p999": None},
    }


class GroupCommitTests(unittest.TestCase):
    def test_shared_sync(self):
        report = smoke()
        report["calls"].reverse()
        self.assertEqual(check(report), {1: 510, 2: 1})

    def test_invalid_membership(self):
        for field, value in [
            ("writer", 1), ("key_index", 1), ("group", {"epoch": 2, "leader": True}),
            ("group", {"epoch": 1, "leader": False}), ("start_ns", 270),
        ]:
            with self.subTest(field=field), self.assertRaises(AssertionError):
                report = smoke()
                report["calls"][2][field] = value
                check(report)

    def test_invalid_phases(self):
        for index, phase, value in [
            (1, "heap_sync", None), (2, "heap_sync", 0), (2, "wal_sync", 0),
            (2, "group_join", 54), (2, "publish_lock", True), (2, "reserve_lock", -1),
        ]:
            with self.subTest(phase=phase), self.assertRaises(AssertionError):
                report = smoke()
                report["calls"][index]["phases_ns"][phase] = value
                check(report)

    def test_invalid_totals(self):
        for key in ("sync_groups", "followers", "writes_per_group", "elapsed_ns",
                    "verified_after_reopen", "writes_per_sec"):
            with self.subTest(key=key), self.assertRaises(AssertionError):
                report = smoke()
                report[key] += 1
                check(report)
