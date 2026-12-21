"""Exercise group accounting without depending on a particular thread schedule."""

import unittest

from .check_group_commit import check, check_group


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

    def test_follower_must_wait_for_leader_and_sync_before_publication(self):
        leader, follower = smoke()["calls"][1:3]
        leader.update(start_ns=0, end_ns=600)
        leader["phases_ns"].update(reserve_lock=450, group_join=50, heap_sync=50,
                                   wal_sync=50, publish_lock=0)
        follower.update(start_ns=0, end_ns=100)
        follower["phases_ns"].update(reserve_lock=0, group_join=100, publish_lock=0)
        with self.assertRaises(AssertionError):
            check_group([leader, follower])
        follower.update(end_ns=600)
        follower["phases_ns"]["publish_lock"] = 1
        with self.assertRaises(AssertionError):
            check_group([leader, follower])
        follower.update(end_ns=601)
        check_group([leader, follower])

    def test_swapped_epochs(self):
        report = smoke()
        first, second = report["calls"][3:5]
        first["group"]["epoch"], second["group"]["epoch"] = 4, 3
        with self.assertRaises(AssertionError):
            check(report)

    def test_group_join_can_overlap_previous_sync(self):
        leader = smoke()["calls"][0]
        # Joining from 102 to 143 leaves exactly 55 ns for sync and 2 ns for publication.
        leader["phases_ns"]["group_join"] = 41
        self.assertEqual(check_group([leader], previous_sync_end=143), 198)
        with self.assertRaises(AssertionError):
            check_group([leader], previous_sync_end=144)

    def test_follower_can_return_after_the_next_leader(self):
        report = smoke()
        report["calls"][2]["end_ns"] = 400
        report["calls"][3]["end_ns"] = 395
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
