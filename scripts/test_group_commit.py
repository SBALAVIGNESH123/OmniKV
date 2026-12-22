"""Exercise group accounting without depending on a particular thread schedule."""

import unittest

from .check_group_commit import check, check_group, phase_summary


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


def timeline_smoke():
    report = smoke()
    report["schema_version"] = 3
    for i, call in enumerate(report["calls"]):
        del call["phases_ns"]
        leader = i != 1
        call["group"]["leader"] = leader
        start = call["group"]["epoch"] * 100 - (0 if leader else 40)
        call.update(start_ns=start, end_ns=start + 100)

        def window(a, b):
            return {"start_ns": start + a, "end_ns": start + b}

        call["windows"] = {
            "reserve_lock": window(0, 1), "reserve": window(1, 2),
            "heap_write_lock": window(2, 3), "heap_write": window(3, 4),
            "wal_append_lock": window(4, 5), "wal_append": window(5, 6),
            "group_join": window(6, 10 if leader else 84),
            "sync_heap_lock": window(10, 11) if leader else None,
            "sync_wal_lock": window(11, 12) if leader else None,
            "heap_sync": window(12, 30) if leader else None,
            "wal_sync": window(30, 40) if leader else None,
            "publish_lock": window(90, 91), "publish": window(91, 93),
        }
    return report


def event_smoke():
    report = timeline_smoke()
    report["schema_version"] = 4
    for call in report["calls"]:
        start = call["start_ns"]
        if call["group"]["leader"]:
            call["events"] = {
                "opened_ns": start + 8, "closed_ns": start + 42,
                "queued_for": None, "queued_ns": None,
            }
        else:
            call["events"] = {
                "opened_ns": None, "closed_ns": None,
                "queued_for": 2, "queued_ns": start + 7,
            }
    report["calls"][0]["events"]["closed_ns"] = 180
    return report


def coverage_smoke(version=5):
    report = event_smoke()
    report.update(schema_version=version, writers=4, sync_pairs=510, reused_groups=1)
    for i, call in enumerate(report["calls"]):
        call["writer"] = i % 4
        end = (i + 1) * 10
        call["events"].update(wal_end=end, durable_end=end if call["group"]["leader"] else None)

    # Epoch 3 appends before epoch 2 takes the file locks.
    report["calls"][2]["events"]["durable_end"] = 40
    early = report["calls"][3]
    early["start_ns"] = 205
    early["events"].update(queued_ns=215, queued_for=3)
    for name, window in early["windows"].items():
        window["start_ns"] -= 95
        if name == "group_join":
            break
        window["end_ns"] -= 95
    early["windows"].update(heap_sync=None, wal_sync=None)
    if version == 6:
        for call in report["calls"]:
            windows = call["windows"]
            windows["sync_coverage"] = None
            if call["group"]["leader"]:
                start = windows["sync_wal_lock"]["end_ns"]
                if windows["heap_sync"] is not None:
                    windows["heap_sync"]["start_ns"] += 1
                    end = start + 1
                else:
                    end = start + 24
                windows["sync_coverage"] = {"start_ns": start, "end_ns": end}
    return report


class CoverageTests(unittest.TestCase):
    def test_coverage_window_required_only_for_leaders(self):
        report = coverage_smoke(6)
        self.assertEqual(check(report), {1: 510, 2: 1})
        totals = phase_summary(report["calls"])["all"]["phase_totals_ns"]
        self.assertEqual(totals["sync_coverage"], 510 + 24)
        for i, span in [
            (0, None), (3, None), (1, {"start_ns": 244, "end_ns": 244}),
            (0, {"start_ns": 112, "end_ns": 114}),
            (3, {"start_ns": 311, "end_ns": 336}),
        ]:
            with self.subTest(i=i, span=span), self.assertRaises(AssertionError):
                report = coverage_smoke(6)
                report["calls"][i]["windows"]["sync_coverage"] = span
                check(report)
        report = coverage_smoke(6)
        report["calls"][3]["events"]["closed_ns"] = 335
        with self.assertRaisesRegex(AssertionError, "invalid epoch close"):
            check(report)

    def test_reuse_excludes_heap_writes_and_wal_appends(self):
        for lock in ("heap", "wal"):
            with self.subTest(lock=lock):
                report = coverage_smoke(6)
                writer = report["calls"][4]
                writer["start_ns"] = 300
                windows = writer["windows"]
                windows["reserve_lock"] = {"start_ns": 300, "end_ns": 301}
                windows["reserve"] = {"start_ns": 301, "end_ns": 302}
                heap = 320 if lock == "heap" else 305
                wal = 340 if lock == "heap" else 320
                windows["heap_write_lock"] = {"start_ns": 302, "end_ns": heap}
                windows["heap_write"] = {"start_ns": heap, "end_ns": heap + 1}
                windows["wal_append_lock"] = {"start_ns": heap + 1, "end_ns": wal}
                windows["wal_append"] = {"start_ns": wal, "end_ns": wal + 1}
                with self.assertRaisesRegex(AssertionError, f"overlapping {lock}"):
                    check(report)
                op = "heap_write" if lock == "heap" else "wal_append"
                windows[op]["end_ns"] = 320
                with self.assertRaisesRegex(AssertionError, f"overlapping {lock}"):
                    check(report)
                # Touching the next acquisition at the clock's resolution is valid.
                report["calls"][3]["windows"]["sync_coverage"]["end_ns"] = 320
                check(report)

    def test_reused_prefix(self):
        report = coverage_smoke()
        self.assertEqual(check(report), {1: 510, 2: 1})
        totals = phase_summary(report["calls"])["all"]["phase_totals_ns"]
        self.assertEqual(totals["wal_sync"], 510 * 10)
        self.assertEqual(totals["sync_wal_lock"], 511)

    def test_invalid_coverage(self):
        for index, changes in [
            (0, {"wal_end": True}), (0, {"durable_end": 20}),
            (1, {"durable_end": 40}), (1, {"wal_end": 30}),
            (2, {"durable_end": 30}), (2, {"durable_end": 39}),
            (3, {"durable_end": 50}), (3, {"wal_end": 45}),
            (4, {"durable_end": 40}),
        ]:
            with self.subTest(index=index, changes=changes), self.assertRaises(AssertionError):
                report = coverage_smoke()
                report["calls"][index]["events"].update(changes)
                check(report)

    def test_missing_or_partial_sync(self):
        for phase in ("heap_sync", "wal_sync", "sync_heap_lock", "sync_wal_lock"):
            with self.subTest(phase=phase), self.assertRaises(AssertionError):
                report = coverage_smoke()
                report["calls"][0]["windows"][phase] = None
                check(report)
        report = coverage_smoke()
        report["calls"][0]["windows"].update(heap_sync=None, wal_sync=None)
        with self.assertRaisesRegex(AssertionError, "reused sync advanced"):
            check(report)

    def test_sync_accounting(self):
        for field in ("sync_pairs", "reused_groups"):
            with self.subTest(field=field), self.assertRaises(AssertionError):
                report = coverage_smoke()
                report[field] += 1
                check(report)


class GroupEventTests(unittest.TestCase):
    def test_registration_after_close_before_publication(self):
        report = event_smoke()
        first, follower = report["calls"][:2]
        self.assertEqual(check(report), {1: 510, 2: 1})
        first["events"]["closed_ns"] = 150
        self.assertLess(150, follower["windows"]["group_join"]["start_ns"])
        self.assertLess(follower["events"]["queued_ns"], first["windows"]["publish_lock"]["start_ns"])
        with self.assertRaisesRegex(AssertionError, "outside the preceding epoch"):
            check(report)

    def test_registration_time_is_stronger_than_join_start(self):
        report = event_smoke()
        follower = report["calls"][1]
        follower["events"]["queued_ns"] = 181
        with self.assertRaisesRegex(AssertionError, "outside the preceding epoch"):
            check(report)
        follower["events"]["queued_ns"] = 180
        check(report)

    def test_queued_leader_can_open_before_previous_publication(self):
        report = event_smoke()
        report["writers"] = 3
        for i, call in enumerate(report["calls"]):
            call["writer"] = i % 3
        leader = report["calls"][2]
        leader["start_ns"] = 170
        for name, window in leader["windows"].items():
            window["start_ns"] -= 30
            if name == "group_join":
                break
            window["end_ns"] -= 30
        leader["events"].update(queued_for=2, queued_ns=177, opened_ns=181)
        check(report)
        leader["events"]["opened_ns"] = 179
        with self.assertRaisesRegex(AssertionError, "opened before previous close"):
            check(report)

    def test_invalid_events(self):
        for i, changes in [
            (0, {"opened_ns": 111}), (0, {"closed_ns": 139}), (0, {"closed_ns": 191}),
            (0, {"queued_ns": 107, "queued_for": 1}), (0, {"opened_ns": True}),
            (1, {"queued_for": 3}), (1, {"queued_ns": 165}), (1, {"queued_ns": True}),
            (1, {"queued_ns": None, "queued_for": None}), (1, {"opened_ns": 208}),
            (1, {"closed_ns": 242}), (2, {"closed_ns": 245}),
            (2, {"queued_for": 2}), (2, {"queued_ns": 207}),
        ]:
            with self.subTest(i=i, changes=changes), self.assertRaises(AssertionError):
                report = event_smoke()
                report["calls"][i]["events"].update(changes)
                check(report)

    def test_events_are_required_and_versioned(self):
        report = event_smoke()
        report["schema_version"] = 3
        with self.assertRaisesRegex(AssertionError, "require schema 4"):
            check(report)
        report["schema_version"] = 4
        del report["calls"][1]["events"]
        with self.assertRaisesRegex(AssertionError, "invalid group events"):
            check(report)


class TimelineTests(unittest.TestCase):
    def test_phase_accounting_and_stable_tail(self):
        report = timeline_smoke()
        report["calls"].reverse()
        self.assertEqual(check(report), {1: 510, 2: 1})
        summary = phase_summary(report["calls"])
        self.assertEqual(summary["all"]["phase_totals_ns"]["heap_sync"], 511 * 18)
        tail = summary["slowest_1pct"]
        self.assertEqual(tail["samples"], 6)
        self.assertEqual(tail["phase_totals_ns"]["reserve"], 6)
        self.assertEqual(tail["phase_totals_ns"]["wal_sync"], 5 * 10)
        self.assertEqual(sum(tail["phase_totals_ns"].values()), 600)
        self.assertEqual(tail["phase_totals_ns"]["other"], 5 * 57 + 13)

    def test_reservation_required_only_in_schema_three(self):
        report = timeline_smoke()
        for call in report["calls"]:
            del call["windows"]["reserve"]
        with self.assertRaisesRegex(AssertionError, "invalid commit windows"):
            check(report)
        report["schema_version"] = 2
        self.assertEqual(check(report), {1: 510, 2: 1})
        totals = phase_summary(report["calls"])["all"]["phase_totals_ns"]
        self.assertNotIn("reserve", totals)
        self.assertEqual(totals["other"], 511 * 58 + 14)
        report["calls"][0]["windows"]["reserve"] = {"start_ns": 101, "end_ns": 102}
        with self.assertRaisesRegex(AssertionError, "invalid commit windows"):
            check(report)

    def test_invalid_or_missing_windows(self):
        for i, phase, replacement in [
            (0, "heap_write", None), (1, "sync_heap_lock", {"start_ns": 244, "end_ns": 244}),
            (0, "wal_append", {"start_ns": 103, "end_ns": 105}),
            (0, "publish", {"start_ns": 191, "end_ns": 201}),
            (0, "heap_sync", {"start_ns": 130, "end_ns": 129}),
            (0, "reserve_lock", {"start_ns": True, "end_ns": 101}),
            (0, "reserve", None),
            (0, "reserve", {"start_ns": 101, "end_ns": 103}),
            (1, "group_join", {"start_ns": 191, "end_ns": 244}),
            (1, "group_join", {"start_ns": 211, "end_ns": 244}),
            (1, "group_join", {"start_ns": 165, "end_ns": 239}),
        ]:
            with self.subTest(phase=phase, replacement=replacement), self.assertRaises(AssertionError):
                report = timeline_smoke()
                report["calls"][i]["windows"][phase] = replacement
                check(report)

    def test_mutex_exclusion(self):
        report = timeline_smoke()
        report["calls"][0]["windows"]["wal_sync"]["end_ns"] = 170
        with self.assertRaisesRegex(AssertionError, "overlapping heap"):
            check(report)

    def test_wal_append_during_sync(self):
        report = timeline_smoke()
        follower = report["calls"][1]
        follower["start_ns"] = 105
        for phase in ("reserve_lock", "reserve", "heap_write_lock", "heap_write"):
            for edge in ("start_ns", "end_ns"):
                follower["windows"][phase][edge] -= 55
        follower["windows"]["wal_append_lock"] = {"start_ns": 109, "end_ns": 120}
        follower["windows"]["wal_append"]["start_ns"] = 120
        with self.assertRaisesRegex(AssertionError, "overlapping wal"):
            check(report)

    def test_concurrent_reservations(self):
        report = timeline_smoke()
        follower = report["calls"][1]
        follower["start_ns"] = 100
        follower["windows"]["reserve_lock"] = {"start_ns": 100, "end_ns": 101}
        follower["windows"]["reserve"] = {"start_ns": 101, "end_ns": 102}
        with self.assertRaisesRegex(AssertionError, "overlapping writer"):
            check(report)

    def test_reservation_during_publication(self):
        report = timeline_smoke()
        next_call = report["calls"][3]
        next_call["start_ns"] = 290
        next_call["windows"]["reserve_lock"] = {"start_ns": 290, "end_ns": 291}
        next_call["windows"]["reserve"] = {"start_ns": 291, "end_ns": 292}
        with self.assertRaisesRegex(AssertionError, "overlapping writer"):
            check(report)
        next_call["windows"]["reserve_lock"]["end_ns"] = 293
        next_call["windows"]["reserve"] = {"start_ns": 293, "end_ns": 294}
        check(report)

    def test_concurrent_publications(self):
        report = timeline_smoke()
        leader = report["calls"][2]["windows"]
        leader["publish_lock"] = {"start_ns": 250, "end_ns": 251}
        leader["publish"] = {"start_ns": 251, "end_ns": 253}
        with self.assertRaisesRegex(AssertionError, "overlapping writer"):
            check(report)

    def test_epoch_order(self):
        report = timeline_smoke()
        report["calls"][3]["group"]["epoch"] = 4
        report["calls"][4]["group"]["epoch"] = 3
        with self.assertRaisesRegex(AssertionError, "previous sync"):
            check(report)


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
