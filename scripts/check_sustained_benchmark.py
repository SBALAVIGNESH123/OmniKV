"""Check sustained benchmark accounting against the raw event trace."""

import argparse
import json
import math
import sys
from pathlib import Path


def check_latency(summary, samples):
    if not samples:
        assert summary is None
        return
    assert isinstance(summary, dict), "missing latency summary for nonempty samples"
    samples.sort()
    n = len(samples)
    assert summary["samples"] == n
    for label, rank in (("p50", 500), ("p95", 950), ("p99", 990), ("p999", 999)):
        if rank == 999 and n < 1000:
            assert summary[label] is None
        else:
            assert summary[label] == samples[(rank * n - 1) // 1000] / 1000, label


def merge_overlaps_write(events, attempts):
    stop = attempts[-1]["end_ns"]
    return any(
        max(event["start_ns"], op["start_ns"]) < min(event["end_ns"], op["end_ns"])
        for event in events
        if event["stage"] in ("l0_to_l1", "l1_to_base") and event["end_ns"] <= stop
        for op in attempts
        if not op["stalled"]
    )


def check(report, *, require_maintenance_before_stop=False, require_merge_overlap=False):
    assert report["name"] == "sustained-compaction"
    version = report["schema_version"]
    assert type(version) is int and version in (1, 2), "unsupported schema version"
    completed = "completed_by_foreground_end" if version == 2 else "completed_before_last_commit"
    attempts = report["attempts"]
    profile = report["metadata"]["profile"]
    count = {"smoke": 512, "standard": 20_000, "stall-check": 3}[profile]
    rate = report["offered_writes_per_sec"]
    assert count == len(attempts) == report["verified_after_reopen"]
    assert report["offer_window_ns"] == count * 10**9 // rate

    commit, scheduled = [], []
    stalled_commit, stalled_scheduled = [], []
    previous = outstanding = 0
    for i, op in enumerate(attempts):
        due = i * 10**9 // rate
        assert op["scheduled_ns"] == due
        assert max(previous, due) <= op["start_ns"] <= op["end_ns"]
        previous = op["end_ns"]
        outstanding += previous > report["offer_window_ns"]
        assert isinstance(op["stalled"], bool)
        if op["stalled"]:
            stalled_commit.append(previous - op["start_ns"])
            stalled_scheduled.append(previous - due)
        else:
            commit.append(previous - op["start_ns"])
            scheduled.append(previous - due)

    if profile == "stall-check":
        assert [op["stalled"] for op in attempts] == [False, False, True]
    success = len(commit)
    assert report["successful_writes"] == success
    assert report["write_stalls"] == count - success
    assert report["outstanding_at_window_end"] == outstanding
    assert report["logical_bytes"] == success * (len("sustained:00000000") + 128)
    check_latency(report["commit_us"], commit)
    check_latency(report["scheduled_to_finish_us"], scheduled)
    check_latency(report.get("stalled_commit_us"), stalled_commit)
    check_latency(report.get("stalled_scheduled_to_finish_us"), stalled_scheduled)

    assert previous == report["foreground_ns"]
    assert report["catch_up_ns"] >= 0, "catch_up_ns must be nonnegative"
    elapsed = previous + report["catch_up_ns"]
    assert math.isclose(report["foreground_writes_per_sec"], success * 10**9 / previous)
    assert math.isclose(report["drained_writes_per_sec"], success * 10**9 / elapsed)
    assert report["backlog_after_drain"] == {
        "memtable_entries": 0, "l0_tables": 0, "l1_tables": 0
    }
    events = report["maintenance"]
    end = 0
    for event in events:
        assert end <= event["start_ns"] <= event["end_ns"] <= elapsed
        end = event["end_ns"]
        assert event["stage"] in report["stages"]
    for name in ("memtable_to_l0", "l0_to_l1", "l1_to_base"):
        stage = report["stages"][name]
        calls = [e for e in events if e["stage"] == name]
        assert stage["calls"] == len(calls) > 0, name
        assert stage["published_bytes"] > 0, name
        assert stage[completed] == sum(
            e["end_ns"] <= previous for e in calls
        )
    if version == 2:
        deferred = report["defer_maintenance"]
        assert isinstance(deferred, bool)
        if deferred:
            assert profile != "stall-check"
            assert report["flush_every_attempts"] is None
            assert report["backlog_at_stop"] == {
                "memtable_entries": success, "l0_tables": 0, "l1_tables": 0
            }
            assert all(event["start_ns"] >= previous for event in events)
        else:
            assert report["flush_every_attempts"] == {
                "smoke": 16, "standard": 128, "stall-check": 1
            }[profile]
    if profile == "stall-check":
        assert report["backlog_at_stop"]["l0_tables"] == 2
        assert not merge_overlaps_write(events, attempts)
    if require_merge_overlap:
        assert merge_overlaps_write(events, attempts), (
            "no merge overlapped a successful commit and finished before writes stopped"
        )
    if require_maintenance_before_stop:
        assert any(e["end_ns"] <= previous for e in events), (
            "no maintenance call finished by the end of the last write attempt"
        )


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without Python optimization to enable checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument(
        "--require-maintenance-before-stop",
        action="store_true",
        help="Require a maintenance call to finish by the end of the last write attempt.",
    )
    parser.add_argument(
        "--require-merge-overlap",
        action="store_true",
        help="Require a merge to overlap a successful commit and finish by the last write.",
    )
    args = parser.parse_args()
    check(
        json.loads(args.report.read_text(encoding="utf-8")),
        require_maintenance_before_stop=args.require_maintenance_before_stop,
        require_merge_overlap=args.require_merge_overlap,
    )
