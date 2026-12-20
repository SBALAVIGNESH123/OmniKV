"""Exercise the checker with a frozen v1 report and live benchmark reports."""

import copy
import json
import sys
from pathlib import Path

if __package__:
    from .check_sustained_benchmark import check, phase_summary
else:
    from check_sustained_benchmark import check, phase_summary


def expect_rejection(report, reason):
    try:
        check(report)
    except AssertionError:
        return
    raise AssertionError(f"checker accepted {reason}")


def check_timed_stall(path):
    report = json.loads(path.read_text(encoding="utf-8"))
    assert report["schema_version"] == 3
    assert report["metadata"]["profile"] == "stall-check"
    check(report)
    first, second, stalled = report["attempts"]
    summary = phase_summary(report["attempts"])
    slow = max((first, second), key=lambda op: op["end_ns"] - op["start_ns"])
    assert summary["all"]["samples"] == 2
    tail = summary["slowest_1pct"]
    assert tail["samples"] == 1
    assert tail["commit_ns"] == slow["end_ns"] - slow["start_ns"]
    assert sum(tail["phase_totals_ns"].values()) == tail["commit_ns"]
    for key, value in slow["phases_ns"].items():
        assert tail["phase_totals_ns"][key] == value

    # 101 successes select two calls. The earlier of two tied calls wins.
    def sample(duration, field):
        phases = dict.fromkeys(first["phases_ns"], 0)
        phases[field] = duration
        return dict(first, phases_ns=phases, start_ns=0, end_ns=duration)

    attempts = [sample(1, "reserve_lock")] * 98 + [
        sample(10, "heap_sync"), sample(10, "wal_sync"), sample(20, "publish_lock")
    ]
    tail = phase_summary(attempts)["slowest_1pct"]
    assert tail["samples"] == 2 and tail["commit_ns"] == 30
    assert tail["phase_totals_ns"]["heap_sync"] == 10
    assert tail["phase_totals_ns"]["wal_sync"] == 0

    for value in (None, -1, True, 1.0, first["end_ns"] - first["start_ns"] + 1):
        bad = copy.deepcopy(report)
        bad["attempts"][0]["phases_ns"]["heap_sync"] = value
        expect_rejection(bad, f"invalid heap sync {value!r}")
    stalled["phases_ns"]["publish_lock"] = 0
    expect_rejection(report, "publication on a rejected write")


def main(normal_path, deferred_path):
    legacy_path = Path(__file__).parent / "fixtures" / "sustained-v1.json"
    legacy = json.loads(legacy_path.read_text(encoding="utf-8"))
    assert legacy["schema_version"] == 1
    check(legacy)

    normal = json.loads(normal_path.read_text(encoding="utf-8"))
    deferred = json.loads(deferred_path.read_text(encoding="utf-8"))
    for report, mode in ((normal, False), (deferred, True)):
        assert report["schema_version"] == 2
        assert report["metadata"]["profile"] == "smoke"
        assert report["defer_maintenance"] is mode
        check(report)

    for version in (4, True, 1.0):
        expect_rejection(dict(legacy, schema_version=version), f"schema version {version!r}")

    backlog = deferred["backlog_at_stop"]
    for field in ("memtable_entries", "l0_tables", "l1_tables"):
        invalid = {**backlog, field: backlog[field] + 1}
        expect_rejection(dict(deferred, backlog_at_stop=invalid), f"invalid deferred {field}")

    bad = copy.deepcopy(deferred)
    bad["maintenance"][0]["start_ns"] = deferred["foreground_ns"] - 1
    expect_rejection(bad, "early deferred maintenance")
    bad = copy.deepcopy(deferred)
    bad["stages"]["l0_to_l1"]["completed_by_foreground_end"] += 1
    expect_rejection(bad, "incorrect stage completion count")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without Python optimization to enable checks")
    _, normal_file, deferred_file, timed_stall_file = sys.argv
    main(Path(normal_file), Path(deferred_file))
    check_timed_stall(Path(timed_stall_file))
