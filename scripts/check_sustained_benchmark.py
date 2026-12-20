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
    samples.sort()
    n = len(samples)
    assert summary["samples"] == n
    for label, rank in (("p50", 500), ("p95", 950), ("p99", 990), ("p999", 999)):
        if rank == 999 and n < 1000:
            assert summary[label] is None
        else:
            assert summary[label] == samples[(rank * n - 1) // 1000] / 1000, label


def check(report, *, require_maintenance_before_stop=False):
    assert report["name"] == "sustained-compaction"
    assert report["schema_version"] == 1
    attempts = report["attempts"]
    count = {"smoke": 512, "standard": 20_000}[report["metadata"]["profile"]]
    rate = report["offered_writes_per_sec"]
    assert count == len(attempts) == report["verified_after_reopen"]
    assert report["offer_window_ns"] == count * 10**9 // rate

    commit, scheduled = [], []
    previous = outstanding = 0
    for i, op in enumerate(attempts):
        due = i * 10**9 // rate
        assert op["scheduled_ns"] == due
        assert max(previous, due) <= op["start_ns"] <= op["end_ns"]
        previous = op["end_ns"]
        outstanding += previous > report["offer_window_ns"]
        if not op["stalled"]:
            commit.append(previous - op["start_ns"])
            scheduled.append(previous - due)

    success = len(commit)
    assert report["successful_writes"] == success
    assert report["write_stalls"] == count - success
    assert report["outstanding_at_window_end"] == outstanding
    assert report["logical_bytes"] == success * (len("sustained:00000000") + 128)
    check_latency(report["commit_us"], commit)
    check_latency(report["scheduled_to_finish_us"], scheduled)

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
        assert stage["completed_before_last_commit"] == sum(
            e["end_ns"] <= previous for e in calls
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
    args = parser.parse_args()
    check(
        json.loads(args.report.read_text(encoding="utf-8")),
        require_maintenance_before_stop=args.require_maintenance_before_stop,
    )
