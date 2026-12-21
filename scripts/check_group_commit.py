"""Validate group-commit reports from a fresh local database."""

import argparse
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path

if __package__:
    from .check_sustained_benchmark import PHASES, check_latency
else:
    from check_sustained_benchmark import PHASES, check_latency


def check_group(calls, previous_sync_end=0):
    """Return the earliest possible sync completion for this epoch."""
    leaders = [call for call in calls if call["group"]["leader"]]
    assert len(leaders) == 1, "expected one sync leader per epoch"
    for call in calls:
        phases = call["phases_ns"]
        assert phases.keys() == set(PHASES)
        for key, value in phases.items():
            if key in ("heap_sync", "wal_sync") and not call["group"]["leader"]:
                assert value is None, "a follower cannot perform the sync"
            else:
                assert type(value) is int and value >= 0, f"invalid {key}"
        assert sum(v for v in phases.values() if v is not None) <= call["end_ns"] - call["start_ns"]
    leader = leaders[0]
    phases = leader["phases_ns"]
    sync = phases["heap_sync"] + phases["wal_sync"]
    # A leader can spend part of group_join waiting for the preceding sync.
    ready = leader["start_ns"] + phases["reserve_lock"] + phases["group_join"]
    last_reservation = max(c["start_ns"] + c["phases_ns"]["reserve_lock"] for c in calls)
    sync_end = max(previous_sync_end, ready, last_reservation) + sync
    for call in calls:
        assert sync_end + call["phases_ns"]["publish_lock"] <= call["end_ns"], (
            f"epoch {call['group']['epoch']} cannot finish syncing before publication"
        )
        if not call["group"]["leader"]:
            assert call["phases_ns"]["group_join"] >= sync, "follower missed the covering sync"
    return sync_end


def check(report):
    assert report["name"] == "group-commit"
    assert type(report["schema_version"]) is int and report["schema_version"] == 1
    writers = report["writers"]
    assert type(writers) is int and 1 <= writers <= 64
    count = {"smoke": 512, "standard": 20_000}[report["metadata"]["profile"]]
    assert type(report["verified_after_reopen"]) is int
    assert len(report["calls"]) == report["verified_after_reopen"] == count
    groups = defaultdict(list)
    last_end = [0] * writers
    last_epoch = [0] * writers
    durations = []
    for i, call in enumerate(sorted(report["calls"], key=lambda c: c["key_index"])):
        assert type(call["key_index"]) is int and call["key_index"] == i, "missing or repeated key"
        w = call["writer"]
        assert type(w) is int and w == i % writers
        start, end = call["start_ns"], call["end_ns"]
        assert type(start) is int and type(end) is int and last_end[w] <= start <= end
        epoch = call["group"]["epoch"]
        assert type(epoch) is int and epoch > last_epoch[w], "writer reused an epoch"
        assert type(call["group"]["leader"]) is bool
        groups[epoch].append(call)
        last_end[w], last_epoch[w] = end, epoch
        durations.append(end - start)

    n = len(groups)
    assert set(groups) == set(range(1, n + 1)), "missing sync epoch"
    assert len(groups[1]) == 1, "first writer must lead alone"
    sync_end = 0
    for epoch in range(1, n + 1):
        sync_end = check_group(groups[epoch], sync_end)
    assert type(report["sync_groups"]) is int and report["sync_groups"] == n
    assert type(report["followers"]) is int and report["followers"] == count - n
    assert type(report["writes_per_group"]) in (float, int)
    assert math.isclose(report["writes_per_group"], count / n)
    assert type(report["elapsed_ns"]) is int and report["elapsed_ns"] == max(last_end) > 0
    assert type(report["writes_per_sec"]) in (float, int)
    assert math.isclose(report["writes_per_sec"], count * 10**9 / max(last_end))
    check_latency(report["commit_us"], durations)
    return dict(sorted(Counter(map(len, groups.values())).items()))


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without Python optimization to enable checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--writers", type=int, help="Require the requested writer count")
    args = parser.parse_args()
    data = json.loads(args.report.read_text(encoding="utf-8"))
    if args.writers is not None:
        assert data["writers"] == args.writers
    print(json.dumps({"groups_by_write_count": check(data)}))
