"""Validate group-commit reports from a fresh local database."""

import argparse
import json
import math
import sys
from bisect import bisect_left
from collections import Counter, defaultdict
from pathlib import Path

if __package__:
    from .check_sustained_benchmark import PHASES, check_latency
else:
    from check_sustained_benchmark import PHASES, check_latency

SYNC_LOCKS = ("sync_heap_lock", "sync_wal_lock")
SYNC_IO = ("heap_sync", "wal_sync")
LEADER_ONLY = (*SYNC_LOCKS, "sync_coverage", *SYNC_IO)
APPEND = ("heap_write_lock", "heap_write", "wal_append_lock", "wal_append", "group_join")
PUBLISH = ("publish_lock", "publish")
AFTER_RESERVATION = (*APPEND, *SYNC_LOCKS, *SYNC_IO, *PUBLISH)
RESERVATION_WINDOWS = ("reserve_lock", "reserve", *AFTER_RESERVATION)
WINDOWS = {
    2: ("reserve_lock", *AFTER_RESERVATION),
    3: RESERVATION_WINDOWS,
    4: RESERVATION_WINDOWS,
    5: RESERVATION_WINDOWS,
    6: ("reserve_lock", "reserve", *APPEND, *LEADER_ONLY, *PUBLISH),
}


def last_protected_op(windows):
    if windows["wal_sync"] is not None:
        return "wal_sync"
    return "sync_coverage" if "sync_coverage" in windows else "sync_wal_lock"


def check_windows(call, held, version):
    windows = call["windows"]
    expected = WINDOWS[version]
    assert isinstance(windows, dict) and windows.keys() == set(expected), "invalid commit windows"
    reused = version >= 5 and call["group"]["leader"] and windows["heap_sync"] is None
    previous = call["start_ns"]
    for name in expected:
        span = windows[name]
        if name in LEADER_ONLY and not call["group"]["leader"]:
            assert span is None, f"follower executed {name}"
            continue
        if reused and name in SYNC_IO:
            assert span is None, "partial sync pair"
            continue
        assert isinstance(span, dict) and span.keys() == {"start_ns", "end_ns"}, name
        start, end = span["start_ns"], span["end_ns"]
        assert type(start) is int and type(end) is int, name
        assert previous <= start <= end <= call["end_ns"], f"misordered {name}"
        previous = end

    # Only the interval after acquisition and before the last protected
    # operation ends is known to be inside the critical section.
    def record(lock, acquisition, last):
        start = windows[acquisition]["end_ns"]
        end = windows[last]["end_ns"]
        held[lock].append((start, end))

    if "reserve" in windows:
        record("writer", "reserve_lock", "reserve")
    record("heap", "heap_write_lock", "heap_write")
    record("wal", "wal_append_lock", "wal_append")
    record("writer", "publish_lock", "publish")
    if call["group"]["leader"]:
        last = last_protected_op(windows)
        record("heap", "sync_heap_lock", last)
        record("wal", "sync_wal_lock", last)


def check_events(calls, leader, previous):
    events = leader["events"]
    opened, closed = events["opened_ns"], events["closed_ns"]
    windows = leader["windows"]
    join = windows["group_join"]
    assert type(opened) is int and join["start_ns"] <= opened <= join["end_ns"], "invalid epoch open"
    last = windows[last_protected_op(windows)]
    assert type(closed) is int and last["end_ns"] <= closed <= windows["publish_lock"]["start_ns"], (
        "invalid epoch close"
    )
    if previous is not None:
        assert previous["closed_ns"] <= opened, "epoch opened before previous close"
    for call in calls:
        event = call["events"]
        wait = call["windows"]["group_join"]
        if call is not leader:
            assert event["opened_ns"] is None and event["closed_ns"] is None, "follower led an epoch"
            assert closed <= wait["end_ns"], "follower returned before epoch close"
        elif event["queued_for"] is None and event["queued_ns"] is None:
            continue

        target, queued = event["queued_for"], event["queued_ns"]
        assert type(target) is int and target == call["group"]["epoch"], "wrong queue target"
        assert type(queued) is int and wait["start_ns"] <= queued <= wait["end_ns"], "invalid queue time"
        assert previous is not None and previous["opened_ns"] <= queued <= previous["closed_ns"], (
            "writer queued outside the preceding epoch"
        )
    return events


def check_coverage(report, groups):
    # The benchmark uses one fresh WAL without rotation. Byte order breaks clock ties.
    appends = sorted(report["calls"], key=lambda c: c["events"]["wal_end"])
    ends = [c["events"]["wal_end"] for c in appends]
    assert len(set(ends)) == len(ends), "duplicate WAL end"
    for left, right in zip(appends, appends[1:]):
        assert left["windows"]["wal_append"]["end_ns"] <= right["windows"]["wal_append_lock"]["end_ns"], (
            "WAL positions disagree with append order"
        )

    covered = pairs = 0
    for epoch in range(1, len(groups) + 1):
        calls = groups[epoch]
        leader = next(c for c in calls if c["group"]["leader"])
        windows = leader["windows"]
        end = leader["events"]["durable_end"]
        assert type(end) is int and end >= covered, "invalid durable WAL end"
        assert all(c["events"]["wal_end"] <= end for c in calls), "uncovered WAL append"
        i = bisect_left(ends, end)
        assert i < len(ends) and ends[i] == end, "durable end is not a batch boundary"
        cut = windows["sync_wal_lock"]["end_ns"]
        assert appends[i]["windows"]["wal_append"]["end_ns"] <= cut, "covered a later append"
        if i + 1 < len(ends):
            assert cut <= appends[i + 1]["windows"]["wal_append_lock"]["end_ns"], "missed a prior append"
        if windows["wal_sync"] is None:
            assert end == covered, "reused sync advanced the durable end"
        else:
            assert end > covered, "sync repeated a durable prefix"
            pairs += 1
        covered = end
    assert type(report["sync_pairs"]) is int and report["sync_pairs"] == pairs
    assert type(report["reused_groups"]) is int and report["reused_groups"] == len(groups) - pairs


def check_sync(calls, previous, version):
    leaders = [c for c in calls if c["group"]["leader"]]
    assert len(leaders) == 1, "expected one sync leader per epoch"
    if version >= 4:
        return check_events(calls, leaders[0], previous)
    leader = leaders[0]["windows"]
    joined = leader["group_join"]["end_ns"]
    if previous is not None:
        assert previous["wal_sync"]["end_ns"] <= joined, "leader joined before the previous sync finished"
    end = leader["wal_sync"]["end_ns"]
    for call in calls:
        if not call["group"]["leader"]:
            wait = call["windows"]["group_join"]
            # Older reports only bound the close by the start of publication.
            assert previous is not None and wait["start_ns"] <= previous["publish_lock"]["start_ns"], (
                "follower joined after the preceding leader began publication"
            )
            assert wait["start_ns"] <= joined, "follower arrived after leader selection"
            assert wait["end_ns"] >= end, "follower returned before WAL sync"
    return leader


def phase_summary(calls):
    def elapsed(call):
        return call["end_ns"] - call["start_ns"]

    def summarize(group):
        total = sum(map(elapsed, group))
        times = dict.fromkeys(group[0]["windows"], 0)
        for call in group:
            for name, window in call["windows"].items():
                if window is not None:
                    times[name] += window["end_ns"] - window["start_ns"]
        times["other"] = total - sum(times.values())
        return {"samples": len(group), "commit_ns": total, "phase_totals_ns": times}

    ranked = sorted(calls, key=lambda c: (-elapsed(c), c["key_index"]))
    return {"all": summarize(calls), "slowest_1pct": summarize(ranked[:(len(calls) + 99) // 100])}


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
    version = report["schema_version"]
    assert type(version) is int and version in (1, *WINDOWS)
    writers = report["writers"]
    assert type(writers) is int and 1 <= writers <= 64
    count = {"smoke": 512, "standard": 20_000}[report["metadata"]["profile"]]
    assert type(report["verified_after_reopen"]) is int
    assert len(report["calls"]) == report["verified_after_reopen"] == count
    groups = defaultdict(list)
    held = defaultdict(list)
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
        if version in WINDOWS:
            assert "windows" in call and "phases_ns" not in call
            check_windows(call, held, version)
        else:
            assert "phases_ns" in call and "windows" not in call
        if version >= 4:
            events = call.get("events")
            fields = {"queued_for", "queued_ns", "opened_ns", "closed_ns"}
            if version >= 5:
                fields.update(("wal_end", "durable_end"))
            assert isinstance(events, dict) and events.keys() == fields, "invalid group events"
            if version >= 5:
                assert type(events["wal_end"]) is int and events["wal_end"] > 0, "invalid WAL end"
                if not call["group"]["leader"]:
                    assert events["durable_end"] is None, "follower supplied durable end"
        else:
            assert "events" not in call, "group events require schema 4"
        groups[epoch].append(call)
        last_end[w], last_epoch[w] = end, epoch
        durations.append(end - start)

    n = len(groups)
    assert set(groups) == set(range(1, n + 1)), "missing sync epoch"
    assert len(groups[1]) == 1, "first writer must lead alone"
    for lock, spans in held.items():
        spans.sort()
        for (_, end), (start, _) in zip(spans, spans[1:]):
            assert end <= start, f"overlapping {lock} critical sections"
    if version in WINDOWS:
        previous = None
        for epoch in range(1, n + 1):
            previous = check_sync(groups[epoch], previous, version)
        if version >= 5:
            check_coverage(report, groups)
    else:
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
    parser.add_argument("--phase-summary", action="store_true", help="Show timeline phase totals")
    args = parser.parse_args()
    data = json.loads(args.report.read_text(encoding="utf-8"))
    if args.writers is not None:
        assert data["writers"] == args.writers
    output = {"groups_by_write_count": check(data)}
    if args.phase_summary:
        if data["schema_version"] not in WINDOWS:
            parser.error("--phase-summary requires group-commit schema 2 or later")
        output.update(phase_summary(data["calls"]))
    print(json.dumps(output, indent=2))
