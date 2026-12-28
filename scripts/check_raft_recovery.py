"""Recompute latency and check recovery coverage from one local Raft run."""

import argparse
import json
import math
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_latency(samples, reported):
    samples.sort()
    for name, rank in (("p50", 500), ("p99", 990), ("p999", 999), ("max", 1000)):
        expected = samples[(len(samples) * rank - 1) // 1000]
        require(reported[name] == expected, f"incorrect {name}")


def check(report, learners, expected_profile=None):
    require(report.get("schema") == 2, "expected recovery report schema 2")
    debug = report.get("debug_assertions")
    require(type(debug) is bool, "missing or invalid debug_assertions")
    profile = "smoke" if debug else "benchmark"
    require(report.get("profile") == profile, "inconsistent measurement profile")
    if expected_profile is not None:
        require(profile == expected_profile, f"expected {expected_profile} profile")
    load = report["workload"]
    for field, low, high in (
        ("recovering", 0, 3), ("writes", 2, 100_000), ("rate", 1, 10_000),
        ("seed_rows", 1, 1024), ("chunk_kib", 64, 4096), ("delay_ms", 0, 1000),
        ("timeout_secs", 1, 86_400),
    ):
        value = load.get(field)
        require(type(value) is int and low <= value <= high, f"invalid workload {field}")
    require(type(load.get("sample_during_writes")) is bool, "invalid sampling mode")
    require(load["recovering"] == learners, "wrong learner count")
    writes = report["writes"]
    rate = load["rate"]
    base = report["snapshot_index"]
    require(len(writes) == load["writes"], "wrong write count")
    size = report["snapshot_bytes"]
    chunk = load["chunk_kib"] * 1024
    initial_bytes = min(chunk, 256 * 1024)
    require(type(base) is int and base > 0 and type(size) is int and size > 0, "missing snapshot")
    require(not learners or size > initial_bytes, "snapshot too small for raw frames")

    calls, scheduled = [], []
    previous = 0
    for i, write in enumerate(writes):
        due = i * 10**9 // rate
        start, end = write["start_ns"], write["finish_ns"]
        require(write["scheduled_ns"] == due, f"write {i} off schedule")
        require(max(due, previous) <= start <= end, f"invalid timing at write {i}")
        require(write["index"] == base + i + 1, f"unexpected log index at write {i}")
        calls.append(end - start)
        scheduled.append(end - due)
        previous = end
    check_latency(calls, report["call_ns"])
    check_latency(scheduled, report["scheduled_to_finish_ns"])
    elapsed = max(previous, (len(writes) * 10**9 + rate - 1) // rate)
    require(elapsed == report["elapsed_ns"], "bad elapsed time")
    require(math.isclose(len(writes) * 10**9 / elapsed, report["acknowledged_per_sec"]),
            "incorrect throughput")

    samples = report["samples"]
    peers = report["peers"]
    require([p["id"] for p in peers] == [5, 6, 7], "unexpected membership")
    require(len(samples["progress"]) == 3 and samples["count"] > 0, "missing samples")
    require(0 <= samples["active_max"] <= min(2, learners), "invalid active count")
    require(0 <= samples["waiting_max"] <= learners, "invalid queue count")
    require(samples["buffer_bytes_max"] >= report["snapshot_bytes"], "missing snapshot buffer")
    rss, peak = samples["rss_kib_max"], samples["process_hwm_kib"]
    require(rss is None or rss > 0, "invalid RSS")
    require(peak is None or peak >= (rss or 1), "invalid process high-water mark")
    for i, (peer, progress) in enumerate(zip(peers, samples["progress"])):
        recovering = i < learners
        require(peer["recovering"] is recovering, "wrong recovery target")
        index = progress.get("caught_up_index")
        require(index is not None, "missing catch-up index")
        require(type(index) is int, "invalid catch-up index")
        require(base < index <= base + len(writes), "bad catch-up index")
        for field in ("first_write_ns", "caught_up_ns", "last_write_ns"):
            require(type(progress.get(field)) is int, f"missing or invalid {field}")
        if not load["sample_during_writes"]:
            require(progress["first_write_ns"] >= previous, "sample before writer finished")
        require(writes[0]["start_ns"] <= progress["first_write_ns"]
                <= progress["caught_up_ns"] <= progress["last_write_ns"],
                "invalid progress times")
        require(writes[index - base - 1]["start_ns"] <= progress["caught_up_ns"]
                and writes[-1]["start_ns"] <= progress["last_write_ns"],
                "applied before dispatch")
        times = peer["request_ns"]
        raw, initial = peer["raw_replies"], peer["json_requests"]
        body = peer["max_raw_body_bytes"]
        if recovering:
            require(raw > 0 and initial > 0 and raw + initial <= len(times), "missing frames")
            first_raw = min(chunk, size) - initial_bytes
            largest = max(first_raw, min(chunk, size - chunk))
            require(0 < largest < body <= largest + 65537, "unexpected raw body size")
            require(times == sorted(times) and 0 <= times[0] < times[-1], "bad request times")
            overlap = sum(times[0] <= w["start_ns"] and w["finish_ns"] <= times[-1]
                          for w in writes)
            require(overlap > 0 and overlap == peer["writes_between_requests"],
                    "invalid recovery overlap")
        else:
            require(not times and raw == initial == body == peer["writes_between_requests"] == 0,
                    "snapshot on healthy learner")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--learners", type=int, required=True, choices=range(4))
    parser.add_argument("--expect-profile", choices=("smoke", "benchmark"))
    args = parser.parse_args()
    data = json.loads(args.report.read_text(encoding="utf-8"))
    check(data, args.learners, args.expect_profile)
    print(f"Verified {args.report} ({data['profile']}) with {args.learners} recovering learners")
