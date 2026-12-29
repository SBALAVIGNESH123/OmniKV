"""Recompute latency and check recovery coverage from one local Raft run."""

import argparse
import json
import math
from itertools import accumulate
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_latency(samples, reported):
    samples.sort()
    for name, rank in (("p50", 500), ("p99", 990), ("p999", 999), ("max", 1000)):
        expected = samples[(len(samples) * rank - 1) // 1000]
        require(reported[name] == expected, f"incorrect {name}")


def peak_overlap(intervals):
    events = []
    for start, end in intervals:
        if start < end:
            events.extend(((start, 1), (end, -1)))
    return max(accumulate(delta for _, delta in sorted(events)), default=0)


def waited_at_capacity(holds, spans, slots):
    for send in holds:
        if not send["was_pending"]:
            continue
        queued, acquired = send["queued_ns"], send["acquired_ns"]
        during_wait = ((max(queued, start), min(acquired, end))
                       for peer, intervals in spans.items() if peer != send["peer"]
                       for start, end in intervals)
        if peak_overlap(during_wait) == slots:
            return True
    return False


def request_times(peer, schema):
    if schema == 4:
        return [request["at_ns"] for request in peer["requests"]]
    return peer["request_ns"]


def check_attempts(report, learners):
    attempts = {}
    for send in report["transfers"]:
        ident = send["attempt_id"]
        require(("requests_prepared" in send) != ("requests_started" in send),
                "expected one prepared request count")
        count = send.get("requests_prepared", send.get("requests_started"))
        require(type(ident) is int and 1 <= ident <= len(report["transfers"])
                and ident not in attempts, "invalid or duplicate attempt id")
        require(type(count) is int and count >= 0, "invalid request count")
        require(send["outcome"] in ("completed", "failed", "higher_vote", "cancelled"),
                "unknown transfer outcome")
        attempts[ident] = (send, count)

    observed = set()
    completed = {}
    for peer in report["peers"][:learners]:
        for request in peer["requests"]:
            ident, sequence = request["attempt_id"], request["sequence"]
            require(type(ident) is int and ident in attempts, "unknown request attempt")
            send, count = attempts[ident]
            require(send["peer"] == peer["id"], "request belongs to a different learner")
            require(type(sequence) is int and 1 <= sequence <= count,
                    "invalid request sequence")
            require((ident, sequence) not in observed, "duplicate request")
            observed.add((ident, sequence))
            require(send["acquired_ns"] <= request["at_ns"], "request before acquisition")
            if sequence == count and send["outcome"] in ("completed", "higher_vote"):
                require(request["at_ns"] < send["finished_ns"], "reply before final request")

    for ident, (send, count) in attempts.items():
        if send["outcome"] in ("completed", "higher_vote"):
            require(count > 0, "invalid request count")
            # A send already in progress can have reached the receiver before tracing began.
            if send["acquired_ns"] >= 0:
                require((ident, count) in observed, "missing final request")
            if send["outcome"] == "completed" and (ident, count) in observed:
                completed.setdefault(send["peer"], []).append(send)
    require(len(completed) == learners, "missing completed transfer with an observed final request")
    for peer, sends in completed.items():
        if "writes" in report:
            covered = any(
                send["acquired_ns"] <= w["start_ns"] < w["finish_ns"] <= send["finished_ns"]
                for send in sends for w in report["writes"]
            )
            require(covered, f"no full write during a completed snapshot send to learner {peer}")


def check_transfers(report, learners, slots, require_coverage=False):
    schema = report.get("schema", 3)
    spans = {peer: [] for peer in range(5, 5 + learners)}
    holds = report["transfers"]
    for attempt in holds:
        peer = attempt["peer"]
        queued, acquired, finished = (attempt[k] for k in ("queued_ns", "acquired_ns", "finished_ns"))
        require(type(peer) is int and peer in spans, "transfer to unexpected learner")
        require(all(type(t) is int for t in (queued, acquired, finished))
                and queued <= acquired < finished and (schema == 4 or finished > 0), "invalid transfer times")
        if schema == 4 or require_coverage or "was_pending" in attempt:
            require(type(attempt.get("was_pending")) is bool, "missing or invalid was_pending")
        spans[peer].append((acquired, finished))
    peak = peak_overlap(span for group in spans.values() for span in group)
    require(peak <= slots, "snapshot slot limit exceeded")
    for peer in report["peers"][:learners]:
        intervals = spans[peer["id"]]
        require(peak_overlap(intervals) == 1, "missing or overlapping sends to learner")
        times = request_times(peer, schema)
        require(all(type(t) is int and t >= 0 for t in times), "invalid request timestamp")
        if schema == 3:
            require(any(start <= t < end for start, end in intervals for t in times),
                    "no request during transfer")
    if schema == 4:
        check_attempts(report, learners)
        holds = [s for s in holds if s["finished_ns"] > 0]
        spans = {peer: [(a, b) for a, b in intervals if b > 0] for peer, intervals in spans.items()}
        peak = peak_overlap((s["acquired_ns"], s["finished_ns"]) for s in holds)
    if require_coverage:
        require(peak == slots, "configured snapshot capacity was not reached")
        if slots < learners:
            require(waited_at_capacity(holds, spans, slots),
                    "no learner waited while other learners held all slots")
    return peak


def slot_summary(holds):
    waits = [s["acquired_ns"] - s["queued_ns"] for s in holds]
    pending = sum(s["was_pending"] for s in holds) if all("was_pending" in s for s in holds) else "unknown"
    return (f"slot holds={len(holds)}, queued={pending}, positive waits={sum(w > 0 for w in waits)}, "
            f"max wait ns={max(waits, default=0)}")


def check(report, learners, expected_profile=None, writers=1, slots=2, learner_count=3,
          require_coverage=False):
    schema = report.get("schema")
    require(type(schema) is int and schema in (2, 3, 4), "expected recovery report schema 2, 3 or 4")
    debug = report.get("debug_assertions")
    require(type(debug) is bool, "missing or invalid debug_assertions")
    profile = "smoke" if debug else "benchmark"
    require(report.get("profile") == profile, "inconsistent measurement profile")
    if expected_profile is not None:
        require(profile == expected_profile, f"expected {expected_profile} profile")
    load = report["workload"]
    if schema == 2:
        require(not require_coverage, "schema 2 has no slot timings")
        require((writers, slots, learner_count) == (1, 2, 3)
                and not {"writers", "slots", "learner_count"}.intersection(load),
                "schema 2 requires the original topology")
    else:
        for field, expected in (("writers", writers), ("slots", slots), ("learner_count", learner_count)):
            require(type(load.get(field)) is int and load[field] == expected, f"wrong {field}")
        require(slots in (1, 2, 4) and learner_count in (3, 4), "invalid topology")
    for field, low, high in (
        ("recovering", 0, learner_count), ("writes", 2, 100_000), ("rate", 1, 10_000),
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
    require(1 <= writers <= min(len(writes), 32), "invalid writer count")
    previous = [0] * writers
    groups = [[] for _ in previous]
    dispatched = list(accumulate((w["start_ns"] for w in writes), max))
    for i, write in enumerate(writes):
        ident = write["id"] if schema >= 3 else i
        require(type(ident) is int and 0 <= ident < len(writes), "invalid write id")
        worker = ident % writers
        require(ident == worker + len(groups[worker]) * writers, "write missing or out of order")
        due = ident * 10**9 // rate
        start, end = write["start_ns"], write["finish_ns"]
        require(write["scheduled_ns"] == due, f"write {i} off schedule")
        require(max(due, previous[worker]) <= start and dispatched[i] <= end,
                f"invalid timing at write {i}")
        require(write["index"] == base + i + 1, f"unexpected log index at write {i}")
        calls.append(end - start)
        scheduled.append(end - due)
        groups[worker].append(i)
        previous[worker] = end
    if schema >= 3:
        require(len(report["per_writer"]) == writers, "missing writer statistics")
        for group, stats in zip(groups, report["per_writer"]):
            require(stats["count"] == len(group), "incorrect writer count")
            check_latency([calls[i] for i in group], stats["call_ns"])
            check_latency([scheduled[i] for i in group], stats["scheduled_to_finish_ns"])
    finished = max(previous)
    check_latency(calls, report["call_ns"])
    check_latency(scheduled, report["scheduled_to_finish_ns"])
    elapsed = max(finished, (len(writes) * 10**9 + rate - 1) // rate)
    require(elapsed == report["elapsed_ns"], "bad elapsed time")
    require(math.isclose(len(writes) * 10**9 / elapsed, report["acknowledged_per_sec"]),
            "incorrect throughput")

    samples = report["samples"]
    peers = report["peers"]
    require([p["id"] for p in peers] == list(range(5, 5 + learner_count)), "unexpected membership")
    require(len(samples["progress"]) == learner_count and samples["count"] > 0, "missing samples")
    require(0 <= samples["active_max"] <= min(slots, learners), "invalid active count")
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
            require(progress["first_write_ns"] >= finished, "sample before writer finished")
        require(writes[0]["start_ns"] <= progress["first_write_ns"]
                <= progress["caught_up_ns"] <= progress["last_write_ns"],
                "invalid progress times")
        require(dispatched[index - base - 1] <= progress["caught_up_ns"]
                and dispatched[-1] <= progress["last_write_ns"],
                "applied before dispatch")
        times = request_times(peer, schema)
        raw, initial = peer["raw_replies"], peer["json_requests"]
        body = peer["max_raw_body_bytes"]
        if recovering:
            require(raw > 0 and initial > 0 and raw + initial <= len(times), "missing frames")
            first_raw = min(chunk, size) - initial_bytes
            largest = max(first_raw, min(chunk, size - chunk))
            require(0 < largest < body <= largest + 65537, "unexpected raw body size")
            require(times == sorted(times) and 0 <= times[0] < times[-1], "bad request times")
            between = sum(times[0] <= w["start_ns"] and w["finish_ns"] <= times[-1]
                          for w in writes)
            require(between == peer["writes_between_requests"], "incorrect writes_between_requests")
            if schema < 4:
                require(between > 0, "invalid recovery overlap")
        else:
            require(not times and raw == initial == body == peer["writes_between_requests"] == 0,
                    "snapshot on healthy learner")
    active = check_transfers(report, learners, slots, require_coverage) if schema >= 3 else None
    return peak_overlap((w["start_ns"], w["finish_ns"]) for w in writes), active


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--learners", type=int, required=True, choices=range(5))
    parser.add_argument("--learner-count", type=int, default=3, choices=(3, 4))
    parser.add_argument("--slots", type=int, default=2, choices=(1, 2, 4))
    parser.add_argument("--writers", type=int, default=1)
    parser.add_argument("--require-concurrent", action="store_true")
    parser.add_argument("--require-slot-coverage", action="store_true")
    parser.add_argument("--require-attempts", action="store_true")
    parser.add_argument("--expect-profile", choices=("smoke", "benchmark"))
    args = parser.parse_args()
    data = json.loads(args.report.read_text(encoding="utf-8"))
    try:
        if args.require_attempts:
            require(data.get("schema") == 4, "schema 4 attempt trace required")
        peak, active = check(data, args.learners, args.expect_profile, args.writers,
                             args.slots, args.learner_count, args.require_slot_coverage)
        if args.require_concurrent:
            require(peak > 1, "no overlapping write calls")
    except (KeyError, TypeError, ValueError, IndexError) as error:
        parser.error(f"invalid recovery report: {error}")
    print(f"Verified {args.report} ({data['profile']}) peak write calls={peak}")
    if active is not None:
        holds = [s for s in data["transfers"] if s["finished_ns"] > 0]
        print(f"Peak active sends={active}, {slot_summary(holds)}")
        if data["schema"] == 4:
            counts = [f"{name}={sum(s['outcome'] == name for s in holds)}"
                      for name in ("completed", "failed", "higher_vote", "cancelled")]
            print("Sender outcomes: " + ", ".join(counts))
