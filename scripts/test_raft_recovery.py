import unittest

from check_raft_recovery import check, check_transfers, peak_overlap, slot_summary


def latency(low, high):
    return {"p50": low, "p99": high, "p999": high, "max": high}


def control():
    # Writer 1 commits first but receives its reply last.
    writes = [
        dict(id=1, index=11, scheduled_ns=100_000, start_ns=101_000, finish_ns=300_000),
        dict(id=0, index=12, scheduled_ns=0, start_ns=120_000, finish_ns=130_000),
    ]
    progress = dict(first_write_ns=140_000, caught_up_ns=140_000,
                    last_write_ns=140_000, caught_up_index=12)
    return dict(
        schema=3, profile="smoke", debug_assertions=True, transfers=[],
        workload=dict(writers=2, writes=2, rate=10_000, recovering=0, slots=2,
                      learner_count=3, seed_rows=1, chunk_kib=256, delay_ms=0,
                      timeout_secs=15, sample_during_writes=True),
        writes=writes, snapshot_index=10, snapshot_bytes=32_768,
        call_ns=latency(10_000, 199_000), scheduled_to_finish_ns=latency(130_000, 200_000),
        per_writer=[dict(count=1, call_ns=latency(c, c), scheduled_to_finish_ns=latency(s, s))
                    for c, s in [(10_000, 130_000), (199_000, 200_000)]],
        elapsed_ns=300_000, acknowledged_per_sec=2e9 / 300_000,
        samples=dict(progress=[progress.copy() for _ in range(3)], count=1, active_max=0,
                     waiting_max=0, buffer_bytes_max=32_768, rss_kib_max=None, process_hwm_kib=None),
        peers=[dict(id=i, recovering=False, request_ns=[], raw_replies=0, json_requests=0,
                    max_raw_body_bytes=0, writes_between_requests=0) for i in (5, 6, 7)],
    )


def traced_recovery():
    sends = [
        dict(peer=5, attempt_id=1, queued_ns=-6, acquired_ns=-5, finished_ns=-1,
             was_pending=False, outcome="cancelled", requests_prepared=1),
        dict(peer=5, attempt_id=2, queued_ns=1, acquired_ns=2, finished_ns=10,
             was_pending=False, outcome="completed", requests_prepared=3),
    ]
    arrivals = [dict(attempt_id=2, sequence=2, at_ns=4),
                dict(attempt_id=1, sequence=1, at_ns=5),
                dict(attempt_id=2, sequence=3, at_ns=8)]
    return dict(schema=4, transfers=sends, peers=[dict(id=5, requests=arrivals)])


class RecoveryTests(unittest.TestCase):
    def test_late_arrival_does_not_extend_completed_send(self):
        report = control()
        trace = traced_recovery()
        report.update(schema=4, transfers=trace["transfers"], snapshot_bytes=256 * 1024 + 100)
        report["samples"]["buffer_bytes_max"] = report["snapshot_bytes"]
        report["workload"]["recovering"] = 1
        for peer in report["peers"]:
            del peer["request_ns"]
            peer["requests"] = []
        arrivals = trace["peers"][0]["requests"]
        arrivals.append(dict(attempt_id=2, sequence=1, at_ns=12))
        report["peers"][0].update(recovering=True, requests=arrivals, json_requests=1,
                                  raw_replies=1, max_raw_body_bytes=150, writes_between_requests=1)
        report["writes"] = [
            dict(id=0, index=11, scheduled_ns=0, start_ns=10, finish_ns=11),
            dict(id=1, index=12, scheduled_ns=100_000, start_ns=101_000, finish_ns=300_000),
        ]
        report["call_ns"] = latency(1, 199_000)
        report["scheduled_to_finish_ns"] = latency(11, 200_000)
        report["per_writer"][0].update(call_ns=latency(1, 1), scheduled_to_finish_ns=latency(11, 11))

        with self.assertRaisesRegex(ValueError, "completed snapshot"):
            check(report, 1, writers=2)
        report["transfers"][1]["finished_ns"] = 11
        self.assertEqual(check(report, 1, writers=2), (1, 1))
        arrivals.pop()
        report["peers"][0]["writes_between_requests"] = 0
        self.assertEqual(check(report, 1, writers=2), (1, 1))

    def test_late_cancelled_request_during_retry(self):
        report = traced_recovery()
        report["transfers"].reverse()
        self.assertEqual(check_transfers(report, 1, 1), 1)
        report["peers"][0]["requests"][1]["attempt_id"] = 3
        with self.assertRaisesRegex(ValueError, "unknown request attempt"):
            check_transfers(report, 1, 1)

    def test_timed_out_request_can_arrive_after_a_successful_retry(self):
        report = traced_recovery()
        requests = report["peers"][0]["requests"]
        requests.append(dict(attempt_id=2, sequence=1, at_ns=12))
        self.assertEqual(check_transfers(report, 1, 1), 1)
        requests[-1]["sequence"] = 3
        with self.assertRaisesRegex(ValueError, "duplicate request"):
            check_transfers(report, 1, 1)

    def test_prepared_count_accepts_the_earlier_spelling_only_on_its_own(self):
        report = traced_recovery()
        send = report["transfers"][1]
        send["requests_started"] = send.pop("requests_prepared")
        self.assertEqual(check_transfers(report, 1, 1), 1)
        send["requests_prepared"] = 4
        with self.assertRaisesRegex(ValueError, "one prepared request count"):
            check_transfers(report, 1, 1)
        del send["requests_started"], send["requests_prepared"]
        with self.assertRaisesRegex(ValueError, "one prepared request count"):
            check_transfers(report, 1, 1)

    def test_final_request_can_predate_receiver_tracing(self):
        for outcome in ("completed", "higher_vote"):
            for finished in (-1, 0, 1):
                with self.subTest(outcome=outcome, finished=finished):
                    report = traced_recovery()
                    send = report["transfers"][0]
                    send.update(outcome=outcome, requests_prepared=2, finished_ns=finished)
                    self.assertEqual(check_transfers(report, 1, 1), 1)
                    send["requests_prepared"] = 1
                    with self.assertRaisesRegex(ValueError, "reply before final"):
                        check_transfers(report, 1, 1)

    def test_historical_completion_cannot_replace_recovery(self):
        report = traced_recovery()
        report["transfers"][0].update(outcome="completed", requests_prepared=2)
        report["transfers"][1]["outcome"] = "failed"
        with self.assertRaisesRegex(ValueError, "missing completed"):
            check_transfers(report, 1, 1)

    def test_incomplete_history_cannot_supply_write_coverage(self):
        report = traced_recovery()
        report["transfers"][0].update(outcome="completed", requests_prepared=2, finished_ns=1)
        report["writes"] = [dict(start_ns=0, finish_ns=1)]
        with self.assertRaisesRegex(ValueError, "no full write"):
            check_transfers(report, 1, 1)
        report["peers"][0]["requests"].insert(0, dict(attempt_id=1, sequence=2, at_ns=0))
        self.assertEqual(check_transfers(report, 1, 1), 1)

    def test_reply_requires_a_prepared_request_even_before_tracing(self):
        report = traced_recovery()
        report["peers"][0]["requests"].pop(1)
        for outcome in ("completed", "higher_vote"):
            report["transfers"][0].update(outcome=outcome, requests_prepared=0)
            with self.assertRaisesRegex(ValueError, "invalid request count"):
                check_transfers(report, 1, 1)

    def test_acquisition_at_trace_start_requires_final_request(self):
        report = traced_recovery()
        for outcome in ("completed", "higher_vote"):
            report["transfers"][0].update(outcome=outcome, requests_prepared=2,
                                          acquired_ns=0, finished_ns=1)
            with self.assertRaisesRegex(ValueError, "missing final request"):
                check_transfers(report, 1, 1)

    def test_completed_send_needs_its_final_request(self):
        report = traced_recovery()
        final = report["peers"][0]["requests"].pop()
        with self.assertRaisesRegex(ValueError, "missing final request"):
            check_transfers(report, 1, 1)
        final["at_ns"] = 10
        report["peers"][0]["requests"].append(final)
        with self.assertRaisesRegex(ValueError, "reply before final"):
            check_transfers(report, 1, 1)

    def test_request_identity_and_order(self):
        for changes, message in [
            ({"sequence": 0}, "invalid request sequence"),
            ({"sequence": True}, "invalid request sequence"),
            ({"sequence": 4}, "invalid request sequence"),
            ({"sequence": 3}, "duplicate request"),
            ({"at_ns": 1}, "before acquisition"),
            ({"attempt_id": True}, "unknown request attempt"),
        ]:
            with self.subTest(changes=changes):
                report = traced_recovery()
                report["peers"][0]["requests"][0].update(changes)
                with self.assertRaisesRegex(ValueError, message):
                    check_transfers(report, 1, 1)

    def test_attempt_outcomes(self):
        for changes, message in [
            ({"attempt_id": 1}, "duplicate attempt"),
            ({"attempt_id": 3}, "invalid or duplicate attempt"),
            ({"outcome": "unknown"}, "unknown transfer outcome"),
            ({"requests_prepared": -1}, "invalid request count"),
            ({"outcome": "failed"}, "missing completed"),
            ({"outcome": "higher_vote"}, "missing completed"),
            ({"outcome": "cancelled"}, "missing completed"),
        ]:
            with self.subTest(changes=changes):
                report = traced_recovery()
                report["transfers"][1].update(changes)
                with self.assertRaisesRegex(ValueError, message):
                    check_transfers(report, 1, 1)

    def test_request_cannot_borrow_another_learners_send(self):
        report = traced_recovery()
        report["transfers"].append(dict(report["transfers"][1], peer=6, attempt_id=3))
        report["peers"].append(dict(id=6, requests=[dict(attempt_id=2, sequence=3, at_ns=7)]))
        with self.assertRaisesRegex(ValueError, "different learner"):
            check_transfers(report, 2, 2)

    def test_schema_two_single_writer(self):
        report = control()
        report["schema"] = 2
        for key in ("transfers", "per_writer"):
            del report[key]
        for key in ("writers", "slots", "learner_count"):
            del report["workload"][key]
        report["writes"] = [
            dict(index=11, scheduled_ns=0, start_ns=0, finish_ns=10_000),
            dict(index=12, scheduled_ns=100_000, start_ns=101_000, finish_ns=300_000),
        ]
        report["scheduled_to_finish_ns"] = latency(10_000, 200_000)
        self.assertEqual(check(report, 0), (1, None))
        with self.assertRaisesRegex(ValueError, "no slot timings"):
            check(report, 0, require_coverage=True)

    def test_four_slots_must_be_reached_in_the_coverage_run(self):
        peers = [dict(id=i, request_ns=[i * 10]) for i in range(5, 9)]
        sends = [dict(peer=i, queued_ns=-1, acquired_ns=0, finished_ns=100, was_pending=False)
                 for i in range(5, 9)]
        report = dict(peers=peers, transfers=sends)
        self.assertEqual(check_transfers(report, 4, 4, require_coverage=True), 4)
        for send in sends:
            start = send["peer"] * 10
            send.update(queued_ns=start - 1, acquired_ns=start, finished_ns=start + 5)
        self.assertEqual(check_transfers(report, 4, 4), 1)
        with self.assertRaisesRegex(ValueError, "capacity was not reached"):
            check_transfers(report, 4, 4, require_coverage=True)

    def test_two_slots_require_a_wait_while_both_are_held(self):
        peers = [dict(id=i, request_ns=[t]) for i, t in zip(range(5, 9), (2, 3, 8, 13))]
        sends = [dict(peer=5, queued_ns=0, acquired_ns=0, finished_ns=5, was_pending=False),
                 dict(peer=6, queued_ns=1, acquired_ns=1, finished_ns=7, was_pending=False),
                 dict(peer=7, queued_ns=3, acquired_ns=7, finished_ns=12, was_pending=True),
                 dict(peer=8, queued_ns=12, acquired_ns=12, finished_ns=14, was_pending=False)]
        report = dict(peers=peers, transfers=sends)
        self.assertEqual(check_transfers(report, 4, 2, require_coverage=True), 2)
        for queued, pending in [(3, False), (5, True), (7, True)]:
            with self.subTest(queued=queued, pending=pending):
                sends[2].update(queued_ns=queued, was_pending=pending)
                self.assertEqual(check_transfers(report, 4, 2), 2)
                with self.assertRaisesRegex(ValueError, "no learner waited"):
                    check_transfers(report, 4, 2, require_coverage=True)

    def test_positive_duration_alone_does_not_prove_contention(self):
        peers = [dict(id=5, request_ns=[2]), dict(id=6, request_ns=[8])]
        sends = [dict(peer=5, queued_ns=-2, acquired_ns=-1, finished_ns=5, was_pending=False),
                 dict(peer=6, queued_ns=1, acquired_ns=6, finished_ns=9, was_pending=True)]
        report = dict(peers=peers, transfers=sends)
        self.assertEqual(check_transfers(report, 2, 1, require_coverage=True), 1)
        self.assertIn("queued=1, positive waits=2, max wait ns=5", slot_summary(sends))
        for queued, pending in [(5, True), (1, False)]:
            sends[1].update(queued_ns=queued, was_pending=pending)
            with self.assertRaisesRegex(ValueError, "no learner waited"):
                check_transfers(report, 2, 1, require_coverage=True)
        del sends[1]["was_pending"]
        self.assertEqual(check_transfers(report, 2, 1), 1)
        with self.assertRaisesRegex(ValueError, "was_pending"):
            check_transfers(report, 2, 1, require_coverage=True)

    def test_raft_order_and_last_reply(self):
        report = control()
        self.assertEqual(check(report, 0, writers=2), (2, 0))
        report["elapsed_ns"] = 200_000
        with self.assertRaisesRegex(ValueError, "elapsed"):
            check(report, 0, writers=2)

    def test_duplicate_id(self):
        report = control()
        report["writes"][1]["id"] = 1
        with self.assertRaisesRegex(ValueError, "out of order"):
            check(report, 0, writers=2)

    def test_swapped_writer_statistics(self):
        report = control()
        report["per_writer"].reverse()
        with self.assertRaisesRegex(ValueError, "p50"):
            check(report, 0, writers=2)

    def test_adjacent_windows_do_not_overlap(self):
        self.assertEqual(peak_overlap([(0, 5), (5, 7), (6, 6)]), 1)

    def test_request_must_arrive_before_the_send_finishes(self):
        peer = dict(id=5, request_ns=[1])
        send = dict(peer=5, queued_ns=0, acquired_ns=1, finished_ns=5)
        report = dict(peers=[peer], transfers=[send])
        self.assertEqual(check_transfers(report, 1, 1), 1)
        peer["request_ns"] = [5]
        with self.assertRaisesRegex(ValueError, "no request during transfer"):
            check_transfers(report, 1, 1)
        for invalid in (True, 2.5, -1):
            peer["request_ns"] = [1, invalid]
            with self.assertRaisesRegex(ValueError, "invalid request timestamp"):
                check_transfers(report, 1, 1)

    def test_late_request_still_needs_one_arrival_during_a_send(self):
        peer = dict(id=5, request_ns=[2, 18])
        send = dict(peer=5, queued_ns=0, acquired_ns=1, finished_ns=5)
        report = dict(peers=[peer], transfers=[send])
        self.assertEqual(check_transfers(report, 1, 1), 1)
        peer["request_ns"] = [6, 18]
        with self.assertRaisesRegex(ValueError, "no request during transfer"):
            check_transfers(report, 1, 1)

    def test_slot_limit_and_queue_order(self):
        peers = [dict(id=5, request_ns=[2]), dict(id=6, request_ns=[8])]
        sends = [dict(peer=5, queued_ns=-5, acquired_ns=-1, finished_ns=5),
                 dict(peer=6, queued_ns=1, acquired_ns=5, finished_ns=9)]
        report = dict(peers=peers, transfers=sends)
        self.assertEqual(check_transfers(report, 2, 1), 1)
        sends[1]["acquired_ns"] = 4
        with self.assertRaisesRegex(ValueError, "slot limit"):
            check_transfers(report, 2, 1)
        sends[1]["queued_ns"] = 5
        with self.assertRaisesRegex(ValueError, "transfer times"):
            check_transfers(report, 2, 2)


if __name__ == "__main__":
    unittest.main()
