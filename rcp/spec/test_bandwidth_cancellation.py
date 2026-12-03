"""A paced copy must release its pending source work when the destination disappears."""

import unittest

from test_check import find_tlc_cmd, happy_session_trace, validate_payload


SCENARIO = "three_host_destination_crash_cancels_bandwidth_wait"


def bandwidth_trace() -> dict:
    trace = happy_session_trace()
    trace["scenario"] = SCENARIO
    after_hello = trace["events"].index({"op": "MasterSendDestHello"}) + 1
    trace["events"][after_hello:] = [
        {"op": "SourceWaitBandwidth"},
        {"op": "DestExit", "ok": False},
        {"op": "BreakDestLink"},
        {"op": "MasterDestLost"},
        {"op": "MasterCloseSourceStdin"},
        {"op": "MasterCloseDestStdin"},
        {"op": "SourceCancelBandwidthWait"},
        {"op": "SourceExit", "ok": False},
        {"op": "MasterFinished", "ok": False},
    ]
    return trace


class TestBandwidthCancellation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tlc = find_tlc_cmd()

    def assert_rejected(self, trace: dict) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        self.assertRegex(detail, "Deadlock reached|TraceAccepted is violated")

    def test_healthy_session_cannot_stand_in_for_cancelled_paced_copy(self):
        trace = happy_session_trace()
        trace["scenario"] = SCENARIO
        self.assert_rejected(trace)

    def test_accepts_destination_loss_while_source_is_paced(self):
        ok, detail = validate_payload(self.tlc, bandwidth_trace())
        self.assertTrue(ok, detail)

    def test_stopping_the_daemons_does_not_witness_an_interrupted_wait(self):
        for missing in ({"SourceWaitBandwidth"}, {"SourceCancelBandwidthWait"},
                        {"SourceWaitBandwidth", "SourceCancelBandwidthWait"}):
            with self.subTest(missing=missing):
                trace = bandwidth_trace()
                trace["events"] = [e for e in trace["events"] if e["op"] not in missing]
                self.assert_rejected(trace)

    def test_wait_must_still_be_pending_when_the_destination_exits(self):
        trace = bandwidth_trace()
        events = trace["events"]
        cancel = next(e for e in events if e["op"] == "SourceCancelBandwidthWait")
        events.remove(cancel)
        events.insert(events.index({"op": "DestExit", "ok": False}), cancel)
        self.assert_rejected(trace)

    def test_a_separate_source_link_failure_cannot_explain_the_cancellation(self):
        trace = bandwidth_trace()
        events = trace["events"]
        events.insert(events.index({"op": "SourceCancelBandwidthWait"}), {"op": "BreakSourceLink"})
        self.assert_rejected(trace)

    def test_destination_must_crash_before_reporting_a_result(self):
        trace = bandwidth_trace()
        events = trace["events"]
        report = {"op": "DestSendResult", "ok": False, "peer": True}
        events.insert(events.index({"op": "DestExit", "ok": False}), report)
        self.assert_rejected(trace)

    def test_sender_release_waits_for_the_master_to_close_the_source_input(self):
        trace = bandwidth_trace()
        events = trace["events"]
        cancel = {"op": "SourceCancelBandwidthWait"}
        events.remove(cancel)
        events.insert(events.index({"op": "MasterCloseSourceStdin"}), cancel)
        self.assert_rejected(trace)
