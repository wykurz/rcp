"""Three-host fallback traces must show which failure cancelled setup and how the peer stopped."""

from contextlib import redirect_stderr, redirect_stdout
import copy
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

from test_check import find_tlc_cmd, tla_check, validate_payload


def fallback_trace(source_timeout: bool) -> dict:
    cause = "source_timeout" if source_timeout else "destination_crash"
    events = [{"op": op} for op in (
        "MasterSpawnSourceOk", "MasterSpawnDestOk", "MasterSendSourceHello", "SourceSendHello",
        "MasterRecvSourceHello", "MasterSendDestHello", "DestDirectConnectFailed",
        "MasterRecvDirectConnectFailed", "MasterStartFallbackSetup",
    )]
    events.extend((
        {"op": "SourceSendResult", "ok": False, "peer": False}, {"op": "SourceExit", "ok": False},
        {"op": "MasterRecvSourceResult", "ok": False, "peer": False},
    ) if source_timeout else (
        {"op": "DestExit", "ok": False}, {"op": "BreakDestLink"}, {"op": "MasterDestLost"},
    ))
    events.append({"op": "MasterCancelFallbackSetup"})
    survivor, failed = ("Dest", "Source") if source_timeout else ("Source", "Dest")
    events.extend((
        {"op": f"MasterClose{survivor}Stdin"}, {"op": f"MasterClose{failed}Stdin"},
        {"op": f"{survivor}Exit", "ok": False}, {"op": "MasterFinished", "ok": False},
    ))
    return {"spec": "RemoteSession", "scenario": f"three_host_{cause}_cancels_fallback",
            "config": {"mode": "auto_master"}, "events": events}


class TestFallbackCancellation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tlc = find_tlc_cmd()

    def assertReplay(self, trace: dict, *, accepted: bool) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertEqual(ok, accepted, detail)
        if not accepted:
            self.assertRegex(detail, r"Deadlock reached|Invariant TraceAccepted is violated")

    def test_failure_cannot_stand_in_for_observed_peer_cleanup(self):
        for source_timeout in (True, False):
            good = fallback_trace(source_timeout)
            self.assertReplay(good, accepted=True)
            survivor_close = "MasterCloseDestStdin" if source_timeout else "MasterCloseSourceStdin"
            for missing in ("MasterStartFallbackSetup", "MasterCancelFallbackSetup", survivor_close):
                with self.subTest(source_timeout=source_timeout, missing=missing):
                    trace = copy.deepcopy(good)
                    trace["events"] = [e for e in trace["events"] if e["op"] != missing]
                    self.assertReplay(trace, accepted=False)

    def test_setup_cannot_be_cancelled_before_master_observes_failure(self):
        for source_timeout in (True, False):
            trace = fallback_trace(source_timeout)
            events = trace["events"]
            cancel = events.index({"op": "MasterCancelFallbackSetup"})
            events[cancel - 1], events[cancel] = events[cancel], events[cancel - 1]
            self.assertReplay(trace, accepted=False)

    def test_survivor_with_an_independently_broken_link_cannot_witness_cleanup(self):
        for source_timeout in (True, False):
            trace = fallback_trace(source_timeout)
            events = trace["events"]
            survivor = "Dest" if source_timeout else "Source"
            close = events.index({"op": f"MasterClose{survivor}Stdin"})
            events.insert(close, {"op": f"Break{survivor}Link"})
            self.assertReplay(trace, accepted=False)

    def test_observed_failure_must_happen_after_setup_starts(self):
        for source_timeout in (True, False):
            trace = fallback_trace(source_timeout)
            events = trace["events"]
            start = events.index({"op": "MasterStartFallbackSetup"})
            events[start], events[start + 1] = events[start + 1], events[start]
            self.assertReplay(trace, accepted=False)

    def test_crash_must_precede_master_detecting_the_broken_link(self):
        trace = fallback_trace(False)
        events = trace["events"]
        broken = events.index({"op": "BreakDestLink"})
        events[broken - 1], events[broken] = events[broken], events[broken - 1]
        self.assertReplay(trace, accepted=False)

    def test_another_valid_failure_cannot_replace_the_named_session(self):
        for source_timeout in (True, False):
            trace = fallback_trace(source_timeout)
            trace["scenario"] = fallback_trace(not source_timeout)["scenario"]
            self.assertReplay(trace, accepted=False)

    def test_corpus_reports_renamed_cancellation_workloads_as_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            for source_timeout in (True, False):
                trace = fallback_trace(source_timeout)
                trace["scenario"] += "_renamed"
                (Path(tmp) / f"{trace['scenario']}.json").write_text(json.dumps(trace))
            stderr = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(stderr):
                status = tla_check.main(["validate-traces", "--require-workloads", "--min-traces", "2", tmp])
        self.assertEqual(status, 1)
        self.assertNotIn("FAIL ", stderr.getvalue())
        self.assertIn("RemoteSession:three_host_source_timeout_cancels_fallback", stderr.getvalue())
        self.assertIn("RemoteSession:three_host_destination_crash_cancels_fallback", stderr.getvalue())
