"""A destination may reuse its single data stream only after discarding the rejected file."""

import unittest

from test_check import delayed_file_trace, find_tlc_cmd, validate_payload


def drain_trace(*, interrupted: bool) -> dict:
    trace = delayed_file_trace("ok")
    trace["scenario"] = "rejected_file_drain_" + ("interrupted" if interrupted else "completes")
    config = trace["config"]
    config.update(drain_file="f", sibling_file="s", drain_size=12289, sibling_size=18433, data_streams=1)
    config["files"].append("s")
    config["file_kind"]["s"] = "file"
    config["file_parent"]["s"] = "root"
    events = trace["events"][:4] + [
        {"op": "DestDrainProgress", "file": "f", "consumed": 257},
        {"op": "DestRecvEnd", "dir": "root", "count": 2},
        {"op": "DestRecvDiscoveryComplete", "has_root": True},
    ]
    if interrupted:
        events.extend([{"op": "DestShortData", "file": "f"}, {"op": "ControlDestEOF"}])
    else:
        events.extend([
            {"op": "DestRecvFilePayload", "file": "f"},
            {"op": "SourceSendFile", "file": "s"},
            {"op": "DestRecvFilePayload", "file": "s"},
            {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestSendDone"},
        ])
    events.extend([
        {"op": "SourceOutcome", "ok": not interrupted},
        {"op": "DestOutcome", "ok": False},
        {"op": "DrainCopyResult", "ok": False, "rejected_unchanged": True,
         "sibling_exists": not interrupted, "sibling_matches": not interrupted,
         "files_copied": 0 if interrupted else 1, "bytes_copied": 0 if interrupted else 18433},
    ])
    trace["events"] = events
    return trace


class TestRejectedDrain(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def test_an_ordinary_copy_cannot_stand_in_for_the_rejected_file(self) -> None:
        trace = delayed_file_trace("ok")
        trace["scenario"] = "rejected_file_drain_completes"
        trace["config"].update(drain_file="f", sibling_file="s", drain_size=12289, sibling_size=18433, data_streams=1)
        required = {f"RemoteTransfer:{trace['scenario']}"}
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertFalse(ok, detail)
        self.assertIn("DrainAccepted is violated", detail)

    def test_accepts_complete_and_interrupted_drains(self) -> None:
        for interrupted in (False, True):
            with self.subTest(interrupted=interrupted):
                ok, detail = validate_payload(self.tlc, drain_trace(interrupted=interrupted))
                self.assertTrue(ok, detail)

    def assert_rejected(self, trace: dict) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        self.assertRegex(detail, "Deadlock reached|invariant.*violated|Invariant.*violated")

    def test_stream_reuse_requires_the_complete_rejected_payload(self) -> None:
        trace = drain_trace(interrupted=False)
        events = trace["events"]
        sibling = {"op": "SourceSendFile", "file": "s"}
        events.remove(sibling)
        events.insert(events.index({"op": "DestRecvFilePayload", "file": "f"}), sibling)
        self.assert_rejected(trace)

    def test_cut_stream_cannot_carry_a_sibling_header(self) -> None:
        trace = drain_trace(interrupted=True)
        events = trace["events"]
        events.insert(events.index({"op": "DestShortData", "file": "f"}) + 1, {"op": "SourceSendFile", "file": "s"})
        self.assert_rejected(trace)

    def test_cut_stream_cannot_send_done_even_without_a_sibling_header(self) -> None:
        trace = drain_trace(interrupted=True)
        events = trace["events"]
        events.insert(events.index({"op": "DestShortData", "file": "f"}) + 1, {"op": "DestSendDone"})
        self.assert_rejected(trace)

    def test_cut_must_close_control_before_the_source_fails(self) -> None:
        for early_source in (False, True):
            with self.subTest(early_source=early_source):
                trace = drain_trace(interrupted=True)
                events = trace["events"]
                if early_source:
                    source = {"op": "SourceOutcome", "ok": False}
                    events.remove(source)
                    events.insert(events.index({"op": "DestShortData", "file": "f"}), source)
                else:
                    events.remove({"op": "ControlDestEOF"})
                self.assert_rejected(trace)

    def test_cut_cannot_substitute_an_unrelated_path_for_the_missing_sibling(self) -> None:
        trace = drain_trace(interrupted=True)
        trace["config"]["sibling_file"] = "other"
        self.assert_rejected(trace)

    def test_progress_must_come_from_inside_the_rejected_file(self) -> None:
        for patch in ({"file": "s"}, {"consumed": 0}, {"consumed": 12289}):
            with self.subTest(patch=patch):
                trace = drain_trace(interrupted=True)
                next(e for e in trace["events"] if e["op"] == "DestDrainProgress").update(patch)
                self.assert_rejected(trace)

    def test_two_streams_or_an_unobserved_discard_cannot_witness_reuse(self) -> None:
        trace = drain_trace(interrupted=False)
        trace["config"]["data_streams"] = 2
        self.assert_rejected(trace)
        trace = drain_trace(interrupted=False)
        trace["events"] = [e for e in trace["events"] if e["op"] != "DestDrainProgress"]
        self.assert_rejected(trace)

    def test_outcomes_must_match_the_master_summary_and_destination_contents(self) -> None:
        for interrupted, change in [
            (False, {"bytes_copied": 12289}), (False, {"sibling_matches": False}),
            (True, {"files_copied": 1}), (True, {"sibling_exists": True}), (True, {"rejected_unchanged": False}),
            (True, {"ok": True}),
        ]:
            with self.subTest(interrupted=interrupted, change=change):
                trace = drain_trace(interrupted=interrupted)
                trace["events"][-1].update(change)
                self.assert_rejected(trace)
