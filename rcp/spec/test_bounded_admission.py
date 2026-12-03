"""Check bounded source admission against the wire and the observed file workers."""

import unittest

from rcp.spec import check
from rcp.spec.test_check import find_tlc_cmd, validate_payload


def bounded_transfer() -> dict:
    dirs = ["root", "a", "b", "c"]
    files = ["one", "two", "three"]
    events = [{"op": "DestSendLimits"}]
    for directory in dirs[:-1]:
        events.extend([
            {"op": "SourceRegisterBegin", "dir": directory},
            {"op": "DestRecvBegin", "dir": directory, "class": "Normal"},
            {"op": "DestSendReady", "dir": directory},
            {"op": "SourceRecvReady", "dir": directory},
        ])
    # A file can be queued while its parent's Begin is in transit.
    events.extend([
        {"op": "SourceRegisterBegin", "dir": "c"},
        {"op": "SourceJobAdmit", "file": "one"},
        {"op": "SourceWaitReady", "file": "one"},
        {"op": "DestRecvBegin", "dir": "c", "class": "Reserve"},
        {"op": "SourceJobAdmit", "file": "two"},
        {"op": "SourceWaitReady", "file": "two"},
        {"op": "SourceWaitPermit", "file": "three"},
        {"op": "DestSendReady", "dir": "c"},
        {"op": "SourceRecvReady", "dir": "c"},
        {"op": "SourceAcquireStream", "file": "one"},
        {"op": "SourceWaitStream", "file": "two"},
        {"op": "SourceSendFile", "file": "one"},
        {"op": "DestRecvFilePayload", "file": "one"},
        {"op": "SourceReleaseStream", "file": "one"},
        {"op": "SourceAcquireStream", "file": "two"},
        {"op": "SourceJobResult", "file": "one", "ok": True},
        {"op": "SourceJobAdmit", "file": "three"},
        {"op": "SourceSendFile", "file": "two"},
        {"op": "DestRecvFilePayload", "file": "two"},
        {"op": "SourceReleaseStream", "file": "two"},
        {"op": "SourceJobResult", "file": "two", "ok": True},
        {"op": "SourceAcquireStream", "file": "three"},
        {"op": "SourceReleaseStream", "file": "three"},
        {"op": "SourceJobResult", "file": "three", "ok": True},
        # Buffered bytes can reach the receiver after the sender gave its stream back.
        {"op": "SourceSendFile", "file": "three"},
        {"op": "DestRecvFilePayload", "file": "three"},
    ])
    for directory in reversed(dirs):
        events.extend([
            {"op": "DestRecvEnd", "dir": directory, "count": 3 if directory == "c" else 1},
            {"op": "DestSendRelease", "dir": directory},
        ])
    events.extend([
        {"op": "DestRecvDiscoveryComplete", "has_root": True},
        {"op": "DestSendDone"},
        {"op": "SourceRecvDone"},
        {"op": "SourceOutcome", "ok": True},
        {"op": "DestOutcome", "ok": True},
    ])
    return {
        "spec": "RemoteTransfer",
        "config": {
            "dirs": dirs, "root_dir": "root", "parent": {"a": "root", "b": "a", "c": "b"},
            "files": files, "file_parent": dict.fromkeys(files, "c"),
            "file_kind": dict.fromkeys(files, "file"), "observed_source_jobs": files.copy(),
            "normal_limit": 3, "reserve_limit": 3,
            "scan_limit": 1, "pending_limit": 2, "stream_limit": 1,
        },
        "events": events,
    }


def move_before(events: list[dict], event: dict, before: dict) -> None:
    events.remove(event)
    events.insert(events.index(before), event)


class TestBoundedAdmissionTrace(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def test_allows_two_waiters_one_stream_and_a_late_receiver_header(self) -> None:
        ok, detail = validate_payload(self.tlc, bounded_transfer())
        self.assertTrue(ok, detail)

    def test_requires_the_right_permit_and_stream_for_each_file(self) -> None:
        # Each of these still describes a valid receiver-side wire history.
        cases = [
            ({"op": "SourceJobAdmit", "file": "three"},
             {"op": "SourceJobResult", "file": "one", "ok": True}),
            ({"op": "SourceAcquireStream", "file": "two"},
             {"op": "SourceReleaseStream", "file": "one"}),
            ({"op": "SourceAcquireStream", "file": "one"},
             {"op": "SourceRecvReady", "dir": "c"}),
            ({"op": "SourceSendFile", "file": "one"},
             {"op": "SourceAcquireStream", "file": "one"}),
            ({"op": "SourceJobResult", "file": "one", "ok": True},
             {"op": "SourceReleaseStream", "file": "one"}),
            ({"op": "SourceRecvReady", "dir": "c"}, {"op": "DestSendReady", "dir": "c"}),
            ({"op": "SourceRegisterBegin", "dir": "root"}, {"op": "DestSendLimits"}),
        ]
        for event, before in cases:
            with self.subTest(event=event, before=before):
                trace = bounded_transfer()
                move_before(trace["events"], event, before)
                ok, detail = validate_payload(self.tlc, trace)
                self.assertFalse(ok, detail)
                self.assertIn("Deadlock reached", detail)

    def test_cannot_silently_drop_a_resource_observation(self) -> None:
        for op in ("SourceAcquireStream", "SourceReleaseStream", "SourceRecvReady", "SourceRegisterBegin"):
            with self.subTest(op=op):
                trace = bounded_transfer()
                events = trace["events"]
                events.remove(next(ev for ev in events if ev["op"] == op))
                ok, detail = validate_payload(self.tlc, trace)
                self.assertFalse(ok, detail)

    def test_unanswered_begins_and_ready_receipts_follow_source_control(self) -> None:
        cases = (
            # Three unanswered registrations exceed the independent two-Begin limit.
            (("root", "a"), {"op": "DestRecvBegin", "dir": "b", "class": "Normal"}),
            # Both Ready frames were written in order on one control stream.
            (("root",), {"op": "SourceRegisterBegin", "dir": "b"}),
            # Done follows receipt of every earlier Ready.
            (("root",), {"op": "SourceOutcome", "ok": True}),
        )
        for directories, before in cases:
            with self.subTest(before=before):
                trace = bounded_transfer()
                for directory in directories:
                    move_before(trace["events"], {"op": "SourceRecvReady", "dir": directory}, before)
                ok, detail = validate_payload(self.tlc, trace)
                self.assertFalse(ok, detail)
                self.assertIn("RunBoundedAdmissionTrace", detail)

    def test_single_stream_delivers_buffered_files_in_checkout_order(self) -> None:
        first_header = {"op": "SourceSendFile", "file": "one"}
        first_payload = {"op": "DestRecvFilePayload", "file": "one"}
        second_header = {"op": "SourceSendFile", "file": "two"}
        trace = bounded_transfer()
        events = trace["events"]
        move_before(events, first_header, second_header)
        move_before(events, first_payload, second_header)
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        move_before(events, second_header, first_payload)
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        move_before(events, second_header, first_header)
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)

    def test_blocked_scanner_cannot_start_another_submission(self) -> None:
        trace = bounded_transfer()
        config, events = trace["config"], trace["events"]
        config["files"].append("four")
        config["observed_source_jobs"].append("four")
        config["file_parent"]["four"] = "c"
        config["file_kind"]["four"] = "file"
        end = next(e for e in events if e["op"] == "DestRecvEnd")
        end["count"] = 4
        index = events.index(end)
        events[index:index] = [
            {"op": "SourceJobAdmit", "file": "four"},
            {"op": "SourceAcquireStream", "file": "four"},
            {"op": "SourceSendFile", "file": "four"},
            {"op": "DestRecvFilePayload", "file": "four"},
            {"op": "SourceReleaseStream", "file": "four"},
            {"op": "SourceJobResult", "file": "four", "ok": True},
        ]
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        index = events.index({"op": "SourceWaitPermit", "file": "three"})
        events.insert(index + 1, {"op": "SourceWaitPermit", "file": "four"})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        self.assertIn("RunBoundedAdmissionTrace", detail)

    def test_an_unavailable_resource_is_required_to_observe_contention(self) -> None:
        for limit, value in (("pending_limit", 3), ("stream_limit", 2)):
            with self.subTest(limit=limit):
                trace = bounded_transfer()
                trace["config"][limit] = value
                ok, detail = validate_payload(self.tlc, trace)
                self.assertFalse(ok, detail)
                self.assertIn("Deadlock reached", detail)

    def test_named_workload_requires_simultaneous_queue_and_stream_pressure(self) -> None:
        trace = bounded_transfer()
        trace["scenario"] = "bounded_admission_waits_for_stream"
        name = f"RemoteTransfer:{trace['scenario']}"
        ok, detail = validate_payload(self.tlc, trace, required_scenarios={name})
        self.assertTrue(ok, detail)
        # Both wait events still happen, but the stream waiter has already resumed.
        move_before(trace["events"], {"op": "SourceWaitPermit", "file": "three"},
                    {"op": "SourceJobResult", "file": "one", "ok": True})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        ok, detail = validate_payload(self.tlc, trace, required_scenarios={name})
        self.assertFalse(ok, detail)

    def test_named_workload_requires_pressure_in_a_reserved_directory(self) -> None:
        trace = bounded_transfer()
        trace["scenario"] = "bounded_admission_waits_for_stream"
        trace["config"]["normal_limit"] = 4
        begin = next(e for e in trace["events"] if e["op"] == "DestRecvBegin" and e["dir"] == "c")
        begin["class"] = "Normal"
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        name = f"RemoteTransfer:{trace['scenario']}"
        ok, detail = validate_payload(self.tlc, trace, required_scenarios={name})
        self.assertFalse(ok, detail)
        self.assertIn("RunBoundedAdmissionTrace", detail)

    def test_wire_rules_still_apply_to_a_bounded_trace(self) -> None:
        trace = bounded_transfer()
        move_before(trace["events"], {"op": "DestSendDone"},
                    {"op": "DestRecvDiscoveryComplete", "has_root": True})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        self.assertIn("RunTransferTrace", detail)

    def test_effective_limits_must_be_positive_integers(self) -> None:
        for field in ("pending_limit", "stream_limit", "scan_limit"):
            for value in (None, 0, -1, True, "2", 1.5):
                with self.subTest(field=field, value=value):
                    config = bounded_transfer()["config"]
                    if value is None:
                        del config[field]
                    else:
                        config[field] = value
                    with self.assertRaisesRegex(ValueError, field):
                        check.source_admission_limits(config)
        config = bounded_transfer()["config"]
        config["scan_limit"] = 2
        with self.assertRaisesRegex(ValueError, "scan_limit"):
            check.source_admission_limits(config)
