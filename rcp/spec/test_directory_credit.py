"""Replay both last-owner orderings at a saturated source reserve lane."""

import unittest

from rcp.spec import check
from rcp.spec.test_bounded_admission import move_before
from rcp.spec.test_check import find_tlc_cmd, validate_payload


def directory(op: str, name: str, **fields) -> dict:
    return {"op": op, "dir": name, **fields}


def sibling_transfer(last_owner: str) -> dict:
    parents = {"normal": "root", "lane": "normal", "first": "lane", "second": "lane"}
    file_parents = {"first/file": "first", "second/file": "second"}
    events = [{"op": "DestSendLimits"}]

    def begin(name: str, credit: str) -> None:
        events.extend([
            {"op": "SourceAcquireDirectory", "dir": name, "class": credit},
            directory("SourceRegisterBegin", name),
            {"op": "DestRecvBegin", "dir": name, "class": credit},
            directory("DestSendReady", name),
            directory("SourceRecvReady", name),
        ])

    def payload(name: str) -> None:
        events.extend({"op": op, "file": name} for op in (
            "SourceJobAdmit", "SourceAcquireStream", "SourceSendFile", "DestRecvFilePayload",
        ))

    def finish_file(name: str) -> None:
        events.extend([
            {"op": "SourceReleaseStream", "file": name},
            {"op": "SourceJobResult", "file": name, "ok": True},
        ])

    begin("root", "Normal")
    begin("normal", "Normal")
    begin("lane", "Reserve")
    begin("first", "Reserve")
    payload("first/file")
    events.extend([
        directory("DestRecvEnd", "first", count=1),
        directory("SourceWaitDirectory", "second"),
        directory("DestSendRelease", "first"),
    ])
    if last_owner == "local":
        events.append(directory("SourceRecvRelease", "first"))
    finish_file("first/file")
    events.append(directory("SourceDropDirectoryDescriptors", "first"))
    if last_owner == "peer":
        events.append(directory("SourceRecvRelease", "first"))
    events.append(directory("SourceReturnDirectory", "first"))
    begin("second", "Reserve")
    payload("second/file")
    finish_file("second/file")
    for name, count in (("second", 1), ("lane", 2), ("normal", 1), ("root", 1)):
        # The last local descriptor can close before End is observed on the wire.
        events.extend([
            directory("SourceDropDirectoryDescriptors", name),
            directory("DestRecvEnd", name, count=count),
            directory("DestSendRelease", name),
            directory("SourceRecvRelease", name),
            directory("SourceReturnDirectory", name),
        ])
    events.extend([
        {"op": "DestRecvDiscoveryComplete", "has_root": True},
        {"op": "DestSendDone"}, {"op": "SourceRecvDone"},
        {"op": "SourceOutcome", "ok": True}, {"op": "DestOutcome", "ok": True},
    ])
    return {
        "spec": "RemoteTransfer",
        "config": {
            "dirs": ["root", *parents], "root_dir": "root", "parent": parents,
            "files": list(file_parents), "file_parent": file_parents,
            "observed_source_jobs": list(file_parents), "file_kind": dict.fromkeys(file_parents, "file"),
            "normal_limit": 4, "reserve_limit": 4, "scan_limit": 1, "pending_limit": 1, "stream_limit": 1,
            "observe_directory_lifetimes": True, "source_normal_limit": 2, "source_reserve_limit": 2,
            "dereference": False,
        },
        "events": events,
    }


def disconnected_siblings() -> dict:
    trace = sibling_transfer("peer")
    events = trace["events"]
    # The first sibling has been copied and its last descriptor closed.
    # The peer release is on the wire when the relay closes instead of delivering it.
    del events[events.index(directory("SourceRecvRelease", "first")):]
    events.append({"op": "ControlDestEOF"})
    for name in ("lane", "normal", "root"):
        events.append(directory("SourceDropDirectoryDescriptors", name))
    for name in ("first", "lane", "normal", "root"):
        events.append(directory("SourceReturnDirectory", name))
    events.extend([{"op": "SourceOutcome", "ok": False}, {"op": "DestOutcome", "ok": False}])
    trace["scenario"] = "directory_credit_disconnect_while_sibling_waits"
    return trace


WORKLOAD = {
    "local": "directory_credit_reuse_waits_for_local_close",
    "peer": "directory_credit_reuse_waits_for_peer_release",
}


class TestDirectoryCreditReplay(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assertCreditRejected(self, trace: dict) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertFalse(ok, detail)
        self.assertIn("RunDirectoryCreditTrace", detail)
        self.assertRegex(detail, r"Deadlock reached|Invariant (TraceAccepted|DirectoryCreditSafety) is violated")

    def test_named_workloads_require_the_matching_last_owner(self) -> None:
        for last in WORKLOAD:
            for wanted, name in WORKLOAD.items():
                with self.subTest(last=last, wanted=wanted):
                    trace = sibling_transfer(last)
                    trace["scenario"] = name
                    ok, detail = validate_payload(self.tlc, trace, required_scenarios={f"RemoteTransfer:{name}"})
                    self.assertEqual(ok, last == wanted, detail)
                    self.assertIn("RunDirectoryCreditTrace", detail)

    def test_disconnect_cancels_a_waiter_without_delivering_the_release(self) -> None:
        trace = disconnected_siblings()
        events = trace["events"]
        name = trace["scenario"]
        required = {f"RemoteTransfer:{name}"}
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertTrue(ok, detail)
        # Dropping local permits at shutdown must never let the waiter spend one.
        eof = events.index({"op": "ControlDestEOF"})
        outcome = events.index({"op": "SourceOutcome", "ok": False})
        for index, event in ((outcome, {"op": "SourceAcquireDirectory", "dir": "second", "class": "Reserve"}),
                             (eof + 1, directory("SourceRecvRelease", "first")),
                             (eof, directory("SourceReturnDirectory", "first"))):
            with self.subTest(event=event):
                bad = {**trace, "events": [*events[:index], event, *events[index:]]}
                ok, detail = validate_payload(self.tlc, bad, required_scenarios=required)
                self.assertFalse(ok, detail)
                self.assertIn("RunDirectoryCreditTrace", detail)
                self.assertIn("Deadlock reached", detail)
        events.remove(directory("SourceWaitDirectory", "second"))
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertFalse(ok, detail)
        self.assertIn("RunDirectoryCreditTrace", detail)

    def test_disconnect_must_cause_both_failures_and_cannot_witness_a_successful_copy(self) -> None:
        trace = disconnected_siblings()
        events = trace["events"]
        required = {f"RemoteTransfer:{trace['scenario']}"}
        for op in ("DestOutcome", "SourceOutcome"):
            wrong_order = events.copy()
            move_before(wrong_order, {"op": op, "ok": False}, {"op": "ControlDestEOF"})
            ok, detail = validate_payload(self.tlc, {**trace, "events": wrong_order}, required_scenarios=required)
            self.assertFalse(ok, detail)
            self.assertIn("control disconnect must precede", detail)
        for claimed in check.BOUNDED_ADMISSION_WORKLOADS:
            with self.subTest(claimed=claimed):
                mislabeled = {**trace, "scenario": claimed.split(":", 1)[1]}
                ok, detail = validate_payload(self.tlc, mislabeled, required_scenarios={claimed})
                self.assertFalse(ok, detail)
                self.assertRegex(detail, "expected bounded workload limits|with ok=True")

    def test_partial_copy_belongs_to_the_siblings_contending_for_credit(self) -> None:
        for sibling in ("first", "second"):
            with self.subTest(sibling=sibling):
                trace = disconnected_siblings()
                trace["config"]["file_parent"][f"{sibling}/file"] = "root"
                if sibling == "first":
                    next(e for e in trace["events"] if e["op"] == "DestRecvEnd")["count"] = 0
                self.assertCreditRejected(trace)

    def test_both_owners_must_release_before_the_credit_is_returned(self) -> None:
        for last, op in (("local", "SourceDropDirectoryDescriptors"), ("peer", "SourceRecvRelease")):
            with self.subTest(last=last):
                trace = sibling_transfer(last)
                move_before(trace["events"], directory("SourceReturnDirectory", "first"), directory(op, "first"))
                self.assertCreditRejected(trace)

    def test_late_wire_begin_cannot_hide_an_early_sibling_acquisition(self) -> None:
        trace = sibling_transfer("local")
        acquire = {"op": "SourceAcquireDirectory", "dir": "second", "class": "Reserve"}
        move_before(trace["events"], acquire, directory("SourceDropDirectoryDescriptors", "first"))
        self.assertCreditRejected(trace)
        # With a spare reserve credit the same overlap is legal and no scanner waited.
        trace["config"]["source_reserve_limit"] = 3
        trace["events"].remove(directory("SourceWaitDirectory", "second"))
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)

    def test_pending_wait_requires_saturation_at_the_source(self) -> None:
        trace = sibling_transfer("local")
        trace["config"]["source_reserve_limit"] = 3
        self.assertCreditRejected(trace)

    def test_reserve_entry_can_race_with_a_concurrent_normal_credit_return(self) -> None:
        trace = sibling_transfer("local")
        # The scanner last held both normal slots. The peer releases the completed
        # normal sibling while the scanner is choosing a pool for the next child.
        trace["config"]["parent"]["lane"] = "root"
        events = trace["events"]
        normal_end = directory("DestRecvEnd", "normal", count=0)
        next(e for e in events if e["op"] == "DestRecvEnd" and e["dir"] == "normal")["count"] = 0
        next(e for e in events if e["op"] == "DestRecvEnd" and e["dir"] == "root")["count"] = 2
        for event in (directory("SourceDropDirectoryDescriptors", "normal"), normal_end,
                      directory("DestSendRelease", "normal"), directory("SourceRecvRelease", "normal"),
                      directory("SourceReturnDirectory", "normal")):
            move_before(events, event, {"op": "SourceAcquireDirectory", "dir": "lane", "class": "Reserve"})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        # With a third normal slot the source could never have seen an exhausted pool.
        trace["config"]["source_normal_limit"] = 3
        self.assertCreditRejected(trace)

    def test_a_blocked_directory_scanner_cannot_submit_a_file(self) -> None:
        trace = sibling_transfer("local")
        move_before(trace["events"], directory("SourceWaitDirectory", "second"),
                    {"op": "SourceJobAdmit", "file": "first/file"})
        self.assertCreditRejected(trace)

    def test_negotiated_limits_must_fit_the_receiver_offer(self) -> None:
        for field in ("source_normal_limit", "source_reserve_limit"):
            for invalid in (0, 5, True, None):
                with self.subTest(field=field, invalid=invalid):
                    config = sibling_transfer("peer")["config"]
                    config[field] = invalid
                    with self.assertRaisesRegex(ValueError, field):
                        check.source_directory_limits(config)

    def test_named_workload_cannot_fall_back_to_wire_and_file_job_replay(self) -> None:
        trace = sibling_transfer("local")
        name = WORKLOAD["local"]
        trace["scenario"] = name
        for field in ("observe_directory_lifetimes", "source_normal_limit", "source_reserve_limit"):
            del trace["config"][field]
        trace["events"] = [e for e in trace["events"] if e["op"] not in check.DIRECTORY_CREDIT_LOCAL_EVENTS]
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        ok, detail = validate_payload(self.tlc, trace, required_scenarios={f"RemoteTransfer:{name}"})
        self.assertFalse(ok, detail)

    def test_missing_owner_and_credit_observations_fail_replay(self) -> None:
        for op in ("SourceAcquireDirectory", "SourceDropDirectoryDescriptors",
                   "SourceRecvRelease", "SourceReturnDirectory"):
            with self.subTest(op=op):
                trace = sibling_transfer("peer")
                events = trace["events"]
                events.remove(next(e for e in events if e["op"] == op and e["dir"] == "root"))
                self.assertCreditRejected(trace)

    def test_source_receipt_and_acquisition_agree_with_the_wire(self) -> None:
        trace = sibling_transfer("local")
        move_before(trace["events"], directory("SourceRecvRelease", "first"), directory("DestSendRelease", "first"))
        self.assertCreditRejected(trace)
        trace = sibling_transfer("local")
        trace["config"]["source_normal_limit"] = 3
        acquire = next(e for e in trace["events"] if e["op"] == "SourceAcquireDirectory" and e["dir"] == "lane")
        acquire["class"] = "Normal"
        self.assertCreditRejected(trace)

    def test_hardened_jobs_keep_their_parent_until_they_return(self) -> None:
        trace = sibling_transfer("local")
        events = trace["events"]
        move_before(events, directory("SourceDropDirectoryDescriptors", "first"),
                    {"op": "SourceJobResult", "file": "first/file", "ok": True})
        self.assertCreditRejected(trace)

    def test_dereference_can_close_cursors_before_children_or_file_jobs_start(self) -> None:
        trace = sibling_transfer("local")
        trace["config"]["dereference"] = True
        events = trace["events"]
        move_before(events, directory("SourceDropDirectoryDescriptors", "lane"),
                    {"op": "SourceAcquireDirectory", "dir": "first", "class": "Reserve"})
        move_before(events, directory("SourceDropDirectoryDescriptors", "first"),
                    {"op": "SourceJobAdmit", "file": "first/file"})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)

    def test_dereference_workload_must_reuse_credit_during_the_previous_file_job(self) -> None:
        trace = sibling_transfer("peer")
        trace["config"]["dereference"] = True
        trace["scenario"] = "directory_credit_reuse_while_dereferenced_job_is_running"
        required = {f"RemoteTransfer:{trace['scenario']}"}
        events = trace["events"]
        move_before(events, directory("SourceDropDirectoryDescriptors", "first"),
                    {"op": "SourceJobAdmit", "file": "first/file"})
        finished = [
            {"op": "SourceReleaseStream", "file": "first/file"},
            {"op": "SourceJobResult", "file": "first/file", "ok": True},
        ]
        for event in finished:
            move_before(events, event, directory("SourceRegisterBegin", "second"))
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertTrue(ok, detail)
        for event in finished:
            move_before(events, event, {"op": "SourceAcquireDirectory", "dir": "second", "class": "Reserve"})
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertFalse(ok, detail)
        self.assertIn("Invariant TraceAccepted is violated", detail)

    def test_ready_and_release_share_the_same_control_stream(self) -> None:
        trace = sibling_transfer("local")
        trace["config"]["source_reserve_limit"] = 3
        events = trace["events"]
        events.remove(directory("SourceWaitDirectory", "second"))
        returned = directory("SourceReturnDirectory", "first")
        received = directory("SourceRecvRelease", "first")
        move_before(events, returned, {"op": "SourceJobAdmit", "file": "second/file"})
        move_before(events, received, directory("SourceRecvReady", "second"))
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        move_before(events, received, returned)
        self.assertCreditRejected(trace)

    def test_final_worker_and_directory_credit_can_outlive_done(self) -> None:
        trace = sibling_transfer("local")
        events = trace["events"]
        outcome = {"op": "SourceOutcome", "ok": True}
        returned = directory("SourceReturnDirectory", "second")
        for event in ({"op": "SourceReleaseStream", "file": "second/file"},
                      {"op": "SourceJobResult", "file": "second/file", "ok": True},
                      directory("SourceDropDirectoryDescriptors", "second"), returned):
            move_before(events, event, outcome)
        ok, detail = validate_payload(self.tlc, trace)
        self.assertTrue(ok, detail)
        move_before(events, outcome, returned)
        self.assertCreditRejected(trace)
