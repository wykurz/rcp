#!/usr/bin/env python3
"""Positive and negative trace-validation tests for RCP's TLA+ specifications.

Verifies both directions:
  1. Well-formed protocol traces are accepted by TLC under every invariant.
  2. Deliberately corrupted traces (broken handshake order, premature grace
     cutoff, masked post-copy exit errors, DestinationDone after short data,
     manifest after Ready, release before End on accepted dir, duplicate
     release, Normal dir inside Reserve subtree, credit overflow, file before
     Ready, wrong DirectoryEnd count, truncated trace) are REJECTED by TLC.
"""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check as tla_check


def find_tlc_cmd() -> list[str]:
    jar = os.environ.get("RCP_TLC_JAR")
    bin_name = os.environ.get("RCP_TLC_BIN")
    return tla_check.resolve_tlc_cmd(Path(jar) if jar else None, bin_name)


def validate_payload(
    tlc_cmd: list[str], payload: dict, *, required_scenarios: set[str] | None = None
) -> tuple[bool, str]:
    with tempfile.TemporaryDirectory(prefix="rcp-tla-unit-") as tmp:
        trace_path = Path(tmp) / "trace.json"
        trace_path.write_text(json.dumps(payload), encoding="utf-8")
        _, ok, _, detail = tla_check.validate_one_trace(tlc_cmd, trace_path, required_scenarios=required_scenarios)
        return ok, detail


def happy_session_trace(mode: str = "direct") -> dict:
    return {
        "spec": "RemoteSession",
        "scenario": f"happy_{mode}",
        "config": {"mode": mode},
        "events": [
            {"op": "MasterSpawnSourceOk"},
            {"op": "MasterSpawnDestOk"},
            {"op": "MasterSendSourceHello"},
            {"op": "SourceSendHello"},
            {"op": "MasterRecvSourceHello"},
            {"op": "MasterSendDestHello"},
            {"op": "DestSendResult", "ok": True, "peer": True},
            {"op": "SourceSendResult", "ok": True, "peer": True},
            {"op": "MasterRecvDestResult", "ok": True, "peer": True},
            {"op": "MasterRecvSourceResult", "ok": True, "peer": True},
            {"op": "MasterCloseSourceStdin"},
            {"op": "MasterCloseDestStdin"},
            {"op": "SourceExit", "ok": True},
            {"op": "DestExit", "ok": True},
            {"op": "MasterFinished", "ok": True},
        ],
    }


def happy_transfer_trace() -> dict:
    return {
        "spec": "RemoteTransfer",
        "scenario": "happy_tree",
        "config": {
            "dirs": ["root", "d1", "d1a"],
            "root_dir": "root",
            "parent": {"d1": "root", "d1a": "d1"},
            "files": ["d1/f1"],
            "file_parent": {"d1/f1": "d1"},
            "file_kind": {"d1/f1": "file"},
            "normal_limit": 2,
            "reserve_limit": 2,
            "dry_run": False,
            "fail_early": False,
            "allow_manifests": True,
        },
        "events": [
            {"op": "DestSendLimits"},
            {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
            {"op": "DestSendReady", "dir": "root"},
            {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
            {"op": "DestSendManifestChunk", "dir": "d1"},
            {"op": "DestSendReady", "dir": "d1"},
            {"op": "DestRecvBegin", "dir": "d1a", "class": "Reserve"},
            {"op": "DestSendReady", "dir": "d1a"},
            {"op": "DestRecvEnd", "dir": "d1a", "count": 0},
            {"op": "DestSendRelease", "dir": "d1a"},
            {"op": "DestProcessLeaf", "file": "d1/f1", "outcome": "unchanged"},
            {"op": "DestRecvEnd", "dir": "d1", "count": 2},
            {"op": "DestSendRelease", "dir": "d1"},
            {"op": "DestRecvEnd", "dir": "root", "count": 1},
            {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestRecvDiscoveryComplete", "has_root": True},
            {"op": "DestSendDone"},
            {"op": "SourceOutcome", "ok": True},
            {"op": "DestOutcome", "ok": True},
        ],
    }


def delayed_file_trace(outcome: str) -> dict:
    return {
        "spec": "RemoteTransfer",
        "scenario": "file_settles_after_discovery",
        "config": {
            "dirs": ["root"],
            "root_dir": "root",
            "files": ["f"],
            "file_parent": {"f": "root"},
            "file_kind": {"f": "file"},
            "normal_limit": 2,
            "reserve_limit": 1,
        },
        "events": [
            {"op": "DestSendLimits"},
            {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
            {"op": "DestSendReady", "dir": "root"},
            {"op": "SourceSendFile", "file": "f"},
            {"op": "DestRecvEnd", "dir": "root", "count": 1},
            {"op": "DestRecvDiscoveryComplete", "has_root": True},
            {"op": "DestProcessLeaf", "file": "f", "outcome": outcome},
            {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestSendDone"},
            {"op": "SourceOutcome", "ok": True},
            {"op": "DestOutcome", "ok": outcome == "ok"},
        ],
    }


def source_job_trace(*, ok: bool, observed: bool = True) -> dict:
    config = {
        "files": ["f"],
        "file_parent": {"f": "NONE"},
        "file_kind": {"f": "file"},
        "normal_limit": 2,
        "reserve_limit": 1,
    }
    events = [{"op": "DestSendLimits"}]
    if observed:
        config["observed_source_jobs"] = ["f"]
        events.append({"op": "SourceJobAdmit", "file": "f"})
    events.extend([
        {"op": "SourceSendFile", "file": "f"},
        {"op": "DestRecvFilePayload", "file": "f"},
        {"op": "DestRecvDiscoveryComplete", "has_root": True},
        {"op": "DestSendDone"},
    ])
    if observed:
        events.extend([
            {"op": "SourceRecvDone"},
            {"op": "SourceJobResult", "file": "f", "ok": ok},
        ])
    events.extend([{"op": "SourceOutcome", "ok": ok}, {"op": "DestOutcome", "ok": True}])
    return {"spec": "RemoteTransfer", "config": config, "events": events}


def two_source_jobs_trace() -> dict:
    return {
        "spec": "RemoteTransfer",
        "config": {
            "dirs": ["root"], "root_dir": "root", "files": ["a", "b"],
            "file_parent": {"a": "root", "b": "root"},
            "file_kind": {"a": "file", "b": "file"},
            "normal_limit": 2, "reserve_limit": 1, "observed_source_jobs": ["a", "b"],
        },
        "events": [
            {"op": "DestSendLimits"},
            {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
            {"op": "DestSendReady", "dir": "root"},
            {"op": "SourceJobAdmit", "file": "a"},
            {"op": "SourceJobAdmit", "file": "b"},
            {"op": "SourceSendFile", "file": "a"},
            {"op": "SourceSendFile", "file": "b"},
            {"op": "DestRecvEnd", "dir": "root", "count": 2},
            {"op": "DestRecvDiscoveryComplete", "has_root": True},
            {"op": "DestRecvFilePayload", "file": "a"},
            {"op": "DestRecvFilePayload", "file": "b"},
            {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestSendDone"},
            {"op": "SourceRecvDone"},
            {"op": "SourceJobResult", "file": "a", "ok": True},
            {"op": "SourceJobResult", "file": "b", "ok": True},
            {"op": "SourceOutcome", "ok": True},
            {"op": "DestOutcome", "ok": True},
        ],
    }


def reserved_siblings_trace() -> dict:
    parent = {"d": "root", "a": "d", "b": "a", "c": "a"}
    events = [{"op": "DestSendLimits"}]
    for directory in ["root", "d", "a", "b", "c"]:
        credit = "Normal" if directory in {"root", "d"} else "Reserve"
        events.append({"op": "DestRecvBegin", "dir": directory, "class": credit})
        events.append({"op": "DestSendReady", "dir": directory})
        if directory in {"b", "c"}:
            events.append({"op": "DestRecvEnd", "dir": directory, "count": 0})
    for d in ["a", "d", "root"]:
        events.append({"op": "DestRecvEnd", "dir": d, "count": list(parent.values()).count(d)})
    for d in ["c", "b", "a", "d", "root"]:
        events.append({"op": "DestSendRelease", "dir": d})
    return {
        "spec": "RemoteTransfer",
        "scenario": "reserved_siblings_hold_credit_after_end",
        "config": {
            "dirs": ["root", *parent],
            "root_dir": "root",
            "parent": parent,
            "normal_limit": 2,
            "reserve_limit": 3,
        },
        "events": events + [
            {"op": "DestRecvDiscoveryComplete", "has_root": True},
            {"op": "DestSendDone"},
            {"op": "SourceOutcome", "ok": True},
            {"op": "DestOutcome", "ok": True},
        ],
    }


class TestRemoteSessionTraceValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc_cmd = find_tlc_cmd()

    def assertAccepted(self, payload: dict) -> None:
        ok, detail = validate_payload(self.tlc_cmd, payload)
        self.assertTrue(ok, f"expected trace to be accepted, got:\n{detail}")

    def assertRejected(self, payload: dict) -> None:
        ok, detail = validate_payload(self.tlc_cmd, payload)
        self.assertFalse(ok, f"expected invalid trace to be rejected, but TLC accepted it ({detail})")

    def test_accepts_happy_direct_session(self) -> None:
        self.assertAccepted(happy_session_trace("direct"))

    def test_accepts_auto_fallback_and_tunnel_close(self) -> None:
        trace = {
            "spec": "RemoteSession",
            "scenario": "auto_fallback_ok",
            "config": {"mode": "auto_master"},
            "events": [
                {"op": "MasterSpawnSourceOk"},
                {"op": "MasterSpawnDestOk"},
                {"op": "MasterSendSourceHello"},
                {"op": "SourceSendHello"},
                {"op": "MasterRecvSourceHello"},
                {"op": "MasterSendDestHello"},
                {"op": "DestDirectConnectFailed"},
                {"op": "MasterRecvDirectConnectFailed"},
                {"op": "MasterFallbackTunnelsOpened"},
                {"op": "SourceSendResult", "ok": True, "peer": True},
                {"op": "DestSendResult", "ok": True, "peer": True},
                {"op": "MasterRecvSourceResult", "ok": True, "peer": True},
                {"op": "MasterRecvDestResult", "ok": True, "peer": True},
                {"op": "MasterCloseSourceStdin"},
                {"op": "MasterCloseDestStdin"},
                {"op": "MasterCloseTunnels"},
                {"op": "SourceExit", "ok": True},
                {"op": "DestExit", "ok": True},
                {"op": "MasterFinished", "ok": True},
            ],
        }
        self.assertAccepted(trace)

    def test_accepts_post_copy_exit_error_failing_master(self) -> None:
        trace = happy_session_trace("direct")
        trace["events"][-3] = {"op": "SourceExit", "ok": False}
        trace["events"][-1] = {"op": "MasterFinished", "ok": False}
        self.assertAccepted(trace)

    def test_accepts_master_crash_watchdog_cleanup(self) -> None:
        trace = {
            "spec": "RemoteSession",
            "scenario": "master_crash_watchdog",
            "config": {"mode": "direct"},
            "events": [
                {"op": "MasterSpawnSourceOk"},
                {"op": "MasterSpawnDestOk"},
                {"op": "MasterSendSourceHello"},
                {"op": "SourceSendHello"},
                {"op": "MasterRecvSourceHello"},
                {"op": "MasterSendDestHello"},
                {"op": "MasterCrash"},
                {"op": "SourceSendResult", "ok": False, "peer": False},
                {"op": "DestSendResult", "ok": False, "peer": False},
                {"op": "SourceExit", "ok": False},
                {"op": "DestExit", "ok": False},
            ],
        }
        self.assertAccepted(trace)

    def test_rejects_dest_hello_before_source_hello(self) -> None:
        trace = happy_session_trace("direct")
        # Swap MasterRecvSourceHello and MasterSendDestHello
        trace["events"][4], trace["events"][5] = trace["events"][5], trace["events"][4]
        self.assertRejected(trace)

    def test_rejects_master_success_when_daemon_exited_nonzero(self) -> None:
        trace = happy_session_trace("direct")
        trace["events"][-3] = {"op": "SourceExit", "ok": False}
        # Master falsely reports ok=True despite SourceExit(ok=False)
        self.assertRejected(trace)

    def test_rejects_premature_grace_cutoff_after_post_connect_failure(self) -> None:
        trace = {
            "spec": "RemoteSession",
            "scenario": "bad_grace_after_post_connect",
            "config": {"mode": "direct"},
            "events": [
                {"op": "MasterSpawnSourceOk"},
                {"op": "MasterSpawnDestOk"},
                {"op": "MasterSendSourceHello"},
                {"op": "SourceSendHello"},
                {"op": "MasterRecvSourceHello"},
                {"op": "MasterSendDestHello"},
                {"op": "DestSendResult", "ok": False, "peer": True},
                {"op": "MasterRecvDestResult", "ok": False, "peer": True},
                # Illegal: abandoning source via grace cutoff after peer_connected=True!
                {"op": "MasterCloseSourceStdin"},
                {"op": "MasterCloseDestStdin"},
                {"op": "SourceSendResult", "ok": False, "peer": True},
                {"op": "SourceExit", "ok": False},
                {"op": "DestExit", "ok": False},
                {"op": "MasterFinished", "ok": False},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_direct_connect_failed_in_direct_mode(self) -> None:
        trace = {
            "spec": "RemoteSession",
            "scenario": "illegal_fallback_in_direct_mode",
            "config": {"mode": "direct"},
            "events": [
                {"op": "MasterSpawnSourceOk"},
                {"op": "MasterSpawnDestOk"},
                {"op": "MasterSendSourceHello"},
                {"op": "SourceSendHello"},
                {"op": "MasterRecvSourceHello"},
                {"op": "MasterSendDestHello"},
                {"op": "DestDirectConnectFailed"},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_truncated_session_trace(self) -> None:
        trace = happy_session_trace("direct")
        trace["events"] = trace["events"][:-2]
        self.assertRejected(trace)

    def test_accepts_collect_errors_dest_failure_before_source_success(self) -> None:
        trace = {
            "spec": "RemoteSession",
            "scenario": "collect_errors_dest_fail_then_src_ok",
            "config": {"mode": "direct"},
            "events": [
                {"op": "MasterSpawnSourceOk"},
                {"op": "MasterSpawnDestOk"},
                {"op": "MasterSendSourceHello"},
                {"op": "SourceSendHello"},
                {"op": "MasterRecvSourceHello"},
                {"op": "MasterSendDestHello"},
                {"op": "DestSendResult", "ok": False, "peer": True},
                {"op": "SourceSendResult", "ok": True, "peer": True},
                {"op": "MasterRecvDestResult", "ok": False, "peer": True},
                {"op": "MasterRecvSourceResult", "ok": True, "peer": True},
                {"op": "MasterCloseSourceStdin"},
                {"op": "MasterCloseDestStdin"},
                {"op": "SourceExit", "ok": True},
                {"op": "DestExit", "ok": False},
                {"op": "MasterFinished", "ok": False},
            ],
        }
        self.assertAccepted(trace)


class TestRemoteTransferTraceValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc_cmd = find_tlc_cmd()

    def assertAccepted(self, payload: dict) -> None:
        ok, detail = validate_payload(self.tlc_cmd, payload)
        self.assertTrue(ok, f"expected trace to be accepted, got:\n{detail}")

    def assertRejected(self, payload: dict) -> None:
        ok, detail = validate_payload(self.tlc_cmd, payload)
        self.assertFalse(ok, f"expected invalid trace to be rejected, but TLC accepted it ({detail})")

    def test_accepts_happy_transfer_with_reserve_lane_and_manifest(self) -> None:
        self.assertAccepted(happy_transfer_trace())

    def test_wire_allows_receiver_success_with_late_sender_error(self) -> None:
        self.assertAccepted(source_job_trace(ok=False, observed=False))

    def test_source_drains_after_done_and_keeps_the_worker_result(self) -> None:
        for ok in (True, False):
            with self.subTest(ok=ok):
                trace = source_job_trace(ok=ok)
                self.assertAccepted(trace)
                next(ev for ev in trace["events"] if ev["op"] == "SourceOutcome")["ok"] = not ok
                self.assertRejected(trace)

    def test_observed_file_cannot_close_control_or_report_success_while_pending(self) -> None:
        trace = source_job_trace(ok=True)
        events = trace["events"]
        result = {"op": "SourceJobResult", "file": "f", "ok": True}
        eof = {"op": "ControlSrcEOF"}
        events.insert(events.index(result) + 1, eof)
        self.assertAccepted(trace)
        events.remove(eof)
        events.insert(events.index(result), eof)
        self.assertRejected(trace)
        events.remove(eof)
        events.remove(result)
        events.append(result)
        self.assertRejected(trace)

    def test_missing_source_observations_cannot_be_inferred_for_a_watched_job(self) -> None:
        for missing in ("SourceJobAdmit", "SourceRecvDone", "SourceJobResult"):
            with self.subTest(missing=missing):
                trace = source_job_trace(ok=True)
                trace["events"] = [ev for ev in trace["events"] if ev["op"] != missing]
                self.assertRejected(trace)

    def test_second_outstanding_job_still_blocks_source_success(self) -> None:
        trace = two_source_jobs_trace()
        self.assertAccepted(trace)
        # A second result for a cannot discharge b.
        trace["events"][-3]["file"] = "a"
        self.assertRejected(trace)

    def test_fatal_job_can_cancel_its_admitted_sibling(self) -> None:
        trace = two_source_jobs_trace()
        events = trace["events"]
        events.remove({"op": "SourceJobResult", "file": "b", "ok": True})
        for event in events:
            if event["op"] in ("SourceJobResult", "SourceOutcome"):
                event["ok"] = False
        self.assertAccepted(trace)
        events.remove({"op": "SourceJobResult", "file": "a", "ok": False})
        self.assertRejected(trace)

    def test_root_job_can_fail_before_sending_a_file_header(self) -> None:
        trace = source_job_trace(ok=False)
        trace["events"] = [
            {"op": "DestSendLimits"},
            {"op": "SourceJobAdmit", "file": "f"},
            {"op": "SourceJobResult", "file": "f", "ok": False},
            {"op": "ControlSrcEOF"},
            {"op": "SourceOutcome", "ok": False},
            {"op": "DestOutcome", "ok": False},
        ]
        self.assertAccepted(trace)
        # Discovery can already be on the control stream when the local worker fails.
        trace["events"].insert(3, {"op": "DestRecvDiscoveryComplete", "has_root": True})
        self.assertAccepted(trace)

    def test_an_unrelated_source_abort_can_cancel_a_watched_job_before_done(self) -> None:
        trace = source_job_trace(ok=False)
        trace["events"] = [
            {"op": "DestSendLimits"},
            {"op": "SourceJobAdmit", "file": "f"},
            {"op": "SourceOutcome", "ok": False},
            {"op": "DestOutcome", "ok": False},
        ]
        self.assertAccepted(trace)

    def test_queued_unchanged_file_can_fail_its_control_flush_after_done(self) -> None:
        trace = delayed_file_trace("unchanged")
        trace["config"].update(allow_manifests=True, observed_source_jobs=["f"])
        events = trace["events"]
        ready = events.index({"op": "DestSendReady", "dir": "root"})
        events[ready:ready] = [
            {"op": "SourceJobAdmit", "file": "f"},
            {"op": "DestSendManifestChunk", "dir": "root"},
        ]
        events.remove({"op": "SourceSendFile", "file": "f"})
        source = events.index({"op": "SourceOutcome", "ok": True})
        events[source:source + 1] = [
            {"op": "SourceRecvDone"},
            {"op": "SourceJobResult", "file": "f", "ok": False},
            {"op": "SourceOutcome", "ok": False},
        ]
        events[-1]["ok"] = True
        self.assertAccepted(trace)
        del trace["config"]["observed_source_jobs"]
        trace["events"] = [e for e in events if e["op"] not in (
            "SourceJobAdmit", "SourceRecvDone", "SourceJobResult"
        )]
        self.assertAccepted(trace)

    def test_submission_waiting_for_capacity_can_finish_after_directory_rejection(self) -> None:
        trace = two_source_jobs_trace()
        trace["events"] = [
            {"op": "DestSendLimits"},
            {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
            {"op": "SourceJobAdmit", "file": "a"},
            {"op": "DestSendSkipped", "dir": "root"},
            {"op": "SourceJobResult", "file": "a", "ok": True},
            {"op": "SourceJobAdmit", "file": "b"},
            {"op": "SourceJobResult", "file": "b", "ok": True},
            {"op": "DestRecvEnd", "dir": "root", "count": 2},
            {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestRecvDiscoveryComplete", "has_root": True},
            {"op": "DestSendDone"},
            {"op": "SourceRecvDone"},
            {"op": "SourceOutcome", "ok": True},
            {"op": "DestOutcome", "ok": True},
        ]
        self.assertAccepted(trace)

    def test_admitted_file_can_send_a_skip_only_after_its_parent_is_ready(self) -> None:
        trace = delayed_file_trace("skipped")
        trace["config"]["observed_source_jobs"] = ["f"]
        events = trace["events"]
        events[2:4] = [
            {"op": "SourceJobAdmit", "file": "f"},
            {"op": "DestSendReady", "dir": "root"},
        ]
        leaf = {"op": "DestProcessLeaf", "file": "f", "outcome": "skipped"}
        events.insert(events.index(leaf) + 1, {"op": "SourceJobResult", "file": "f", "ok": True})
        events[-2:] = [
            {"op": "SourceRecvDone"},
            {"op": "SourceOutcome", "ok": False},
            {"op": "DestOutcome", "ok": True},
        ]
        self.assertAccepted(trace)
        ready = {"op": "DestSendReady", "dir": "root"}
        events.remove(ready)
        events.insert(events.index(leaf) + 1, ready)
        self.assertRejected(trace)

    def test_source_result_may_precede_the_destination_reading_its_header(self) -> None:
        trace = source_job_trace(ok=True)
        events = trace["events"]
        result = {"op": "SourceJobResult", "file": "f", "ok": True}
        events.remove(result)
        events.insert(events.index({"op": "SourceSendFile", "file": "f"}), result)
        self.assertAccepted(trace)

    def test_done_observation_requires_a_sent_done(self) -> None:
        trace = source_job_trace(ok=True)
        events = trace["events"]
        events.remove({"op": "SourceRecvDone"})
        events.insert(events.index({"op": "DestSendDone"}), {"op": "SourceRecvDone"})
        self.assertRejected(trace)

    def test_wire_cannot_invent_a_late_file_failure_without_a_payload_job(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "config": {"dry_run": True, "normal_limit": 2, "reserve_limit": 1},
            "events": [
                {"op": "DestRecvDryRunReady"},
                {"op": "DestRecvDiscoveryComplete", "has_root": False},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)
        next(ev for ev in trace["events"] if ev["op"] == "SourceOutcome")["ok"] = False
        self.assertRejected(trace)

    def test_secured_parent_allows_child_manifest_before_parent_ready(self) -> None:
        trace = happy_transfer_trace()
        events = trace["events"]
        parent_ready = {"op": "DestSendReady", "dir": "root"}
        events.remove(parent_ready)
        events.insert(events.index({"op": "DestSendReady", "dir": "d1"}) + 1, parent_ready)
        self.assertAccepted(trace)

    def test_done_requires_a_terminal_outcome_for_every_regular_header(self) -> None:
        trace = delayed_file_trace("ok")
        trace["events"] = [ev for ev in trace["events"] if ev["op"] != "DestProcessLeaf"]
        next(ev for ev in trace["events"] if ev["op"] == "DestRecvEnd")["count"] = 0
        self.assertRejected(trace)

    def test_file_may_settle_after_end_and_discovery(self) -> None:
        for outcome in ("ok", "recoverable_err"):
            with self.subTest(outcome=outcome):
                self.assertAccepted(delayed_file_trace(outcome))

    def test_root_begin_always_has_normal_credit(self) -> None:
        trace = delayed_file_trace("ok")
        trace["events"][1]["class"] = "Reserve"
        self.assertRejected(trace)

    def test_directory_metadata_error_can_surface_after_done(self) -> None:
        trace = delayed_file_trace("ok")
        trace["config"].update(files=[], file_kind={}, file_parent={})
        trace["events"] = [
            ev for ev in trace["events"] if ev["op"] not in {"SourceSendFile", "DestProcessLeaf"}
        ]
        next(ev for ev in trace["events"] if ev["op"] == "DestRecvEnd")["count"] = 0
        trace["events"][-1]["ok"] = False
        self.assertAccepted(trace)

    def test_empty_preview_cannot_infer_a_local_write_failure(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "config": {"dry_run": True, "normal_limit": 2, "reserve_limit": 1},
            "events": [
                {"op": "DestRecvDryRunReady"},
                {"op": "DestRecvDiscoveryComplete", "has_root": False},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)
        trace["events"][-1]["ok"] = False
        self.assertRejected(trace)

    def test_drained_payload_with_local_failure_settles_exactly_one_file(self) -> None:
        trace = delayed_file_trace("recoverable_err")
        trace["events"][6] = {"op": "DestRecvFilePayload", "file": "f"}
        trace["events"][-1]["recoverable_files"] = ["f"]
        self.assertAccepted(trace)
        trace["events"][4]["count"] = 0
        self.assertRejected(trace)

    def test_local_error_witness_must_match_a_delivered_file(self) -> None:
        trace = delayed_file_trace("ok")
        trace["events"][6] = {"op": "DestRecvFilePayload", "file": "f"}
        trace["events"][-1] = {"op": "DestOutcome", "ok": False, "recoverable_files": ["unknown"]}
        self.assertRejected(trace)

    def test_unattributed_error_cannot_override_an_observed_root_file_success(self) -> None:
        trace = delayed_file_trace("ok")
        trace["config"].update(dirs=[], root_dir="NONE", file_parent={"f": "NONE"})
        trace["events"] = [
            ev for ev in trace["events"] if "dir" not in ev
        ]
        self.assertAccepted(trace)
        trace["events"][-1]["ok"] = False
        self.assertRejected(trace)

    def test_root_symlink_frame_can_settle_with_a_collected_creation_error(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "config": {
                "files": ["link"], "file_parent": {"link": "NONE"},
                "file_kind": {"link": "symlink"}, "normal_limit": 2, "reserve_limit": 1,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvSymlink", "file": "link"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)
        trace["events"][-1]["ok"] = False
        self.assertAccepted(trace)
        trace["events"][1] = {"op": "DestProcessLeaf", "file": "link", "outcome": "symlink_ok"}
        self.assertRejected(trace)

    def test_ended_reserve_siblings_may_still_hold_credit(self) -> None:
        self.assertAccepted(reserved_siblings_trace())

    def test_reserve_parent_cannot_end_before_its_active_child(self) -> None:
        trace = reserved_siblings_trace()
        events = trace["events"]
        parent_end = {"op": "DestRecvEnd", "dir": "a", "count": 2}
        events.remove(parent_end)
        events.insert(events.index({"op": "DestRecvEnd", "dir": "c", "count": 0}), parent_end)
        self.assertRejected(trace)

    def test_reserve_cannot_begin_sibling_while_prior_scan_is_active(self) -> None:
        trace = reserved_siblings_trace()
        events = trace["events"]
        first_end = {"op": "DestRecvEnd", "dir": "b", "count": 0}
        events.remove(first_end)
        events.insert(events.index({"op": "DestSendReady", "dir": "c"}), first_end)
        self.assertRejected(trace)

    def test_accepts_short_data_teardown_without_done(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "short_data_teardown",
            "config": {
                "dirs": ["root", "a", "b"],
                "root_dir": "root",
                "parent": {"a": "root", "b": "root"},
                "files": ["a/file"],
                "file_parent": {"a/file": "a"},
                "file_kind": {"a/file": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "a", "class": "Normal"},
                {"op": "DestSendReady", "dir": "a"},
                {"op": "DestRecvBegin", "dir": "b", "class": "Normal"},
                {"op": "SourceSendFile", "file": "a/file"},
                {"op": "DestShortData", "file": "a/file"},
                {"op": "ControlDestEOF"},
                {"op": "DestOutcome", "ok": False},
                {"op": "SourceOutcome", "ok": False},
            ],
        }
        self.assertAccepted(trace)

    def test_accepts_rejected_subtree_release_before_end(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "rejected_dir_release_before_end",
            "config": {
                "dirs": ["root", "bad", "bad/child", "good"],
                "root_dir": "root",
                "parent": {"bad": "root", "bad/child": "bad", "good": "root"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "bad", "class": "Normal"},
                {"op": "DestRecvBegin", "dir": "bad/child", "class": "Normal"},
                {"op": "DestSendSkipped", "dir": "bad"},
                # Rejected dir may release its descriptors before End arrives!
                {"op": "DestSendRelease", "dir": "bad"},
                {"op": "DestSendSkipped", "dir": "bad/child"},
                {"op": "DestSendRelease", "dir": "bad/child"},
                {"op": "DestRecvEnd", "dir": "bad/child", "count": 0},
                {"op": "DestRecvEnd", "dir": "bad", "count": 1},
                {"op": "DestRecvBegin", "dir": "good", "class": "Normal"},
                {"op": "DestSendReady", "dir": "good"},
                {"op": "DestRecvEnd", "dir": "good", "count": 0},
                {"op": "DestSendRelease", "dir": "good"},
                {"op": "DestRecvEnd", "dir": "root", "count": 2},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": False},
            ],
        }
        self.assertAccepted(trace)

    def test_rejects_destination_done_after_short_data(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "illegal_done_after_short_data",
            "config": {
                "dirs": ["root"],
                "root_dir": "root",
                "parent": {},
                "files": ["root/f1"],
                "file_parent": {"root/f1": "root"},
                "file_kind": {"root/f1": "file"},
                "normal_limit": 2,
                "reserve_limit": 1,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "SourceSendFile", "file": "root/f1"},
                {"op": "DestShortData", "file": "root/f1"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_source_success_without_destination_done(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "illegal_source_ok_after_eof",
            "config": {
                "dirs": ["root"],
                "root_dir": "root",
                "parent": {},
                "files": ["root/f1"],
                "file_parent": {"root/f1": "root"},
                "file_kind": {"root/f1": "file"},
                "normal_limit": 2,
                "reserve_limit": 1,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "SourceSendFile", "file": "root/f1"},
                {"op": "DestShortData", "file": "root/f1"},
                {"op": "ControlDestEOF"},
                {"op": "DestOutcome", "ok": False},
                {"op": "SourceOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_manifest_chunk_after_ready(self) -> None:
        trace = happy_transfer_trace()
        # Swap DestSendManifestChunk(d1) and DestSendReady(d1)
        trace["events"][4], trace["events"][5] = trace["events"][5], trace["events"][4]
        self.assertRejected(trace)

    def test_rejects_release_before_end_on_accepted_directory(self) -> None:
        trace = happy_transfer_trace()
        # Swap DestRecvEnd(d1a) and DestSendRelease(d1a)
        trace["events"][8], trace["events"][9] = trace["events"][9], trace["events"][8]
        self.assertRejected(trace)

    def test_rejects_duplicate_directory_release(self) -> None:
        trace = happy_transfer_trace()
        trace["events"].insert(10, {"op": "DestSendRelease", "dir": "d1a"})
        self.assertRejected(trace)

    def test_rejects_normal_directory_inside_reserved_subtree(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "illegal_normal_under_reserve",
            "config": {
                "dirs": ["root", "d1", "d1a", "d1b"],
                "root_dir": "root",
                "parent": {"d1": "root", "d1a": "d1", "d1b": "d1a"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 3,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestRecvBegin", "dir": "d1a", "class": "Reserve"},
                {"op": "DestSendReady", "dir": "d1a"},
                # Illegal: Normal child under active Reserve parent!
                {"op": "DestRecvBegin", "dir": "d1b", "class": "Normal"},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_normal_credit_overflow(self) -> None:
        trace = happy_transfer_trace()
        # Try admitting 3 concurrent Normal dirs when normal_limit = 2
        trace["events"][6] = {"op": "DestRecvBegin", "dir": "d1a", "class": "Normal"}
        self.assertRejected(trace)

    def test_rejects_file_before_parent_ready(self) -> None:
        trace = happy_transfer_trace()
        # Move DestProcessLeaf(d1/f1) before DestSendReady(d1)
        leaf = trace["events"].pop(10)
        trace["events"].insert(4, leaf)
        self.assertRejected(trace)

    def test_accepts_file_header_and_completion_after_parent_ready(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "file_header_after_ready",
            "config": {
                "dirs": ["root", "d1"],
                "root_dir": "root",
                "parent": {"d1": "root"},
                "files": ["d1/f1"],
                "file_parent": {"d1/f1": "d1"},
                "file_kind": {"d1/f1": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "SourceSendFile", "file": "d1/f1"},
                {"op": "DestProcessLeaf", "file": "d1/f1", "outcome": "ok"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 1},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestRecvEnd", "dir": "root", "count": 1},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)

    def test_rejects_file_header_before_parent_ready_even_if_completed_after_ready(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "file_header_before_ready",
            "config": {
                "dirs": ["root", "d1"],
                "root_dir": "root",
                "parent": {"d1": "root"},
                "files": ["d1/f1"],
                "file_parent": {"d1/f1": "d1"},
                "file_kind": {"d1/f1": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                # Illegal: file header arrives before d1's DirectoryReady, even though payload completes after!
                {"op": "SourceSendFile", "file": "d1/f1"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestProcessLeaf", "file": "d1/f1", "outcome": "ok"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 1},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestRecvEnd", "dir": "root", "count": 1},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_wrong_directory_end_count(self) -> None:
        trace = happy_transfer_trace()
        # d1 has 2 children (d1a + d1/f1); lie and report count=3
        trace["events"][11] = {"op": "DestRecvEnd", "dir": "d1", "count": 3}
        self.assertRejected(trace)

    def test_rejects_done_before_directory_released(self) -> None:
        trace = happy_transfer_trace()
        # Remove DestSendRelease(root) before DestSendDone
        trace["events"].pop(14)
        self.assertRejected(trace)

    def test_rejects_undercounted_directory_end(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "undercounted_end",
            "config": {
                "dirs": ["root", "d1"],
                "root_dir": "root",
                "parent": {"d1": "root"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestSendReady", "dir": "d1"},
                # Lie: root has child d1, but claims count=0 and releases before d1 ends
                {"op": "DestRecvEnd", "dir": "root", "count": 0},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 0},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_child_begin_after_parent_finalized(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "late_child_after_finalized_parent",
            "config": {
                "dirs": ["root", "d1"],
                "root_dir": "root",
                "parent": {"d1": "root"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvEnd", "dir": "root", "count": 0},
                {"op": "DestSendRelease", "dir": "root"},
                # Illegal: child arrives after root already finalized
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 0},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_interleaved_reply_during_manifest_burst(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "interleaved_manifest_burst",
            "config": {
                "dirs": ["root", "d1", "d2"],
                "root_dir": "root",
                "parent": {"d1": "root", "d2": "root"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestRecvBegin", "dir": "d2", "class": "Normal"},
                {"op": "DestSendManifestChunk", "dir": "d1"},
                # Illegal: d2 Ready interleaved before d1's manifest burst closes with d1 Ready
                {"op": "DestSendReady", "dir": "d2"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 0},
                {"op": "DestRecvEnd", "dir": "d2", "count": 0},
                {"op": "DestRecvEnd", "dir": "root", "count": 2},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestSendRelease", "dir": "d2"},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_accepts_ignore_existing_dir_skip_under_fail_early(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "ignore_existing_dir_skip_fail_early",
            "config": {
                "dirs": ["root", "existing"],
                "root_dir": "root",
                "parent": {"existing": "root"},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": True,
                "allow_manifests": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "existing", "class": "Normal"},
                {"op": "DestSendSkipped", "dir": "existing"},
                {"op": "DestSendRelease", "dir": "existing"},
                {"op": "DestRecvEnd", "dir": "existing", "count": 0},
                {"op": "DestRecvEnd", "dir": "root", "count": 1},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)

    def test_accepts_root_content_hash_unchanged(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "root_content_hash_unchanged",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                {"op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertAccepted(trace)

    def test_hash_disconnect_requires_a_request_that_never_received_a_reply(self) -> None:
        request = {"op": "DestRecvContentHashRequest", "file": "."}
        reply = {"op": "DestSendContentHashResponse", "file": "."}
        for phase, exchange in (("before request", []), ("after reply", [request, reply])):
            with self.subTest(disconnect=phase):
                trace = {
                    "spec": "RemoteTransfer",
                    "scenario": "disconnect_with_unanswered_content_hash",
                    "config": {
                        "files": ["."], "file_parent": {".": "NONE"}, "file_kind": {".": "file"},
                        "normal_limit": 2, "reserve_limit": 1, "allow_content_hash": True,
                    },
                    "events": [
                        {"op": "DestSendLimits"},
                        {"op": "DestRecvDiscoveryComplete", "has_root": True},
                        *exchange,
                        {"op": "ControlSrcEOF"}, {"op": "ControlDestEOF"},
                        {"op": "SourceOutcome", "ok": False}, {"op": "DestOutcome", "ok": False},
                    ],
                }
                ok, detail = validate_payload(self.tlc_cmd, trace)
                self.assertFalse(ok, detail)
                self.assertIn("UnansweredRootHashAtShutdown", detail)

    def test_rejects_content_hash_request_when_content_hash_disabled(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "content_hash_disabled_with_manifests",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": False,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                {"op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_content_hash_request_before_directory_ready(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "content_hash_before_ready",
            "config": {
                "dirs": ["root", "d1"],
                "root_dir": "root",
                "parent": {"d1": "root"},
                "files": ["d1/f1"],
                "file_parent": {"d1/f1": "d1"},
                "file_kind": {"d1/f1": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                # Illegal: ContentHashRequest arrives before d1's DirectoryReady
                {"op": "DestRecvContentHashRequest", "file": "d1/f1"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestSendContentHashResponse", "file": "d1/f1"},
                {"op": "DestProcessLeaf", "file": "d1/f1", "outcome": "unchanged"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 1},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestRecvEnd", "dir": "root", "count": 1},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_content_hash_response_during_manifest_burst(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "content_hash_response_during_manifest_burst",
            "config": {
                "dirs": ["root", "d1", "d2"],
                "root_dir": "root",
                "parent": {"d1": "root", "d2": "root"},
                "files": ["d1/f1"],
                "file_parent": {"d1/f1": "d1"},
                "file_kind": {"d1/f1": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvBegin", "dir": "d1", "class": "Normal"},
                {"op": "DestSendReady", "dir": "d1"},
                {"op": "DestRecvContentHashRequest", "file": "d1/f1"},
                {"op": "DestRecvBegin", "dir": "d2", "class": "Normal"},
                {"op": "DestSendManifestChunk", "dir": "d2"},
                # Illegal: ContentHashResponse interleaved inside d2's manifest burst
                {"op": "DestSendContentHashResponse", "file": "d1/f1"},
                {"op": "DestSendReady", "dir": "d2"},
                {"op": "DestProcessLeaf", "file": "d1/f1", "outcome": "unchanged"},
                {"op": "DestRecvEnd", "dir": "d1", "count": 1},
                {"op": "DestRecvEnd", "dir": "d2", "count": 0},
                {"op": "DestRecvEnd", "dir": "root", "count": 2},
                {"op": "DestSendRelease", "dir": "d1"},
                {"op": "DestSendRelease", "dir": "d2"},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_file_outcome_while_content_hash_pending(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "file_outcome_before_content_hash_response",
            "config": {
                "dirs": ["root"],
                "root_dir": "root",
                "parent": {},
                "files": ["f1"],
                "file_parent": {"f1": "root"},
                "file_kind": {"f1": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
                {"op": "DestSendManifestChunk", "dir": "root"},
                {"op": "DestSendReady", "dir": "root"},
                {"op": "DestRecvContentHashRequest", "file": "f1"},
                # Illegal: FileUnchanged arrives before ContentHashResponse is sent
                {"op": "DestProcessLeaf", "file": "f1", "outcome": "unchanged"},
                {"op": "DestSendContentHashResponse", "file": "f1"},
                {"op": "DestRecvEnd", "dir": "root", "count": 1},
                {"op": "DestSendRelease", "dir": "root"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_done_while_content_hash_pending(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "done_while_content_hash_pending",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                # Illegal: Done sent before answering pending ContentHashRequest
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_duplicate_content_hash_request(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "duplicate_content_hash_request",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                # Illegal: second ContentHashRequest for the same file
                {"op": "DestRecvContentHashRequest", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                {"op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_duplicate_content_hash_response(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "duplicate_content_hash_response",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                # Illegal: duplicate ContentHashResponse for the same file
                {"op": "DestSendContentHashResponse", "file": "."},
                {"op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_root_file_unchanged_without_content_hash(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "root_unchanged_without_content_hash",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                # Illegal: root FileUnchanged without prior ContentHashRequest/Response
                {"op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)

    def test_rejects_source_send_file_while_content_hash_pending(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "source_send_file_while_content_hash_pending",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": ["."],
                "file_parent": {".": "NONE"},
                "file_kind": {".": "file"},
                "normal_limit": 4,
                "reserve_limit": 2,
                "dry_run": False,
                "fail_early": False,
                "allow_manifests": True,
                "allow_content_hash": True,
            },
            "events": [
                {"op": "DestSendLimits"},
                {"op": "DestRecvDiscoveryComplete", "has_root": True},
                {"op": "DestRecvContentHashRequest", "file": "."},
                # Illegal: SourceSendFile arrives before ContentHashResponse is sent
                {"op": "SourceSendFile", "file": "."},
                {"op": "DestSendContentHashResponse", "file": "."},
                {"op": "DestRecvFilePayload", "file": "."},
                {"op": "DestSendDone"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assertRejected(trace)


def tracker_trace() -> dict:
    def sample(
        op, directory, phase, processed, parent=None, *,
        ack=False, root_done=False, discovered=False, done=False, **fields,
    ):
        return {
            "op": op, "dir": directory, "phase": phase,
            "processed": processed, "parent_processed": parent,
            "root_complete": root_done, "ack_pending": ack, "done": done,
            "discovered": discovered, "closing": False, "collected": False, **fields,
        }

    return {
        "spec": "DirectoryTracker",
        "scenario": "child_commits_before_parent_ready",
        "root": "r",
        "dirs": ["r", "c"],
        "parent": {"r": "r", "c": "r"},
        "fail_early": False,
        "events": [
            sample("Admit", "r", "preparing", 0, ack=True),
            sample("Admit", "c", "preparing", 0, 0, ack=True),
            sample("Secure", "r", "secured", 0, ack=True),
            sample("Secure", "c", "secured", 0, 0, ack=True),
            sample("Ready", "c", "announced", 0, 0),
            sample("End", "c", "announced", 0, 0, count=0),
            sample("Claim", "c", "finalizing", None, 0),
            sample("Commit", "c", "absent", None, 1),
            sample("End", "r", "secured", 1, count=1, ack=True),
            sample("Discover", "r", "secured", 1, ack=True, discovered=True),
            sample("Ready", "r", "announced", 1, discovered=True),
            sample("Claim", "r", "finalizing", None, discovered=True),
            sample("Commit", "r", "absent", None, root_done=True, discovered=True, done=True),
        ],
    }


class TestDirectoryTrackerTrace(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc_cmd = find_tlc_cmd()

    def test_accepts_child_commit_before_parent_ready(self) -> None:
        ok, detail = validate_payload(self.tlc_cmd, tracker_trace())
        self.assertTrue(ok, detail)

    def test_claim_leaves_parent_outstanding(self) -> None:
        trace = tracker_trace()
        claim = next(ev for ev in trace["events"] if ev["op"] == "Claim")
        claim["parent_processed"] = 1
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Invariant TrackerSnapshotMatches is violated", detail)

    def test_child_cannot_secure_before_parent_publication(self) -> None:
        trace = tracker_trace()
        events = trace["events"]
        events[2], events[3] = events[3], events[2]
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Deadlock reached", detail)

    def test_published_parent_cannot_later_reject(self) -> None:
        trace = tracker_trace()
        events = trace["events"]
        events[3] = dict(
            events[2], op="Reject", phase="rejected", processed=None, root_complete=True
        )
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Deadlock reached", detail)

    def test_dropped_finalizer_cannot_commit(self) -> None:
        trace = tracker_trace()
        events = trace["events"]
        cancelled = dict(events[6], op="Cancel", closing=True)
        trace["events"] = [*events[:7], cancelled]
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertTrue(ok, detail)
        trace["events"].append(dict(events[7], closing=True))
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Deadlock reached", detail)

    def test_same_child_cannot_commit_twice(self) -> None:
        trace = tracker_trace()
        events = trace["events"]
        child_commit = next(ev for ev in events if ev["op"] == "Commit")
        events.insert(events.index(child_commit) + 1, child_commit.copy())
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Deadlock reached", detail)

    def test_unfinished_internal_trace_is_rejected(self) -> None:
        trace = tracker_trace()
        trace["events"].pop()
        ok, detail = validate_payload(self.tlc_cmd, trace)
        self.assertFalse(ok)
        self.assertIn("Deadlock reached", detail)


class TestTransferReachability(unittest.TestCase):
    def assertReachable(self, config: str, predicate: str) -> None:
        # An invariant can pass vacuously. Ask the exhaustive model for an actual witness.
        source = tla_check.SPEC_ROOT / "remote-transfer"
        model = next(module for group, module, cfg in tla_check.MODEL_CONFIGS
                     if group == source.name and cfg == config)
        with tempfile.TemporaryDirectory(prefix="rcp-tla-witness-") as tmp:
            work = Path(tmp)
            for module in source.glob("*.tla"):
                shutil.copyfile(module, work / module.name)
            (work / "Witness.tla").write_text(
                f"---- MODULE Witness ----\nEXTENDS {model}\n"
                f"Unreachable == ~({predicate})\n====\n",
                encoding="utf-8",
            )
            (work / "Witness.cfg").write_text(
                (source / config).read_text() + "\nINVARIANT Unreachable\n", encoding="utf-8"
            )
            rc, output = tla_check.run_tlc(find_tlc_cmd(), work, "Witness.cfg", "Witness", "1")
        self.assertNotEqual(rc, 0)
        self.assertIn("Invariant Unreachable is violated", output)

    def test_abandoned_child_with_parent_outstanding(self) -> None:
        self.assertReachable("RootRejectMC.cfg", r'''
            \E d \in Dirs : d # RootDir /\ dstDirState[d] = "abandoned"
              /\ dstFatal /\ ~dstDirSettledParent[d] /\ ~dstLifeReleased[d]
              /\ dstDirCompleted[Parent[d]] = 0''')

    def test_done_received_with_two_source_jobs_outstanding(self) -> None:
        self.assertReachable("SourceJobsMC.cfg", r'''
            doneRecv /\ ~ctrlSrcClosed /\ Cardinality(ActiveSourceJobs) = 2''')

    def test_late_failure_cancels_a_sibling_and_preserves_receiver_success(self) -> None:
        self.assertReachable("SourceJobsMC.cfg", r'''
            doneRecv /\ dstOutcome = "ok" /\ srcOutcome = "err"
              /\ (\E e \in Files : srcJobs[e] = "failed")
              /\ (\E e \in Files : srcJobs[e] = "cancelled")''')

    def test_full_file_admission_with_workers_waiting_for_ready(self) -> None:
        self.assertReachable("BoundedReadyMC.cfg", r"ReadyPressure /\ SrcReserveHeld = 2")

    def test_full_file_admission_with_a_worker_waiting_for_the_only_stream(self) -> None:
        self.assertReachable("BoundedStreamMC.cfg", r"StreamPressure /\ SrcReserveHeld = 1")

    def test_reserved_sibling_can_wait_on_the_last_local_descriptor(self) -> None:
        self.assertReachable("DirectoryCreditMC.cfg", "LocalSiblingPressure")

    def test_reserved_sibling_can_wait_on_the_peer_release(self) -> None:
        self.assertReachable("DirectoryCreditMC.cfg", "PeerSiblingPressure")

    def test_dereferenced_sibling_can_wait_for_a_held_peer_release(self) -> None:
        self.assertReachable("DirectoryCreditPathMC.cfg", "PathSiblingPressure")

    def test_dereferenced_sibling_can_reuse_credit_while_the_file_job_is_active(self) -> None:
        self.assertReachable("DirectoryCreditPathMC.cfg", "PathSiblingReuse")

    def test_partial_child_prune_can_leave_either_sibling_for_retry(self) -> None:
        for removed in ("child/a", "child/b"):
            with self.subTest(removed=removed):
                self.assertReachable("DeleteRetryMC.cfg", rf'runsFinished = 1 /\ runStart = (Files \ {{"{removed}"}})')


class TestCheckCliHelpers(unittest.TestCase):
    def test_named_drain_workload_requires_both_results_after_done(self) -> None:
        trace = two_source_jobs_trace()
        name = "source_job_drains_after_done"
        trace["scenario"] = name
        events = trace["events"]
        result = {"op": "SourceJobResult", "file": "a", "ok": True}
        events.remove(result)
        events.insert(events.index({"op": "SourceRecvDone"}), result)
        with tempfile.TemporaryDirectory(prefix="rcp-tla-drain-coverage-") as tmp:
            path = Path(tmp) / "trace.json"
            path.write_text(json.dumps(trace))
            _, ok, _, detail = tla_check.validate_one_trace(
                [], path, required_scenarios={f"RemoteTransfer:{name}"}
            )
        self.assertFalse(ok)
        self.assertIn("expected (2, 0, 0), got (1, 0, 0)", detail)

    def test_watched_source_jobs_must_name_distinct_regular_files(self) -> None:
        trace = source_job_trace(ok=True)
        with tempfile.TemporaryDirectory(prefix="rcp-tla-drain-config-") as tmp:
            for invalid in (["unknown"], ["f", "f"], "f"):
                with self.subTest(config=invalid):
                    trace["config"]["observed_source_jobs"] = invalid
                    with self.assertRaisesRegex(ValueError, "distinct regular files"):
                        tla_check.generate_transfer_trace_module(Path(tmp), trace)

    def test_replay_checks_the_safety_invariants_in_every_exhaustive_config(self) -> None:
        configs = {tla_check.SPEC_ROOT / subdir / cfg: module
                   for subdir, module, cfg in tla_check.MODEL_CONFIGS}
        self.assertEqual(set(configs), set(tla_check.SPEC_ROOT.glob("remote-*/*.cfg")))
        transfer = tla_check.transfer_invariants("none")
        bounded = tla_check.ADMISSION_INVARIANTS + transfer
        replay_invariants = {
            "RemoteSession": tla_check.SESSION_INVARIANTS,
            "RemoteTransferMC": transfer,
            "BoundedAdmissionMC": bounded,
            "ManifestAdmissionMC": tla_check.ADMISSION_INVARIANTS + tla_check.transfer_invariants("manifest"),
            "DirectoryCreditMC": tla_check.directory_credit_invariants("none") + bounded,
            "DirectoryCreditDisconnectMC": tla_check.directory_credit_invariants("disconnect") + bounded,
            "FileAccountingMC": tla_check.ACCOUNTING_INVARIANTS,
            "DeleteRetryMC": tla_check.DELETE_RETRY_INVARIANTS,
            "RemoteDeleteMC": tla_check.DELETE_INVARIANTS,
        }
        for path, module in sorted(configs.items()):
            with self.subTest(config=path.name):
                exhaustive = re.findall(r"^INVARIANT\s+(\w+)$", path.read_text(), re.MULTILINE)
                self.assertEqual(set(exhaustive), set(replay_invariants[module]) - {"TraceAccepted"})

    def test_duplicate_workload_cannot_replace_missing_named_scenario(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rcp-tla-corpus-") as tmp:
            root = Path(tmp)
            for name in ("one", "two"):
                (root / f"{name}.json").write_text(json.dumps(happy_session_trace()))
            stderr = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(stderr):
                result = tla_check.cmd_validate_traces(
                    find_tlc_cmd(), [root], jobs=2, min_traces=2,
                    required_scenarios={
                        "RemoteSession:happy_direct",
                        "DirectoryTracker:cancelled_finalizer",
                    },
                )
            self.assertNotEqual(result, 0)
            self.assertIn("DirectoryTracker:cancelled_finalizer", stderr.getvalue())
            self.assertNotIn("RemoteSession:happy_direct", stderr.getvalue())

    def test_verify_tlc_success_rejects_vacuous_zero_state_run(self) -> None:
        output = (
            "Model checking completed. No error has been found.\n"
            "0 states generated, 0 distinct states found, 0 states left on queue.\n"
        )
        ok, detail = tla_check.verify_tlc_success(0, output, min_distinct=1)
        self.assertFalse(ok)
        self.assertIn("vacuous", detail)

    def test_verify_tlc_success_rejects_short_trace_state_count(self) -> None:
        output = (
            "Model checking completed. No error has been found.\n"
            "3 states generated, 2 distinct states found, 0 states left on queue.\n"
        )
        ok, _ = tla_check.verify_tlc_success(0, output, min_distinct=5)
        self.assertFalse(ok)
        ok2, _ = tla_check.verify_tlc_success(0, output, min_distinct=2)
        self.assertTrue(ok2)

    def test_verify_tlc_success_requires_completion_banner(self) -> None:
        output = "5 states generated, 5 distinct states found, 0 states left on queue.\n"
        ok, detail = tla_check.verify_tlc_success(0, output, min_distinct=1)
        self.assertFalse(ok)
        self.assertIn("completion banner", detail)

    def test_tla_str_escapes_control_chars(self) -> None:
        self.assertEqual(tla_check.tla_str('a\\b"c\nd\re\tf'), '"a\\\\b\\"c\\nd\\re\\tf"')

    def test_collect_trace_files_deduplicates_and_rejects_missing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rcp-tla-collect-") as tmp:
            root = Path(tmp)
            f1 = root / "a.json"
            f1.write_text("{}", encoding="utf-8")
            found = tla_check.collect_trace_files([root, f1])
            self.assertEqual(len(found), 1)
            with self.assertRaises(FileNotFoundError):
                tla_check.collect_trace_files([root / "missing.json"])

    def test_validate_one_trace_returns_failure_on_malformed_json_or_bad_mode(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rcp-tla-bad-") as tmp:
            bad_json = Path(tmp) / "bad.json"
            bad_json.write_text("{not valid json", encoding="utf-8")
            _, ok, _, detail = tla_check.validate_one_trace(["true"], bad_json)
            self.assertFalse(ok)
            self.assertIn("invalid trace", detail)

            bad_mode = Path(tmp) / "bad_mode.json"
            bad_mode.write_text(
                json.dumps(
                    {
                        "spec": "RemoteSession",
                        "scenario": "bad_mode",
                        "config": {"mode": "ssh"},
                        "events": [{"op": "MasterSpawnSourceOk"}],
                    }
                ),
                encoding="utf-8",
            )
            _, ok2, _, detail2 = tla_check.validate_one_trace(["true"], bad_mode)
            self.assertFalse(ok2)
            self.assertIn("invalid RemoteSession config.mode", detail2)


if __name__ == "__main__":
    unittest.main()
