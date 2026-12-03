"""An overwrite comparison match can finish while another sender owns the only slot."""

import unittest

from test_check import find_tlc_cmd, validate_payload


def manifest_copy() -> dict:
    files = ["kept", "changed"]
    return {
        "spec": "RemoteTransfer",
        "scenario": "ready_manifest_preserves_file_while_only_sender_is_blocked",
        "config": {
            "files": files, "observed_source_jobs": files, "file_kind": dict.fromkeys(files, "file"),
            "dirs": ["root"], "root_dir": "root", "parent": {}, "file_parent": dict.fromkeys(files, "root"),
            "allow_manifests": True, "normal_limit": 2, "reserve_limit": 2,
            "scan_limit": 1, "pending_limit": 1, "stream_limit": 1,
        },
        "events": [
            {"op": "DestSendLimits"}, {"op": "SourceRegisterBegin", "dir": "root"},
            {"op": "DestRecvBegin", "dir": "root", "class": "Normal"},
            {"op": "DestSendManifestChunk", "dir": "root"}, {"op": "DestSendReady", "dir": "root"},
            {"op": "SourceRecvReady", "dir": "root"}, {"op": "SourceJobAdmit", "file": "changed"},
            {"op": "SourceAcquireStream", "file": "changed"}, {"op": "SourceSendFile", "file": "changed"},
            {"op": "DestRecvFilePayload", "file": "changed"},
            {"op": "DestProcessLeaf", "file": "kept", "outcome": "unchanged"},
            {"op": "SourceReleaseStream", "file": "changed"}, {"op": "SourceJobResult", "file": "changed", "ok": True},
            {"op": "DestRecvEnd", "dir": "root", "count": 2}, {"op": "DestSendRelease", "dir": "root"},
            {"op": "DestRecvDiscoveryComplete", "has_root": True}, {"op": "DestSendDone"}, {"op": "SourceRecvDone"},
            {"op": "DestOutcome", "ok": True}, {"op": "SourceOutcome", "ok": True},
        ],
    }


class TestManifestAdmission(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assert_replay(self, trace: dict, *, named: bool, failure: str | None = None) -> None:
        required = {f"RemoteTransfer:{trace['scenario']}"} if named else set()
        ok, detail = validate_payload(self.tlc, trace, required_scenarios=required)
        self.assertEqual(ok, failure is None, detail)
        if failure is not None:
            self.assertIn(failure, detail)

    def test_named_copy_requires_the_matching_path_under_pressure(self) -> None:
        trace = manifest_copy()
        self.assert_replay(trace, named=True)
        for change in ("release_early", "swap_paths"):
            with self.subTest(change=change):
                trace = manifest_copy()
                events = trace["events"]
                if change == "release_early":
                    release = next(e for e in events if e["op"] == "SourceReleaseStream")
                    events.remove(release)
                    events.insert(next(i for i, e in enumerate(events) if e["op"] == "DestProcessLeaf"), release)
                else:
                    for e in events:
                        if "file" in e:
                            e["file"] = "kept" if e["file"] == "changed" else "changed"
                self.assert_replay(trace, named=False)
                failure = "CopyOutcomes is violated" if change == "swap_paths" else "TraceAccepted is violated"
                self.assert_replay(trace, named=True, failure=failure)

    def test_pending_manifest_may_already_have_an_admitted_job(self) -> None:
        trace = manifest_copy()
        events = trace["events"]
        events.insert(3, {"op": "SourceJobAdmit", "file": "kept"})
        events.insert(next(i for i, e in enumerate(events) if e.get("file") == "changed"),
                      {"op": "SourceJobResult", "file": "kept", "ok": True})
        # The receiver may see FileUnchanged after the worker has returned and its slot was reused.
        self.assert_replay(trace, named=False)
        self.assert_replay(trace, named=True, failure="TraceAccepted is violated")
