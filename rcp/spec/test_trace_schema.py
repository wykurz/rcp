"""Regression tests for the JSON records shared by Rust workloads and TLC fixtures."""

import unittest
from unittest.mock import patch

from rcp.spec import trace_schema
from rcp.spec.test_bounded_admission import bounded_transfer
from rcp.spec.test_check import happy_session_trace, tla_check, tracker_trace, validate_payload
from rcp.spec.test_delete_retry import partial_retry_trace
from rcp.spec.test_remote_delete import healthy_sibling_with_late_file_skipped_trace


class TestTraceSchema(unittest.TestCase):
    def assert_rejected_before_replay(self, trace, *fragments, required_scenarios=None):
        with patch.object(tla_check, "run_tlc") as run_tlc:
            ok, detail = validate_payload([], trace, required_scenarios=required_scenarios)
        self.assertFalse(ok, detail)
        for fragment in fragments:
            self.assertIn(fragment, detail)
        run_tlc.assert_not_called()

    def test_misspelled_count_is_rejected_before_workload_checks(self):
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "dry_run_delete_preview",
            "events": [
                {"op": "DestRecvDryRunReady"},
                {"op": "DestRecvDryRunDeleteBegin", "dir": ".", "is_root": True},
                {"op": "DestRecvDryRunDeleteKeepNames", "dir": ".", "count_typo": 1},
            ],
        }
        self.assert_rejected_before_replay(
            trace, "RemoteTransfer", "event 3", "DestRecvDryRunDeleteKeepNames",
            "missing: count", "unexpected: count_typo",
            required_scenarios={"RemoteTransfer:dry_run_delete_preview"},
        )

    def test_misspelled_file_header_is_rejected_before_projection(self):
        trace = bounded_transfer()
        index = next(i for i, event in enumerate(trace["events"]) if event["op"] == "SourceSendFile")
        trace["events"][index]["op"] = "SourceSendFiel"
        self.assert_rejected_before_replay(trace, f"event {index + 1}", "unknown op", "SourceSendFiel")

    def test_fields_are_specific_to_the_operation(self):
        trace = happy_session_trace()
        trace["events"][0]["ok"] = True
        self.assert_rejected_before_replay(trace, "event 1", "MasterSpawnSourceOk", "unexpected: ok")

    def test_boolean_result_rejects_integer_one(self):
        trace = happy_session_trace()
        trace["events"][-1]["ok"] = 1
        self.assert_rejected_before_replay(trace, "MasterFinished", "ok", "boolean")

    def test_nullable_tracker_counts_must_still_be_present(self):
        trace = tracker_trace()
        event = next(e for e in trace["events"] if e["op"] == "Claim")
        self.assertIsNone(event.pop("processed"))
        self.assert_rejected_before_replay(trace, "DirectoryTracker", "Claim", "missing: processed")

    def test_transfer_end_requires_authorization_when_delete_is_enabled(self):
        trace = {"spec": "RemoteTransfer", "config": {},
                 "events": [{"op": "DestRecvEnd", "dir": ".", "count": 0}]}
        trace_schema.validate_events(trace)
        trace["config"]["delete"] = True
        self.assert_rejected_before_replay(trace, "DestRecvEnd", "missing: delete_authorized")

    def test_delete_setting_uses_the_same_boolean_in_the_schema_and_replay(self):
        trace = bounded_transfer()
        trace["config"]["delete"] = 1
        self.assert_rejected_before_replay(trace, "config.delete", "boolean")

    def test_root_and_child_delete_snapshots_have_different_fields(self):
        trace = healthy_sibling_with_late_file_skipped_trace()
        root = next(e for e in trace["events"] if e["op"] == "Commit" and e["dir"] == "root")
        root["parent_has_error"] = False
        self.assert_rejected_before_replay(trace, "RemoteDelete", "Commit", "unexpected: parent_has_error")
        del root["parent_has_error"]
        child = next(e for e in trace["events"] if e["op"] == "Commit" and e["dir"] != "root")
        del child["parent_has_error"]
        self.assert_rejected_before_replay(trace, "RemoteDelete", "Commit", "missing: parent_has_error")

    def test_retry_counts_and_file_sets_keep_their_json_types(self):
        for field, value, kind in (
            ("bytes_removed", True, "nonnegative integer"),
            ("bytes_removed", -1, "nonnegative integer"),
            ("present", ["x", "x"], "array of distinct strings"),
            ("present", None, "array of distinct strings"),
        ):
            with self.subTest(field=field, value=value):
                trace = partial_retry_trace()
                trace["events"][-1][field] = value
                self.assert_rejected_before_replay(trace, "DeleteRetry", "RunResult", field, kind)

    def test_schema_declarations_use_known_fields_types_and_conditions(self):
        fields = set()
        for spec, family in trace_schema.SPECS.items():
            self.assertLessEqual(family.keys(), {"required", "events"}, spec)
            fields.update(family.get("required", []))
            for op, shape in family["events"].items():
                with self.subTest(spec=spec, op=op):
                    self.assertLessEqual(
                        shape.keys(), {"required", "optional", "required_when", "optional_when", "views"}
                    )
                    fields.update(shape.get("required", []), shape.get("optional", []))
                    for key in ("required_when", "optional_when"):
                        conditions = shape.get(key, {})
                        fields.update(conditions)
                        self.assertLessEqual(set(conditions.values()), trace_schema.CONDITIONS.keys())
        self.assertEqual(fields, trace_schema.FIELD_TYPES.keys())
        self.assertEqual(set(trace_schema.FIELD_TYPES.values()), trace_schema.FIELD_CHECKS.keys())
