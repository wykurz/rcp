"""Replay a partial child prune and a clean retry against the observed filesystem."""

import unittest

from test_check import find_tlc_cmd, validate_payload


def unlink(file: str, ok: bool) -> dict:
    return {"op": "Unlink", "file": file, "ok": ok}


def run_result(ok: bool, files: int, size: int, present: list[str]) -> dict:
    return {"op": "RunResult", "ok": ok, "files_removed": files, "bytes_removed": size, "present": present}


def partial_retry_trace(*, a_first: bool = True) -> dict:
    if a_first:
        first, second, first_bytes, retry_bytes = "child/a", "child/b", 3, 18
    else:
        first, second, first_bytes, retry_bytes = "child/b", "child/a", 7, 14
    return {
        "spec": "DeleteRetry", "scenario": "partial_child_prune_then_retry",
        "files": {"child/a": 3, "child/b": 7, "ancestor": 11, "child/protected": 17},
        "events": [
            unlink(first, True), unlink(second, False),
            run_result(False, 1, first_bytes, ["ancestor", second, "child/protected"]),
            unlink(second, True), unlink("ancestor", True),
            run_result(True, 2, retry_bytes, ["child/protected"]),
        ],
    }


class TestDeleteRetry(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assert_replay(self, trace: dict, failure: str | None = None) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertEqual(ok, failure is None, detail)
        if failure is not None:
            self.assertIn(failure, detail)

    def test_partial_prune_can_remove_either_child_first(self) -> None:
        for a_first in (True, False):
            with self.subTest(a_first=a_first):
                self.assert_replay(partial_retry_trace(a_first=a_first))

    def test_named_workload_requires_a_success_before_a_different_child_fails(self) -> None:
        trace = partial_retry_trace()
        events = trace["events"]
        events[0], events[1] = events[1], events[0]
        self.assert_replay(trace, "Deadlock reached")
        # Collect-errors can finish a sibling after the fault, but this is a different workload.
        self.assert_replay({**trace, "scenario": "failure_first"})
        trace = partial_retry_trace()
        trace["events"][1]["file"] = "child/a"
        self.assert_replay(trace, "Deadlock reached")
        trace["events"] = [
            unlink("child/a", True), unlink("child/b", True), unlink("ancestor", True),
            run_result(True, 3, 21, ["child/protected"]), run_result(True, 0, 0, ["child/protected"]),
        ]
        self.assert_replay(trace, "Deadlock reached")

    def test_each_master_result_must_match_its_unlinks_and_backing_tree(self) -> None:
        for result_index, field, value in (
            (2, "ok", True),
            (2, "files_removed", 0),
            (2, "bytes_removed", 7),  # the failed sibling's length
            (2, "present", ["ancestor", "child/a", "child/protected"]),
            (-1, "ok", False),
            (-1, "files_removed", 3),
            (-1, "bytes_removed", 21),  # includes the previous session's successful unlink
            (-1, "present", []),
        ):
            with self.subTest(result_index=result_index, field=field, value=value):
                trace = partial_retry_trace()
                trace["events"][result_index][field] = value
                self.assert_replay(trace, "Deadlock reached")

    def test_protected_unlinks_and_ancestor_attempts_before_child_success_fail(self) -> None:
        trace = partial_retry_trace()
        first, fault, partial, retry, ancestor, success = trace["events"]
        for events in (
            [first, fault, unlink("ancestor", False), partial, retry, ancestor, success],
            [first, fault, partial, ancestor, retry, success],
            [first, fault, unlink("child/protected", False), partial, retry, ancestor, success],
            [first, fault, partial, first, retry, ancestor, success],
        ):
            with self.subTest(events=events):
                self.assert_replay({**trace, "scenario": "invalid_order", "events": events}, "Deadlock reached")

    def test_fixture_requires_a_distinct_positive_length_for_each_initial_file(self) -> None:
        trace = partial_retry_trace()
        for protected_size in (None, 0, 3):
            with self.subTest(protected_size=protected_size):
                sizes = trace["files"].copy()
                if protected_size is None:
                    del sizes["child/protected"]
                else:
                    sizes["child/protected"] = protected_size
                self.assert_replay({**trace, "files": sizes}, "Assumption")

    def test_partial_result_or_unfinished_retry_cannot_complete_the_workload(self) -> None:
        trace = partial_retry_trace()
        for cutoff in (3, 5):
            with self.subTest(cutoff=cutoff):
                self.assert_replay({**trace, "events": trace["events"][:cutoff]}, "TraceAccepted is violated")
