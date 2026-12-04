"""Check the master's collect-errors summary against observations of fully written files."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

from test_check import find_tlc_cmd, tla_check, validate_payload
from test_delete_retry import partial_retry_trace


def file_result(path: str, metadata_ok: bool, close_ok: bool) -> dict:
    return {"op": "FileResult", "file": path, "metadata_ok": metadata_ok, "close_ok": close_ok}


def copy_result(ok: bool, files: int, size: int) -> dict:
    return {"op": "CopyResult", "ok": ok, "files_copied": files, "bytes_copied": size}


def fault_trace(scenario: str, metadata_ok: bool, close_ok: bool, files: int, size: int) -> dict:
    return {
        "spec": "FileAccounting", "scenario": scenario, "fault_file": "bad.bin",
        "files": {"bad.bin": 10, "good.txt": 3},
        "events": [file_result("good.txt", True, True), file_result("bad.bin", metadata_ok, close_ok),
                   copy_result(False, files, size)],
    }


CASES = [
    ("metadata_failure", False, True, 2, 13),
    ("close_failure", True, False, 1, 3),
    ("metadata_and_close_failure", False, False, 1, 3),
]


class TestFileAccounting(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assert_replay(self, trace: dict, failure: str | None = None) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertEqual(ok, failure is None, detail)
        if failure is not None:
            self.assertIn(failure, detail)

    def test_only_cleanly_closed_files_contribute_to_failed_copy(self) -> None:
        for case in CASES:
            with self.subTest(scenario=case[0]):
                self.assert_replay(fault_trace(*case))

    def test_equal_size_and_empty_files_count_individually_in_any_order(self) -> None:
        trace = {
            "spec": "FileAccounting",
            "files": {"a": 5, "b": 5, "empty": 0, "failed": 8},
            "events": [file_result("b", True, True), file_result("failed", True, False),
                       file_result("a", False, True), file_result("empty", True, True),
                       copy_result(False, 3, 10)],
        }
        self.assert_replay(trace)
        trace["events"][1:3] = [file_result("a", True, True), file_result("failed", True, True)]
        trace["events"][-1] = copy_result(True, 4, 18)
        self.assert_replay(trace)

    def test_false_status_and_incorrect_file_or_byte_totals_fail(self) -> None:
        for case, field, value in (
            (CASES[0], "ok", True),
            (CASES[0], "bytes_copied", 3),
            (CASES[1], "bytes_copied", 13),
            (CASES[2], "files_copied", 2),
            (CASES[1], "bytes_copied", 10),  # the failed file substituted for the healthy sibling
        ):
            with self.subTest(scenario=case[0], field=field, value=value):
                trace = fault_trace(*case)
                trace["events"][-1][field] = value
                self.assert_replay(trace, "Deadlock reached")

    def test_each_file_settles_once_before_one_copy_result(self) -> None:
        trace = fault_trace(*CASES[0])
        good, bad, summary = trace["events"]
        for events in (
            [good, good, bad, summary], [bad, summary], [summary, good, bad],
            [good, bad, summary, summary], [file_result("another.txt", True, True), bad, summary],
        ):
            with self.subTest(events=events):
                self.assert_replay({**trace, "events": events}, "Deadlock reached")
        self.assert_replay({**trace, "events": [good, bad]}, "TraceAccepted is violated")

    def test_named_workload_needs_its_specific_fault_and_healthy_sibling(self) -> None:
        for mutation in ("swapped_paths", "changed_target", "wrong_fault", "no_sibling", "wrong_target"):
            with self.subTest(mutation=mutation):
                trace = fault_trace(*CASES[0])
                if mutation in {"swapped_paths", "changed_target"}:
                    trace["events"][0]["file"], trace["events"][1]["file"] = "bad.bin", "good.txt"
                    if mutation == "changed_target":
                        trace["fault_file"] = "good.txt"
                elif mutation == "wrong_fault":
                    trace = fault_trace(*CASES[1])  # identical totals for close-only and combined failures
                    trace["scenario"] = "metadata_and_close_failure"
                elif mutation == "no_sibling":
                    del trace["files"]["good.txt"]
                    trace["events"] = [trace["events"][1], copy_result(False, 1, 10)]
                else:
                    trace["fault_file"] = "missing.bin"
                self.assert_replay(trace, "TraceAccepted is violated")

    def test_accounting_corpus_requires_each_named_case_independently(self) -> None:
        with tempfile.TemporaryDirectory(prefix="rcp-tla-accounting-") as tmp:
            directory = Path(tmp)
            for case in CASES:
                (directory / f"{case[0]}.json").write_text(json.dumps(fault_trace(*case)))
            argv = ["validate-traces", "--require-accounting-workloads", str(directory)]
            stderr = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(stderr):
                self.assertEqual(tla_check.main(argv), 1)
            self.assertIn("Missing passing workload traces: DeleteRetry:partial_child_prune_then_retry", stderr.getvalue())
            (directory / "partial_retry.json").write_text(json.dumps(partial_retry_trace()))
            with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                self.assertEqual(tla_check.main(argv), 0)
            (directory / "metadata_and_close_failure.json").write_text(json.dumps(fault_trace(*CASES[1])))
            stderr = StringIO()
            with redirect_stdout(StringIO()), redirect_stderr(stderr):
                self.assertEqual(tla_check.main(argv), 1)
            self.assertIn("Missing passing workload traces: FileAccounting:metadata_and_close_failure", stderr.getvalue())
