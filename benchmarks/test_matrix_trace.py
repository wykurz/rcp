"""Traced runs record a complete cell once more with dial9 and are no measurement of it."""

import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

from benchmarks import cache, matrix, private_sshd, run, test_matrix_remote, test_matrix_storage
from benchmarks.test_matrix import FILEGEN, RCP
from benchmarks.test_matrix_tools import TOOL

# what a build with dial9 does before anything else, put in front of each stand-in: it refuses the
# options when FAKE_DIAL9 is "unknown", as a build from before them would, and otherwise leaves a
# directory of trace segments named after the prefix, as dial9 does for each process: one, or one
# for each role named in FAKE_DIAL9_PROCESSES. A tool named in FAKE_DIAL9_FAIL fails when it is
# asked to record, and one named in FAKE_DIAL9_HANG does not return. The stand-in then sees its
# usual arguments.
DIAL9 = r'''#!/usr/bin/env python3
import os as _os, pathlib as _pathlib, sys as _sys
_given = [item for item in _sys.argv[1:] if item.startswith("--dial9-")]
if _given and _os.environ.get("FAKE_DIAL9") == "unknown":
    print("error: unexpected argument '--dial9-trace' found", file=_sys.stderr)
    _sys.exit(2)
_prefix = [item.partition("=")[2] for item in _given if item.startswith("--dial9-trace=")]
if _prefix and "--version" not in _sys.argv:
    _name = _pathlib.Path(_sys.argv[0]).name
    if _name in _os.environ.get("FAKE_DIAL9_FAIL", "").split(","):
        print("error: the recorder could not start", file=_sys.stderr)
        _sys.exit(9)
    if _name in _os.environ.get("FAKE_DIAL9_HANG", "").split(","):
        import time as _time
        _time.sleep(60)
    for _role in _os.environ.get("FAKE_DIAL9_PROCESSES", _name).split(","):
        _where = _pathlib.Path(f"{_prefix[0]}-{_role}-host-{_os.getpid()}-2026-12-03T00-00-00Z")
        _where.mkdir()
        (_where / "trace.0.bin.gz").write_bytes(b"t" * int(_os.environ.get("FAKE_DIAL9_BYTES", "10")))
        (_where / "trace.1.bin").write_bytes(b"t")
_sys.argv = [_sys.argv[0], *(item for item in _sys.argv[1:] if not item.startswith("--dial9-"))]
'''
SHEBANG = "#!/usr/bin/env python3\n"
FLAGS = ("--dial9-trace-scope=tokio,cpu,sched,process", "--dial9-max-size=536870912")

ALL = ("alpha:local", "alpha:local-rcmp", "alpha:local-rlink", "alpha:local-rrm")


def recording(script):
    """A stand-in that knows the dial9 options."""
    assert script.startswith(SHEBANG)
    return DIAL9 + script[len(SHEBANG):]


class TracedRunTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        for name, text in (("filegen", FILEGEN), ("rcp", recording(RCP)), ("rcpd", "#!/bin/sh\necho 'rcpd 1'\n"),
                           ("rcmp", recording(TOOL)), ("rlink", recording(TOOL)), ("rrm", recording(TOOL))):
            (self.bin / name).write_text(text)
            (self.bin / name).chmod(0o755)
        self.manifest = self.root / "manifest.json"
        # two leaf directories of two files: four files, and three directories with the root
        self.manifest.write_text(json.dumps(dict(schema_version=1, cases=[
            dict(id=name, directory_widths=[2], files_per_leaf=2, file_size_bytes=3) for name in ("alpha", "beta")],
            variants=[dict(id="rcp-default", tool="rcp", args=["--summary"], processes=1)])))
        for side in ("source", "destination", "traces"):
            (self.root / side).mkdir()
        self.traces = self.root / "traces"

    def run_matrix(self, *extra, cells=ALL, environment=None, traced=True):
        arguments = ["--manifest", str(self.manifest), "--bin-dir", str(self.bin),
                     "--source-root", str(self.root / "source"), "--destination-root", str(self.root / "destination"),
                     "--cache", "uncontrolled", "--repetitions", "2", "--output", str(self.root / "out")]
        if traced:
            arguments += ["--trace-root", str(self.traces)]
        for cell in cells:
            arguments += ["--cell", cell]
        with mock.patch.dict(os.environ, environment or {}), contextlib.redirect_stdout(io.StringIO()):
            record = matrix.main([*arguments, *extra])
        saved = json.loads((self.root / "out/results.json").read_text())
        self.assertEqual(saved, json.loads(json.dumps(record)))
        matrix.validate(saved)
        return saved

    def cell(self, record, scenario, case="alpha"):
        return next(cell for cell in record["cells"] if (cell["case_id"], cell["scenario"]) == (case, scenario))

    @contextlib.contextmanager
    def removals(self):
        """Note every tree the run clears with its rrm or with rm, as a path below the destination root."""
        cleared, with_rrm, with_rm = [], matrix._remove_with, matrix._remove

        def note(path):
            path = Path(path)
            if self.root / "destination" in path.parents:
                cleared.append("/".join(path.parts[-3:]))

        def rrm(remover, path, timeout):
            note(path)
            return with_rrm(remover, path, timeout)

        def rm(path, timeout):
            note(path)
            return with_rm(path, timeout)

        with mock.patch.object(matrix, "_remove_with", side_effect=rrm), mock.patch.object(matrix, "_remove", side_effect=rm):
            yield cleared

    def kept(self):
        """What the run left in the trace root, as paths below it."""
        return sorted(str(path.relative_to(self.traces)) for path in self.traces.rglob("*") if path.is_file())

    def test_a_complete_cell_is_copied_once_more_with_the_recorder_and_keeps_its_measurement(self):
        record = self.run_matrix(cells=("alpha:local",))
        cell = self.cell(record, "local")
        self.assertEqual(cell["outcome"], dict(status="complete", stage=None, message=None))
        # the traced copy is no copy of the cell: the cell has its two and its summary is theirs
        self.assertEqual([item["iteration"] for item in cell["copies"]], [1, 2])
        self.assertEqual(cell["summary"]["samples"], [item["elapsed_seconds"] for item in cell["copies"]])
        for item in cell["copies"]:
            self.assertFalse([argument for argument in item["command"] if argument.startswith("--dial9")])
        trace = cell["trace"]
        self.assertEqual(trace["status"], "ok")
        self.assertIsNone(trace["message"])
        # the recorder's options stand before the summary's and the two operands, where every option does
        self.assertEqual(trace["command"][:-2], [
            str(self.bin / "rcp"), "--summary", f"--dial9-trace={self.traces}/alpha/local/d9", *FLAGS,
            "--output-format=json"])
        self.assertTrue(trace["command"][-2].endswith("/alpha/filegen"))
        self.assertTrue(trace["command"][-1].endswith("/alpha/local/trace"))
        self.assertEqual(trace["exit_codes"], [0])
        self.assertGreaterEqual(trace["elapsed_seconds"], 0)
        # what the recorder left, a directory for each process, stays where the run was told
        self.assertEqual([(item["files"], item["bytes"]) for item in trace["directories"]], [(2, 11)])
        self.assertRegex(trace["directories"][0]["name"], r"^d9-rcp-host-\d+-2026-12-03T00-00-00Z$")
        self.assertEqual(trace["bytes"], 11)
        name = trace["directories"][0]["name"]
        self.assertEqual(self.kept(), [f"alpha/local/{name}/trace.0.bin.gz", f"alpha/local/{name}/trace.1.bin"])
        # the traced copy goes as every other copy does
        self.assertEqual(list((self.root / "destination").iterdir()), [])
        self.assertEqual(record["status"], "complete")
        self.assertEqual(record["context"]["trace"], dict(
            scopes=["tokio", "cpu", "sched", "process"], max_size_bytes=536870912, budget_bytes=4 * 1024 ** 3,
            limit=3, grace_seconds=120, tools=dict(rcp="enabled")))

    def test_each_tool_runs_once_more_on_the_traced_copy(self):
        record = self.run_matrix()
        self.assertEqual(record["status"], "complete")
        copy = self.cell(record, "local")["trace"]["command"][-1]
        for scenario, tool, operands in (("local-rcmp", "rcmp", 2), ("local-rlink", "rlink", 2), ("local-rrm", "rrm", 1)):
            cell = self.cell(record, scenario)
            self.assertEqual(cell["outcome"]["status"], "complete")
            self.assertEqual(len(cell["copies"]), 2)
            trace = cell["trace"]
            self.assertEqual(trace["status"], "ok", trace)
            command = trace["command"]
            self.assertEqual(command[0], str(self.bin / tool))
            # the summary's option is still the last before the operands
            self.assertEqual(command[-operands - 4:-operands], [
                f"--dial9-trace={self.traces}/alpha/{scenario}/d9", *FLAGS, "--output-format=json"])
            # the tool works on the traced copy: rcmp and rrm are given it last, rlink first
            self.assertEqual(command[-2] if tool == "rlink" else command[-1], copy)
            self.assertEqual(len(trace["directories"]), 1)
            self.assertRegex(trace["directories"][0]["name"], rf"^d9-{tool}-host-\d+-")
        self.assertEqual(self.cell(record, "local-rcmp")["trace"]["command"][-2:],
                         [self.cell(record, "local")["trace"]["command"][-2], copy])
        self.assertEqual(self.cell(record, "local-rlink")["trace"]["command"][-1],
                         copy.replace("/alpha/local/trace", "/alpha/local-rlink/trace"))
        # rrm's traced run removed the traced copy, and what rlink made beside it went too
        self.assertEqual(list((self.root / "destination").iterdir()), [])
        self.assertNotIn("rrm_fallback", record)
        self.assertEqual(record["context"]["trace"]["tools"], dict(rcp="enabled", rcmp="enabled", rlink="enabled",
                                                                   rrm="enabled"))

    def test_a_run_without_a_trace_root_records_nothing(self):
        record = self.run_matrix(traced=False)
        self.assertEqual(record["status"], "complete")
        self.assertNotIn("trace", record["context"])
        for cell in record["cells"]:
            self.assertNotIn("trace", cell)
        self.assertEqual(self.kept(), [])

    def test_a_traced_copy_that_fails_costs_no_cell_its_result(self):
        record = self.run_matrix(environment={"FAKE_DIAL9_FAIL": "rcp"})
        self.assertEqual(record["status"], "complete")
        for cell in record["cells"]:
            self.assertEqual(cell["outcome"]["status"], "complete")
            self.assertIsNotNone(cell["summary"])
        trace = self.cell(record, "local")["trace"]
        self.assertEqual(trace["status"], "failed")
        self.assertEqual(trace["message"], "the traced copy failed with exit code 9; see 0.stdout.log and "
                                           "0.stderr.log in logs/alpha/local/trace")
        self.assertEqual(trace["exit_codes"], [9])
        self.assertEqual(trace["directories"], [])
        self.assertIn("the recorder could not start", (self.root / "out/logs/alpha/local/trace/0.stderr.log").read_text())
        # there is no traced copy for the tools to work on
        for scenario in ("local-rcmp", "local-rlink", "local-rrm"):
            self.assertEqual(self.cell(record, scenario)["trace"],
                             dict(status="not_run", message="the traced copy of the local cell did not complete"))
        self.assertEqual(list((self.root / "destination").iterdir()), [])

    def test_a_traced_tool_run_that_fails_leaves_the_other_tools_theirs(self):
        record = self.run_matrix(environment={"FAKE_DIAL9_FAIL": "rlink"})
        self.assertEqual(record["status"], "complete")
        self.assertEqual([self.cell(record, scenario)["trace"]["status"]
                          for scenario in ("local", "local-rcmp", "local-rlink", "local-rrm")],
                         ["ok", "ok", "failed", "ok"])
        self.assertEqual(self.cell(record, "local-rlink")["trace"]["message"],
                         "the traced run failed with exit code 9; see 0.stdout.log and 0.stderr.log in "
                         "logs/alpha/local-rlink/trace")
        self.assertEqual(list((self.root / "destination").iterdir()), [])

    def test_what_the_traced_runs_leave_in_the_roots_is_cleared_before_the_next_cell(self):
        with self.removals() as cleared:
            record = self.run_matrix(cells=(*ALL, "beta:local"))
        self.assertEqual(record["status"], "complete")
        # rrm's traced run removed the traced copy, so only what rlink made beside it was left to clear
        self.assertEqual([path for path in cleared if path.endswith("/trace")], ["alpha/local-rlink/trace", "beta/local/trace"])
        # and it went before the next file set was copied
        self.assertLess(cleared.index("alpha/local-rlink/trace"), cleared.index("beta/local/1"))

    def test_a_traced_rrm_that_fails_leaves_the_copy_to_be_cleared_without_blaming_rrm(self):
        with self.removals() as cleared:
            record = self.run_matrix(environment={"FAKE_DIAL9_FAIL": "rrm"})
        self.assertEqual(record["status"], "complete")
        self.assertEqual(self.cell(record, "local-rrm")["trace"]["status"], "failed")
        # the traced copy is still there after such a run of rrm, and the run clears it
        self.assertIn("alpha/local/trace", cleared)
        # the recorder failed, not the removal: the run still clears its trees with rrm
        self.assertNotIn("rrm_fallback", record)
        self.assertEqual(record["context"]["removal"], "rrm")
        self.assertEqual(list((self.root / "destination").iterdir()), [])

    def test_a_cell_that_did_not_complete_is_not_traced(self):
        record = self.run_matrix(cells=("alpha:local", "alpha:local-rrm", "beta:local"),
                                 environment={"FAKE_RCP": "alpha=exit"})
        self.assertEqual(self.cell(record, "local")["outcome"]["status"], "failed")
        self.assertEqual(self.cell(record, "local")["trace"],
                         dict(status="not_run", message="the cell did not complete"))
        self.assertEqual(self.cell(record, "local-rrm")["trace"],
                         dict(status="not_run", message="the cell did not complete"))
        self.assertEqual(self.cell(record, "local", "beta")["trace"]["status"], "ok")
        self.assertEqual([name.split("/")[0] for name in self.kept()], ["beta", "beta"])

    def test_a_tool_cell_that_did_not_complete_is_not_traced_and_the_others_are(self):
        record = self.run_matrix(environment={"FAKE_RLINK": "alpha=exit@2"})
        self.assertEqual(self.cell(record, "local-rlink")["outcome"]["status"], "failed")
        self.assertEqual(self.cell(record, "local-rlink")["trace"],
                         dict(status="not_run", message="the cell did not complete"))
        self.assertEqual([self.cell(record, scenario)["trace"]["status"]
                          for scenario in ("local", "local-rcmp", "local-rrm")], ["ok", "ok", "ok"])

    def test_a_build_that_does_not_know_the_option_is_measured_and_not_traced(self):
        record = self.run_matrix(environment={"FAKE_DIAL9": "unknown"})
        self.assertEqual(record["status"], "complete")
        self.assertEqual(record["context"]["trace"]["tools"], dict(rcp="unsupported", rcmp="unsupported",
                                                                   rlink="unsupported", rrm="unsupported"))
        for cell in record["cells"]:
            tool = cell["variant"]["tool"]
            self.assertEqual(cell["trace"], dict(status="not_run",
                                                 message=f"this build of {tool} does not know --dial9-trace"))
        self.assertEqual(self.kept(), [])

    def test_a_run_stops_tracing_once_its_traces_fill_their_budget(self):
        record = self.run_matrix("--trace-budget", "30", cells=("alpha:local", "alpha:local-rcmp", "beta:local"),
                                 environment={"FAKE_DIAL9_BYTES": "20"})
        self.assertEqual(record["status"], "complete")
        self.assertEqual(record["context"]["trace"]["budget_bytes"], 30)
        # 21 bytes are under the budget, 42 are over it
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "ok")
        self.assertEqual(self.cell(record, "local-rcmp")["trace"]["status"], "ok")
        self.assertEqual(self.cell(record, "local", "beta")["trace"],
                         dict(status="not_run", message="the traces of this run have filled their budget of 30 bytes"))

    def test_a_tool_cell_whose_traced_copy_was_never_made_says_why_as_its_copy_cell_does(self):
        record = self.run_matrix("--trace-budget", "5", cells=("alpha:local", "beta:local", "beta:local-rrm"))
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "ok")
        filled = dict(status="not_run", message="the traces of this run have filled their budget of 5 bytes")
        self.assertEqual(self.cell(record, "local", "beta")["trace"], filled)
        self.assertEqual(self.cell(record, "local-rrm", "beta")["trace"], filled)
        self.assertEqual(record["status"], "complete")

    def test_the_scopes_and_the_size_of_a_trace_are_what_the_run_is_told(self):
        record = self.run_matrix("--trace-scope", "tokio,cpu", "--trace-max-size", "1048576", cells=("alpha:local",))
        self.assertEqual(self.cell(record, "local")["trace"]["command"][3:5],
                         ["--dial9-trace-scope=tokio,cpu", "--dial9-max-size=1048576"])
        self.assertEqual(record["context"]["trace"]["scopes"], ["tokio", "cpu"])
        self.assertEqual(record["context"]["trace"]["max_size_bytes"], 1048576)

    def test_a_trace_root_that_is_not_an_empty_directory_is_refused_before_any_work(self):
        (self.traces / "left").write_text("")
        with self.assertRaisesRegex(ValueError, "trace root must be an empty directory"):
            self.run_matrix()
        self.assertFalse((self.root / "out").exists())
        # each is refused by name, before the results document is asked whether it could hold it. rcp
        # records a thread leaving the CPU only with the scheduler's events, and refuses the one without the other
        for arguments, message in (
                (("--trace-scope", "tokio,everything"), "trace scopes are of"), (("--trace-scope", ""), "trace scopes are of"),
                (("--trace-scope", "all"), "trace scopes are of"), (("--trace-scope", "cpu,sched"), "sched needs tokio"),
                (("--trace-max-size", "0"), "must be positive"), (("--trace-budget", "0"), "must be positive"),
                (("--trace-limit", "0"), "trace limit must be finite and positive"),
                (("--trace-limit", "nan"), "trace limit must be finite and positive"),
                (("--trace-grace", "-1"), "finite and not negative"), (("--trace-grace", "inf"), "finite and not negative")):
            (self.traces / "left").unlink(missing_ok=True)
            with self.subTest(arguments=arguments), self.assertRaisesRegex(ValueError, message):
                self.run_matrix(*arguments)
            self.assertFalse((self.root / "out").exists())

    def test_a_cell_of_another_tool_is_not_traced(self):
        cp = self.root / "cp"
        cp.write_text("#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'cp 1'; exit 0; fi\nexec /bin/cp \"$@\"\n")
        cp.chmod(0o755)
        record = self.run_matrix("--cp", str(cp), cells=("alpha:local", "alpha:local-cp"))
        self.assertEqual(record["status"], "complete")
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "ok")
        self.assertNotIn("trace", self.cell(record, "local-cp"))
        self.assertEqual(record["context"]["trace"]["tools"], dict(rcp="enabled"))

    def test_the_cache_is_emptied_before_a_traced_copy_as_before_any_other(self):
        prepared = []

        def prepare(policy, source, *arguments, **options):
            prepared.append(Path(source).parent.name)

        with mock.patch.object(run, "_prepare_cache", side_effect=prepare):
            record = self.run_matrix("--cache", "linux-drop-caches", cells=("alpha:local",))
        self.assertEqual(prepared, ["alpha"] * 3)
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "ok")

    def test_a_cache_that_cannot_be_emptied_before_the_traced_copy_costs_the_trace_alone(self):
        calls = []

        def prepare(policy, source, *arguments, **options):
            calls.append(source)
            if len(calls) == 3:
                raise OSError("drop_caches is read-only")

        with mock.patch.object(run, "_prepare_cache", side_effect=prepare):
            record = self.run_matrix("--cache", "linux-drop-caches", cells=("alpha:local", "alpha:local-rrm"))
        self.assertEqual(record["status"], "complete")
        self.assertEqual(self.cell(record, "local")["trace"], dict(
            status="failed", message="cache preparation before the traced copy failed: drop_caches is read-only"))
        self.assertEqual(self.cell(record, "local-rrm")["trace"],
                         dict(status="not_run", message="the traced copy of the local cell did not complete"))

    def test_an_allocation_that_ends_before_the_traced_copy_leaves_the_cells_complete(self):
        # the allocation has time for the two copies of the first cell and for nothing after them
        copied, execute = [], run.execute_commands

        def copy(*arguments, **options):
            outcome = execute(*arguments, **options)
            copied.append(True)
            return outcome

        with mock.patch.object(run, "execute_commands", side_effect=copy), mock.patch.object(
                matrix.Allocation, "limit", lambda self, timeout: None if len(copied) >= 2 else (timeout, False)):
            record = self.run_matrix(cells=("alpha:local", "beta:local"))
        alpha, beta = self.cell(record, "local"), self.cell(record, "local", "beta")
        self.assertEqual(alpha["outcome"]["status"], "complete")
        self.assertEqual(alpha["trace"], dict(status="not_run", message="allocation ended before the traced copy"))
        self.assertEqual(beta["outcome"], dict(status="not_run", stage=None, message="allocation ended before this cell"))
        self.assertEqual(beta["trace"], dict(status="not_run", message="the cell did not complete"))
        self.assertEqual(record["status"], "partial")

    def test_a_traced_command_gets_a_multiple_of_what_its_cell_took_and_some_time_to_finish_its_trace(self):
        record = self.run_matrix(environment={"FAKE_RCP": "alpha=sleep0.2"})
        for scenario in ("local", "local-rcmp", "local-rlink", "local-rrm"):
            cell = self.cell(record, scenario)
            self.assertEqual(cell["trace"]["limit_seconds"],
                             matrix.TRACE_LIMIT * cell["summary"]["maximum"] + matrix.TRACE_GRACE, scenario)
        # nothing like the hour that catches a hang: the cells after it are still to be measured
        self.assertLess(self.cell(record, "local")["trace"]["limit_seconds"], 200)
        self.assertEqual((matrix.TRACE_LIMIT, matrix.TRACE_GRACE), (3, 120))

    def test_the_multiple_and_the_time_to_finish_a_trace_are_what_the_run_is_told(self):
        record = self.run_matrix("--trace-limit", "5", "--trace-grace", "10.5", cells=("alpha:local", "alpha:local-rrm"))
        self.assertEqual((record["context"]["trace"]["limit"], record["context"]["trace"]["grace_seconds"]), (5, 10.5))
        for scenario in ("local", "local-rrm"):
            cell = self.cell(record, scenario)
            self.assertEqual(cell["trace"]["limit_seconds"], 5 * cell["summary"]["maximum"] + 10.5)

    def test_a_run_may_give_its_traced_commands_no_time_beyond_the_multiple(self):
        record = self.run_matrix("--trace-grace", "0", cells=("beta:local",))
        cell = self.cell(record, "local", "beta")
        self.assertEqual(record["context"]["trace"]["grace_seconds"], 0)
        self.assertEqual(cell["trace"]["limit_seconds"], 3 * cell["summary"]["maximum"])
        self.assertEqual(cell["outcome"]["status"], "complete")

    def test_a_traced_copy_that_hangs_is_cut_at_its_own_limit_and_costs_no_cell_after_it(self):
        started = time.monotonic()
        record = self.run_matrix("--trace-grace", "0.5", cells=("alpha:local", "alpha:local-rrm", "beta:local"),
                                 environment={"FAKE_DIAL9_HANG": "rcp"})
        took = time.monotonic() - started
        self.assertEqual(record["status"], "complete")
        for case in ("alpha", "beta"):
            trace = self.cell(record, "local", case)["trace"]
            self.assertEqual(trace["status"], "timed_out")
            self.assertRegex(trace["message"], r"^the traced copy did not finish within 0\.[5-9] s, 3 times the "
                                               r"slowest copy of its cell and 0\.5 s to finish its trace$")
            self.assertEqual(trace["message"].split()[7], f"{trace['limit_seconds']:.1f}")
        self.assertEqual(self.cell(record, "local-rrm")["trace"],
                         dict(status="not_run", message="the traced copy of the local cell did not complete"))
        self.assertEqual(list((self.root / "destination").iterdir()), [])
        # two traced copies that hang cost a second or two, where the limit that catches hangs is an hour
        self.assertLess(took, 30)

    def test_a_traced_run_of_a_tool_that_hangs_is_cut_at_its_own_limit_too(self):
        started = time.monotonic()
        record = self.run_matrix("--trace-grace", "0.5", environment={"FAKE_DIAL9_HANG": "rcmp"})
        took = time.monotonic() - started
        self.assertEqual(record["status"], "complete")
        trace = self.cell(record, "local-rcmp")["trace"]
        self.assertEqual(trace["status"], "timed_out")
        self.assertRegex(trace["message"], r"^the traced run did not finish within 0\.[5-9] s, 3 times the slowest "
                                           r"run of its cell and 0\.5 s to finish its trace$")
        # the tools after it still have their traced runs, and rrm's removes the traced copy
        self.assertEqual([self.cell(record, scenario)["trace"]["status"] for scenario in ("local", "local-rlink", "local-rrm")],
                         ["ok", "ok", "ok"])
        self.assertLess(took, 30)

    def test_the_limit_that_catches_hangs_still_bounds_a_traced_command(self):
        record = self.run_matrix("--timeout", "1", cells=("alpha:local",), environment={"FAKE_DIAL9_HANG": "rcp"})
        trace = self.cell(record, "local")["trace"]
        self.assertEqual((trace["status"], trace["limit_seconds"]), ("timed_out", 1))
        self.assertEqual(trace["message"], "the traced copy did not finish within 1.0 s")

    def test_the_time_of_a_traced_run_is_its_own_in_the_sampled_phases(self):
        record = self.run_matrix("--system-telemetry", cells=("alpha:local", "alpha:local-rrm"))
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "ok")
        phases = [phase["phase"] for phase in record["system_telemetry"]["phases"]]
        # one window for the traced copy and one for the traced run of rrm, outside every measured command
        self.assertEqual(phases.count("trace"), 2)
        for cell in record["cells"]:
            for item in cell["copies"]:
                self.assertNotIn("trace", [phase["phase"] for phase in item["system_telemetry"]["phases"]])
        self.assertEqual([phase["phase"] for phase in self.cell(record, "local")["copies"][-1]["system_telemetry"]["phases"]],
                         ["cache", "command"])

    def test_clearing_what_a_traced_run_left_is_part_of_its_own_time(self):
        record = self.run_matrix("--system-telemetry", cells=("alpha:local",))
        phases = [phase["phase"] for phase in record["system_telemetry"]["phases"]]
        # the traced copy and its removal, which no run of rrm does here; the one removal that is
        # no part of them is the file set's
        self.assertEqual((phases.count("trace"), phases.count("cleanup")), (2, 1))
        self.assertEqual(phases[-3:], ["trace", "trace", "cleanup"])

    def test_every_process_of_a_traced_command_has_its_directory(self):
        record = self.run_matrix(cells=("alpha:local",), environment={"FAKE_DIAL9_PROCESSES": "rcp,rcpd-source,rcpd-destination"})
        trace = self.cell(record, "local")["trace"]
        self.assertEqual([item["name"].split("-host-")[0] for item in trace["directories"]],
                         ["d9-rcp", "d9-rcpd-destination", "d9-rcpd-source"])
        self.assertEqual(trace["bytes"], 33)

    def test_directories_past_those_a_trace_names_still_count_against_the_budget(self):
        with mock.patch.object(matrix, "MAX_TRACE_DIRECTORIES", 2):
            record = self.run_matrix("--trace-budget", "30", cells=("alpha:local", "beta:local"),
                                     environment={"FAKE_DIAL9_PROCESSES": "a,b,c"})
        trace = self.cell(record, "local")["trace"]
        self.assertEqual((len(trace["directories"]), trace["bytes"]), (2, 22))
        # three directories of eleven bytes were left, which is past the budget
        self.assertEqual(self.cell(record, "local", "beta")["trace"]["status"], "not_run")

    def test_what_a_trace_left_is_noted_though_a_file_goes_while_it_is_read(self):
        (self.traces / "d9-one").mkdir()
        for name in ("trace.0.bin", "trace.1.bin.gz"):
            (self.traces / "d9-one" / name).write_bytes(b"12345")
        lstat = os.lstat

        def gone(path, *arguments, **options):
            if str(path).endswith("trace.0.bin"):
                raise FileNotFoundError(path)
            return lstat(path, *arguments, **options)

        with mock.patch.object(matrix.os, "lstat", side_effect=gone):
            self.assertEqual(matrix._trace_left(self.traces), [dict(name="d9-one", files=1, bytes=5)])

    def test_a_stop_during_a_traced_copy_ends_the_run_whatever_becomes_of_the_note(self):
        execute = run.execute_commands

        def stopped(commands, *arguments, **options):
            if any(argument.startswith("--dial9-trace=") for argument in commands[0]):
                raise InterruptedError("SIGTERM")
            return execute(commands, *arguments, **options)

        with mock.patch.object(run, "execute_commands", side_effect=stopped), \
                mock.patch.object(matrix, "_trace_left", side_effect=OSError("stale file handle")), \
                self.assertRaises(InterruptedError), contextlib.redirect_stdout(io.StringIO()):
            self.run_matrix(cells=("alpha:local", "beta:local"))
        record = matrix.validate(json.loads((self.root / "out/results.json").read_text()))
        self.assertEqual(record["status"], "failed")
        self.assertEqual(self.cell(record, "local")["trace"]["status"], "interrupted")
        # nothing went on after the stop
        self.assertEqual(self.cell(record, "local", "beta")["copies"], [])

    def test_an_unforeseen_error_in_a_traced_run_costs_the_trace_alone(self):
        with mock.patch.object(matrix, "_trace_left", side_effect=RuntimeError("no such directory entry")):
            record = self.run_matrix(cells=("alpha:local", "alpha:local-rrm", "beta:local"))
        self.assertEqual(record["status"], "complete")
        for cell in record["cells"]:
            self.assertEqual(cell["outcome"]["status"], "complete")
            self.assertEqual((cell["trace"]["status"], cell["trace"]["message"]),
                             ("failed", "unexpected RuntimeError: no such directory entry"))
        self.assertEqual(list((self.root / "destination").iterdir()), [])

    def test_a_run_stopped_during_a_traced_copy_keeps_its_cells_and_says_where_it_stopped(self):
        execute = run.execute_commands

        def stopped(commands, *arguments, **options):
            if any(argument.startswith("--dial9-trace=") for argument in commands[0]):
                raise InterruptedError("SIGTERM")
            return execute(commands, *arguments, **options)

        with mock.patch.object(run, "execute_commands", side_effect=stopped), self.assertRaises(InterruptedError), \
                contextlib.redirect_stdout(io.StringIO()):
            self.run_matrix(cells=("alpha:local", "alpha:local-rrm", "beta:local"))
        record = matrix.validate(json.loads((self.root / "out/results.json").read_text()))
        self.assertEqual(record["status"], "failed")
        alpha = self.cell(record, "local")
        self.assertEqual(alpha["outcome"]["status"], "complete")
        self.assertEqual((alpha["trace"]["status"], alpha["trace"]["message"]),
                         ("interrupted", "run stopped during the traced copy"))
        self.assertEqual(alpha["trace"]["directories"], [])
        self.assertEqual(self.cell(record, "local-rrm")["trace"],
                         dict(status="not_run", message="the run stopped before the traced run"))
        self.assertEqual(self.cell(record, "local", "beta")["trace"],
                         dict(status="not_run", message="the cell did not complete"))

    def test_the_summary_page_lists_the_traces(self):
        self.run_matrix(environment={"FAKE_DIAL9_FAIL": "rlink"})
        text = (self.root / "out/summary.md").read_text()
        self.assertIn("| alpha | local | ok |", text)
        self.assertIn("| alpha | local-rlink | failed |", text)
        self.assertIn("Traced runs are no measurements", text)


class RemoteTraceTests(unittest.TestCase):
    def setUp(self):
        self.cells = test_matrix_remote.RemoteCellTests("run_matrix")
        self.cells.setUp()
        self.addCleanup(self.cells.doCleanups)
        (self.cells.bin / "rcp").write_text(recording(test_matrix_remote.RCP))
        self.traces = self.cells.root / "traces"
        self.traces.mkdir()

    def test_a_remote_copy_is_recorded_through_the_endpoint_as_it_is_measured(self):
        record = self.cells.run_matrix("--trace-root", str(self.traces), cells=("alpha:remote",))
        cell = record["cells"][0]
        self.assertEqual(cell["outcome"]["status"], "complete")
        trace, timed = cell["trace"], cell["copies"][0]["command"]
        self.assertEqual(trace["status"], "ok", trace)
        # the command of a measured copy, with the recorder's options before the summary's
        position = timed.index("--output-format=json")
        self.assertEqual(trace["command"][:position], timed[:position])
        self.assertEqual(trace["command"][position:position + 4],
                         [f"--dial9-trace={self.traces}/alpha/remote/d9", *FLAGS, "--output-format=json"])
        self.assertEqual(trace["command"][position + 4:-2], timed[position + 1:-2])
        self.assertTrue(all(operand.startswith("127.0.0.1:/") for operand in trace["command"][-2:]))
        self.assertTrue(trace["command"][-1].endswith("/alpha/remote/trace"))
        # rcp passes the options on to its daemons: here the stand-in leaves the one directory of rcp
        self.assertEqual(len(trace["directories"]), 1)
        self.assertEqual(list((self.cells.root / "destination").iterdir()), [])
        # no daemon of the traced copy is left behind for the next cell
        self.assertNotIn("leftover_processes", trace)

    def test_the_endpoint_is_checked_before_a_traced_copy_and_its_daemons_are_ended_after_it(self):
        with mock.patch.object(private_sshd.Endpoint, "ensure", autospec=True,
                               side_effect=private_sshd.Endpoint.ensure) as ensure, \
                mock.patch.object(matrix, "_end_daemons", side_effect=matrix._end_daemons) as ended:
            record = self.cells.run_matrix("--trace-root", str(self.traces), cells=("alpha:remote",))
        self.assertEqual(record["cells"][0]["trace"]["status"], "ok")
        # two measured copies and the traced one
        self.assertEqual(ensure.call_count, 3)
        self.assertEqual(ended.call_count, 3)
        self.assertEqual(ended.call_args.args[1]["command"], record["cells"][0]["trace"]["command"])
        self.assertIs(ended.call_args.args[2], True)

    def test_the_daemons_of_a_traced_copy_are_ended_before_what_they_left_is_noted(self):
        order = []
        with mock.patch.object(matrix, "_end_daemons", side_effect=lambda *arguments: order.append("ended")), \
                mock.patch.object(matrix, "_trace_left", side_effect=lambda directory: order.append("noted") or []):
            self.cells.run_matrix("--trace-root", str(self.traces), cells=("alpha:remote",))
        # a daemon finishes its trace after rcp has returned
        self.assertEqual(order, ["ended", "ended", "ended", "noted"])

    def test_an_endpoint_that_cannot_be_started_again_costs_the_trace_and_not_the_cell(self):
        calls, ensure = [], private_sshd.Endpoint.ensure

        def third_fails(endpoint):
            calls.append(1)
            if len(calls) == 3:
                raise private_sshd.EndpointError("the private sshd could not listen on its port again")
            return ensure(endpoint)

        with mock.patch.object(private_sshd.Endpoint, "ensure", autospec=True, side_effect=third_fails):
            record = self.cells.run_matrix("--trace-root", str(self.traces), cells=("alpha:remote", "beta:local"))
        self.assertEqual(self.cells.outcomes(record), [("alpha", "remote", "complete"), ("beta", "local", "complete")])
        self.assertEqual(record["cells"][0]["trace"], dict(
            status="failed", message="the private ssh endpoint stopped and could not be started again before the "
                                     "traced copy: the private sshd could not listen on its port again"))
        self.assertEqual(record["cells"][1]["trace"]["status"], "ok")


class StorageTraceTests(unittest.TestCase):
    def setUp(self):
        self.cells = test_matrix_storage.StorageTests("run_matrix")
        self.cells.setUp()
        self.addCleanup(self.cells.doCleanups)
        for name, script in (("rcp", RCP), ("rcmp", TOOL), ("rlink", TOOL), ("rrm", TOOL)):
            (self.cells.bin / name).write_text(recording(script))
        self.root = self.cells.root
        self.traces = self.root / "traces"
        self.traces.mkdir()

    def test_a_traced_copy_between_mounts_goes_through_them_and_its_trace_does_not(self):
        prepared = []
        with mock.patch.object(run, "_prepare_cache", side_effect=lambda *arguments, **options: prepared.append(1)):
            record = self.cells.run_matrix(("alpha:nfs", "alpha:nfs-rcmp", "alpha:nfs-rrm"), *self.cells.roots("nfs"),
                                           "--trace-root", str(self.traces), cache_policy="linux-drop-caches")
        self.assertEqual(record["status"], "complete")
        copy = self.cells.cell(record, "nfs", "alpha")["trace"]
        self.assertEqual(copy["status"], "ok", copy)
        self.assertTrue(copy["command"][-2].startswith(str(self.root / "nfs-source") + "/"))
        self.assertTrue(copy["command"][-1].startswith(str(self.root / "nfs-destination") + "/"))
        self.assertIn(f"--dial9-trace={self.traces}/alpha/nfs/d9", copy["command"])
        compared = self.cells.cell(record, "nfs-rcmp", "alpha")["trace"]
        self.assertEqual(compared["status"], "ok", compared)
        self.assertEqual(compared["command"][-2:], copy["command"][-2:])
        # a cache is emptied before every command between mounts, the traced ones too: two copies and
        # their four tool runs, then the traced copy and its two
        self.assertEqual(len(prepared), 2 + 4 + 1 + 2)
        self.assertEqual(list((self.root / "destination").iterdir()), [])

    def test_a_traced_copy_between_volumes_is_made_on_them_with_the_cache_emptied_first(self):
        prepared = []
        with mock.patch.object(run, "_prepare_cache", side_effect=lambda *arguments, **options: prepared.append(1)):
            record = self.cells.run_matrix(("gamma:ebs", "gamma:ebs-rcmp", "gamma:ebs-rrm"), *self.cells.roots("ebs"),
                                           "--trace-root", str(self.traces), cache_policy="linux-drop-caches")
        self.assertEqual(record["status"], "complete")
        copy = self.cells.cell(record, "ebs", "gamma")["trace"]
        self.assertEqual(copy["status"], "ok", copy)
        self.assertTrue(copy["command"][-2].startswith(str(self.root / "ebs-source") + "/"))
        self.assertTrue(copy["command"][-1].startswith(str(self.root / "ebs-destination") + "/"))
        self.assertIn(f"--dial9-trace={self.traces}/gamma/ebs/d9", copy["command"])
        compared = self.cells.cell(record, "ebs-rcmp", "gamma")["trace"]
        self.assertEqual(compared["status"], "ok", compared)
        self.assertEqual(compared["command"][-2:], copy["command"][-2:])
        # a cache is emptied before every command on the volumes, the traced ones too: two copies and
        # their four tool runs, then the traced copy and its two
        self.assertEqual(len(prepared), 2 + 4 + 1 + 2)
        # neither volume keeps anything, and the run's own roots were never used
        for name in ("ebs-source", "ebs-destination", "source", "destination"):
            self.assertEqual(list((self.root / name).iterdir()), [], name)

    def test_no_cache_is_emptied_for_a_traced_copy_in_memory(self):
        with mock.patch.object(run, "_prepare_cache", side_effect=AssertionError("no cache in memory")):
            record = self.cells.run_matrix(("alpha:memory",), *self.cells.roots("memory"),
                                           "--trace-root", str(self.traces), cache_policy="linux-drop-caches")
        trace = self.cells.cell(record, "memory", "alpha")["trace"]
        self.assertEqual(trace["status"], "ok", trace)
        self.assertTrue(trace["command"][-1].startswith(str(self.root / "memory-destination") + "/"))
        self.assertEqual(list((self.root / "memory-destination").iterdir()), [])


class TraceValidationTests(unittest.TestCase):
    def setUp(self):
        tests = TracedRunTests("test_each_tool_runs_once_more_on_the_traced_copy")
        tests.setUp()
        self.addCleanup(tests.doCleanups)
        self.record = tests.run_matrix()

    def refused(self, message, change):
        record = json.loads(json.dumps(self.record))
        change(record)
        with self.assertRaisesRegex(matrix.Invalid, message):
            matrix.validate(record)

    def test_a_valid_record_is_accepted(self):
        matrix.validate(self.record)

    def test_a_trace_needs_a_run_that_traces(self):
        self.refused("has a trace in a run that records none", lambda record: record["context"].pop("trace"))

    def test_a_tracing_run_says_how_it_traces(self):
        for change in (lambda trace: trace.update(scopes=[]), lambda trace: trace.update(scopes=["tokio", "tokio"]),
                       lambda trace: trace.update(scopes=["everything"]), lambda trace: trace.update(max_size_bytes=0),
                       lambda trace: trace.update(max_size_bytes=True), lambda trace: trace.update(budget_bytes=1.5),
                       lambda trace: trace.update(limit=0), lambda trace: trace.update(limit="3"),
                       lambda trace: trace.update(grace_seconds=-1), lambda trace: trace.pop("grace_seconds"),
                       lambda trace: trace.update(tools=dict(rcp="perhaps")), lambda trace: trace.update(tools=dict(cp="enabled")),
                       lambda trace: trace.pop("tools"), lambda trace: trace.update(more=1)):
            with self.subTest():
                self.refused("invalid trace settings", lambda record: change(record["context"]["trace"]))

    def test_every_cell_of_a_tracing_run_says_what_became_of_its_trace(self):
        self.refused(r"cells\[1\].trace is invalid", lambda record: record["cells"][1].pop("trace"))
        self.refused(r"cells\[0\].trace is invalid", lambda record: record["cells"][0]["trace"].update(status="fine"))
        self.refused(r"cells\[0\].trace is invalid", lambda record: record["cells"][0].update(trace=[]))
        self.refused(r"cells\[0\].trace is invalid", lambda record: record["cells"][0]["trace"].update(message=7))

    def test_a_trace_that_was_recorded_names_what_it_left(self):
        def first(change):
            return lambda record: change(record["cells"][0]["trace"])

        self.refused(r"cells\[0\].trace is ok without a clean exit", first(lambda trace: trace.update(exit_codes=[1])))
        self.refused(r"cells\[0\].trace is ok without a clean exit", first(lambda trace: trace.update(timed_out=True)))
        self.refused(r"cells\[0\].trace.elapsed_seconds", first(lambda trace: trace.update(elapsed_seconds=-1)))
        self.refused(r"cells\[0\].trace.directories is invalid", first(lambda trace: trace.update(directories={})))
        self.refused(r"cells\[0\].trace.directories is invalid",
                     first(lambda trace: trace["directories"][0].update(name="../elsewhere")))
        self.refused(r"cells\[0\].trace.directories is invalid",
                     first(lambda trace: trace["directories"][0].update(bytes=-1)))
        self.refused(r"cells\[0\].trace.directories is invalid",
                     first(lambda trace: trace["directories"].append(dict(trace["directories"][0]))))
        self.refused(r"cells\[0\].trace.bytes is not the sum of its directories",
                     first(lambda trace: trace.update(bytes=trace["bytes"] + 1)))

    def test_only_a_complete_cell_has_a_trace_that_ran(self):
        def unfinished(record):
            cell = record["cells"][0]
            cell.update(summary=None, outcome=dict(status="failed", stage="copy", message="copy 2 failed"))
            cell["copies"][1].update(status="failed", exit_codes=[3])
            record["status"] = "partial"

        self.refused(r"cells\[0\] was traced without completing", unfinished)

    def test_a_cell_of_another_tool_has_no_trace(self):
        def reference(record):
            record["context"]["reference_limit"] = 10
            cell = record["cells"][1]
            cell.update(scenario="local-cp", variant=dict(id="cp-a", args=["-a"]),
                        limit_seconds=10 * record["cells"][0]["summary"]["median"])

        self.refused(r"cells\[1\] has a trace that only a cell of the rcp tools has", reference)


if __name__ == "__main__":
    unittest.main()
