"""Traced suites: every complete cell is run once more with dial9 recording, and the traces leave the worker."""

import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock
import zipfile

from benchmarks import matrix
from . import common, other_storage, production_diagnostics as diagnostics, production_history as history
from . import production_projection as projection, production_workflow as workflow
from . import test_matrix_diagnostics, test_matrix_results, worker
from .production_mailbox import MailboxPaths
from .test_durable_worker import request as worker_request
from .test_production_mailbox import ACCOUNT, INSTANCE, PATHS, REGION, production_fixture, run_production, scoped_report
from .test_matrix_pages import matrix_example
from .test_matrix_results import matrix_record
from .test_reference_cells import digest
from .test_safety import FakeCloud
from .test_storage_cells import PREPARED, companion, properties
from .test_tool_allocation import approve, by_hand
from .test_tool_cells import sampled_matrix, sampled_phase

ROOT = Path(__file__).resolve().parents[2]
# the weekly suite that also records traces, and the run that tries its steps on the small fixtures
WEEKLY, COMMISSION = "matrix-weekly-3", "matrix-commission-trace"
BEFORE = "matrix-weekly-2"
TOOLS = ("rcmp", "rlink", "rrm")
GIB = 1024 ** 3
RECORDED = dict(scopes=("tokio", "cpu", "sched", "process"), max_size=512 * 1024 ** 2, budget=3 * GIB,
                limit=3, grace=120)
V6 = "rcp-production-public-report-v6"
D5, D6, D7 = (f"rcp-public-resource-diagnostics-v{number}" for number in (5, 6, 7))
WEEK = dict(remaining=28300, runtime_seconds=28800, capacity_seconds=7200)


class TracedSuiteTests(unittest.TestCase):
    def test_the_weekly_suite_is_the_one_before_without_its_cells_in_memory(self):
        cells = common.MATRIX_SUITES[WEEKLY]
        self.assertEqual(cells, tuple(cell for cell in common.MATRIX_SUITES[BEFORE]
                                      if common.matrix_storage(cell[1]) != "memory"))
        self.assertEqual(len(cells), 14)
        self.assertEqual(common.SUITES[WEEKLY], ("bulk-1g-200gb", "bulk-1m-200gb", "tiny-1k-2048k", "tiny-1k-700x1024"))
        manifest = matrix.run.load_manifest(ROOT / "benchmarks/matrix-cases.json")
        selected = matrix.selection(manifest, [case + ":" + scenario for case, scenario in cells])
        self.assertEqual([(case["id"], scenario) for case, scenario in selected], list(cells))

    def test_the_commissioning_suite_has_each_kind_of_cell_of_the_weekly_one_on_the_small_fixtures(self):
        cells = common.MATRIX_SUITES[COMMISSION]
        self.assertEqual(cells, (
            ("commission-64m", "local"), ("commission-64m", "remote"),
            *(("commission-10k", scenario) for scenario in (
                "local", *("local-" + tool for tool in TOOLS), "remote", "remote-rrm",
                "nfs", *("nfs-" + tool for tool in TOOLS)))))
        self.assertEqual({scenario for _, scenario in cells}, {scenario for _, scenario in common.MATRIX_SUITES[WEEKLY]})
        self.assertEqual(common.matrix_contract(COMMISSION)["purpose"], "commissioning")
        self.assertEqual(common.matrix_contract(WEEKLY)["purpose"], "performance")

    def test_the_suites_are_appended_and_everything_before_them_is_what_it_was(self):
        self.assertEqual(common.MATRIX_TRACED_SUITES, (WEEKLY, COMMISSION))
        # the suites on network volumes follow (test_ebs_cells.py)
        self.assertEqual(common.DURABLE_SUITES[51:53], (WEEKLY, COMMISSION))
        self.assertEqual((len(common.DURABLE_SUITES), len(common.MATRIX_SUITES)), (55, 50))
        later = (WEEKLY, COMMISSION, *common.MATRIX_EBS_SUITES)
        earlier = {version: contract for version, contract in common._RECORDED_DURABLE_CONTRACTS.items()
                   if not version.startswith(tuple(suite + "-plan-" for suite in later))}
        self.assertEqual((len(earlier), len(common._RECORDED_DURABLE_CONTRACTS)), (54, 58))
        self.assertEqual(digest(earlier), "800b232be0dd767150eb3e6f8d7bac9dd77e712ac230333a1ef6756b7fd293f9")
        suites = {suite: [common.MATRIX_SUITES[suite], common.durable_plan_for_suite(suite),
                          common.matrix_contract(suite)]
                  for suite in common.MATRIX_SUITES if suite not in later}
        self.assertEqual(digest([list(common.DURABLE_SUITES[:51]), suites]),
                         "bc6ac9d55d76b79d6264deee727a17d790a1d92fc5b01cbc5a25fc85fb2fab92")

    def test_the_weekly_suite_has_the_weekly_plan_and_its_commissioning_the_ordinary_allocation(self):
        skipped = ("suite", "plan")
        for suite, like in ((WEEKLY, BEFORE), (COMMISSION, "matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools")):
            with self.subTest(suite=suite):
                contract, other = (common.durable_plan_contract(common.durable_plan_for_suite(name))
                                   for name in (suite, like))
                self.assertEqual({key: contract[key] for key in contract if key not in skipped},
                                 {key: other[key] for key in other if key not in skipped})
                self.assertEqual(contract["plan"], dict(other["plan"], version=suite + "-plan-v1"))
                # the tools are timed and traced, so they are sent
                self.assertEqual(contract["binary_names"], ("rcp", "rcpd", "filegen", *TOOLS))
        weekly = common.durable_plan_contract(common.durable_plan_for_suite(WEEKLY))
        self.assertEqual((weekly["max_runtime"], weekly["reservation_microusd"]), (28800, 50_000_000))
        small = common.durable_plan_contract(common.durable_plan_for_suite(COMMISSION))
        self.assertEqual((small["max_runtime"], small.get("reservation_microusd")), (10800, None))
        versions = [common.durable_plan_for_suite(suite)["version"] for suite in common.DURABLE_SUITES]
        self.assertEqual(len(set(versions)), len(versions))

    def test_a_traced_suite_says_what_its_runs_record_and_no_other_suite_records(self):
        for suite in (WEEKLY, COMMISSION):
            with self.subTest(suite=suite):
                contract = common.matrix_contract(suite)
                self.assertEqual(dict(contract["trace"]), RECORDED)
                self.assertEqual({key: value for key, value in contract.items() if key != "trace"},
                                 dict(common.matrix_contract("matrix-all-local"), cells=common.MATRIX_SUITES[suite],
                                      purpose=contract["purpose"]))
                self.assertFalse(common.SUITE_PROFILES[suite]["active"])
        for suite in common.MATRIX_SUITES:
            # the suites on network volumes, which came later, record them too (test_ebs_cells.py)
            if suite not in (WEEKLY, COMMISSION, *common.MATRIX_EBS_SUITES):
                self.assertNotIn("trace", common.matrix_contract(suite), suite)
        # what the runner may be told: its own names for the scopes, and limits it accepts
        self.assertLessEqual(set(RECORDED["scopes"]), set(matrix.TRACE_SCOPES))
        self.assertEqual(",".join(RECORDED["scopes"]), matrix.TRACE_DEFAULT)
        self.assertEqual(RECORDED["max_size"], matrix.TRACE_MAX_SIZE)
        self.assertEqual((RECORDED["limit"], RECORDED["grace"]), (matrix.TRACE_LIMIT, matrix.TRACE_GRACE))

    def test_the_traces_of_a_run_fit_the_one_object_that_carries_them(self):
        # a run stops recording once its traces have filled the budget, so the last command may take
        # them past it by what its processes may leave: three for a remote copy
        most = RECORDED["budget"] + 3 * RECORDED["max_size"]
        self.assertLess(most, common.MAX_TRACES)
        # one request stores at most five gigabytes
        self.assertLess(common.MAX_TRACES, 5 * 10 ** 9)

    def test_the_schedule_asks_for_it(self):
        # the suite before it had the slot until a worker had shown that the traces arrive
        self.assertEqual(workflow.SCHEDULED_SUITE, WEEKLY)
        self.assertEqual(common.MATRIX_WEEKLY, WEEKLY)
        self.assertRegex(WEEKLY, r"^matrix-weekly-[1-9][0-9]*$")

    def test_the_workflow_offers_the_suites(self):
        text = (ROOT / ".github/workflows/aws-benchmark-production.yml").read_text()
        for suite in (WEEKLY, COMMISSION):
            self.assertIn(f"          - {suite}\n", text)


class TracedAdmissionTests(unittest.TestCase):
    def test_by_hand_the_weekly_suite_has_its_eight_hours_and_its_commissioning_the_ordinary_time(self):
        named = by_hand(manual_suites=(COMMISSION, WEEKLY), manual_runtime_seconds=28_800)
        result = approve(named, WEEKLY)
        self.assertEqual((result["runtime_seconds"], result["capacity_seconds"], result["reserve_microusd"]),
                         (28_800, 7_200, 50_000_000))
        small = approve(named, COMMISSION)
        self.assertEqual((small["runtime_seconds"], small["reserve_microusd"]), (10_800, 20_000_000))
        # as for the suite before it: eight hours by hand are not the twelve of the longest suites
        with self.assertRaisesRegex(ValueError, "does not fit its explicit qualification budget"):
            by_hand(manual_suites=(WEEKLY,), manual_runtime_seconds=43_200)
        with self.assertRaisesRegex(ValueError, "extended manual qualification is not explicitly approved"):
            by_hand(manual_suites=(WEEKLY,), manual_runtime_seconds=0)

    def test_a_policy_that_does_not_name_the_suites_admits_neither(self):
        for suite in (WEEKLY, COMMISSION):
            with self.subTest(suite=suite), self.assertRaises(ValueError):
                approve(by_hand(), suite)


class Budget:
    def left(self, reserve=0):
        return 3600


class Left:
    """A budget with so many seconds left, as the worker's has: asking for more than there is fails."""

    def __init__(self, seconds):
        self.seconds = seconds

    def left(self, reserve=0):
        if self.seconds - reserve <= 0:
            raise TimeoutError("benchmark deadline exhausted")
        return self.seconds - reserve


class TracedWorkerTests(unittest.TestCase):
    """The supervisor gives the runner a place for traces, lets the account record, and sends what was left."""

    def arguments(self, suite, traces=True):
        argv = worker.command(dict(suite=suite, baseline="a" * 40), 9000, dict(nfs=dict(layout="nfs-loopback-v1")),
                              traces=traces)
        return matrix._arguments(argv[argv.index("benchmarks.matrix") + 1:]), argv

    def test_the_runner_is_told_where_to_keep_traces_and_what_the_suite_records(self):
        for suite in (WEEKLY, COMMISSION):
            with self.subTest(suite=suite):
                args, argv = self.arguments(suite)
                self.assertEqual(args.trace_root, worker.DATA / "traces")
                # the suite's choices are said to the runner, whatever the runner's defaults are that day
                self.assertEqual(argv[argv.index("--trace-scope") + 1], "tokio,cpu,sched,process")
                self.assertEqual((args.trace_max_size, args.trace_budget), (RECORDED["max_size"], RECORDED["budget"]))
                self.assertEqual((argv[argv.index("--trace-limit") + 1], argv[argv.index("--trace-grace") + 1]),
                                 ("3", "120"))
                self.assertEqual(args.cells, [case + ":" + scenario for case, scenario in common.MATRIX_SUITES[suite]])
                self.assertEqual((args.timeout, args.repetitions), (3600, 3))
                # the buffers of perf events are locked memory, two megabytes for each processor and
                # each thread: far more than a unit may lock unless it is told
                self.assertEqual(properties(argv)["LimitMEMLOCK"], "infinity")

    def test_a_run_whose_place_for_traces_could_not_be_prepared_measures_without_them(self):
        args, argv = self.arguments(WEEKLY, traces=False)
        self.assertIsNone(args.trace_root)
        self.assertEqual([word for word in argv if "trace" in word], [])
        self.assertNotIn("LimitMEMLOCK", properties(argv))
        self.assertEqual(args.cells, [case + ":" + scenario for case, scenario in common.MATRIX_SUITES[WEEKLY]])

    def test_a_suite_that_records_nothing_is_started_as_before(self):
        for suite in (BEFORE, "matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools", "matrix-all-local",
                      "matrix-reference-1"):
            for traces in (False, True):
                argv = worker.command(dict(suite=suite, baseline="a" * 40), 9000, traces=traces)
                self.assertEqual([word for word in argv if "trace" in word or "MEMLOCK" in word], [], suite)

    def test_the_place_for_traces_is_in_memory_and_the_account_may_record_there(self):
        with tempfile.TemporaryDirectory() as directory:
            data, calls = Path(directory), []
            paranoid = data / "perf_event_paranoid"
            paranoid.write_text("4\n")
            with mock.patch.object(other_storage.os, "chown") as chown, \
                    mock.patch.object(other_storage, "PERF_PARANOID", paranoid):
                result = other_storage.prepare_traces(data, Budget(), 1234, 1235,
                                                      lambda argv, budget, **options: calls.append(argv))
            mount = data / "traces"
            self.assertTrue(mount.is_dir())
            self.assertEqual(calls, [
                ["mount", "-t", "tmpfs", "-o", "size=5g,nosuid,nodev,noexec,mode=0755", "tmpfs", str(mount)],
                ["sysctl", "--quiet", "--write", "kernel.perf_event_paranoid=1"]])
            chown.assert_called_once_with(mount, 1234, 1235)
            self.assertEqual(result, dict(layout="tmpfs-traces-v1", size_bytes=5 * GIB, mount=str(mount),
                                          perf_event_paranoid=dict(before=4, now=1)))
            # everything a run may leave fits, with what the last command may add
            self.assertGreaterEqual(other_storage.TRACE_BYTES, RECORDED["budget"] + 3 * RECORDED["max_size"])
            with self.assertRaisesRegex(common.ValidationError, "trace root already exists"):
                other_storage.prepare_traces(data, Budget(), 1, 1, lambda argv, budget, **options: None)

    def test_a_kernel_that_already_lets_the_account_record_is_left_as_it_is(self):
        for level, sets in ((-1, False), (1, False), (2, True)):
            with self.subTest(level=level), tempfile.TemporaryDirectory() as directory:
                data, calls = Path(directory), []
                paranoid = data / "perf_event_paranoid"
                paranoid.write_text(f"{level}\n")
                with mock.patch.object(other_storage.os, "chown"), \
                        mock.patch.object(other_storage, "PERF_PARANOID", paranoid):
                    result = other_storage.prepare_traces(data, Budget(), 1, 1,
                                                          lambda argv, budget, **options: calls.append(argv))
                self.assertEqual([argv[0] for argv in calls], ["mount", "sysctl"] if sets else ["mount"])
                self.assertEqual(result["perf_event_paranoid"], dict(before=level, now=1 if sets else level))


def stored(cloud):
    """Let the stand-in for S3 take a body it has to read, and keep its bytes as it keeps any other."""
    put = cloud.api["s3"].put_object.side_effect

    def read(**arguments):
        body = arguments["Body"]
        return put(**dict(arguments, Body=body if isinstance(body, bytes) else body.read()))

    cloud.api["s3"].put_object.side_effect = read
    return cloud


def traced_run(suite=COMMISSION, *, left=None, prepare=None, fail=None, stop=None):
    """Run the worker for a suite in a mailbox of its own; return what it reported and the cloud it wrote to.

    `left` are the files the measurement leaves below the trace root, by their paths there.
    """
    with production_fixture() as (root, cloud, measure, _, _, _):
        lease = json.loads(cloud.objects[PATHS.window])
        lease.update(suite=suite, plan=common.durable_plan_for_suite(suite))
        request = worker_request(lease)
        request["sha256"] = dict.fromkeys(common.suite_binaries(suite), common.digest(b"binary"))
        cloud.objects[PATHS.window] = json.dumps(lease).encode()
        cloud.objects[PATHS.request] = json.dumps(request).encode()
        cloud.objects.update({PATHS.binary(key): b"binary" for key in common.suite_binaries(suite)})
        (root / "benchmarks/matrix-cases.json").write_bytes((ROOT / "benchmarks/matrix-cases.json").read_bytes())
        traces = root / "data/traces"

        def prepared(data, budget, uid, gid, execute):
            traces.mkdir()
            return dict(layout="tmpfs-traces-v1", size_bytes=5 * GIB, mount=str(traces),
                        perf_event_paranoid=dict(before=4, now=1))

        def measured(argv, **options):
            for name, content in (left or {}).items():
                (traces / name).parent.mkdir(parents=True, exist_ok=True)
                (traces / name).write_bytes(content)
            return mock.Mock(returncode=0)

        measure.side_effect = measured
        stored(cloud).fail = fail
        with mock.patch.multiple(other_storage, prepare_nfs=mock.Mock(return_value=dict(layout="nfs-loopback-v1")),
                                 prepare_traces=prepare or mock.Mock(side_effect=prepared)), \
                mock.patch.object(worker, "stop_unit", side_effect=stop):
            run_production(cloud)
        return scoped_report(cloud), cloud, measure


LEFT = {"commission-10k/local/d9-rcp-master-host-7-2026-12-03T00-00-00Z/trace.0.bin.gz": b"a" * 40,
        "commission-10k/local/d9-rcp-master-host-7-2026-12-03T00-00-00Z/trace.1.bin.gz": b"b" * 2,
        "commission-10k/remote/d9-rcpd-source-host-9-2026-12-03T00-00-01Z/trace.0.bin.gz": b"c" * 7}


class TraceUploadTests(unittest.TestCase):
    def test_the_key_of_a_run_s_traces_names_the_instance_as_its_other_objects_do(self):
        self.assertEqual(PATHS.traces, f"production/traces/arn:aws:ec2:{REGION}:{ACCOUNT}:instance/{INSTANCE}/traces.zip")
        with self.assertRaisesRegex(common.ValidationError, "traces need the mailbox of one instance"):
            MailboxPaths.legacy().traces

    def test_what_the_traced_runs_left_is_sent_as_one_archive_before_the_results(self):
        metadata, cloud, measure = traced_run(left=LEFT)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        argv = measure.call_args.args[0]
        args = matrix._arguments(argv[argv.index("benchmarks.matrix") + 1:])
        self.assertEqual(args.trace_root, args.source_root.parent / "traces")
        self.assertEqual(metadata["trace_storage"]["perf_event_paranoid"], dict(before=4, now=1))
        data = cloud.objects[PATHS.traces]
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            self.assertEqual({name: archive.read(name) for name in archive.namelist()}, LEFT)
            self.assertEqual({item.compress_type for item in archive.infolist()}, {zipfile.ZIP_STORED})
        self.assertEqual(metadata["traces"], dict(key=PATHS.traces, bytes=len(data), sha256=common.digest(data),
                                                  files=3, file_bytes=49))
        # written once, encrypted, and before the results that say so
        put = next(call for call in cloud.api["s3"].put_object.call_args_list if call.kwargs["Key"] == PATHS.traces)
        self.assertEqual((put.kwargs["IfNoneMatch"], put.kwargs["ServerSideEncryption"], put.kwargs["ContentType"]),
                         ("*", "AES256", "application/zip"))
        self.assertLess(cloud.events.index(PATHS.traces), cloud.events.index(PATHS.results))
        self.assertLess(cloud.events.index(PATHS.results), cloud.events.index(PATHS.status))

    def test_a_run_that_left_no_trace_sends_none(self):
        metadata, cloud, _ = traced_run()
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(metadata["traces"], dict(files=0, file_bytes=0))
        self.assertNotIn(PATHS.traces, cloud.objects)

    def test_traces_that_cannot_be_sent_cost_the_run_nothing_else(self):
        metadata, cloud, _ = traced_run(left=LEFT, fail=PATHS.traces)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(metadata["traces"], dict(error=dict(type="RuntimeError")))
        self.assertNotIn(PATHS.traces, cloud.objects)
        self.assertIn(PATHS.results, cloud.objects)
        self.assertTrue(json.loads(cloud.objects[PATHS.status])["success"])

    def test_a_place_for_traces_that_cannot_be_prepared_costs_the_traces_alone(self):
        prepare = mock.Mock(side_effect=ValueError("trace root already exists"))
        metadata, cloud, measure = traced_run(prepare=prepare)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(metadata["trace_storage"], dict(error=dict(type="ValueError", message="trace root already exists")))
        self.assertNotIn("traces", metadata)
        self.assertEqual([word for word in measure.call_args.args[0] if "trace" in word], [])
        self.assertNotIn(PATHS.traces, cloud.objects)

    def test_nothing_the_candidate_left_is_read_while_a_process_of_it_may_still_run(self):
        metadata, cloud, _ = traced_run(left=LEFT, stop=RuntimeError("candidate service is still active"))
        self.assertFalse(metadata["status"]["success"])
        self.assertEqual(metadata["status"]["stop_error"], dict(type="RuntimeError"))
        self.assertNotIn("traces", metadata)
        self.assertNotIn(PATHS.traces, cloud.objects)

    def test_a_suite_that_records_nothing_prepares_and_sends_nothing(self):
        prepare = mock.Mock()
        metadata, cloud, measure = traced_run("matrix-commission-local+tools+remote+tools", prepare=prepare)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(prepare.call_count, 0)
        self.assertNotIn("trace_storage", metadata)
        self.assertNotIn("traces", metadata)
        self.assertEqual([key for key in cloud.objects if "traces" in key], [])

    def test_only_plain_files_of_the_trace_root_are_sent_and_what_is_left_out_is_named(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a/b/d9-x").mkdir(parents=True)
            (root / "a/b/d9-x/trace.0.bin.gz").write_bytes(b"kept")
            (root / "a/b/d9-x/link").symlink_to("/etc/passwd")
            os.link(root / "a/b/d9-x/trace.0.bin.gz", root / "a/b/d9-x/twice")
            (root / "a/b/d9-x/alone").write_bytes(b"also kept")
            os.mkfifo(root / "a/b/d9-x/pipe")
            data, listed = worker.collect_traces(root, Budget())
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                self.assertEqual(archive.namelist(), ["a/b/d9-x/alone"])
            self.assertEqual((listed["files"], listed["file_bytes"]), (1, 9))
            self.assertEqual(sorted(item["name"] for item in listed["omitted"]),
                             ["a/b/d9-x/link", "a/b/d9-x/pipe", "a/b/d9-x/trace.0.bin.gz", "a/b/d9-x/twice"])
            self.assertEqual(listed["omitted_count"], 4)

    def test_traces_beyond_what_one_object_holds_are_left_out_and_named(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a").mkdir()
            # each takes its bytes and what an archive spends on an entry: two fit in a thousand bytes
            for name in ("one", "three", "two"):
                (root / "a" / name).write_bytes(b"x" * 280)
            with mock.patch.object(worker, "MAX_TRACES", 1000):
                data, listed = worker.collect_traces(root, Budget())
            self.assertLessEqual(len(data), 1000)
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                self.assertEqual(archive.namelist(), ["a/one", "a/three"])
            self.assertEqual(listed["omitted"], [dict(name="a/two", size=280)])
            self.assertEqual((listed["files"], listed["file_bytes"], listed["omitted_count"]), (2, 560, 1))

    def test_the_time_kept_for_the_results_is_not_spent_on_traces(self):
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "a").mkdir()
            (Path(directory) / "a/one").write_bytes(b"x")
            s3 = mock.Mock()
            # less is left than the results and the status are given
            self.assertEqual(worker.publish_traces(s3, "bucket", Path(directory), Left(common.RESERVE), PATHS),
                             dict(error=dict(type="TimeoutError")))
            s3.put_object.assert_not_called()
        # what a report had before there were traces to send first
        self.assertEqual(worker.TRACE_RESERVE, common.RESERVE)

    def test_a_run_that_used_up_its_allocation_still_has_time_to_send_its_traces(self):
        # the measurement unit ends RESERVE before the worker does, and its runner starts nothing
        # in its last three minutes: at least five minutes are left when it is cut
        cloud = stored(FakeCloud())
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "a").mkdir()
            (Path(directory) / "a/one").write_bytes(b"x")
            sent = worker.publish_traces(cloud.api["s3"], "bucket", Path(directory),
                                         Left(common.RESERVE + matrix.DEADLINE_MARGIN), PATHS)
        self.assertEqual(sent["files"], 1)
        self.assertIn(PATHS.traces, cloud.objects)

    def test_an_upload_that_goes_on_into_the_time_kept_for_the_results_is_cut(self):
        budget = Left(common.RESERVE + 100)
        sent = []

        def trickle(**arguments):
            # a path to S3 that never stalls for long enough to time out, and never gets anywhere
            while block := arguments["Body"].read(4):
                sent.append(block)
                budget.seconds -= 30

        s3 = mock.Mock()
        s3.put_object.side_effect = trickle
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "a").mkdir()
            (Path(directory) / "a/one").write_bytes(b"x" * 1000)
            result = worker.publish_traces(s3, "bucket", Path(directory), budget, PATHS)
        self.assertEqual(result, dict(error=dict(type="TimeoutError")))
        # it stopped as soon as the time was gone, and was not started again
        self.assertEqual((len(sent), s3.put_object.call_count), (4, 1))
        self.assertGreater(budget.seconds, common.RESERVE - 30)

    def test_the_results_and_the_status_follow_an_upload_of_traces_that_was_cut(self):
        metadata, cloud, _ = traced_run(left=LEFT, fail=PATHS.traces)
        self.assertEqual(metadata["traces"], dict(error=dict(type="RuntimeError")))
        self.assertEqual(cloud.events[-2:], [PATHS.results, PATHS.status])

    def test_a_mailbox_that_is_no_instance_s_own_has_no_place_for_traces_and_nothing_is_read_for_it(self):
        with mock.patch.object(worker, "collect_traces", side_effect=AssertionError("nothing to read it for")):
            result = worker.publish_traces(mock.Mock(), "bucket", Path("/nonexistent"), Budget(), MailboxPaths.legacy())
        self.assertEqual(result, dict(error=dict(type="ValidationError", message="traces need the mailbox of one instance")))

    def test_a_trace_root_of_more_entries_than_a_run_leaves_is_read_so_far_and_says_so(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a").mkdir()
            for number in range(5):
                (root / "a" / f"trace.{number}.bin.gz").write_bytes(b"x")
            with mock.patch.object(worker, "MAX_TRACE_ENTRIES", 3):
                data, listed = worker.collect_traces(root, Budget())
            # the directory and two of its five files
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                self.assertEqual(len(archive.namelist()), 2)
            self.assertEqual((listed["files"], listed["file_bytes"], listed["cut"]), (2, 2, True))
            data, listed = worker.collect_traces(root, Budget())
            self.assertEqual(listed, dict(files=5, file_bytes=5))

    def test_every_file_of_a_trace_is_read_only_while_that_time_is_left(self):
        class Noting:
            reserves = []

            def left(self, reserve=0):
                self.reserves.append(reserve)
                return 3600

        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "a").mkdir()
            for name in ("one", "two"):
                (Path(directory) / "a" / name).write_bytes(b"x")
            budget = Noting()
            worker.collect_traces(Path(directory), budget)
        # the directory and its two files
        self.assertEqual(budget.reserves, [worker.TRACE_RESERVE] * 3)

    def test_every_block_of_an_upload_is_read_only_while_that_time_is_left(self):
        class Noting(Budget):
            reserves = []

            def left(self, reserve=0):
                self.reserves.append(reserve)
                return 3600

        body = worker.Bounded(b"12345678", Noting(), 7)
        self.assertEqual((body.read(3), body.read(3), body.read(3), body.read(3)), (b"123", b"456", b"78", b""))
        self.assertEqual(Noting.reserves, [7, 7, 7, 7])
        # the sender finds its length and may start it again, as with the bytes themselves
        body.seek(0)
        self.assertEqual((len(body.getvalue()), body.read()), (8, b"12345678"))


class TraceStackTests(unittest.TestCase):
    """The stack lets a worker write the traces of its own run, once, and keeps them as long as a run's files."""

    def setUp(self):
        from . import test_production_stack as stack
        self.stack = stack
        self.context = {"ec2:SourceInstanceArn": stack.INSTANCE, "s3:if-none-match": "*",
                        "s3:x-amz-server-side-encryption": "AES256"}

    def key(self, instance, name="traces.zip"):
        return self.stack.BUCKET_ARN + "/production/traces/" + instance + "/" + name

    def test_a_worker_writes_the_traces_of_its_own_instance_once_and_nothing_else_there(self):
        stack, context = self.stack, self.context
        permits = lambda action, resource, given=context: stack.permits("WorkerRole", action, resource, given)
        self.assertTrue(permits("s3:PutObject", self.key(stack.INSTANCE)))
        self.assertFalse(permits("s3:PutObject", self.key(stack.OTHER_INSTANCE)))
        for field in context:
            self.assertFalse(permits("s3:PutObject", self.key(stack.INSTANCE),
                                     {key: value for key, value in context.items() if key != field}), field)
        self.assertFalse(permits("s3:PutObject", self.key(stack.INSTANCE), context | {"s3:if-none-match": "etag"}))
        for name in ("traces.zip.2", "other.zip", "traces/one.zip", ""):
            self.assertFalse(permits("s3:PutObject", self.key(stack.INSTANCE, name)), name)
        for action in ("s3:GetObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:GetObjectVersion",
                       "s3:PutObjectAcl", "s3:AbortMultipartUpload"):
            self.assertFalse(permits(action, self.key(stack.INSTANCE)), action)
        self.assertFalse(permits("s3:ListBucket", stack.BUCKET_ARN))

    def test_the_object_the_worker_sends_satisfies_those_conditions(self):
        from botocore.serialize import create_serializer
        from botocore.session import get_session
        cloud = stored(FakeCloud())
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "a").mkdir()
            (Path(directory) / "a/one").write_bytes(b"x")
            sent = worker.publish_traces(cloud.api["s3"], self.stack.BUCKET, Path(directory), Budget(), PATHS)
        self.assertEqual(sent["key"], PATHS.traces)
        call, = cloud.api["s3"].put_object.call_args_list
        request = create_serializer("rest-xml").serialize_to_request(
            call.kwargs, get_session().get_service_model("s3").operation_model("PutObject"))
        context = {"s3:" + name.lower(): value for name, value in request["headers"].items()}
        context["ec2:SourceInstanceArn"] = f"arn:aws:ec2:{REGION}:{ACCOUNT}:instance/{INSTANCE}"
        resource = "arn:aws:s3:::" + call.kwargs["Bucket"] + "/" + call.kwargs["Key"]
        self.assertTrue(self.stack.permits("WorkerRole", "s3:PutObject", resource, context))
        self.assertEqual(resource, self.key(context["ec2:SourceInstanceArn"]))

    def test_traces_are_kept_as_long_as_the_other_files_of_a_run(self):
        rules = {rule["Prefix"]: rule for rule in self.stack.TEMPLATE["Resources"]["ArtifactBucket"]["Properties"][
            "LifecycleConfiguration"]["Rules"] if "ExpirationInDays" in rule}
        self.assertEqual(rules["production/traces/"], dict(rules["production/runs/"], Id="BoundProductionTraces",
                                                           Prefix="production/traces/"))
        self.assertEqual(rules["production/traces/"]["ExpirationInDays"], 90)
        # the mailbox of an instance is cleared in days: its traces are not kept there
        self.assertEqual(rules["production/instances/"]["ExpirationInDays"], 7)
        self.assertFalse(PATHS.traces.startswith(PATHS.prefix))


class TracedRecordTests(unittest.TestCase):
    collect = test_matrix_results.MatrixCollectionTests.collect

    def test_a_run_that_recorded_traces_is_published_as_a_run_with_cells_on_other_storage_is(self):
        raw = matrix_record(COMMISSION)
        self.assertEqual({cell["trace"]["status"] for cell in raw["cells"]}, {"ok"})
        result, report, public = self.collect(COMMISSION, raw)
        self.assertEqual((result["state"], result["retired"], report["benchmark_valid"]), ("success", True, True),
                         public["diagnostics"])
        self.assertEqual(public["schema"], V6)
        self.assertEqual([(cell["case_id"], cell["scenario"], cell["outcome"]) for cell in public["cells"]],
                         [(case, scenario, "complete") for case, scenario in common.MATRIX_SUITES[COMMISSION]])
        # a traced run is no measurement: each cell has the median of its three copies or runs and nothing else
        self.assertEqual(len(public["measurements"]), 12)
        for cell, item in zip(raw["cells"], public["measurements"], strict=True):
            self.assertEqual(item["samples"], [copy["elapsed_seconds"] for copy in cell["copies"]])
        # and the record says nothing of traces, but for the name of its suite
        self.assertNotIn("dial9", json.dumps(public))
        self.assertNotIn("trace", json.dumps(dict(public, identity=None)))
        self.assertEqual(public["note"], "Each measurement is the median of 3 copies or tool runs.")

    def test_no_suite_changes_its_record_version_for_recording_traces(self):
        for suite in (WEEKLY, COMMISSION):
            self.assertEqual(projection.matrix_schema(scenario for _, scenario in common.MATRIX_SUITES[suite]), V6)

    def test_the_weekly_run_continues_the_lines_of_the_suite_before(self):
        _, _, before = self.collect(BEFORE, matrix_record(BEFORE), **WEEK)
        result, report, now = self.collect(WEEKLY, matrix_record(WEEKLY), **WEEK)
        self.assertEqual((result["state"], report["benchmark_valid"]), ("success", True), now["diagnostics"])
        self.assertEqual((len(now["cells"]), len(now["measurements"])), (14, 14))
        lines = {(item["case_id"], item["scenario"]): item["series_id"] for item in before["measurements"]}
        for item in now["measurements"]:
            self.assertEqual(lines[item["case_id"], item["scenario"]], item["series_id"])

    def test_a_run_whose_worker_had_no_place_for_traces_counts_all_the_same(self):
        raw = matrix_record(COMMISSION, trace=None)
        self.assertNotIn("trace", raw["context"])
        result, report, public = self.collect(COMMISSION, raw)
        self.assertEqual((result["state"], report["benchmark_valid"]), ("success", True), public["diagnostics"])
        self.assertEqual(len(public["measurements"]), 12)

    def test_a_run_that_recorded_otherwise_than_its_suite_says_is_not_the_suites(self):
        said = matrix_record(COMMISSION)["context"]["trace"]
        for change in (dict(scopes=["tokio", "cpu"]), dict(scopes=["cpu", "tokio", "sched", "process"]),
                       dict(max_size_bytes=RECORDED["max_size"] + 1), dict(budget_bytes=GIB), dict(limit=30),
                       dict(grace_seconds=3600)):
            with self.subTest(change=change):
                result, report, public = self.collect(COMMISSION, matrix_record(COMMISSION, trace=dict(said, **change)))
                self.assertEqual((result["state"], report["benchmark_valid"]), ("failed", False))
                self.assertEqual((public["cells"], public["measurements"]), ([], []))
                self.assertEqual(public["diagnostics"], ["qualification: unexpected matrix measurement contract"])

    def test_a_run_of_a_suite_that_records_nothing_may_not_have_recorded(self):
        suite = "matrix-commission-local+tools+remote+tools"
        said = dict(matrix_record(COMMISSION)["context"]["trace"])
        result, report, public = self.collect(suite, matrix_record(suite, trace=said))
        self.assertEqual((result["state"], report["benchmark_valid"]), ("failed", False))
        self.assertEqual(public["diagnostics"], ["qualification: unexpected matrix measurement contract"])


def traced_phases(raw):
    """Give a sampled run the windows its traced runs have: one for each cell, outside every trial."""
    cases = [item["case"]["id"] for item in raw["file_sets"]]
    phases = raw["system_telemetry"]["phases"]
    for cell in raw["cells"]:
        phases.append(sampled_phase("trace", cases.index(cell["case_id"])))
    raw["system_telemetry"]["samples"] = 20 * len(phases)
    return matrix.validate(raw)


class TracedDiagnosticsTests(unittest.TestCase):
    def worker(self):
        return dict(test_matrix_diagnostics.WORKER, other_storage=PREPARED)

    def test_a_run_of_a_suite_that_records_traces_has_a_document_version_of_its_own(self):
        record, extra = companion(COMMISSION)
        self.assertEqual((extra["schema"], extra["reason"], extra["status"]), (D7, None, "complete"))
        self.assertEqual(len(extra["trials"]), 36)
        self.assertEqual(extra["other_storage"]["nfs"]["status"], "prepared")
        # it is the document of a run with cells on other storage in everything else
        self.assertEqual(extra["process_scope"], diagnostics.STORAGE_PROCESS_SCOPE)
        self.assertNotIn("reference_tools", extra)
        diagnostics.validate(extra, record)
        self.assertNotIn("dial9", json.dumps(extra))
        # the version is the suite's: a run of it whose worker had no place for traces has the same
        record, _ = matrix_example(COMMISSION)
        raw = matrix_record(COMMISSION, trace=None, environment=test_matrix_diagnostics.ENVIRONMENT)
        raw["timestamp"] = record["timestamp"]
        self.assertEqual(diagnostics.derive(record, b"archive", raw, self.worker())["schema"], D7)

    def test_the_documents_of_the_suites_before_are_what_they_were(self):
        for suite, schema in ((BEFORE, D5), ("matrix-commission-reference", D6),
                              ("matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools", D5)):
            with self.subTest(suite=suite):
                self.assertEqual(companion(suite)[1]["schema"], schema)
        self.assertEqual(diagnostics.TRACE_SCHEMA, D7)

    def test_the_time_of_the_traced_runs_is_a_kind_of_its_own(self):
        raw, total = sampled_matrix(COMMISSION, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        traced_phases(raw)
        record, _ = matrix_example(COMMISSION)
        extra = diagnostics.derive(record, b"archive", raw, self.worker())
        self.assertEqual((extra["schema"], extra["system"]["status"]), (D7, "complete"))
        self.assertEqual([phase["phase"] for phase in extra["system"]["phases"]].count("trace"), 12)
        diagnostics.validate(extra, record)
        use = diagnostics.time_use(extra, record)
        seconds = 612.345678
        self.assertEqual(round(use["around"]["traces"] / seconds), 12)
        # nothing of it is counted as a command or as anything else: the rest is what a run without has
        self.assertEqual({key: round(value / seconds) for key, value in use["commands"].items()},
                         dict(local=6, remote=6, nfs=3, rcmp=6, rlink=6, rrm=9))
        plain = diagnostics.time_use(self.untraced(), record)
        self.assertEqual(use["commands"], plain["commands"])
        self.assertEqual({key: value for key, value in use["around"].items() if key != "traces"}, plain["around"])
        self.assertNotIn("traces", plain["around"])
        self.assertEqual(round(use["total"] / seconds), total + 12)
        self.assertTrue(use["complete"])
        # each file set has the time of its traced runs in what is not its commands: two cells of the
        # first file set, ten of the second
        self.assertEqual([round((now["rest"] - before["rest"]) / seconds)
                          for now, before in zip(use["cases"], plain["cases"], strict=True)], [2, 10])
        html = history.time_use_html(use)
        self.assertIn("Runs recorded with dial9, which are no measurements", html)

    def untraced(self):
        raw, _ = sampled_matrix(COMMISSION, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        record, _ = matrix_example(COMMISSION)
        return diagnostics.derive(record, b"archive", raw, self.worker())

    def test_a_window_of_a_traced_run_is_no_phase_of_a_run_that_records_none(self):
        suite = "matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools"
        raw, _ = sampled_matrix(suite, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        raw["system_telemetry"]["phases"].append(sampled_phase("trace", 0))
        record, _ = matrix_example(suite)
        extra = diagnostics.derive(record, b"archive", raw, self.worker())
        # as any journal with a phase that its document does not know: the run has no sampled figures
        self.assertEqual((extra["schema"], extra["system"]["status"], extra["system"]["phases"]), (D5, "unavailable", []))
        # and no stored document of such a run may hold one
        record, extra = companion(suite)
        good = self.traced_document()[1]["system"]
        extra["system"] = good
        with self.assertRaisesRegex(common.ValidationError, "invalid public run system summary"):
            diagnostics.validate(extra, record)

    def traced_document(self):
        raw, _ = sampled_matrix(COMMISSION, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        traced_phases(raw)
        record, _ = matrix_example(COMMISSION)
        return record, diagnostics.derive(record, b"archive", raw, self.worker())

    def test_no_trial_has_a_window_of_a_traced_run(self):
        raw, _ = sampled_matrix(COMMISSION, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        item = raw["cells"][0]["copies"][0]
        item["system_telemetry"]["phases"].append(sampled_phase("trace", 0, item["trial_index"]))
        record, _ = matrix_example(COMMISSION)
        extra = diagnostics.derive(record, b"archive", raw, self.worker())
        self.assertEqual(extra["trials"][0]["system"]["status"], "unavailable")


if __name__ == "__main__":
    unittest.main()
