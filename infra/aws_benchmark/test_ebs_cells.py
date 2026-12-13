"""Cells on two EBS volumes: the suites that select them, what the worker makes of the volumes, and their records."""

from contextlib import ExitStack
from datetime import timedelta
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from benchmarks import capacity, matrix
from . import common, large_storage, other_storage, production_diagnostics as diagnostics
from . import production_projection as projection, production_workflow as workflow, test_matrix_diagnostics
from . import test_matrix_results, worker
from .test_durable_worker import durable_fixture, request as worker_request
from .test_matrix_admission import weekly
from .test_matrix_pages import matrix_example
from .test_matrix_results import matrix_record
from .test_production_policy import NOW as ADMITTED
from .test_reference_cells import digest
from .test_storage_cells import companion, properties
from .test_tool_allocation import approve, by_hand
from .test_tool_cells import sampled_matrix
from .test_trace_suites import traced_phases
from .test_worker_review import report

ROOT = Path(__file__).resolve().parents[2]
# what the copies between two volumes take, beside cp and rsync, and the run that tries its steps on a small fixture
SUITE, COMMISSION = "matrix-ebs-1", "matrix-commission-ebs"
FILE_SET, FIXTURE = "tiny-1k-700x1024-ebs", "commission-10k-ebs"
TOOLS = ("rcmp", "rlink", "rrm")
CELLS = ("ebs", *("ebs-" + tool for tool in TOOLS), "ebs-cp", "ebs-rsync")
GIB = 1024 ** 3
V7, V8 = "rcp-production-public-report-v7", "rcp-production-public-report-v8"
D5, D6, D7, D8 = (f"rcp-public-resource-diagnostics-v{number}" for number in (5, 6, 7, 8))
RECORDED = dict(scopes=("tokio", "cpu", "sched", "process"), max_size=512 * 1024 ** 2, budget=3 * GIB,
                limit=3, grace=120)
EBS_IDS = dict(source="c5d-ebs-gp3-3000iops-125mibps-ext4-source-v1",
               destination="c5d-ebs-gp3-3000iops-125mibps-ext4-destination-v1")


class EbsSuiteTests(unittest.TestCase):
    def test_one_suite_has_the_copy_its_tools_and_cp_and_rsync_between_the_volumes(self):
        self.assertEqual(common.MATRIX_EBS_SUITES, (SUITE, COMMISSION))
        self.assertEqual(common.MATRIX_SUITES[SUITE], tuple((FILE_SET, scenario) for scenario in CELLS))
        # the same cells on a small fixture: every step of such a run in minutes
        self.assertEqual(common.MATRIX_SUITES[COMMISSION], tuple((FIXTURE, scenario) for scenario in CELLS))
        self.assertEqual((common.SUITES[SUITE], common.SUITES[COMMISSION]), ((FILE_SET,), (FIXTURE,)))
        self.assertEqual((common.matrix_contract(SUITE)["purpose"], common.matrix_contract(COMMISSION)["purpose"]),
                         ("performance", "commissioning"))
        for suite in (SUITE, COMMISSION):
            # a file set is generated once, so every cell of it is on the volumes
            self.assertEqual({common.matrix_storage(scenario) for _, scenario in common.MATRIX_SUITES[suite]}, {"ebs"})
            self.assertFalse(common.SUITE_PROFILES[suite]["active"])

    def test_the_storage_and_its_cells_are_the_runners(self):
        self.assertEqual(dict(common.MATRIX_STORAGE), matrix.STORAGE)
        for scenario in matrix.SCENARIOS:
            self.assertEqual(common.matrix_storage(scenario), matrix.storage_of(scenario), scenario)
        manifest = matrix.run.load_manifest(ROOT / "benchmarks/matrix-cases.json")
        for suite in (SUITE, COMMISSION):
            cells = common.MATRIX_SUITES[suite]
            selected = matrix.selection(manifest, [case + ":" + scenario for case, scenario in cells])
            self.assertEqual([(case["id"], scenario) for case, scenario in selected], list(cells))

    def test_the_file_sets_are_those_of_the_network_filesystem_and_of_commissioning_under_names_of_their_own(self):
        manifest = json.loads((ROOT / "benchmarks/matrix-cases.json").read_text())
        cases = {case["id"]: case for case in manifest["cases"]}
        shape = ("directory_widths", "files_per_leaf", "file_size_bytes")
        # a volume answers a set number of requests in a second: at one request a file, 716,800
        # files are four minutes of reading at 3,000 a second, where the two million of the arrays
        # would be eleven
        self.assertEqual([cases[FILE_SET][key] for key in shape], [cases["tiny-1k-700x1024"][key] for key in shape])
        self.assertEqual(matrix.operations.expected_counts(cases[FILE_SET])["files"], 716_800)
        self.assertEqual([cases[FIXTURE][key] for key in shape], [cases["commission-10k"][key] for key in shape])
        # a file set has one home: the sets of the arrays and of memory keep theirs
        self.assertEqual(len({case["id"] for case in manifest["cases"]}), len(manifest["cases"]))

    def test_a_volume_holds_its_file_set_with_the_copy_and_what_rlink_makes_of_it(self):
        manifest = matrix.run.load_manifest(ROOT / "benchmarks/matrix-cases.json")
        for case in (item for item in manifest["cases"] if item["id"] in (FILE_SET, FIXTURE)):
            needed = capacity.requirements(case, 4096, **capacity.policy())
            with self.subTest(case=case["id"]):
                # the filesystem is made with nothing said of its geometry: an inode to every 16 KiB
                self.assertGreaterEqual(other_storage.EBS_BYTES // 16384, 2 * needed["required_inodes"])
                self.assertGreaterEqual(other_storage.EBS_BYTES, 4 * needed["required_bytes"])

    def test_the_suites_are_appended_and_everything_before_them_is_what_it_was(self):
        self.assertEqual(common.DURABLE_SUITES[53:], (SUITE, COMMISSION))
        self.assertEqual((len(common.DURABLE_SUITES), len(common.MATRIX_SUITES)), (55, 50))
        earlier = {version: contract for version, contract in common._RECORDED_DURABLE_CONTRACTS.items()
                   if not version.startswith((SUITE + "-plan-", COMMISSION + "-plan-"))}
        self.assertEqual((len(earlier), len(common._RECORDED_DURABLE_CONTRACTS)), (56, 58))
        self.assertEqual(digest(earlier), "5a98dc59e97dd15f1d157a0a446af61293835b23548cff7ed1651029241a0b61")
        suites = {suite: [common.MATRIX_SUITES[suite], common.durable_plan_for_suite(suite),
                          common.matrix_contract(suite)]
                  for suite in common.MATRIX_SUITES if suite not in (SUITE, COMMISSION)}
        self.assertEqual(digest([list(common.DURABLE_SUITES[:53]), suites]),
                         "742fd2c07bfa577d7151aaaab38f225992fa3cd05c1578fcc65bf39873448786")

    def test_the_suite_has_eight_hours_and_its_commissioning_the_ordinary_allocation(self):
        skipped = ("suite", "plan")
        for suite, like in ((SUITE, "matrix-weekly-3"), (COMMISSION, "matrix-commission-trace")):
            with self.subTest(suite=suite):
                contract, other = (common.durable_plan_contract(common.durable_plan_for_suite(name))
                                   for name in (suite, like))
                self.assertEqual({key: contract[key] for key in contract if key not in skipped},
                                 {key: other[key] for key in other if key not in skipped})
                self.assertEqual(contract["plan"], dict(other["plan"], version=suite + "-plan-v1"))
                # the tools are timed and traced, so they are sent; cp and rsync are the image's
                self.assertEqual(contract["binary_names"], ("rcp", "rcpd", "filegen", *TOOLS))
        long = common.durable_plan_contract(common.durable_plan_for_suite(SUITE))
        self.assertEqual((long["max_runtime"], long["reservation_microusd"]), (28800, 50_000_000))
        small = common.durable_plan_contract(common.durable_plan_for_suite(COMMISSION))
        self.assertEqual((small["max_runtime"], small.get("reservation_microusd")), (10800, None))
        versions = [common.durable_plan_for_suite(suite)["version"] for suite in common.DURABLE_SUITES]
        self.assertEqual(len(set(versions)), len(versions))

    def test_the_suites_give_cp_and_rsync_ten_times_rcp_and_record_traces(self):
        for suite in (SUITE, COMMISSION):
            with self.subTest(suite=suite):
                contract = common.matrix_contract(suite)
                self.assertEqual((contract["reference_limit"], dict(contract["trace"])), (10, RECORDED))
                self.assertEqual({key: value for key, value in contract.items() if key not in ("reference_limit", "trace")},
                                 dict(common.matrix_contract("matrix-all-local"), cells=common.MATRIX_SUITES[suite],
                                      purpose=contract["purpose"]))

    def test_no_schedule_asks_for_them_and_the_workflow_offers_them(self):
        # measured once, for reference: the weekly suite is what it was
        self.assertNotIn(workflow.SCHEDULED_SUITE, (SUITE, COMMISSION))
        self.assertNotIn(common.MATRIX_WEEKLY, (SUITE, COMMISSION))
        self.assertNotIn("ebs", {common.matrix_storage(scenario)
                                 for _, scenario in common.MATRIX_SUITES[common.MATRIX_WEEKLY]})
        text = (ROOT / ".github/workflows/aws-benchmark-production.yml").read_text()
        for suite in (SUITE, COMMISSION):
            self.assertIn(f"          - {suite}\n", text)


class EbsAdmissionTests(unittest.TestCase):
    def test_by_hand_the_suite_has_its_eight_hours_and_its_commissioning_the_ordinary_time(self):
        named = by_hand(manual_suites=(COMMISSION, SUITE), manual_runtime_seconds=28_800)
        result = approve(named, SUITE)
        self.assertEqual((result["runtime_seconds"], result["capacity_seconds"], result["reserve_microusd"]),
                         (28_800, 7_200, 50_000_000))
        small = approve(named, COMMISSION)
        self.assertEqual((small["runtime_seconds"], small["reserve_microusd"]), (10_800, 20_000_000))
        # eight hours by hand are not the twelve of the longest suites
        with self.assertRaisesRegex(ValueError, "does not fit its explicit qualification budget"):
            by_hand(manual_suites=(SUITE,), manual_runtime_seconds=43_200)
        with self.assertRaisesRegex(ValueError, "extended manual qualification is not explicitly approved"):
            by_hand(manual_suites=(SUITE,), manual_runtime_seconds=0)

    def test_a_policy_names_both_before_the_long_run_has_its_window(self):
        # the commissioning run takes the ordinary time, so it is admitted as soon as it is named; the
        # eight hours wait for a window that someone opens for them, and are refused once it has passed
        for closed in ("", ADMITTED.isoformat()):
            with self.subTest(window=closed):
                named = by_hand(manual_suites=(COMMISSION, SUITE), manual_runtime_seconds=28_800,
                                extended_manual_not_after=closed)
                self.assertEqual(approve(named, COMMISSION)["runtime_seconds"], 10_800)
                with self.assertRaisesRegex(ValueError, "extended manual admission window is closed"):
                    approve(named, SUITE)

    def test_the_policy_that_schedules_the_weekly_suite_can_name_them(self):
        window = (ADMITTED + timedelta(minutes=45)).isoformat()
        named = weekly(scheduled_suite=common.MATRIX_WEEKLY, manual_suites=(COMMISSION, SUITE),
                       manual_runtime_seconds=28_800, extended_manual_not_after=window)
        self.assertEqual(approve(named, common.MATRIX_WEEKLY, event_name="schedule")["runtime_seconds"], 28_800)
        self.assertEqual(approve(named, SUITE)["reserve_microusd"], 50_000_000)
        self.assertEqual(approve(named, COMMISSION)["reserve_microusd"], 20_000_000)
        # and no schedule asks for them
        for suite in (SUITE, COMMISSION):
            with self.subTest(suite=suite), self.assertRaisesRegex(ValueError, "scheduled file set is not approved"):
                approve(named, suite, event_name="schedule")
        # by hand they stand beside the weekly suite, which has the same eight hours
        both = by_hand(manual_suites=(COMMISSION, SUITE, common.MATRIX_WEEKLY), manual_runtime_seconds=28_800)
        self.assertEqual({approve(both, suite)["runtime_seconds"] for suite in (SUITE, common.MATRIX_WEEKLY)}, {28_800})

    def test_a_policy_that_does_not_name_the_suites_admits_neither(self):
        for suite in (SUITE, COMMISSION):
            with self.subTest(suite=suite), self.assertRaisesRegex(ValueError, "manual file set is not explicitly"):
                approve(by_hand(), suite)


SERIALS = dict(source="vol0aaaaaaaaaaaaaaa1", destination="vol0bbbbbbbbbbbbbbb2")


def inventory():
    """The block devices of a worker whose arrays are made: its root volume, their four disks and the two volumes."""
    array = lambda index: [dict(path=f"/dev/md{126 + index // 3}", type="raid0", size=1_800_000_000_000, model=None,
                                mountpoints=["/mnt/rcp-benchmark/source"], fstype="ext4", ro=False, serial=None,
                                **{"maj:min": f"9:{126 + index // 3}"})]
    return dict(blockdevices=[
        dict(path="/dev/nvme0n1", type="disk", size=16 * GIB, model=large_storage.EBS_MODEL, mountpoints=[None],
             fstype=None, ro=False, serial="vol0cccccccccccccccc", **{"maj:min": "259:0"},
             children=[dict(path="/dev/nvme0n1p1", type="part", size=15 * GIB, model=None, mountpoints=["/"],
                            fstype="ext4", ro=False, serial=None, **{"maj:min": "259:5"})]),
        *(dict(path=f"/dev/nvme{index}n1", type="disk", size=900_000_000_000, model=large_storage.MODEL,
               mountpoints=[None], fstype="linux_raid_member", ro=False, serial=f"disk{index}",
               children=array(index), **{"maj:min": f"259:{index}"}) for index in range(1, 5)),
        # the device names do not say which volume is which: the one with the lower serial holds the source
        dict(path="/dev/nvme5n1", type="disk", size=64 * GIB, model=large_storage.EBS_MODEL, mountpoints=[None],
             fstype=None, ro=False, serial=SERIALS["destination"], **{"maj:min": "259:7"}),
        dict(path="/dev/nvme6n1", type="disk", size=64 * GIB, model=large_storage.EBS_MODEL, mountpoints=[None],
             fstype=None, ro=False, serial=SERIALS["source"], **{"maj:min": "259:6"})])


class EbsVolumeTests(unittest.TestCase):
    """No block device and no command: a synthetic inventory and sysfs, and an executor that records."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.data = self.root / "data"
        self.data.mkdir()
        self.budget = object()
        self.tree = inventory()
        self.calls = []
        self.signature_fd, self.filesystem, self.fail_command = None, "ext4", None
        self.write("proc/self/mountinfo", "1 0 259:5 / / rw - ext4 /dev/nvme0n1p1 rw\n")
        for number, side in (("259:6", "source"), ("259:7", "destination")):
            prefix = "sys/dev/block/" + number
            self.write(prefix + "/device/model", large_storage.EBS_MODEL + "              \n")
            self.write(prefix + "/device/serial", SERIALS[side] + "\n")
            self.write(prefix + "/size", str(64 * GIB // 512))
            self.write(prefix + "/ro", "0")
            (self.root / prefix / "holders").mkdir()
        stack = self.enterContext(ExitStack())

        def mapped(value):
            text = str(value)
            return self.root / text.lstrip("/") if text.startswith(("/sys/", "/proc/", "/dev/")) else Path(value)

        stack.enter_context(mock.patch.object(large_storage, "Path", side_effect=mapped))
        stack.enter_context(mock.patch.object(large_storage, "open_block", side_effect=self.open_block))
        self.chown = stack.enter_context(mock.patch.object(other_storage.os, "chown"))
        self.mounted = {self.data / "ebs-source": os.makedev(259, 6), self.data / "ebs-destination": os.makedev(259, 7)}
        original = Path.stat

        def mounted_stat(path, *args, **kwargs):
            # a root that was not made is not there, as `exists` asks through here before Python
            # 3.14: one that was made shows the device of its volume and is otherwise what it is
            found = original(path, *args, **kwargs)
            if path not in self.mounted:
                return found
            return os.stat_result((found.st_mode, found.st_ino, self.mounted[path], *found[3:]))

        stack.enter_context(mock.patch.object(Path, "stat", mounted_stat))

    def write(self, name, text):
        target = self.root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)

    def open_block(self, path, stack):
        index = int(Path(path).name[4:-2])
        number = next(disk["maj:min"] for disk in self.tree["blockdevices"] if disk["path"] == str(path))
        return 10 + index, number

    def execute(self, argv, budget, **kwargs):
        self.assertIs(budget, self.budget)
        self.calls.append((list(argv), kwargs))
        if self.fail_command and self.fail_command(argv):
            raise TimeoutError("injected command failure")
        if argv[0] == "lsblk":
            return SimpleNamespace(stdout=json.dumps(self.tree))
        if argv[0] == "wipefs":
            fd = int(argv[-1].rsplit("/", 1)[1])
            self.assertEqual(kwargs["pass_fds"], (fd,))
            return SimpleNamespace(stdout=json.dumps(dict(
                signatures=[dict(type="ext4", offset="0x438")] if fd == self.signature_fd else [])))
        if argv[0] == "blkid":
            return SimpleNamespace(stdout=self.filesystem + "\n")
        return SimpleNamespace(stdout="")

    def prepare(self):
        return other_storage.prepare_ebs(self.data, self.budget, 1234, 1235, self.execute)

    def commands(self):
        return [argv[0] for argv, _ in self.calls]

    def test_both_volumes_are_checked_before_either_is_formatted_and_mounted_for_the_account(self):
        result = self.prepare()
        self.assertEqual(self.commands(), ["lsblk", "wipefs", "wipefs", "mkfs.ext4", "blkid", "mount",
                                           "mkfs.ext4", "blkid", "mount"])
        self.assertIn("--tree", self.calls[0][0])
        # the volume with the lower serial holds the source, whatever its device is called
        formatted = [(argv, kwargs["pass_fds"]) for argv, kwargs in self.calls if argv[0] == "mkfs.ext4"]
        self.assertEqual([fds for _, fds in formatted], [(16,), (15,)])
        for argv, fds in formatted:
            # the filesystem a user of such a volume has: nothing is said of its geometry. Its
            # tables are written before the run, not in the background of the first copies
            self.assertEqual(argv, ["mkfs.ext4", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0",
                                    f"/proc/self/fd/{fds[0]}"])
        mounts = [(argv, kwargs["pass_fds"]) for argv, kwargs in self.calls if argv[0] == "mount"]
        self.assertEqual([(argv[-1], fds) for argv, fds in mounts],
                         [(str(self.data / "ebs-source"), (16,)), (str(self.data / "ebs-destination"), (15,))])
        for argv, fds in mounts:
            # as the arrays are mounted, through the descriptor that was checked
            self.assertEqual(argv[:-1], ["mount", "--no-canonicalize", "--internal-only", "-t", "ext4", "-o",
                                         "nodev,nosuid,noatime", f"/proc/self/fd/{fds[0]}"])
        self.assertEqual(self.chown.call_args_list, [mock.call(self.data / "ebs-source", 1234, 1235),
                                                     mock.call(self.data / "ebs-destination", 1234, 1235)])
        self.assertEqual(result, dict(
            layout="ebs-gp3-pair-ext4-v1", volume_bytes=64 * GIB, volumes=SERIALS,
            mounts=dict(source=str(self.data / "ebs-source"), destination=str(self.data / "ebs-destination"))))

    def test_the_name_of_the_storage_says_what_the_launch_template_makes_of_a_volume(self):
        self.assertEqual(other_storage.STORAGE_IDS["ebs"], EBS_IDS)
        self.assertEqual((other_storage.EBS_BYTES, other_storage.EBS_IOPS, other_storage.EBS_THROUGHPUT_MIBPS),
                         (64 * GIB, 3000, 125))
        self.assertEqual(set(other_storage.STORAGE_IDS), set(matrix.STORAGES))
        self.assertEqual(other_storage.MOUNTS["ebs"], dict(source="ebs-source", destination="ebs-destination"))

    def test_the_root_volume_and_the_disks_of_the_arrays_are_left_alone(self):
        self.prepare()
        touched = {fd for _, kwargs in self.calls for fd in kwargs.get("pass_fds", ())}
        self.assertEqual(touched, {15, 16})
        self.assertEqual([volume["path"] for volume in other_storage.select_volumes(self.tree)],
                         ["/dev/nvme6n1", "/dev/nvme5n1"])

    def test_the_arrays_take_their_four_disks_on_a_worker_that_has_the_volumes(self):
        # every worker has the volumes, whatever its suite. As a worker is before anything is
        # prepared: four blank disks beside the root, and the two blank volumes
        tree = inventory()
        for disk in tree["blockdevices"]:
            if disk["model"] == large_storage.MODEL:
                disk.update(fstype=None)
                del disk["children"]
        self.assertEqual([disk["path"] for disk in large_storage.select(tree)],
                         [f"/dev/nvme{index}n1" for index in range(1, 5)])
        self.assertEqual([volume["path"] for volume in other_storage.select_volumes(tree)],
                         ["/dev/nvme6n1", "/dev/nvme5n1"])

    def test_anything_but_two_unused_volumes_of_that_size_is_refused_before_any_change(self):
        changes = (dict(mountpoints=["/data"]), dict(mountpoints=None), dict(fstype="ext4"), dict(ro=True),
                   dict(type="part"), dict(size=8 * GIB), dict(size=64 * GIB + 512), dict(size=True), dict(serial=""),
                   dict(serial=None), dict(path="/dev/sdf"), dict(path="/dev/nvme5n2"), {"maj:min": "x"},
                   # a volume with partitions is in use, as the root is: one volume is left
                   dict(children=[dict(path="/dev/nvme5n1p1", type="part")]),
                   # and one that is not such a volume is not counted
                   dict(model="Other"))
        for change in changes:
            self.tree = inventory()
            self.tree["blockdevices"][5].update(change)
            self.calls.clear()
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.prepare()
            self.assertEqual(self.commands(), ["lsblk"])
            self.assertFalse((self.data / "ebs-source").exists())
        for field in ("path", "serial", "maj:min"):
            self.tree = inventory()
            self.tree["blockdevices"][5][field] = self.tree["blockdevices"][6][field]
            with self.subTest(duplicate=field), self.assertRaisesRegex(ValueError, "duplicate volume identity"):
                self.prepare()
        for count, devices in ((1, inventory()["blockdevices"][:6]),
                               (3, inventory()["blockdevices"] + [dict(inventory()["blockdevices"][6], serial="vol0d",
                                                                        path="/dev/nvme7n1", **{"maj:min": "259:8"})])):
            self.tree = dict(blockdevices=devices)
            with self.subTest(count=count), self.assertRaisesRegex(ValueError, "expected exactly two unused volumes"):
                self.prepare()
        for broken in (None, {}, dict(blockdevices=None), dict(blockdevices=[None])):
            with self.subTest(broken=broken), self.assertRaises(ValueError):
                other_storage.select_volumes(broken)

    def test_a_volume_that_is_in_use_or_is_not_the_one_listed_is_refused_before_any_format(self):
        for defect in ("mount", "holder", "partition", "serial", "model", "size", "read-only", "signature"):
            target, old = None, None
            if defect == "mount":
                target = self.root / "proc/self/mountinfo"
                old = target.read_text()
                target.write_text(old + "2 1 259:7 / /data rw - ext4 /dev/nvme5n1 rw\n")
            elif defect in ("holder", "partition"):
                target = self.root / ("sys/dev/block/259:7/holders/md0" if defect == "holder" else
                                      "sys/dev/block/259:7/partition")
                target.touch()
            elif defect == "signature":
                self.signature_fd = 15
            else:
                name = {"serial": "device/serial", "model": "device/model", "size": "size", "read-only": "ro"}[defect]
                target = self.root / "sys/dev/block/259:7" / name
                old = target.read_text()
                target.write_text({"serial": "vol0changed", "model": large_storage.MODEL, "size": "1",
                                   "read-only": "1"}[defect])
            try:
                with self.subTest(defect=defect), self.assertRaises(ValueError):
                    self.prepare()
                # the second volume is the one at fault: the first was not formatted either
                self.assertNotIn("mkfs.ext4", self.commands())
                self.assertFalse((self.data / "ebs-source").exists())
            finally:
                if target is not None:
                    target.write_text(old) if old is not None else target.unlink()
                self.signature_fd = None
                self.calls.clear()

    def test_a_device_that_is_not_the_one_that_was_listed_is_refused(self):
        with mock.patch.object(large_storage, "open_block", side_effect=lambda path, stack: (15, "259:9")), \
                self.assertRaisesRegex(ValueError, "opened disk identity changed"):
            self.prepare()
        self.assertEqual(self.commands(), ["lsblk"])

    def test_existing_roots_are_refused_before_any_command(self):
        for name in ("ebs-source", "ebs-destination"):
            target = self.data / name
            target.symlink_to("/nonexistent")
            try:
                with self.subTest(name=name), self.assertRaisesRegex(ValueError, "volume root already exists"):
                    self.prepare()
                self.assertEqual(self.calls, [])
            finally:
                target.unlink()

    def test_a_volume_that_is_not_the_filesystem_it_was_formatted_as_is_not_mounted(self):
        self.filesystem = "xfs"
        with self.assertRaisesRegex(ValueError, "formatted filesystem"):
            self.prepare()
        self.assertEqual(self.commands().count("mkfs.ext4"), 1)
        self.assertNotIn("mount", self.commands())
        self.chown.assert_not_called()

    def test_a_mount_that_is_not_the_held_volume_is_refused(self):
        self.mounted[self.data / "ebs-source"] = os.makedev(259, 7)
        with self.assertRaisesRegex(ValueError, "mounted filesystem differs from held device"):
            self.prepare()
        self.chown.assert_not_called()

    def test_a_format_that_does_not_finish_ends_the_preparation(self):
        self.fail_command = lambda argv: argv[0] == "mkfs.ext4"
        with self.assertRaises(TimeoutError):
            self.prepare()
        self.assertNotIn("mount", self.commands())


PREPARED = dict(layout="ebs-gp3-pair-ext4-v1", volume_bytes=64 * GIB, volumes=SERIALS,
                mounts=dict(source="/mnt/rcp-benchmark/ebs-source", destination="/mnt/rcp-benchmark/ebs-destination"))


class EbsWorkerTests(unittest.TestCase):
    """The supervisor makes roots of the volumes, and the runner is told where they are or why there are none."""

    def arguments(self, suite, other, **options):
        argv = worker.command(dict(suite=suite, baseline="a" * 40), 9000, other, **options)
        return matrix._arguments(argv[argv.index("benchmarks.matrix") + 1:]), argv

    def test_the_runner_is_given_the_roots_on_the_volumes_and_what_the_suite_says(self):
        for suite in (SUITE, COMMISSION):
            with self.subTest(suite=suite):
                args, argv = self.arguments(suite, dict(ebs=PREPARED), traces=True)
                self.assertEqual(args.cells, [case + ":" + scenario for case, scenario in common.MATRIX_SUITES[suite]])
                self.assertEqual((args.ebs_source_root, args.ebs_destination_root),
                                 (worker.DATA / "ebs-source", worker.DATA / "ebs-destination"))
                self.assertEqual(dict(source=args.ebs_source_storage_id, destination=args.ebs_destination_storage_id),
                                 EBS_IDS)
                self.assertIsNone(args.ebs_unavailable)
                # the arrays are the roots of the run as they always were: its scratch and its results
                self.assertEqual((args.source_root, args.source_storage_id),
                                 (worker.DATA / "source", "c5d-raid0-ext4-source-v1"))
                # cp and rsync are the image's, with the suite's limit, and the traced runs have their place
                self.assertEqual((args.cp, args.rsync, args.reference_limit),
                                 (Path("/usr/bin/cp"), Path("/usr/bin/rsync"), 10))
                self.assertEqual((args.trace_root, args.trace_budget), (worker.DATA / "traces", RECORDED["budget"]))
                self.assertEqual((args.timeout, args.repetitions, args.cache), (3600, 3, "linux-drop-caches"))
                # no cell there opens a socket, and none is on other storage
                self.assertEqual(properties(argv)["RestrictAddressFamilies"], "AF_UNIX")
                self.assertEqual([word for word in argv if word.startswith(("--nfs-", "--memory-", "--ssh"))], [])
                # the unit may write where the volumes are mounted: below the data directory
                self.assertEqual(properties(argv)["ReadWritePaths"], str(worker.DATA))

    def test_volumes_that_could_not_be_prepared_are_named_with_the_reason(self):
        failed = dict(ebs=dict(error=dict(type="ValidationError",
                                          message="expected exactly two unused volumes beside the root volume")))
        args, _ = self.arguments(SUITE, failed)
        self.assertEqual(args.ebs_unavailable, "the worker could not prepare this storage: expected exactly two unused "
                                               "volumes beside the root volume")
        self.assertEqual((args.ebs_source_root, args.ebs_destination_root), (None, None))
        # the cells keep their names for the storage, and with them their identity
        self.assertEqual(dict(source=args.ebs_source_storage_id, destination=args.ebs_destination_storage_id), EBS_IDS)
        self.assertEqual(sorted(matrix.storages([(dict(id=case), scenario) for case, scenario
                                                 in common.MATRIX_SUITES[SUITE]], args)), ["ebs"])
        self.assertEqual(self.arguments(SUITE, {})[0].ebs_unavailable, "the worker did not prepare this storage")

    def test_a_suite_that_measures_nowhere_else_is_started_as_before(self):
        for suite in ("matrix-weekly-3", "matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools",
                      "matrix-reference-1"):
            argv = worker.command(dict(suite=suite, baseline="a" * 40), 9000, dict(ebs=PREPARED))
            self.assertEqual([word for word in argv if "ebs" in word], [], suite)

    def test_the_worker_prepares_the_volumes_only_for_a_suite_that_measures_there(self):
        budget = object()
        for suite, kinds in ((SUITE, ["ebs"]), (COMMISSION, ["ebs"]), ("matrix-weekly-3", ["nfs"]),
                             ("matrix-all-memory+tools", ["memory"]), ("matrix-all-local+tools+remote+tools", [])):
            with self.subTest(suite=suite), \
                    mock.patch.object(other_storage, "prepare_nfs", return_value=dict(layout="a")), \
                    mock.patch.object(other_storage, "prepare_memory", return_value=dict(layout="b")), \
                    mock.patch.object(other_storage, "prepare_ebs", return_value=dict(layout="c")) as ebs:
                prepared = worker.prepare_other_storage(common.MATRIX_SUITES[suite], budget, 123, 456)
                self.assertEqual(list(prepared), kinds)
                self.assertEqual(ebs.call_count, "ebs" in kinds)
                if "ebs" in kinds:
                    ebs.assert_called_once_with(worker.DATA, budget, 123, 456, worker.execute)

    def test_volumes_that_cannot_be_prepared_cost_their_cells_and_not_the_run(self):
        error = common.ValidationError("expected exactly two unused volumes beside the root volume")
        with mock.patch.object(other_storage, "prepare_ebs", side_effect=error):
            prepared = worker.prepare_other_storage(common.MATRIX_SUITES[SUITE], object(), 1, 2)
        self.assertEqual(prepared, dict(ebs=dict(error=dict(
            type="ValidationError", message="expected exactly two unused volumes beside the root volume"))))
        # the end of the allocation is not a failure of the storage, and ends the run as it always does
        with mock.patch.object(other_storage, "prepare_ebs", side_effect=worker.DeadlineExpired()), \
                self.assertRaises(worker.DeadlineExpired):
            worker.prepare_other_storage(common.MATRIX_SUITES[SUITE], object(), 1, 2)

    def worker_run(self, suite, **patches):
        """Run the worker for a suite with these stand-ins for the storage preparation; return what it reported."""
        with durable_fixture() as (root, cloud, measure, _, _, prepare):
            lease = json.loads(cloud.objects[common.WINDOW_KEY])
            lease.update(suite=suite, plan=common.durable_plan_for_suite(suite))
            request = worker_request(lease)
            request["sha256"] = dict.fromkeys(common.suite_binaries(suite), common.digest(b"binary"))
            cloud.objects[common.WINDOW_KEY] = json.dumps(lease).encode()
            cloud.objects[common.REQUEST_KEY] = json.dumps(request).encode()
            cloud.objects.update({"input/" + key: b"binary" for key in common.suite_binaries(suite)})
            (root / "benchmarks/matrix-cases.json").write_bytes((ROOT / "benchmarks/matrix-cases.json").read_bytes())
            with mock.patch.multiple(other_storage, **patches):
                worker.run(cloud.api["s3"], "bucket", direct=True)
            metadata, _ = report(cloud)
            return metadata, measure, prepare

    def test_a_run_on_the_volumes_keeps_no_file_set_on_the_arrays_and_reports_the_volumes(self):
        ebs = mock.Mock(return_value=dict(PREPARED))
        traces = mock.Mock(return_value=dict(layout="tmpfs-traces-v1"))
        metadata, measure, prepare = self.worker_run(COMMISSION, prepare_ebs=ebs, prepare_traces=traces)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        # the runner keeps its scratch directories and its results beside the arrays, which hold no
        # file set of this run: the volumes do, and they are not the arrays' to fit
        self.assertEqual(prepare.call_args.args[1], ())
        self.assertEqual(metadata["other_storage"], dict(ebs=PREPARED))
        self.assertEqual(ebs.call_count, 1)
        argv = measure.call_args.args[0]
        args = matrix._arguments(argv[argv.index("benchmarks.matrix") + 1:])
        self.assertEqual((args.ebs_source_root, args.ebs_destination_root),
                         (args.source_root.parent / "ebs-source", args.source_root.parent / "ebs-destination"))
        self.assertEqual(args.trace_root, args.source_root.parent / "traces")

    def test_a_run_whose_volumes_are_missing_still_measures_and_says_why_its_cells_failed(self):
        ebs = mock.Mock(side_effect=common.ValidationError("expected exactly two unused volumes beside the root volume"))
        metadata, measure, _ = self.worker_run(COMMISSION, prepare_ebs=ebs,
                                               prepare_traces=mock.Mock(return_value=dict(layout="tmpfs-traces-v1")))
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(metadata["other_storage"], dict(ebs=dict(error=dict(
            type="ValidationError", message="expected exactly two unused volumes beside the root volume"))))
        argv = measure.call_args.args[0]
        self.assertEqual(argv[argv.index("--ebs-unavailable") + 1],
                         "the worker could not prepare this storage: expected exactly two unused volumes beside the "
                         "root volume")

    def test_a_run_of_the_arrays_keeps_its_file_sets_there_and_prepares_no_volume(self):
        ebs = mock.Mock()
        metadata, _, prepare = self.worker_run("matrix-commission-local+tools", prepare_ebs=ebs)
        self.assertTrue(metadata["status"]["success"], metadata["status"])
        self.assertEqual(ebs.call_count, 0)
        self.assertEqual([case["id"] for case in prepare.call_args.args[1]], ["commission-64m", "commission-10k"])
        # and a suite whose file set is shown through the mounts keeps it on the arrays as before
        metadata, _, prepare = self.worker_run("matrix-commission-nfs+tools", prepare_ebs=ebs,
                                               prepare_nfs=mock.Mock(return_value=dict(layout="nfs-loopback-v1")))
        self.assertEqual(prepare.call_args.args[1]["id"], "commission-10k")


MISSING = "the worker could not prepare this storage: expected exactly two unused volumes beside the root volume"


class EbsRecordTests(unittest.TestCase):
    """The collector and the public record take the cells on the volumes as they take the others."""

    collect = test_matrix_results.MatrixCollectionTests.collect

    def test_a_suite_on_the_volumes_has_a_record_version_of_its_own(self):
        for suite, cells in common.MATRIX_SUITES.items():
            with self.subTest(suite=suite):
                self.assertEqual(projection.matrix_schema(scenario for _, scenario in cells) == V8,
                                 suite in (SUITE, COMMISSION))
        self.assertEqual((projection.EBS_SCHEMA, projection.MATRIX_SCHEMAS[-1]), (V8, V8))
        # the versions before it are frozen
        frozen = {name: contract for name, contract in projection.PUBLIC_CONTRACTS.items() if name != V8}
        self.assertEqual(len(frozen), 7)
        self.assertEqual(digest(frozen), "6460a3657f8f4199aea3742909883d0cb10bbe065c7df59441f11c4d111c2b82")

    def test_the_published_variants_are_the_ones_the_runner_runs(self):
        contract, earlier = (projection.PUBLIC_CONTRACTS[version] for version in (V8, V7))
        self.assertEqual(contract["tool_variants"],
                         {scenario: cell["variant"]["id"] for scenario, cell in (*matrix.TOOLS.items(),
                                                                                 *matrix.REFERENCES.items())})
        self.assertEqual(contract["reference_cells"], tuple(matrix.REFERENCES))
        # it is the version before it with these cells: what a record promises of a copy is the same
        self.assertEqual({key: value for key, value in contract.items() if key not in ("tool_variants", "reference_cells")},
                         {key: value for key, value in earlier.items() if key not in ("tool_variants", "reference_cells")})
        for key in ("tool_variants", "reference_cells"):
            self.assertEqual([cell for cell in contract[key] if not cell.startswith("ebs-")], list(earlier[key]))

    def test_a_run_publishes_each_cell_under_what_it_ran(self):
        result, report, public = self.collect(COMMISSION, matrix_record(COMMISSION))
        self.assertEqual((result["state"], result["retired"], report["benchmark_valid"]), ("success", True, True),
                         public["diagnostics"])
        self.assertEqual(public["schema"], V8)
        self.assertEqual([(cell["case_id"], cell["scenario"], cell["outcome"]) for cell in public["cells"]],
                         [(FIXTURE, scenario, "complete") for scenario in CELLS])
        self.assertEqual([(item["scenario"], item["variant_id"]) for item in public["measurements"]],
                         list(zip(CELLS, ("rcp-default", "rcmp-size", "rlink-default", "rrm-default", "cp-a",
                                          "rsync-a"))))
        # each cell is a line of its own
        self.assertEqual(len({item["series_id"] for item in public["measurements"]}), 6)
        self.assertEqual(public["note"], "Each measurement is the median of 3 copies or tool runs.")
        self.assertEqual(public["validation"], projection.PUBLIC_CONTRACTS[V7]["validation"])
        self.assertEqual(projection.outcome_label(projection.bind(public, "a" * 64)), "6 of 6 measurements completed")

    def test_a_line_of_the_volumes_is_no_line_of_other_storage(self):
        # the file set has the shape of the one on the network filesystem and a name of its own
        volumes = self.collect(COMMISSION, matrix_record(COMMISSION))[2]
        everywhere = "matrix-commission-reference"
        other = self.collect(everywhere, matrix_record(everywhere))[2]
        self.assertFalse({item["series_id"] for item in volumes["measurements"]}
                         & {item["series_id"] for item in other["measurements"]})

    def test_a_run_without_its_volumes_is_published_with_the_reason(self):
        # as the runner settles them: a cell that copies, with rcp or another tool, fails on its
        # storage, and a tool cell on the copy it follows
        follows = {"ebs-" + tool for tool in TOOLS}
        failed = {index: dict(status="failed", stage="copy" if scenario in follows else "storage", message=(
            "the ebs copy that this cell follows did not complete: " + MISSING if scenario in follows else MISSING))
            for index, scenario in enumerate(CELLS)}
        record = matrix_record(COMMISSION, failed, storages=dict(ebs=dict(unavailable=MISSING, storage_ids=EBS_IDS)))
        result, report, public = self.collect(COMMISSION, record)
        # nothing was measured, so the run does not count, and it is retired all the same
        self.assertEqual((result["retired"], report["benchmark_valid"], public["schema"]), (True, False, V8),
                         public["diagnostics"])
        self.assertEqual([(cell["outcome"], cell["stage"]) for cell in public["cells"]],
                         [("failed", "storage"), *[("failed", "copy")] * 3, *[("failed", "storage")] * 2])
        self.assertEqual([public["cells"][index]["message"] for index in (0, 4, 5)], [MISSING] * 3)
        self.assertEqual(public["measurements"], [])


class EbsDiagnosticsTests(unittest.TestCase):
    """The resource companion of a run with cells on the volumes."""

    def companion(self, suite=COMMISSION, other=None, **changes):
        return companion(suite, dict(ebs=PREPARED) if other is None else other, **changes)

    def test_a_run_on_the_volumes_has_a_document_version_of_its_own(self):
        record, extra = self.companion()
        self.assertEqual((extra["schema"], extra["reason"], extra["status"]), (D8, None, "complete"))
        self.assertEqual(diagnostics.EBS_SCHEMA, D8)
        self.assertEqual(len(extra["trials"]), 18)
        ran = {}
        for trial in extra["trials"]:
            ran.setdefault(trial["scenario"], set()).add(trial["variant_id"])
            reference = trial["scenario"] in ("ebs-cp", "ebs-rsync")
            # a copy by cp or rsync has no figures to give, and nothing on the volumes has daemons
            self.assertEqual((trial["status"], trial["metrics"] is None),
                             ("unavailable", True) if reference else ("complete", False), trial["scenario"])
            self.assertIsNone(trial["roles"])
        self.assertEqual(ran, {"ebs": {"rcp-default"}, "ebs-rcmp": {"rcmp-size"}, "ebs-rlink": {"rlink-default"},
                               "ebs-rrm": {"rrm-default"}, "ebs-cp": {"cp-a"}, "ebs-rsync": {"rsync-a"}})
        self.assertEqual(extra["reference_tools"], test_matrix_results.REFERENCE_VERSIONS)
        diagnostics.validate(extra, record)

    def test_it_says_what_the_volumes_were_and_nothing_else_of_them(self):
        record, extra = self.companion()
        self.assertEqual(extra["other_storage"], dict(ebs=dict(status="prepared", volume_bytes=64 * GIB)))
        text = json.dumps(extra)
        for serial in SERIALS.values():
            self.assertNotIn(serial, text)
        html = diagnostics.render(extra, record)
        self.assertIn("<h3 id='other-storage'>Other storage of this run</h3>", html)
        self.assertIn("<td>two EBS volumes, one for the source and one for the destination</td><td>64 GiB each</td>",
                      html)
        for report, status, said in (
                (dict(ebs=dict(error=dict(type="ValidationError", message="no volumes"))), "unavailable",
                 "<p>The EBS volumes could not be prepared for this run; its cells there failed.</p>"),
                ({}, "not_recorded", "<p>The EBS volumes were not recorded for this run.</p>"),
                (dict(ebs=dict(PREPARED, volume_bytes="64")), "not_recorded", None),
                (dict(ebs=dict(PREPARED, volume_bytes=-1)), "not_recorded", None)):
            with self.subTest(report=report):
                record, extra = self.companion(other=report)
                self.assertEqual(extra["other_storage"], dict(ebs=dict(status=status)))
                diagnostics.validate(extra, record)
                if said:
                    self.assertIn(said, diagnostics.render(extra, record))
        # a volume of a size that is no whole number of gibibytes is shown as it is
        record, extra = self.companion(other=dict(ebs=dict(PREPARED, volume_bytes=64 * GIB + 1)))
        self.assertIn(f"<td>{64 * GIB + 1:,} bytes each</td>", diagnostics.render(extra, record))

    def test_the_run_page_says_whose_device_counters_its_phases_show(self):
        # the runner's sampler reads the counters of two devices for a whole run: the volumes when
        # every cell is on them, the arrays otherwise
        opening = "<details><summary>Sampled run phases</summary><p>" + diagnostics.SYSTEM_SCOPE + " "
        record, extra = self.companion()
        self.assertIn(opening + "In this run the source and the destination of the device counters are the two EBS "
                      "volumes.</p>", diagnostics.render(extra, record))
        # a page that cannot tell that the runner had the volumes says the rule
        rule = ("The source and the destination of the device counters are the two EBS volumes when every cell of a "
                "run is on them and the volumes could be prepared, and the arrays otherwise.</p>")
        for report in (dict(ebs=dict(error=dict(type="ValidationError", message="no volumes"))), {}):
            with self.subTest(report=report):
                record, extra = self.companion(other=report)
                self.assertIn(opening + rule, diagnostics.render(extra, record))
        # a run without a cell on the volumes says nothing of them
        record, extra = companion("matrix-commission-trace", {})
        self.assertIn(opening.rstrip() + "</p>", diagnostics.render(extra, record))

    def test_the_page_and_the_runner_agree_on_the_devices_a_run_follows(self):
        # the page says the volumes for exactly the cells for which the runner follows them
        for scenarios, volumes in ((CELLS, True), (("local", *CELLS), False), (("nfs", "nfs-rrm"), False)):
            kinds = {matrix.storage_of(scenario) for scenario in scenarios}
            self.assertEqual(any(kinds == {kind} for kind in matrix.DEVICES), volumes, scenarios)
            self.assertEqual(diagnostics._on_volumes(dict(cells=[dict(scenario=scenario) for scenario in scenarios])),
                             volumes, scenarios)
        self.assertEqual(matrix.DEVICES, (diagnostics.EBS,))

    def test_it_reads_as_the_document_of_a_run_with_reference_cells_and_names_the_volumes(self):
        _, extra = self.companion()
        self.assertEqual(extra["process_scope"], diagnostics.EBS_PROCESS_SCOPE)
        self.assertIn("a copy between two roots in memory and a copy between two EBS volumes are each one rcp "
                      "process with its threads.", extra["process_scope"])
        self.assertTrue(extra["process_scope"].endswith(
            " A copy by cp or rsync has no figures: neither tool reports any about itself."))
        self.assertNotEqual(extra["process_scope"], diagnostics.REFERENCE_PROCESS_SCOPE)

    def test_the_time_of_its_traced_runs_is_a_kind_of_its_own(self):
        raw, total = sampled_matrix(COMMISSION, diagnostics.TELEMETRY_DESCRIPTORS[-1])
        # every copy is made cold, and so is every tool run
        self.assertEqual(total, 4 + 2 * 18 + 3)
        traced_phases(raw)
        record, _ = matrix_example(COMMISSION)
        extra = diagnostics.derive(record, b"archive", raw, dict(test_matrix_diagnostics.WORKER,
                                                                  other_storage=dict(ebs=PREPARED)))
        self.assertEqual((extra["schema"], extra["system"]["status"]), (D8, "complete"))
        self.assertEqual([phase["phase"] for phase in extra["system"]["phases"]].count("trace"), 6)
        diagnostics.validate(extra, record)
        self.assertNotIn("dial9", json.dumps(extra))

    def test_the_documents_before_it_are_what_they_were(self):
        for suite, schema in (("matrix-commission-reference", D6), ("matrix-commission-trace", D7),
                              ("matrix-commission-local+tools+remote+tools+nfs+tools+memory+tools", D5)):
            with self.subTest(suite=suite):
                self.assertEqual(companion(suite)[1]["schema"], schema)
                for cells in (diagnostics._tool_cells(schema), diagnostics._reference_cells(schema)):
                    self.assertFalse([cell for cell in cells if cell.startswith("ebs")])
        # what those documents are checked against, as it was merged
        self.assertEqual(digest([diagnostics.TOOL_CELLS, diagnostics.STORAGE_TOOL_CELLS, diagnostics.REFERENCE_CELLS,
                                 diagnostics.STORAGE_PROCESS_SCOPE, diagnostics.REFERENCE_PROCESS_SCOPE,
                                 {kind: diagnostics.STORAGE_FIGURES[kind] for kind in ("nfs", "memory")}]),
                         "b91d83122198f710ba6767b41f717620c61644922f95badbeaabcfaca4a2467b")
        shapes = {name: shape for name, shape in diagnostics.MATRIX_CASE_SHAPES.items() if name not in (FILE_SET, FIXTURE)}
        self.assertEqual((len(shapes), digest(shapes)),
                         (18, "850435e0f9329d99269e3b87bdaa6ddaab9ee53b0a4cc9e95354930a74417044"))

    def test_the_cells_it_may_hold_are_the_runners(self):
        self.assertEqual({cell: variant for cell, (_, variant) in diagnostics._tool_cells(D8).items()},
                         {scenario: cell["variant"]["id"] for scenario, cell in matrix.TOOLS.items()})
        self.assertEqual({cell: variant for cell, (_, variant) in diagnostics._reference_cells(D8).items()},
                         {scenario: cell["variant"]["id"] for scenario, cell in matrix.REFERENCES.items()})
        self.assertEqual([diagnostics._variant(D8, scenario) for scenario in ("ebs", "ebs-rrm", "ebs-cp", "nfs-rsync")],
                         ["rcp-default", "rrm-default", "cp-a", "rsync-a"])
        # and the document before it knows none of them: there a cell on the volumes would be a copy by rcp
        self.assertEqual(diagnostics._variant(D6, "ebs-cp"), "rcp-default")

    def test_a_document_that_is_not_this_version_s_is_refused(self):
        record, extra = self.companion()
        for change in (lambda value: value.update(schema=D6),
                       lambda value: value.update(process_scope=diagnostics.REFERENCE_PROCESS_SCOPE),
                       lambda value: value.pop("reference_tools"),
                       lambda value: value.pop("other_storage"),
                       lambda value: value["other_storage"].update(nfs=dict(status="not_recorded")),
                       lambda value: value["other_storage"]["ebs"].update(iops=3000),
                       lambda value: value["other_storage"]["ebs"].update(volume_bytes=1 << 51),
                       lambda value: value["other_storage"]["ebs"].update(volumes=dict(SERIALS)),
                       lambda value: value["trials"][-1].update(variant_id="rcp-default"),
                       lambda value: value["trials"][-1].update(
                           metrics=dict(value["trials"][0]["metrics"]), status="complete")):
            broken = json.loads(json.dumps(extra))
            change(broken)
            with self.subTest(change=broken != extra), self.assertRaises(common.ValidationError):
                diagnostics.validate(broken, record)

    def test_a_run_without_evidence_has_the_document_of_its_version(self):
        record, _ = matrix_example(COMMISSION)
        for extra in (diagnostics.unavailable(record), diagnostics.derive(record, b"archive", {}, {})):
            self.assertEqual((extra["schema"], extra["status"], extra["trials"]), (D8, "unavailable", []))
            self.assertEqual((extra["other_storage"], extra["reference_tools"]),
                             (dict(ebs=dict(status="not_recorded")), {}))
            diagnostics.validate(extra, record)

    def test_the_pages_describe_the_volumes_as_the_worker_makes_them(self):
        # the server packages do not ship the worker's module: their own table must say the same
        configured = diagnostics.CONFIGURED_STORAGE
        self.assertEqual((configured["ebs_bytes"], configured["ebs_iops"], configured["ebs_throughput_mibps"]),
                         (other_storage.EBS_BYTES, other_storage.EBS_IOPS, other_storage.EBS_THROUGHPUT_MIBPS))
        manifest = json.loads((ROOT / "benchmarks/matrix-cases.json").read_text())
        for case in manifest["cases"]:
            if case["id"] in (FILE_SET, FIXTURE):
                self.assertEqual(diagnostics.MATRIX_CASE_SHAPES[case["id"]],
                                 {key: case[key] for key in ("directory_widths", "files_per_leaf", "file_size_bytes")})


if __name__ == "__main__":
    unittest.main()
