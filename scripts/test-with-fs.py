#!/usr/bin/env python3
"""Exercise scripts/with-fs.sh lifecycle rules across all POSIX profiles without privileged mounts."""

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest


WRAPPER = Path(__file__).resolve().with_name("with-fs.sh")

# Only privileged or kernel-backed mount operations are simulated; the wrapper creates and removes
# real temporary fixtures and runs a real unprivileged child process.
FAKE_TOOL = r'''
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

state = Path(os.environ["FS_TEST_STATE"])
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with (state / "calls").open("a") as log:
    log.write(json.dumps([name, *args]) + "\n")

def fail(operation):
    if os.environ.get("FS_TEST_FAIL") == operation:
        print("failed " + operation, file=sys.stderr)
        sys.exit(42)

def record_mount(target, fstype, opts):
    (state / "mounted").write_text(target)
    mountinfo = state / "mountinfo"
    line = f"100 1 0:99 / {target} rw - {fstype} fake {opts}\n"
    mountinfo.write_text(line)

if name == "id":
    print(os.environ.get("FS_TEST_UID", "1000"))
elif name in ("mkfs.btrfs", "mkfs.xfs", "mkfs.ext4"):
    image = Path(args[-1])
    assert image.is_file(), f"{name} expected image file at {image}"
    (state / "fixture").write_text(str(image.parent))
    fail("mkfs")
elif name == "btrfs":
    assert args[:2] == ["subvolume", "create"], args
    Path(args[2]).mkdir(parents=True, exist_ok=True)
    fail("subvolume")
elif name == "fusermount3":
    assert args[0] == "-u", args
    fail("umount")
    target = args[-1]
    assert target == (state / "mounted").read_text(), (target, (state / "mounted").read_text())
    (state / "mounted").unlink()
    (state / "fuse_unmounted").write_text("1")
elif name == "sudo":
    assert args[0] == "-n", args
    args = args[1:]
    cmd = args[0]
    fail(cmd)
    if cmd == "mount":
        target = args[-1]
        (state / "fixture").write_text(str(Path(target).parent))
        fstype = args[args.index("-t") + 1] if "-t" in args else "unknown"
        opts = args[args.index("-o") + 1] if "-o" in args else "rw"
        if fstype == "overlay":
            # mimic kernel creating work/work during overlayfs mount
            for item in opts.split(","):
                if item.startswith("workdir="):
                    work = Path(item.split("=", 1)[1]) / "work"
                    work.mkdir(parents=True, exist_ok=True)
        if fstype == "nfs":
            mt = "nfs4" if "vers=4.2" in opts else "nfs"
        else:
            mt = fstype
        mt = os.environ.get("FS_TEST_MOUNTINFO_FS", mt)
        mopts = os.environ.get("FS_TEST_MOUNTINFO_OPTS", opts)
        record_mount(target, mt, mopts)
        fail("mounted")
    elif cmd == "chown":
        assert args[1] == "1000:1000", args
    elif cmd == "umount":
        target = args[-1]
        assert target == (state / "mounted").read_text(), (target, (state / "mounted").read_text())
        (state / "mounted").unlink()
        (state / "fuse_unmounted").write_text("1")
    elif cmd == "exportfs":
        if args[1] == "-u":
            fail("unexport")
            (state / "exported").unlink(missing_ok=True)
        else:
            fail("export")
            export_spec = args[-1]
            export_path = export_spec.split(":", 1)[1]
            (state / "fixture").write_text(str(Path(export_path).parent))
            (state / "exported").write_text(export_spec)
    elif cmd == "systemctl":
        fail("systemctl")
        if args[1:3] == ["start", "nfs-server"]:
            (state / "nfs_started").write_text("1")
    elif cmd == "modprobe":
        pass
    elif cmd == "test":
        # sudo -n test -e <path>
        assert args[1] == "-e", args
        sys.exit(0 if Path(args[2]).exists() else 1)
    elif cmd == "sh":
        # execute the tiny read/write helper command against test state files
        res = subprocess.run(["/bin/sh", *args[1:]])
        sys.exit(res.returncode)
    elif cmd == "rm":
        target = Path(args[-1])
        if target.exists():
            shutil.rmtree(target)
    elif cmd == "kill":
        # forward kill -0 / kill -TERM for RCP_TEST_FUSE_SUDO=1 testing
        res = subprocess.run(["/bin/kill", *args[1:]])
        sys.exit(res.returncode)
    elif Path(cmd).name == "rcp_test_fuse":
        # delegate RCP_TEST_FUSE_SUDO=1 daemon execution
        os.execv(cmd, [cmd, *args[1:]])
    else:
        raise AssertionError(args)
elif name == "stat":
    assert Path(args[-1]).is_dir(), args
    print(os.environ.get("FS_TEST_STAT_TYPE", "btrfs"))
elif name == "mountpoint":
    if os.environ.get("FS_TEST_FAIL") == "mountpoint_enotconn":
        print("Transport endpoint is not connected", file=sys.stderr)
        sys.exit(1)
    fail("mountpoint")
    sys.exit(0 if (state / "mounted").exists() else 32)
elif name in ("exportfs", "mount.nfs"):
    pass
else:
    raise AssertionError(f"unexpected tool {name}: {args}")
'''

FAKE_FUSE = r'''
import os
from pathlib import Path
import signal
import sys
import time

state = Path(os.environ["FS_TEST_STATE"])
args = sys.argv[1:]
mount = Path(args[args.index("--mount") + 1])
ready = Path(args[args.index("--ready-file") + 1])
(state / "fixture").write_text(str(mount.parent))

if os.environ.get("FS_TEST_FAIL") == "fuse_exit":
    print("simulated fuse startup failure", file=sys.stderr)
    sys.exit(42)

(state / "mounted").write_text(str(mount))
(state / "mountinfo").write_text(f"100 1 0:99 / {mount} rw - fuse.rcp-test-fuse rcp-test-fuse rw\n")
ready.write_text("ready\n")

stop = False
def on_term(_signum, _frame):
    global stop
    stop = True

signal.signal(signal.SIGTERM, on_term)
deadline = time.monotonic() + 10.0
unmount_flag = state / "fuse_unmounted"
while not stop and not unmount_flag.exists() and time.monotonic() < deadline:
    time.sleep(0.02)
'''


class WithFsWrapperTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="with-fs-test-")
        self.addCleanup(self.temp.cleanup)
        self.state = Path(self.temp.name)
        self.bin = self.state / "bin"
        self.bin.mkdir()
        for name in [
            "sudo", "mkfs.btrfs", "btrfs", "mkfs.xfs", "mkfs.ext4",
            "fusermount3", "exportfs", "mount.nfs", "stat", "mountpoint", "id",
        ]:
            tool = self.bin / name
            tool.write_text(f"#!{sys.executable}\n" + FAKE_TOOL)
            tool.chmod(0o755)
        self.fuse_bin = self.state / "rcp_test_fuse"
        self.fuse_bin.write_text(f"#!{sys.executable}\n" + FAKE_FUSE)
        self.fuse_bin.chmod(0o755)
        self.threads_file = self.state / "nfsd_threads"
        self.threads_file.write_text("8\n")
        self.grace_file = self.state / "nfsd_grace"
        self.grace_file.write_text("Y\n")
        self.localio_file = self.state / "nfs_localio"
        self.localio_file.write_text("Y\n")
        self.env = dict(
            os.environ,
            PATH=f"{self.bin}:{os.environ['PATH']}",
            FS_TEST_STATE=str(self.state),
            RCP_TEST_FUSE_BIN=str(self.fuse_bin),
            RCP_TEST_MOUNTINFO=str(self.state / "mountinfo"),
            RCP_TEST_NFSD_THREADS=str(self.threads_file),
            RCP_TEST_NFSD_GRACE=str(self.grace_file),
            RCP_TEST_NFS_LOCALIO=str(self.localio_file),
        )
        self.addCleanup(self.remove_fixture)

    def reset_markers(self):
        for marker in ("invoked", "mounted", "exported", "fuse_unmounted", "fixture", "calls", "nfs_started"):
            (self.state / marker).unlink(missing_ok=True)

    def read_calls(self):
        calls_file = self.state / "calls"
        if not calls_file.exists():
            return []
        return [json.loads(line) for line in calls_file.read_text().splitlines() if line]

    def remove_fixture(self):
        fixture = self.state / "fixture"
        if fixture.exists():
            path = Path(fixture.read_text())
            if path.exists():
                for root, dirs, files in os.walk(path):
                    os.chmod(root, 0o700)
                    for d in dirs:
                        os.chmod(Path(root) / d, 0o700)
                shutil.rmtree(path, ignore_errors=True)

    def run_wrapper(self, profile, source, *args, **environment):
        source = (
            "import os; from pathlib import Path; "
            "Path(os.environ['FS_TEST_STATE'], 'invoked').touch(); " + source
        )
        return subprocess.run(
            ["bash", str(WRAPPER), profile, "--", sys.executable, "-c", source, *args],
            env=dict(self.env, **environment), text=True, capture_output=True, timeout=15,
        )

    def test_all_profiles_run_and_clean_up(self):
        cases = [
            ("btrfs", "btrfs", "RCP_TEST_FS_SUBVOL_B"),
            ("btrfs-noacl", "btrfs", None),
            ("btrfs-compress", "btrfs", None),
            ("xfs", "xfs", None),
            ("ext4", "ext2/ext3", None),
            ("tmpfs", "tmpfs", None),
            ("overlayfs", "overlayfs", "RCP_TEST_FS_LOWER_FIXTURE"),
            ("fuse", "fuse", None),
            ("nfs3", "nfs", "RCP_TEST_FS_EXPORT_DIR"),
            ("nfs42", "nfs", "RCP_TEST_FS_EXPORT_DIR"),
        ]
        for profile, stat_type, extra_var in cases:
            with self.subTest(profile=profile):
                self.reset_markers()
                result = self.run_wrapper(
                    profile,
                    "import json, os, sys; "
                    "print(json.dumps([os.environ['TMPDIR'], os.environ['RCP_TEST_FS_PROFILE'], "
                    "os.environ.get('RCP_TEST_FS_SUBVOL_B'), os.environ.get('RCP_TEST_FS_LOWER_FIXTURE'), "
                    "os.environ.get('RCP_TEST_FS_EXPORT_DIR'), sys.argv[1:]]))",
                    "one two", "$(must stay literal)", "",
                    FS_TEST_STAT_TYPE=stat_type,
                    TMPDIR="/a/long/unusable/parent" * 8,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                tmpdir, got_profile, subvol, lower, export_dir, argv = json.loads(
                    result.stdout.strip().splitlines()[-1]
                )
                self.assertLess(len(tmpdir), 40)
                self.assertTrue(tmpdir.startswith("/tmp/rcp-fs."), tmpdir)
                self.assertEqual(got_profile, profile)
                self.assertEqual(argv, ["one two", "$(must stay literal)", ""])
                calls = self.read_calls()
                if extra_var == "RCP_TEST_FS_SUBVOL_B":
                    self.assertIsNotNone(subvol)
                elif extra_var == "RCP_TEST_FS_LOWER_FIXTURE":
                    self.assertIsNotNone(lower)
                    self.assertTrue(
                        any(c[:3] == ["sudo", "-n", "rm"] and c[-1].endswith("/work") for c in calls),
                        f"expected overlayfs workdir sudo rm in {calls}",
                    )
                elif extra_var == "RCP_TEST_FS_EXPORT_DIR":
                    self.assertIsNotNone(export_dir)
                    umount_idx = next(i for i, c in enumerate(calls) if c[:3] == ["sudo", "-n", "umount"])
                    unexport_idx = next(
                        i for i, c in enumerate(calls) if c[:4] == ["sudo", "-n", "exportfs", "-u"]
                    )
                    self.assertLess(umount_idx, unexport_idx, "umount must precede exportfs -u")
                self.assertFalse(Path(tmpdir).exists())
                self.assertFalse((self.state / "mounted").exists())
                self.assertFalse((self.state / "exported").exists())

    def test_nfs_starts_server_ends_grace_and_restores_localio_via_sudo(self):
        self.reset_markers()
        self.threads_file.write_text("0\n")
        self.grace_file.write_text("N\n")
        self.localio_file.write_text("Y\n")
        result = self.run_wrapper(
            "nfs42",
            "import os; from pathlib import Path; "
            "print(Path(os.environ['RCP_TEST_NFS_LOCALIO']).read_text().strip())",
            FS_TEST_STAT_TYPE="nfs",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.state / "nfs_started").exists())
        self.assertEqual(self.grace_file.read_text(), "Y")
        # localio must be disabled while the NFS test runs and restored on exit
        self.assertEqual(result.stdout.strip().splitlines()[-1], "N")
        self.assertEqual(self.localio_file.read_text(), "Y")

        # setup failure after disabling localio must still restore the host value
        self.reset_markers()
        self.localio_file.write_text("Y\n")
        failed = self.run_wrapper(
            "nfs3", "pass", FS_TEST_STAT_TYPE="nfs", FS_TEST_FAIL="export"
        )
        self.assertNotEqual(failed.returncode, 0)
        self.assertEqual(self.localio_file.read_text(), "Y")

        # unmount failure during cleanup must still restore the host value
        self.reset_markers()
        self.localio_file.write_text("Y\n")
        unmount_failed = self.run_wrapper(
            "nfs3", "pass", FS_TEST_STAT_TYPE="nfs", FS_TEST_FAIL="umount"
        )
        self.assertNotEqual(unmount_failed.returncode, 0)
        self.assertEqual(self.localio_file.read_text(), "Y")

        # pre-disabled localio must remain disabled
        self.reset_markers()
        self.localio_file.write_text("N\n")
        already_off = self.run_wrapper("nfs3", "pass", FS_TEST_STAT_TYPE="nfs")
        self.assertEqual(already_off.returncode, 0, already_off.stderr)
        self.assertEqual(self.localio_file.read_text().strip(), "N")

    def test_fuse_sudo_mode_runs_and_cleans_up_without_deadlock(self):
        self.reset_markers()
        result = self.run_wrapper(
            "fuse", "pass", FS_TEST_STAT_TYPE="fuse", RCP_TEST_FUSE_SUDO="1"
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())
        self.assertFalse(Path((self.state / "fixture").read_text()).exists())

    def test_disconnected_fuse_mount_is_unmounted_via_mountinfo_fallback(self):
        self.reset_markers()
        result = self.run_wrapper(
            "fuse",
            "pass",
            FS_TEST_STAT_TYPE="fuse",
            FS_TEST_FAIL="mountpoint_enotconn",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse((self.state / "mounted").exists())
        self.assertFalse(Path((self.state / "fixture").read_text()).exists())
        calls = self.read_calls()
        self.assertTrue(
            any(c[:2] == ["fusermount3", "-u"] for c in calls),
            f"expected fusermount3 -u on disconnected FUSE mount, got {calls}",
        )

    def test_failed_exportfs_never_calls_unexport_and_failed_unexport_preserves_fixture(self):
        self.reset_markers()
        result = self.run_wrapper(
            "nfs42", "pass", FS_TEST_STAT_TYPE="nfs", FS_TEST_FAIL="export"
        )
        self.assertNotEqual(result.returncode, 0)
        calls = self.read_calls()
        self.assertFalse(
            any(c[:4] == ["sudo", "-n", "exportfs", "-u"] for c in calls),
            f"spurious exportfs -u after failed export: {calls}",
        )
        self.reset_markers()
        result = self.run_wrapper(
            "nfs42", "pass", FS_TEST_STAT_TYPE="nfs", FS_TEST_FAIL="unexport"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("export", result.stderr)
        self.assertTrue(Path((self.state / "fixture").read_text()).exists())
        self.remove_fixture()

    def test_cleans_up_nonwritable_host_backed_dirs_after_unmount(self):
        self.reset_markers()
        result = self.run_wrapper(
            "fuse",
            "d = Path(os.environ['TMPDIR'], 'locked'); d.mkdir(); "
            "(d / 'child').write_text('x'); os.chmod(d, 0o444)",
            FS_TEST_STAT_TYPE="fuse",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(Path((self.state / "fixture").read_text()).exists())

    def test_preserves_command_failure_after_cleanup(self):
        result = self.run_wrapper("btrfs", "import sys; sys.exit(7)", FS_TEST_STAT_TYPE="btrfs")
        self.assertEqual(result.returncode, 7, result.stderr)
        self.assertTrue((self.state / "invoked").exists())
        self.assertFalse(Path((self.state / "fixture").read_text()).exists())
        self.assertFalse((self.state / "mounted").exists())

    def test_setup_failures_never_run_the_command(self):
        for profile, op, stat_type in [
            ("btrfs", "mkfs", "btrfs"),
            ("btrfs", "subvolume", "btrfs"),
            ("btrfs", "mount", "btrfs"),
            ("btrfs", "mounted", "btrfs"),
            ("btrfs", "chown", "btrfs"),
            ("xfs", "mkfs", "xfs"),
            ("overlayfs", "mount", "overlayfs"),
            ("fuse", "fuse_exit", "fuse"),
            ("nfs42", "export", "nfs"),
            ("nfs42", "mount", "nfs"),
        ]:
            with self.subTest(profile=profile, operation=op):
                self.reset_markers()
                result = self.run_wrapper(
                    profile, "pass", FS_TEST_FAIL=op, FS_TEST_STAT_TYPE=stat_type
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.state / "invoked").exists())
                self.assertFalse((self.state / "mounted").exists())
                self.assertFalse((self.state / "exported").exists())
                if (self.state / "fixture").exists():
                    self.assertFalse(Path((self.state / "fixture").read_text()).exists())

    def test_refuses_wrong_filesystem_type_or_mount_options(self):
        result = self.run_wrapper("xfs", "pass", FS_TEST_STAT_TYPE="ext2/ext3")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not xfs", result.stderr)
        self.assertFalse((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())

        result = self.run_wrapper(
            "btrfs-noacl", "pass", FS_TEST_STAT_TYPE="btrfs", FS_TEST_MOUNTINFO_OPTS="rw,relatime"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("noacl", result.stderr)
        self.assertFalse((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())

        result = self.run_wrapper(
            "btrfs-compress", "pass", FS_TEST_STAT_TYPE="btrfs", FS_TEST_MOUNTINFO_OPTS="rw,relatime"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("compress-force=zstd", result.stderr)
        self.assertFalse((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())

        result = self.run_wrapper(
            "ext4", "pass", FS_TEST_STAT_TYPE="ext2/ext3", FS_TEST_MOUNTINFO_FS="ext2"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ext4", result.stderr)
        self.assertFalse((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())

        result = self.run_wrapper(
            "nfs42", "pass", FS_TEST_STAT_TYPE="nfs", FS_TEST_MOUNTINFO_FS="nfs",
            FS_TEST_MOUNTINFO_OPTS="vers=3",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("vers=4.2", result.stderr)
        self.assertFalse((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())
        self.assertFalse((self.state / "exported").exists())

    def test_refuses_root_before_creating_a_fixture(self):
        result = self.run_wrapper("btrfs", "pass", FS_TEST_UID="0", FS_TEST_STAT_TYPE="btrfs")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("non-root", result.stderr)
        self.assertFalse((self.state / "fixture").exists())

    def test_btrfs_compress_accepts_unleveled_mountinfo_option(self):
        result = self.run_wrapper(
            "btrfs-compress",
            "pass",
            FS_TEST_STAT_TYPE="btrfs",
            FS_TEST_MOUNTINFO_OPTS="rw,relatime,compress-force=zstd",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.state / "invoked").exists())
        self.assertFalse((self.state / "mounted").exists())

    def assert_signal_stops_the_command_tree(self, profile, stat_type, signum, status):
        ready = self.state / "ready"
        ready.unlink(missing_ok=True)
        (self.state / "fuse_unmounted").unlink(missing_ok=True)
        source = (
            "import json, os, subprocess, sys, time; from pathlib import Path; "
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
            "state = Path(os.environ['FS_TEST_STATE']); "
            "(state / 'ready.tmp').write_text(json.dumps([os.getpid(), child.pid])); "
            "(state / 'ready.tmp').rename(state / 'ready'); time.sleep(60)"
        )
        process = subprocess.Popen(
            ["bash", str(WRAPPER), profile, "--", sys.executable, "-c", source],
            env=dict(self.env, FS_TEST_STAT_TYPE=stat_type),
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        completed = False
        try:
            deadline = time.monotonic() + 5
            while not ready.exists() and time.monotonic() < deadline:
                self.assertIsNone(process.poll(), "wrapper exited before child was ready")
                time.sleep(0.01)
            self.assertTrue(ready.exists(), "child did not become ready")
            process.send_signal(signum)
            stdout, stderr = process.communicate(timeout=5)
            completed = True
            self.assertEqual(process.returncode, status, stdout + stderr)
            self.assertFalse(Path((self.state / "fixture").read_text()).exists())
            self.assertFalse((self.state / "mounted").exists())
        finally:
            if not completed and ready.exists():
                for pid in json.loads(ready.read_text()):
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)

    def test_signals_stop_command_tree_for_loop_and_fuse_profiles(self):
        self.assert_signal_stops_the_command_tree("btrfs", "btrfs", signal.SIGINT, 130)
        self.assert_signal_stops_the_command_tree("btrfs", "btrfs", signal.SIGTERM, 143)
        self.assert_signal_stops_the_command_tree("fuse", "fuse", signal.SIGTERM, 143)

    def test_failed_unmount_preserves_fixture_and_contents(self):
        for profile, stat_type, command_status in [
            ("btrfs", "btrfs", 0),
            ("btrfs", "btrfs", 7),
            ("fuse", "fuse", 0),
        ]:
            with self.subTest(profile=profile, command_status=command_status):
                self.reset_markers()
                result = self.run_wrapper(
                    profile,
                    "import sys; Path(os.environ['TMPDIR'], 'keep').touch(); "
                    f"sys.exit({command_status})",
                    FS_TEST_FAIL="umount",
                    FS_TEST_STAT_TYPE=stat_type,
                )
                if command_status:
                    self.assertEqual(result.returncode, 7, result.stderr)
                else:
                    self.assertNotEqual(result.returncode, 0)
                self.assertIn("unmount", result.stderr)
                mount = Path((self.state / "mounted").read_text())
                self.assertTrue((mount / "tmp" / "keep").exists())
                # signal any leftover fake FUSE process via unmount flag so teardown is tidy
                (self.state / "fuse_unmounted").write_text("1")
                self.remove_fixture()
                (self.state / "mounted").unlink()

    def test_unknown_mount_state_preserves_the_fixture(self):
        result = self.run_wrapper(
            "btrfs",
            "Path(os.environ['TMPDIR'], 'keep').touch()",
            FS_TEST_FAIL="mountpoint",
            FS_TEST_STAT_TYPE="btrfs",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("mount state", result.stderr)
        mount = Path((self.state / "mounted").read_text())
        self.assertTrue((mount / "tmp" / "keep").exists())

    def test_rejects_missing_or_unknown_profile(self):
        for argv in [[], ["btrfs"], ["unknown-fs", "true"]]:
            result = subprocess.run(
                ["bash", str(WRAPPER), *argv],
                env=self.env, text=True, capture_output=True, timeout=10,
            )
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("usage", result.stderr.lower())
            self.assertFalse((self.state / "fixture").exists())


if __name__ == "__main__":
    unittest.main()
