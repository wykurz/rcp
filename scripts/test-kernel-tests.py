#!/usr/bin/env python3
"""Tests for scripts/kernel-tests.py and for scripts/kernel-tests-init.sh, the first process of its machine.

Nothing here builds, fetches or boots anything. The parts that decide are exercised on small inputs:
what is built, what goes into the boot image, how the machine runs a plan of test executables, what
its results mean, and when a run fails. The `kernels` job of the validation workflow is what boots
real kernels.
"""

import importlib.util
import io
import json
import os
from pathlib import Path
import platform
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import time
import unittest


ROOT = Path(__file__).resolve().parents[1]
INIT = ROOT / "scripts/kernel-tests-init.sh"
spec = importlib.util.spec_from_file_location("kernel_tests", ROOT / "scripts/kernel-tests.py")
HOST = importlib.util.module_from_spec(spec)
# dataclasses look their module up while a class is being made
sys.modules[spec.name] = HOST
spec.loader.exec_module(HOST)


def members(archive):
    """Parse a `newc` cpio archive into {name: (mode, uid, gid, data)}, in the order of the archive."""
    found, offset = {}, 0
    while True:
        header = archive[offset:offset + 110]
        assert header[:6] == b"070701", header[:6]
        fields = [int(header[6 + 8 * index:14 + 8 * index], 16) for index in range(13)]
        mode, uid, gid, size, name_size = fields[1], fields[2], fields[3], fields[6], fields[11]
        name = archive[offset + 110:offset + 110 + name_size - 1].decode()
        offset += (110 + name_size + 3) & ~3
        data = archive[offset:offset + size]
        offset += (size + 3) & ~3
        if name == "TRAILER!!!":
            return found
        found[name] = (mode, uid, gid, data)


def written(archive):
    stream = io.BytesIO()
    archive.write(stream)
    return members(stream.getvalue())


def artifact(package, target, kind, test, executable):
    return json.dumps({"reason": "compiler-artifact", "manifest_path": f"/r/{package}/Cargo.toml",
                       "target": {"name": target, "kind": [kind]}, "profile": {"test": test},
                       "executable": executable})


class SelectionTests(unittest.TestCase):
    """The test executables are built as the Nix sandbox build builds them."""

    def test_the_build_is_the_selection_of_the_flake(self):
        flake = (ROOT / "flake.nix").read_text()
        block = flake[flake.index("nixSandboxRustflags ="):flake.index("nixSandboxCargoFlags =")]
        self.assertIn('"target.\'cfg(all())\'.rustflags="', block)
        self.assertEqual(re.findall(r'"--cfg"\s+"(\w+)"', block), ["tokio_unstable", "rcp_nix_sandbox"])
        block = flake[flake.index("nixSandboxTestFlags ="):flake.index("];", flake.index("nixSandboxTestFlags ="))]
        self.assertEqual(re.findall(r'"(profile\.[^"]+)"', block), HOST.PROFILE)
        self.assertIn("buildNoDefaultFeatures = true;", flake)

        arguments = HOST.selection_arguments()
        self.assertEqual(arguments[:5], ["test", "--workspace", "--release", "--no-default-features", "--no-run"])
        configured = [arguments[index + 1] for index, word in enumerate(arguments) if word == "--config"]
        self.assertEqual(configured, [
            'target.\'cfg(all())\'.rustflags=["--cfg","tokio_unstable","--cfg","rcp_nix_sandbox"]', *HOST.PROFILE])
        self.assertEqual(arguments[arguments.index("--target") + 1], "x86_64-unknown-linux-musl")

    def test_rust_flags_of_the_environment_do_not_replace_the_selection(self):
        # Cargo takes RUSTFLAGS in place of every flag of its configuration, and the workflows set it
        environment = HOST.build_environment({
            "PATH": "/usr/bin", "RUSTFLAGS": "--cfg tokio_unstable", "CARGO_ENCODED_RUSTFLAGS": "x",
            "CARGO_BUILD_RUSTFLAGS": "y", "CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS": "z",
            "PKG_CONFIG_ALLOW_CROSS": "1"})
        self.assertEqual(environment, {"PATH": "/usr/bin", "PKG_CONFIG_ALLOW_CROSS": "1"})

    def test_tests_and_programs_are_taken_from_what_the_build_reports(self):
        lines = [
            artifact("common", "common", "lib", True, "/r/target/deps/common-1"),
            artifact("rcp", "rcp", "bin", False, "/r/target/rcp"),
            artifact("rcp", "cli", "test", True, "/r/target/deps/cli-2"),
            artifact("rcp", "build-script-build", "custom-build", False, None),
            json.dumps({"reason": "build-finished", "success": True}),
            "warning: not JSON at all",
        ]
        tests, programs = HOST.executables(lines)
        self.assertEqual(tests, [HOST.Test("common/common", "/r/common", "/r/target/deps/common-1"),
                                 HOST.Test("rcp/cli", "/r/rcp", "/r/target/deps/cli-2")])
        self.assertEqual(programs, ["/r/target/rcp"])

    def test_two_test_executables_of_one_name_are_told_apart(self):
        # the unit tests of a library and of a program of the same name
        tests, _ = HOST.executables([artifact("rcp", "rcp", "lib", True, "/r/target/deps/rcp-1"),
                                     artifact("rcp", "rcp", "bin", True, "/r/target/deps/rcp-2"),
                                     artifact("rrm", "rrm", "bin", True, "/r/target/deps/rrm-3")])
        self.assertEqual([test.name for test in tests], ["rcp/rcp (lib)", "rcp/rcp (bin)", "rrm/rrm"])


class ArchiveTests(unittest.TestCase):
    """The boot image: a cpio archive that the kernel unpacks into its first filesystem."""

    def test_holds_files_directories_links_and_devices_with_their_owners(self):
        archive = HOST.Archive()
        archive.file("home/run/work/Cargo.toml", b"[workspace]\n", owner=(1000, 100))
        archive.file("init", b"#!/bin/bash\n", mode=0o755)
        archive.link("bin/sh", "/nix/store/x-bash/bin/bash")
        archive.device("dev/console", 5, 1)
        found = written(archive)
        self.assertEqual(found["home/run/work/Cargo.toml"], (stat.S_IFREG | 0o644, 1000, 100, b"[workspace]\n"))
        self.assertEqual(found["init"], (stat.S_IFREG | 0o755, 0, 0, b"#!/bin/bash\n"))
        self.assertEqual(found["bin/sh"], (stat.S_IFLNK | 0o777, 0, 0, b"/nix/store/x-bash/bin/bash"))
        self.assertTrue(stat.S_ISCHR(found["dev/console"][0]))
        # every directory on the way exists, and belongs to whoever owns what was put in it first
        self.assertEqual(found["home/run/work"][:3], (stat.S_IFDIR | 0o755, 1000, 100))
        self.assertEqual(found["bin"][:3], (stat.S_IFDIR | 0o755, 0, 0))

    def test_a_parent_directory_comes_before_what_is_in_it(self):
        archive = HOST.Archive()
        archive.file("a/b/c", b"x")
        archive.file("a/a", b"y")
        names = list(written(archive))
        self.assertLess(names.index("a"), names.index("a/b"))
        self.assertLess(names.index("a/b"), names.index("a/b/c"))

    def test_a_file_is_read_from_where_it_lies_when_the_archive_is_written(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "test-executable"
            source.write_bytes(b"\x7fELF" + bytes(1000))
            archive = HOST.Archive()
            archive.file("target/deps/test-executable", source=source, mode=0o755, owner=(1000, 100))
            found = written(archive)
        self.assertEqual(found["target/deps/test-executable"], (stat.S_IFREG | 0o755, 1000, 100, b"\x7fELF" + bytes(1000)))

    def test_a_tree_is_copied_to_its_own_path_with_its_links_and_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "store" / "tool"
            (root / "bin").mkdir(parents=True)
            (root / "bin/tool").write_bytes(b"\x7fELF")
            (root / "bin/tool").chmod(0o555)
            (root / "bin/alias").symlink_to("tool")
            (root / "lib").mkdir()
            (root / "lib").chmod(0o555)
            archive = HOST.Archive()
            archive.tree(root)
            found = written(archive)
            (root / "lib").chmod(0o755)
        base = str(root).lstrip("/")
        self.assertEqual(found[base + "/bin/tool"], (stat.S_IFREG | 0o555, 0, 0, b"\x7fELF"))
        self.assertEqual(found[base + "/bin/alias"], (stat.S_IFLNK | 0o777, 0, 0, b"tool"))
        self.assertEqual(found[base + "/lib"][0], stat.S_IFDIR | 0o555)


class ImageTests(unittest.TestCase):
    """What the machine is given: its plan, the source tree and the tools of a build."""

    def test_the_plan_numbers_the_test_executables_from_one(self):
        tests = [HOST.Test("common/common", "/r/common", "/r/target/deps/common-1"),
                 HOST.Test("rcp/cli", "/r/my rcp", "/r/target/deps/cli-2")]
        self.assertEqual(HOST.plan(tests), "1\t/r/common\t/r/target/deps/common-1\n2\t/r/my rcp\t/r/target/deps/cli-2\n")

    def test_a_path_that_the_plan_cannot_carry_is_refused(self):
        for path in ("/r/with\ttab", "/r/with\nline"):
            with self.subTest(path=path), self.assertRaises(HOST.Failure):
                HOST.plan([HOST.Test("x/y", path, "/r/target/deps/y-1")])

    def test_the_source_tree_is_what_git_tracks_and_what_it_would_add(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            run = lambda *arguments: subprocess.run(["git", "-C", str(repo), *arguments], check=True, capture_output=True)
            run("init", "-q")
            (repo / ".gitignore").write_text("target/\n")
            (repo / "tracked.rs").write_text("fn main() {}\n")
            (repo / "gone.rs").write_text("gone\n")
            run("add", ".gitignore", "tracked.rs", "gone.rs")
            (repo / "gone.rs").unlink()
            (repo / "new-fixture.txt").write_text("not added yet\n")
            (repo / "target").mkdir()
            (repo / "target/built").write_text("ignored\n")
            self.assertEqual(HOST.source_files(repo), [".gitignore", "new-fixture.txt", "tracked.rs"])

    def test_the_tools_of_a_build_are_linked_where_tests_look_for_them(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Path(directory)
            for name in ("bash/bin/bash", "coreutils/bin/chmod", "coreutils/bin/env", "busybox/bin/busybox"):
                (store / name).parent.mkdir(parents=True, exist_ok=True)
                (store / name).write_bytes(b"\x7fELF")
            archive = HOST.Archive()
            HOST.link_tools(archive, bash=store / "bash", coreutils=store / "coreutils", busybox=store / "busybox")
            found = written(archive)
        links = {name: data.decode() for name, (mode, _, _, data) in found.items() if stat.S_ISLNK(mode)}
        self.assertEqual(links, {
            "bin/sh": f"{store}/bash/bin/bash", "bin/bash": f"{store}/bash/bin/bash",
            "bin/chmod": f"{store}/coreutils/bin/chmod", "bin/env": f"{store}/coreutils/bin/env",
            # the machine's own tools are not where a test would find them, and nothing is at
            # /usr/bin/env, which the sandbox of a build does not have either
            "kernel-tests/busybox": f"{store}/busybox/bin/busybox"})

    def test_the_image_holds_the_machine_the_source_tree_and_the_executables(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repo, store = root / "repo", root / "store"
            run = lambda *arguments: subprocess.run(["git", "-C", str(repo), *arguments], check=True, capture_output=True)
            (repo / "scripts").mkdir(parents=True)
            run("init", "-q")
            (repo / ".gitignore").write_text("target/\n")
            (repo / "Cargo.toml").write_text("[workspace]\n")
            (repo / "scripts/run.sh").write_text("#!/bin/sh\n")
            (repo / "scripts/run.sh").chmod(0o755)
            (repo / "link").symlink_to("Cargo.toml")
            executable, program = repo / "target/release/deps/common-1", repo / "target/release/rcp"
            executable.parent.mkdir(parents=True)
            for name in (executable, program, store / "bash/bin/bash", store / "coreutils/bin/env", store / "busybox/bin/busybox"):
                name.parent.mkdir(parents=True, exist_ok=True)
                name.write_bytes(b"\x7fELF")
            image = root / "boot.cpio"
            tools = {name: store / name for name in ("bash", "coreutils", "busybox")}
            count = HOST.write_image(image, repo=repo, tests=[HOST.Test("common/common", str(repo / "common"), str(executable))],
                                     programs=[str(program)], closure=[str(path) for path in tools.values()], **tools)
            found = members(image.read_bytes())
        self.assertEqual(count, len(found))
        self.assertEqual(found["init"], (stat.S_IFREG | 0o755, 0, 0, INIT.read_bytes()))
        self.assertEqual(found["kernel-tests/plan"][3].decode(), f"1\t{repo}/common\t{executable}\n")
        self.assertIn(b"nixbld:x:1000:100:", found["etc/passwd"][3])
        self.assertIn(b"127.0.0.1 localhost", found["etc/hosts"][3])
        for name in ("proc", "sys", "dev"):
            self.assertTrue(stat.S_ISDIR(found[name][0]), name)
        # as in a build, /tmp is on the filesystem of the source tree, and nothing is mounted over a
        # source tree that lies under it
        self.assertEqual(found["tmp"][:3], (stat.S_IFDIR | 0o1777, 0, 0))
        # a build may write into its source tree and next to its executables
        base = str(repo).lstrip("/")
        self.assertEqual(found[base][:3], (stat.S_IFDIR | 0o755, 1000, 100))
        self.assertEqual(found[base + "/Cargo.toml"], (stat.S_IFREG | 0o644, 1000, 100, b"[workspace]\n"))
        self.assertEqual(found[base + "/scripts/run.sh"][0], stat.S_IFREG | 0o755)
        self.assertEqual(found[base + "/link"], (stat.S_IFLNK | 0o777, 1000, 100, b"Cargo.toml"))
        for path in (executable, program):
            self.assertEqual(found[str(path).lstrip("/")], (stat.S_IFREG | 0o755, 1000, 100, b"\x7fELF"))
        self.assertEqual(found[base + "/target/release/deps"][:3], (stat.S_IFDIR | 0o755, 1000, 100))
        self.assertEqual(found[str(store / "bash/bin/bash").lstrip("/")][1:], (0, 0, b"\x7fELF"))
        self.assertEqual(found["bin/sh"][3].decode(), f"{store}/bash/bin/bash")


OK = """
running 3 tests
test a::one ... ok
test a::two ... ignored, needs a mount
test a::three ... ok

test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.10s
"""
FAILED = """
running 2 tests
test tests::scale ... FAILED
test tests::other ... ok

failures:

---- tests::scale stdout ----

thread 'tests::scale' (113) panicked at remote/src/lib.rs:10565:13:
the connection can only ever advertise 65535 bytes, an untouched one 33553920
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace


failures:
    tests::scale

test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.20s
"""


class InitTests(unittest.TestCase):
    """The first process of the machine, running a plan here as it does there (bar the privileges)."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.entries = []

    def executable(self, body, directory=None):
        """A stand-in for a test executable: a shell script of builtins, so that it needs no PATH."""
        number = len(self.entries) + 1
        path = self.root / f"executable-{number}"
        path.write_text("#!/bin/sh\n" + body)
        path.chmod(0o755)
        self.entries.append(HOST.Test(f"package/target-{number}", str(directory or self.root), str(path)))
        return path

    def run_plan(self, jobs=2, limit=60, environment=None):
        plan = self.root / "plan"
        plan.write_text(HOST.plan(self.entries))
        results = self.root / "results"
        done = subprocess.run(["bash", str(INIT), str(plan), str(results), str(jobs), str(limit)],
                              env={**os.environ, **(environment or {})}, capture_output=True, text=True, timeout=120)
        self.assertEqual(done.returncode, 0, done.stderr)
        return HOST.read_results(results.read_text(errors="replace"))

    def test_a_clean_executable_is_summed_up_by_its_result_lines(self):
        self.executable("".join(f"echo {shlex.quote(line)}\n" for line in OK.splitlines()))
        results = self.run_plan()
        self.assertEqual(results.release, platform.release())
        self.assertEqual(results.blocks[1].status, 0)
        self.assertEqual(results.blocks[1].lines,
                         ["test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.10s"])

    def test_an_executable_that_failed_sends_everything_it_printed(self):
        self.executable("echo 'to standard output'\necho 'to standard error' >&2\nexit 101\n")
        block = self.run_plan().blocks[1]
        self.assertEqual(block.status, 101)
        self.assertEqual(block.lines, ["to standard output", "to standard error"])

    def test_an_executable_runs_in_its_directory_with_one_test_at_a_time(self):
        package = self.root / "package"
        package.mkdir()
        self.executable('echo "in $PWD with $*"\nexit 1\n', directory=package)
        self.assertEqual(self.run_plan().blocks[1].lines, [f"in {package} with --test-threads=1"])

    def test_an_executable_gets_the_environment_of_a_build_and_not_the_callers(self):
        self.executable('echo "$HOME $PATH ${SECRET-unset}"\n[ -d "$TMPDIR" ] && [ -w "$TMPDIR" ] && echo writable\nexit 1\n')
        self.executable('echo "$TMPDIR"\nexit 1\n')
        self.executable('echo "$TMPDIR"\nexit 1\n')
        results = self.run_plan(environment={"SECRET": "of the caller", "HOME": "/home/caller"})
        self.assertEqual(results.blocks[1].lines, ["/homeless-shelter /bin unset", "writable"])
        # two executables that run at once do not share a directory for their temporary files
        self.assertNotEqual(results.blocks[2].lines, results.blocks[3].lines)

    def test_an_executable_starts_with_the_signals_of_a_process_started_by_hand(self):
        # a shell ignores the interrupt and the quit signal in what it starts in the background,
        # and a process inherits what is ignored
        # and a shell cannot catch a signal that it was started with ignored
        self.executable("""
trap 'echo "caught the interrupt"' INT
trap 'echo "caught the quit"' QUIT
kill -INT $$
kill -QUIT $$
echo after
exit 1
""")
        self.assertEqual(self.run_plan().blocks[1].lines, ["caught the interrupt", "caught the quit", "after"])

    def test_an_executable_is_not_handed_the_descriptors_of_the_runner(self):
        # with the results port in hand, a process that outlives its test would keep the port open
        self.executable("""
for descriptor in 3 4 5 6 7 8 9; do
    if { true >&$descriptor; } 2> /dev/null; then echo "$descriptor is open"; fi
done
echo checked
exit 1
""")
        self.assertEqual(self.run_plan().blocks[1].lines, ["checked"])

    # a stand-in that keeps a processor busy for a quarter of a minute or more, and then ends: a
    # runner that failed to stop it leaves nothing behind
    BUSY = "i=0\nwhile [ $i -lt 30000000 ]; do i=$((i + 1)); done\n"

    def test_an_executable_over_the_time_limit_is_killed_and_the_rest_still_run(self):
        self.executable("echo started\n" + self.BUSY + "echo 'ended by itself'\n")
        self.executable("exit 0\n")
        results = self.run_plan(limit=3)
        # timeout reports a command that it stopped as 124 or as killed, by implementation and version
        self.assertIn(results.blocks[1].status, (124, 137))
        self.assertEqual(results.blocks[1].lines, ["started"])
        self.assertEqual(results.blocks[2].status, 0)

    def test_an_executable_that_cannot_start_is_reported(self):
        self.entries.append(HOST.Test("package/missing", str(self.root), str(self.root / "missing")))
        self.executable("exit 0\n")
        results = self.run_plan()
        self.assertNotEqual(results.blocks[1].status, 0)
        self.assertEqual(results.blocks[2].status, 0)

    def test_executables_run_side_by_side_up_to_the_number_of_jobs(self):
        # each stand-in waits until the other one has started, which it never sees if they take turns
        for me, other in ((1, 2), (2, 1)):
            self.executable(f"""
: > "{self.root}/started-{me}"
i=0
while [ ! -e "{self.root}/started-{other}" ]; do
    i=$((i + 1))
    [ $i -lt 20000000 ] || {{ echo 'the other one never started'; exit 1; }}
done
echo 'met the other one'
exit 1
""")
        results = self.run_plan(jobs=2)
        self.assertEqual([results.blocks[1].lines, results.blocks[2].lines], [["met the other one"]] * 2)

    def test_no_more_executables_run_at_once_than_there_are_jobs(self):
        # each stand-in says that it runs, looks for a while whether the other one says so too, and
        # says that it has ended: two that start in the same instant still see each other
        for me, other in ((1, 2), (2, 1)):
            self.executable(f"""
echo yes > "{self.root}/runs-{me}"
found=alone
i=0
while [ $i -lt 30000 ]; do
    i=$((i + 1))
    if [ -e "{self.root}/runs-{other}" ] && read -r runs < "{self.root}/runs-{other}" && [ "$runs" = yes ]; then
        found=together
    fi
done
echo no > "{self.root}/runs-{me}"
echo "ran $found"
exit 1
""")
        results = self.run_plan(jobs=1)
        self.assertEqual([results.blocks[1].lines, results.blocks[2].lines], [["ran alone"]] * 2)

    def test_a_result_is_sent_when_its_executable_ends_and_not_when_all_have(self):
        # the first one ends only once the result of the second one is in the results
        self.executable(f"""
i=0
while [ $i -lt 1000000 ]; do
    i=$((i + 1))
    while read -r line; do
        case "$line" in "{HOST.MARKER} end 2"*) exit 0;; esac
    done < "{self.root}/results"
done
exit 1
""")
        self.executable("exit 0\n")
        results = self.run_plan(jobs=2)
        self.assertEqual((results.blocks[1].status, results.blocks[2].status), (0, 0))


def results_text(*blocks, kernel="7.3.6", newline="\n"):
    """What the machine writes: `blocks` are (number, status, seconds, lines)."""
    lines = [f"{HOST.MARKER} kernel {kernel}"] if kernel else []
    for number, status, seconds, output in blocks:
        lines += [f"{HOST.MARKER} result {number} {status} {seconds}", *("| " + line for line in output),
                  f"{HOST.MARKER} end {number}"]
    return "".join(line + newline for line in lines)


class ResultsTests(unittest.TestCase):
    """What came over the machine's results port."""

    def test_reads_the_kernel_and_the_blocks(self):
        results = HOST.read_results(results_text((1, 0, 3, ["test result: ok."]), (2, 101, 7, ["a", "", "  b"])))
        self.assertEqual(results.release, "7.3.6")
        self.assertEqual(results.blocks, {1: HOST.Block(0, 3, ["test result: ok."]), 2: HOST.Block(101, 7, ["a", "", "  b"])})

    def test_a_port_that_ends_every_line_with_a_carriage_return_reads_the_same(self):
        text = results_text((1, 0, 3, ["test result: ok."]), newline="\r\n")
        self.assertEqual(HOST.read_results(text), HOST.read_results(results_text((1, 0, 3, ["test result: ok."]))))

    def test_a_block_that_was_cut_off_is_not_a_result(self):
        text = results_text((1, 0, 3, ["test result: ok."]), (2, 101, 7, ["a"]))
        cut = text[:text.index(f"{HOST.MARKER} end 2")]
        self.assertEqual(list(HOST.read_results(cut).blocks), [1])

    def test_a_block_ends_with_its_own_number_only(self):
        text = results_text((1, 0, 3, ["test result: ok."])).replace(f"{HOST.MARKER} end 1", f"{HOST.MARKER} end 2")
        self.assertEqual(HOST.read_results(text).blocks, {})

    def test_a_line_of_output_that_looks_like_the_protocol_stays_output(self):
        output = [f"{HOST.MARKER} end 1", f"{HOST.MARKER} result 2 0 0", f"{HOST.MARKER} kernel 9.9", "after them"]
        results = HOST.read_results(results_text((1, 1, 0, output)))
        self.assertEqual(results.release, "7.3.6")
        self.assertEqual(results.blocks, {1: HOST.Block(1, 0, output)})

    def test_nothing_at_all_is_a_machine_that_reported_nothing(self):
        results = HOST.read_results("")
        self.assertEqual((results.release, results.blocks), (None, {}))


class SummaryTests(unittest.TestCase):
    """What one test executable did, from its exit status and what it printed."""

    def test_counts_what_passed_and_what_was_ignored(self):
        summary = HOST.summary("common/common", 0, 2, OK.splitlines())
        self.assertEqual((summary.passed, summary.failed, summary.ignored), (2, 0, 1))
        self.assertEqual((summary.failed_tests, summary.excerpt), ([], []))

    def test_adds_up_the_result_lines_of_an_executable_that_printed_several(self):
        lines = ["test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.10s",
                 "test result: ok. 30 passed; 0 failed; 4 ignored; 0 measured; 0 filtered out; finished in 0.10s"]
        summary = HOST.summary("common/common", 0, 2, lines)
        self.assertEqual((summary.passed, summary.failed, summary.ignored), (32, 0, 5))

    def test_names_the_failed_tests_and_keeps_what_they_said(self):
        summary = HOST.summary("remote/remote", 101, 1, FAILED.splitlines())
        self.assertEqual(summary.failed_tests, ["tests::scale"])
        self.assertEqual((summary.passed, summary.failed), (1, 1))
        self.assertIn("the connection can only ever advertise 65535 bytes, an untouched one 33553920", summary.excerpt)
        self.assertNotIn("test tests::other ... ok", summary.excerpt)

    def test_an_executable_that_died_without_a_result_keeps_its_last_lines(self):
        lines = ["running 500 tests"] + [f"test number_{index} ... ok" for index in range(100)] + ["Segmentation fault"]
        summary = HOST.summary("rcp/cli", 139, 3, lines)
        self.assertEqual((summary.passed, summary.failed, summary.failed_tests), (0, 0, []))
        self.assertEqual(summary.excerpt[-1], "Segmentation fault")
        self.assertLess(len(summary.excerpt), 50)


class RunTests(unittest.TestCase):
    """What a whole run on one kernel means."""

    TESTS = [HOST.Test("common/common", "/r/common", "/r/target/deps/common-1"),
             HOST.Test("remote/remote", "/r/remote", "/r/target/deps/remote-2")]
    CLEAN = (0, 3, ["test result: ok. 10 passed; 0 failed; 2 ignored; 0 measured; 0 filtered out; finished in 0.10s"])

    def test_a_clean_run_is_read_as_such(self):
        run = HOST.read_run(results_text((1, *self.CLEAN), (2, *self.CLEAN)), self.TESTS)
        self.assertEqual(run.release, "7.3.6")
        self.assertEqual(run.problems, [])
        self.assertEqual((run.passed, run.failed, run.ignored), (20, 0, 4))

    def test_a_failed_test_is_a_problem_that_names_it(self):
        run = HOST.read_run(results_text((1, *self.CLEAN), (2, 101, 1, FAILED.splitlines())), self.TESTS)
        self.assertEqual(run.problems, ["remote/remote: tests::scale failed"])
        self.assertEqual((run.passed, run.failed), (11, 1))

    def test_an_executable_that_ended_badly_without_a_failed_test_is_a_problem(self):
        run = HOST.read_run(results_text((1, *self.CLEAN), (2, 139, 1, ["Segmentation fault"])), self.TESTS)
        self.assertEqual(run.problems, ["remote/remote: ended with status 139"])

    def test_an_executable_that_was_stopped_at_its_time_limit_is_a_problem(self):
        run = HOST.read_run(results_text((1, *self.CLEAN), (2, 124, 300, ["test a ... ok"])), self.TESTS)
        self.assertEqual(run.problems, ["remote/remote: was stopped at its time limit after 300 s"])

    def test_an_executable_that_was_killed_says_what_may_have_killed_it(self):
        run = HOST.read_run(results_text((1, *self.CLEAN), (2, 137, 1800, ["test a ... ok"])), self.TESTS)
        self.assertEqual(run.problems, ["remote/remote: was killed after 1800 s (the time limit, or the machine ran out of memory)"])

    def test_a_machine_that_did_not_get_through_its_plan_is_a_problem_that_names_what_is_missing(self):
        for reported, missing in ((1, "remote/remote"), (2, "common/common")):
            with self.subTest(reported=reported):
                run = HOST.read_run(results_text((reported, *self.CLEAN)), self.TESTS)
                self.assertEqual(run.problems,
                                 [f"the machine did not finish: 1 of 2 test executables reported; missing: {missing}"])
                self.assertEqual(run.passed, 10)

    def test_a_long_list_of_missing_executables_is_cut_short(self):
        tests = [HOST.Test(f"package/target-{number}", "/r/package", f"/r/target/deps/target-{number}") for number in range(1, 10)]
        run = HOST.read_run(results_text((1, *self.CLEAN)), tests)
        self.assertEqual(run.problems, ["the machine did not finish: 1 of 9 test executables reported; missing: "
                                        "package/target-2, package/target-3, package/target-4, package/target-5, "
                                        "package/target-6 and 3 more"])

    def test_a_run_in_which_no_test_ran_is_a_problem(self):
        # a filter or a broken harness must not pass as "nothing failed"; one executable may well
        # have nothing to run in this selection
        nothing = (0, 0, ["test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s"])
        self.assertEqual(HOST.read_run(results_text((1, *nothing), (2, *nothing)), self.TESTS).problems, ["no test ran"])
        self.assertEqual(HOST.read_run(results_text((1, *nothing), (2, *self.CLEAN)), self.TESTS).problems, [])

    def test_a_machine_that_reported_nothing_is_a_problem(self):
        run = HOST.read_run("", self.TESTS)
        self.assertEqual(run.release, None)
        self.assertEqual(run.problems, ["the machine did not start: nothing came over its results port"])


class BootTests(unittest.TestCase):
    """How long the host waits for a machine: for its start, and then for each next result."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.results = Path(directory.name) / "results"

    def boot(self, script, **limits):
        """Run a stand-in for the emulator: a shell script that writes to the results as a machine would."""
        started = time.monotonic()
        stopped = HOST.boot(["sh", "-c", script, "machine", str(self.results)], self.results, poll=0.05, **limits)
        return stopped, time.monotonic() - started

    def test_a_machine_that_powers_itself_off_is_not_stopped(self):
        stopped, seconds = self.boot('echo result >> "$1"', start=30, stall=30)
        self.assertIsNone(stopped)
        self.assertLess(seconds, 10)

    def test_a_machine_that_sends_nothing_at_all_is_stopped_after_the_time_for_its_start(self):
        stopped, seconds = self.boot("exec sleep 60", start=0.5, stall=30)
        self.assertEqual(stopped, "the machine was stopped: nothing came from it within 0.5 s of its start")
        self.assertLess(seconds, 20)

    def test_a_machine_that_stops_sending_is_stopped_after_the_time_for_one_result(self):
        stopped, seconds = self.boot('echo result >> "$1"; exec sleep 60', start=30, stall=0.5)
        self.assertEqual(stopped, "the machine was stopped: it sent nothing for 0.5 s")
        self.assertLess(seconds, 20)

    def test_a_machine_that_keeps_sending_is_given_all_the_time_it_takes(self):
        # 25 results a tenth of a second apart take longer in all than the machine may be silent
        script = 'i=0; while [ $i -lt 25 ]; do i=$((i + 1)); echo "result $i" >> "$1"; sleep 0.1; done'
        stopped, seconds = self.boot(script, start=30, stall=1.5)
        self.assertIsNone(stopped)
        self.assertGreater(seconds, 1.5)
        self.assertEqual(len(self.results.read_text().splitlines()), 25)


class VerdictTests(unittest.TestCase):
    def run_of(self, problems):
        return HOST.Run(release="7.3.6", passed=10, failed=len(problems), ignored=0, problems=list(problems))

    def test_passes_when_every_kernel_is_clean(self):
        self.assertTrue(HOST.verdict({"linuxPackages_6_1": self.run_of([]), "linuxPackages_latest": self.run_of([])}, set()))

    def test_fails_when_a_kernel_has_a_problem(self):
        self.assertFalse(HOST.verdict({"linuxPackages_6_1": self.run_of([]), "linuxPackages_latest": self.run_of(["x"])}, set()))

    def test_a_kernel_that_only_reports_does_not_fail_the_run(self):
        runs = {"linuxPackages_latest": self.run_of([]), "linuxPackages_testing": self.run_of(["x"])}
        self.assertTrue(HOST.verdict(runs, {"linuxPackages_testing"}))

    def test_a_run_of_no_kernel_does_not_pass(self):
        self.assertFalse(HOST.verdict({}, set()))

    def test_a_run_of_kernels_that_only_report_passes_whatever_they_did(self):
        for run in (self.run_of([]), self.run_of(["x"]), None):
            with self.subTest(run=run):
                self.assertTrue(HOST.verdict({"linuxPackages_testing": run}, {"linuxPackages_testing"}))


class ReportTests(unittest.TestCase):
    def test_the_summary_has_a_row_for_each_kernel_and_names_every_problem(self):
        clean = HOST.Run(release="6.1.193", passed=2360, failed=0, ignored=118, problems=[], seconds=71, acceleration="kvm")
        failed = HOST.Run(release="7.4.0-rc4", passed=2359, failed=1, ignored=118, seconds=80, acceleration="kvm",
                          problems=["remote/remote: tests::scale failed"],
                          summaries=[HOST.Summary("remote/remote", 101, 1, 1, 1, 0, ["tests::scale"], ["the excerpt"])])
        text = HOST.markdown({"linuxPackages_6_1": clean, "linuxPackages_testing": failed}, {"linuxPackages_testing"})
        self.assertIn("| `linuxPackages_6_1` | 6.1.193 | passed | 2360 | 0 | 118 | 71 s |", text)
        self.assertIn("| `linuxPackages_testing` | 7.4.0-rc4 | failed (reported only) | 2359 | 1 | 118 | 80 s |", text)
        self.assertIn("remote/remote: tests::scale failed", text)
        self.assertIn("the excerpt", text)

    def test_the_summary_shows_what_a_few_executables_printed_and_counts_the_rest(self):
        # a kernel that breaks everything must not bury the page, which has a limit of its own
        summaries = [HOST.Summary(f"package/target-{number}", 101, 1, 0, 1, 0, ["a::test"], [f"excerpt {number}"])
                     for number in range(1, 9)]
        failed = HOST.Run(release="7.9.0", passed=0, failed=8, ignored=0, seconds=30, acceleration="kvm", summaries=summaries,
                          problems=[f"{one.name}: a::test failed" for one in summaries])
        text = HOST.markdown({"linuxPackages_latest": failed}, set())
        for number in range(1, 9):
            self.assertIn(f"- package/target-{number}: a::test failed", text)
        self.assertEqual([number for number in range(1, 9) if f"excerpt {number}" in text], [1, 2, 3, 4, 5])
        self.assertIn("3 more test executables printed something: the log of the run has it.", text)

    def test_a_kernel_that_is_another_one_under_a_second_name_is_said_to_be(self):
        clean = HOST.Run(release="7.3.6", passed=2360, failed=0, ignored=118, problems=[], seconds=71, acceleration="kvm")
        text = HOST.markdown({"linuxPackages_latest": clean}, {"linuxPackages_testing"},
                             same={"linuxPackages_testing": "linuxPackages_latest"})
        self.assertIn("| `linuxPackages_testing` | 7.3.6 | the same kernel as `linuxPackages_latest` | | | | |", text)

    def test_a_kernel_that_could_not_be_fetched_has_a_row_too(self):
        text = HOST.markdown({"linuxPackages_testing": None}, {"linuxPackages_testing"})
        self.assertIn("| `linuxPackages_testing` | | not available without building it (reported only) |", text)


class CommandTests(unittest.TestCase):
    def test_a_kernel_is_named_by_its_attribute_in_nixpkgs_and_by_nothing_else(self):
        for name in ("linuxPackages", "linuxPackages_6_1", "linuxPackages_latest", "linuxPackages_testing"):
            self.assertEqual(HOST.kernel_attribute(name), name)
        for name in ("hello", "linuxPackages_latest.kernel", "github:evil/flake#linuxPackages", "linuxPackages_6_1;rm",
                     "linuxPackages_6_1\n", ""):
            with self.subTest(name=name), self.assertRaises(HOST.Failure):
                HOST.kernel_attribute(name)

    def test_hardware_virtualization_is_used_where_this_user_may(self):
        with tempfile.TemporaryDirectory() as directory:
            device = Path(directory) / "kvm"
            self.assertEqual(HOST.acceleration(device), ("tcg,thread=multi", "max"))
            device.write_bytes(b"")
            self.assertEqual(HOST.acceleration(device), ("kvm", "host"))
            device.chmod(0)
            if os.geteuid() != 0:
                self.assertEqual(HOST.acceleration(device), ("tcg,thread=multi", "max"))

    def test_the_machine_boots_the_kernel_with_the_image_and_keeps_results_apart_from_the_console(self):
        command = HOST.emulator_command("/store/qemu/bin/qemu-system-x86_64", kernel=Path("/k/bzImage"),
                                        image=Path("/w/boot.cpio"), console=Path("/w/console.log"),
                                        results=Path("/w/results.log"), cpus=4, memory_mb=6144, limit=1800,
                                        device=Path("/nonexistent/kvm"))
        self.assertEqual(command[0], "/store/qemu/bin/qemu-system-x86_64")
        for option, value in (("-kernel", "/k/bzImage"), ("-initrd", "/w/boot.cpio"), ("-smp", "4"), ("-m", "6144"),
                              ("-accel", "tcg,thread=multi"), ("-cpu", "max")):
            with self.subTest(option=option):
                self.assertEqual(command[command.index(option) + 1], value)
        # the first serial port is the kernel's console, the second one carries the results
        serial = [command[index + 1] for index, word in enumerate(command) if word == "-serial"]
        self.assertEqual(serial, ["file:/w/console.log", "file:/w/results.log"])
        self.assertIn("-no-reboot", command)
        self.assertIn("-nodefaults", command)
        words = command[command.index("-append") + 1].split()
        for word in ("console=ttyS0", "rdinit=/init", "panic=-1", "kernel_tests_jobs=4", "kernel_tests_limit=1800"):
            with self.subTest(word=word):
                self.assertIn(word, words)

    def test_the_kernels_of_a_run_without_arguments(self):
        self.assertEqual(HOST.DEFAULT_KERNELS, ("linuxPackages_6_1", "linuxPackages_latest"))
        self.assertEqual(HOST.REPORTING_KERNELS, ("linuxPackages_testing",))
        self.assertEqual(HOST.kernels_of([], []), (["linuxPackages_6_1", "linuxPackages_latest", "linuxPackages_testing"],
                                                 {"linuxPackages_testing"}))

    def test_kernels_named_on_the_command_line_replace_the_usual_ones(self):
        self.assertEqual(HOST.kernels_of(["linuxPackages_6_12"], []), (["linuxPackages_6_12"], set()))
        self.assertEqual(HOST.kernels_of(["linuxPackages_6_12"], ["linuxPackages_testing"]),
                         (["linuxPackages_6_12", "linuxPackages_testing"], {"linuxPackages_testing"}))
        self.assertEqual(HOST.kernels_of([], ["linuxPackages_testing"]), (["linuxPackages_testing"], {"linuxPackages_testing"}))

    def test_a_name_that_gives_the_kernel_of_an_earlier_one_is_found(self):
        # nixpkgs names its latest stable kernel as the one under test while no release candidate is out
        paths = {"linuxPackages_6_1": Path("/nix/store/a-linux-6.1"), "linuxPackages_latest": Path("/nix/store/b-linux-7.3"),
                 "linuxPackages_testing": Path("/nix/store/b-linux-7.3"), "linuxPackages_hardened": None, "linuxPackages_lqx": None}
        self.assertEqual(HOST.same_kernels(paths), {"linuxPackages_testing": "linuxPackages_latest"})

    def test_a_run_that_cannot_write_its_files_could_not_be_made(self):
        done = subprocess.run([sys.executable, str(ROOT / "scripts/kernel-tests.py"), "--work", "/proc/kernel-tests/work"],
                              capture_output=True, text=True)
        self.assertEqual(done.returncode, 2, done.stderr)
        self.assertTrue(done.stderr.startswith("error: "), done.stderr)
        self.assertNotIn("Traceback", done.stderr)

    def test_the_machine_is_sized_and_timed_as_asked(self):
        options = HOST.parse(["--cpus", "2", "--memory", "3072", "--limit", "90", "linuxPackages_6_12"])
        self.assertEqual((options.cpus, options.memory, options.limit, options.kernels), (2, 3072, 90, ["linuxPackages_6_12"]))
        self.assertEqual(HOST.executable_limit(options.limit, "kvm"), 90)
        self.assertEqual(HOST.executable_limit(options.limit, "tcg"), 90)

    def test_unasked_the_machine_gets_the_usual_memory_and_a_limit_by_how_it_runs(self):
        options = HOST.parse([])
        self.assertEqual((options.memory, options.limit), (6144, None))
        # a test that hangs is given up much sooner where the machine is fast
        self.assertEqual(HOST.executable_limit(options.limit, "kvm"), 300)
        self.assertEqual(HOST.executable_limit(options.limit, "tcg"), 1800)

    def test_a_machine_without_a_processor_memory_or_time_is_refused(self):
        for arguments in (["--cpus", "0"], ["--memory", "0"], ["--limit", "0"], ["--limit", "-5"], ["--memory", "much"]):
            with self.subTest(arguments=arguments):
                done = subprocess.run([sys.executable, str(ROOT / "scripts/kernel-tests.py"), *arguments],
                                      capture_output=True, text=True)
                self.assertEqual(done.returncode, 2)
                self.assertIn("usage: kernel-tests.py", done.stderr)

    def test_a_wrong_command_line_prints_the_usage(self):
        done = subprocess.run([sys.executable, str(ROOT / "scripts/kernel-tests.py"), "--no-such-option"],
                              capture_output=True, text=True)
        self.assertEqual(done.returncode, 2)
        self.assertIn("usage: kernel-tests.py", done.stderr)


if __name__ == "__main__":
    unittest.main()
