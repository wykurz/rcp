#!/usr/bin/env python3
"""Run the Nix sandbox test selection on kernels that this machine does not run.

    kernel-tests.py [--report-only KERNEL]... [--cpus N] [--memory MIB] [--limit SECONDS]
                    [--summary FILE] [--work DIRECTORY] [KERNEL...]

A test can pass on the kernel of every machine that the project tests on and fail on another one.
Linux 7.1, for one, changed what a receive-buffer request does to a socket: the test of what rcp
does about it failed in a packaging build on such a kernel, and nothing here ran one. This script
runs the tests of such a build on the kernels that are named, so that a change of that kind fails a
pull request here.

A KERNEL is an attribute of nixpkgs (`linuxPackages_6_1`, `linuxPackages_latest`, ...). It is taken
from the nixpkgs that `flake.lock` pins and fetched from the binary cache: nothing is built, and a
kernel that the cache does not have is an error. Without arguments the kernels are the oldest
long-term series that nixpkgs still carries and its latest stable kernel, which must both pass, and
the release candidate of the next kernel, which is reported and fails nothing: a release candidate
can be wrong itself, and the cache may not have it. A kernel given with `--report-only` is treated
like that one. A new kernel arrives with the update of `flake.lock`, in the pull request of that
update.

What runs is the Nix sandbox test selection (docs/testing.md): the tests that need nothing from
their host but a kernel. They are built once, as static executables with the flags of the flake,
and every kernel boots on the same image in an emulated machine (QEMU, with hardware virtualization
where this user may use `/dev/kvm`, and without it elsewhere, which is several times slower). The
image holds the executables, the source tree at its own path, and a shell and the core utilities
from nixpkgs, as a build has them. scripts/kernel-tests-init.sh is the first process of the machine;
it runs the executables as the user of a Nix build, one test at a time within each.

Documentation tests are not run: they are compiled when they run. The image holds no kernel modules,
so the machine has what its kernel has built in and nothing that it would load.

The machine gets the processors of this one, up to eight, and 6144 MiB of memory; `--cpus` and
`--memory` change that. One test executable may take 300 seconds with hardware virtualization and
1800 without, after which it is stopped and reported; `--limit` sets another time for a host that
is slower or busier than that allows. The machine itself is stopped when it sends nothing within
five minutes of its start, or nothing more for that limit and two minutes: it sends a result
whenever an executable ends, so only a machine that is stuck is silent for so long.

The exit status is 0 when every kernel that must pass has passed, 1 when one has not, and 2 when the
run could not be made. `--summary` appends a Markdown table of the run to a file, which is how the
validation job fills its summary. The image and the logs of the machines stay in the work directory
(`target/kernel-tests` by default): `console-KERNEL.log` is what the kernel printed, and
`results-KERNEL.log` what the tests did.

x86-64 only, and it needs `nix` for the kernels, the emulator and the tools of the image.
"""

import argparse
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
INIT = ROOT / "scripts/kernel-tests-init.sh"
TARGET = "x86_64-unknown-linux-musl"

# what the flake builds its checks with (`nixSandboxRustflags` and `nixSandboxTestFlags` in flake.nix)
RUSTFLAGS = ["--cfg", "tokio_unstable", "--cfg", "rcp_nix_sandbox"]
PROFILE = ["profile.release.lto=false", "profile.release.opt-level=1", "profile.release.debug=0"]

# The oldest long-term series in nixpkgs and the latest stable kernel must pass. When nixpkgs drops
# the oldest one, the update of flake.lock fails here: name the oldest series that is left.
DEFAULT_KERNELS = ("linuxPackages_6_1", "linuxPackages_latest")
# The release candidate of the next kernel is reported. While none is out, nixpkgs gives the latest
# stable kernel under this name, and it is not run a second time.
REPORTING_KERNELS = ("linuxPackages_testing",)

EMULATOR = "qemu_kvm"
# the user and the group of a Nix build
BUILD_USER = (1000, 100)
# what Nix writes into the sandbox of a build
ETC = {
    "etc/passwd": "root:x:0:0:Nix build user:/build:/noshell\n"
                  "nixbld:x:1000:100:Nix build user:/build:/noshell\n"
                  "nobody:x:65534:65534:Nobody:/:/noshell\n",
    "etc/group": "root:x:0:\nnixbld:!:100:\nnogroup:x:65534:\n",
    "etc/hosts": "127.0.0.1 localhost\n::1 localhost\n",
}

MARKER = "RCP-KERNEL-TESTS"
KVM = Path("/dev/kvm")
# the image is held twice while the kernel unpacks it, and the tests write into memory
MEMORY_MIB = 6144
# How long one test executable may take, in seconds, by how the machine is run. Without hardware
# virtualization the longest one takes three to nine minutes, the more the busier the host is, and
# with it several times less. A test that hangs is to cost a run no more than it must.
EXECUTABLE_LIMIT = {"kvm": 300, "tcg": 1800}
# How long the host waits for a machine. Its first process stops every test executable at the limit
# and sends each result as it ends, so a machine that works is never silent for longer than one
# limit, however many executables it runs and however few at a time. The host gives it that time for
# each next result, and this much on top for what the machine does between an end and its result.
RESULT_SLACK = 120
# what a machine may take to start, up to the first line that it sends
START_LIMIT = 300

class Failure(Exception):
    """The run could not be made."""


@dataclass(frozen=True)
class Test:
    """One test executable: how a report names it, where it runs, and the file."""
    name: str
    directory: str
    executable: str


def selection_arguments():
    """The Cargo command that builds the Nix sandbox test selection without running it."""
    rustflags = "target.'cfg(all())'.rustflags=" + json.dumps(RUSTFLAGS, separators=(",", ":"))
    arguments = ["test", "--workspace", "--release", "--no-default-features", "--no-run", "--target", TARGET,
                 "--message-format=json-render-diagnostics", "--config", rustflags]
    for setting in PROFILE:
        arguments += ["--config", setting]
    return arguments


def build_environment(environment):
    """The environment without the variables that would replace the flags of the selection.

    Cargo takes rustflags from the environment in place of every flag of its configuration, the
    marker of the selection included, and the workflows set `RUSTFLAGS`.
    """
    return {name: value for name, value in environment.items()
            if name not in ("RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_BUILD_RUSTFLAGS")
            and not re.fullmatch(r"CARGO_TARGET_.*_RUSTFLAGS", name)}


def executables(lines):
    """The test executables and the other programs that a build reported, from its JSON messages.

    The tests refer to the programs of the workspace by the paths they were built at, so the image
    has to hold those too.
    """
    found, programs = [], []
    for line in lines:
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if not isinstance(message, dict) or message.get("reason") != "compiler-artifact" or not message.get("executable"):
            continue
        if not message["profile"]["test"]:
            programs.append(message["executable"])
            continue
        directory = os.path.dirname(message["manifest_path"])
        name = f"{os.path.basename(directory)}/{message['target']['name']}"
        found.append((name, message["target"]["kind"][0], directory, message["executable"]))
    names = [name for name, _, _, _ in found]
    tests = [Test(name if names.count(name) == 1 else f"{name} ({kind})", directory, executable)
             for name, kind, directory, executable in found]
    return tests, programs


def build(repo):
    """Build the selection in `repo` and return its test executables and programs."""
    command = [str(Path(repo, "scripts/cargo-host.sh")), *selection_arguments()]
    try:
        process = subprocess.Popen(command, cwd=repo, env=build_environment(os.environ), stdout=subprocess.PIPE, text=True)
    except OSError as error:
        raise Failure(f"cannot run {command[0]}: {error}") from error
    with process:
        lines = list(process.stdout)
    if process.returncode != 0:
        raise Failure("the test executables did not build")
    tests, programs = executables(lines)
    if not tests:
        raise Failure("the build reported no test executable")
    return sorted(tests, key=lambda test: test.name), programs


class Archive:
    """A `newc` cpio archive, which a kernel unpacks into its first filesystem.

    Every directory on the way to an entry is made with it, and belongs to the owner of the entry
    that made it.
    """

    def __init__(self):
        self.entries = {}

    def _add(self, name, entry):
        parts = name.split("/")
        for depth in range(1, len(parts)):
            self.entries.setdefault("/".join(parts[:depth]), (stat.S_IFDIR | 0o755, entry[1], None, 0, 0))
        self.entries[name] = entry

    def directory(self, name, mode=0o755, owner=(0, 0)):
        self._add(name, (stat.S_IFDIR | mode, owner, None, 0, 0))

    def file(self, name, data=None, *, source=None, mode=0o644, owner=(0, 0)):
        """A file of `data`, or of what `source` holds when the archive is written."""
        self._add(name, (stat.S_IFREG | mode, owner, data if source is None else Path(source), 0, 0))

    def link(self, name, destination, owner=(0, 0)):
        self._add(name, (stat.S_IFLNK | 0o777, owner, os.fsencode(destination), 0, 0))

    def device(self, name, major, minor):
        self._add(name, (stat.S_IFCHR | 0o600, (0, 0), None, major, minor))

    def tree(self, root):
        """Everything under `root`, at the path it has here."""
        root = Path(root)
        base = str(root).lstrip("/")
        self.directory(base, mode=stat.S_IMODE(root.stat().st_mode))
        for directory, directories, files in os.walk(root):
            for name in sorted(directories + files):
                path = Path(directory, name)
                status = path.lstat()
                target = str(path).lstrip("/")
                if stat.S_ISLNK(status.st_mode):
                    self.link(target, os.readlink(path))
                elif stat.S_ISDIR(status.st_mode):
                    self.directory(target, mode=stat.S_IMODE(status.st_mode))
                elif stat.S_ISREG(status.st_mode):
                    self.file(target, source=path, mode=stat.S_IMODE(status.st_mode))

    def write(self, stream):
        """Write the archive, each directory before what is in it."""
        now = int(time.time())
        for name in sorted(self.entries, key=lambda name: name.split("/")):
            mode, owner, content, major, minor = self.entries[name]
            modified = now
            if isinstance(content, Path):
                modified = int(content.stat().st_mtime)
                content = content.read_bytes()
            self._record(stream, name, mode, owner, content or b"", major, minor, modified)
        self._record(stream, "TRAILER!!!", 0, (0, 0), b"", 0, 0, 0)

    @staticmethod
    def _record(stream, name, mode, owner, data, major, minor, modified):
        encoded = os.fsencode(name) + b"\0"
        links = 2 if stat.S_ISDIR(mode) else 1
        fields = (0, mode, owner[0], owner[1], links, modified, len(data), 0, 0, major, minor, len(encoded), 0)
        header = b"070701" + "".join(f"{value:08X}" for value in fields).encode() + encoded
        stream.write(header + b"\0" * (-len(header) % 4))
        stream.write(data + b"\0" * (-len(data) % 4))


def plan(tests):
    """What the first process of the machine reads: a number, a directory and an executable per line."""
    for test in tests:
        for path in (test.directory, test.executable):
            if "\t" in path or "\n" in path:
                raise Failure(f"a path with a tab or a line break cannot be in the plan of the machine: {path!r}")
    return "".join(f"{number}\t{test.directory}\t{test.executable}\n" for number, test in enumerate(tests, 1))


def source_files(repo):
    """The files of the source tree: what Git tracks, and what it would add."""
    try:
        listed = subprocess.run(["git", "-C", str(repo), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                                capture_output=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as error:
        raise Failure(f"cannot list the source tree of {repo} with git: {error}") from error
    names = {os.fsdecode(name) for name in listed.split(b"\0") if name}
    return sorted(name for name in names if os.path.lexists(os.path.join(repo, name)))


def link_tools(archive, *, bash, coreutils, busybox):
    """Link the shell and the core utilities where a build has them, and the machine's own tools apart."""
    for name in ("bin/sh", "bin/bash"):
        archive.link(name, f"{bash}/bin/bash")
    for name in sorted(os.listdir(Path(coreutils) / "bin")):
        archive.link(f"bin/{name}", f"{coreutils}/bin/{name}")
    # mount, ifconfig and poweroff, which the first process needs and a test must not find
    archive.link("kernel-tests/busybox", f"{busybox}/bin/busybox")


def write_image(path, *, repo, tests, programs, closure, bash, coreutils, busybox):
    """Write the boot image of the machine and return how many entries it holds."""
    archive = Archive()
    archive.file("init", source=INIT, mode=0o755)
    archive.file("kernel-tests/plan", plan(tests).encode())
    for name, text in ETC.items():
        archive.file(name, text.encode())
    for name in ("proc", "sys", "dev"):
        archive.directory(name)
    # as in a build, /tmp is a directory of the filesystem that holds the source tree: nothing is
    # mounted there, so a source tree under /tmp stays where it is
    archive.directory("tmp", mode=0o1777)
    # the kernel opens the console for its first process before anything is mounted
    archive.device("dev/console", 5, 1)
    archive.device("dev/null", 1, 3)
    for store_path in closure:
        archive.tree(store_path)
    link_tools(archive, bash=bash, coreutils=coreutils, busybox=busybox)
    # a build may write into its source tree, and so may a test
    for name in source_files(repo):
        source = Path(repo, name)
        target = str(source).lstrip("/")
        if source.is_symlink():
            archive.link(target, os.readlink(source), owner=BUILD_USER)
        elif source.is_dir():
            archive.directory(target, owner=BUILD_USER)
        else:
            archive.file(target, source=source, mode=0o755 if os.access(source, os.X_OK) else 0o644, owner=BUILD_USER)
    for executable in [test.executable for test in tests] + programs:
        archive.file(executable.lstrip("/"), source=executable, mode=0o755, owner=BUILD_USER)
    with open(path, "wb") as stream:
        archive.write(stream)
    return len(archive.entries)


def nix(repo, *arguments):
    command = ["nix", "--extra-experimental-features", "nix-command flakes", *arguments]
    try:
        return subprocess.run(command, cwd=repo, capture_output=True, text=True)
    except OSError as error:
        raise Failure(f"cannot run nix: {error}") from error


def store_path(repo, attribute):
    """Fetch an output of the pinned nixpkgs from the binary cache; None, after what nix said, when that fails."""
    # with no build jobs, what cannot be fetched is an error and not an hour of compiling a kernel
    done = nix(repo, "build", "--inputs-from", ".", "--max-jobs", "0", "--no-link", "--print-out-paths", f"nixpkgs#{attribute}^out")
    paths = done.stdout.split()
    if done.returncode != 0 or len(paths) != 1:
        sys.stderr.write(done.stderr)
        return None
    return Path(paths[0])


def closure(repo, paths):
    """The store paths that `paths` need to run, themselves included."""
    done = nix(repo, "path-info", "--recursive", *map(str, paths))
    if done.returncode != 0:
        raise Failure(f"cannot list what {' '.join(map(str, paths))} need:\n{done.stderr}")
    return sorted(set(done.stdout.split()))


def kernel_attribute(name):
    """`name` when it names a kernel package set of nixpkgs; it goes into a Nix expression."""
    if not re.fullmatch(r"linuxPackages(_[A-Za-z0-9_]+)?", name):
        raise Failure(f"{name!r} is not a kernel of nixpkgs: name one as linuxPackages_6_12, linuxPackages_latest, ...")
    return name


def same_kernels(paths):
    """The names that give the kernel of an earlier name, with that name: `paths` are their store paths."""
    first, same = {}, {}
    for name, path in paths.items():
        if path is not None and first.setdefault(path, name) != name:
            same[name] = first[path]
    return same


def kernels_of(named, reported):
    """The kernels of a run, in order, and those among them that only report."""
    if not named and not reported:
        named, reported = DEFAULT_KERNELS, REPORTING_KERNELS
    return [*named, *(name for name in reported if name not in named)], set(reported)


def executable_limit(asked, how):
    """The seconds that one test executable may take: what was asked for, or the usual for how the machine runs."""
    return asked if asked is not None else EXECUTABLE_LIMIT[how]


def acceleration(device=KVM):
    """How the machine is run, and with which processor: by the host's where this user may."""
    if os.access(device, os.R_OK | os.W_OK):
        return "kvm", "host"
    return "tcg,thread=multi", "max"


def emulator_command(emulator, *, kernel, image, console, results, cpus, memory_mb, limit, device=KVM):
    accelerator, cpu = acceleration(device)
    return [
        str(emulator), "-machine", "q35", "-accel", accelerator, "-cpu", cpu, "-smp", str(cpus), "-m", str(memory_mb),
        "-nodefaults", "-no-user-config", "-display", "none", "-monitor", "none", "-no-reboot",
        # the first serial port is the kernel's console, the second one carries the results
        "-serial", f"file:{console}", "-serial", f"file:{results}",
        "-kernel", str(kernel), "-initrd", str(image),
        # the kernel hands the words that it does not know to its first process
        "-append", f"console=ttyS0 loglevel=4 panic=-1 rdinit=/init kernel_tests_jobs={cpus} kernel_tests_limit={limit}",
    ]


@dataclass
class Block:
    """What the machine sent about one test executable."""
    status: int
    seconds: int
    lines: list


@dataclass
class Results:
    """The kernel that the machine ran, and the test executables that it reported, by their number."""
    release: str | None
    blocks: dict


def read_results(text):
    """Read what the machine wrote to its results port (scripts/kernel-tests-init.sh says what that is)."""
    results = Results(None, {})
    number = block = None
    for line in text.split("\n"):
        line = line.rstrip("\r")
        if line.startswith("| "):
            if block is not None:
                block.lines.append(line[2:])
            continue
        words = line.split(" ")
        if words[0] != MARKER:
            continue
        if words[1:2] == ["kernel"] and len(words) == 3:
            results.release = words[2]
        elif words[1:2] == ["result"] and len(words) == 5 and all(word.isdigit() for word in words[2:]):
            number, block = int(words[2]), Block(int(words[3]), int(words[4]), [])
        elif words[1:] == ["end", str(number)] and block is not None:
            # a block counts once the machine has sent all of it
            results.blocks[number] = block
            number = block = None
    return results


@dataclass
class Summary:
    """What one test executable did."""
    name: str
    status: int
    seconds: int
    passed: int
    failed: int
    ignored: int
    failed_tests: list
    excerpt: list


def summary(name, status, seconds, lines):
    """Sum up one test executable from its exit status and the lines it printed."""
    counts = dict.fromkeys(("passed", "failed", "ignored"), 0)
    for line in lines:
        if line.startswith("test result:"):
            for key in counts:
                found = re.search(rf"(\d+) {key}", line)
                counts[key] += int(found[1]) if found else 0
    failed_tests = [found[1] for line in lines if (found := re.fullmatch(r"test (.+) \.\.\. FAILED", line))]
    excerpt = []
    if status != 0:
        # what the failed tests said, or how an executable that never got to a result ended
        start = lines.index("failures:") if "failures:" in lines else max(0, len(lines) - 30)
        excerpt = [line[:300] for line in lines[start:start + 80] if line.strip()]
    return Summary(name, status, seconds, counts["passed"], counts["failed"], counts["ignored"], failed_tests, excerpt)


@dataclass
class Run:
    """What the tests did on one kernel. A run without problems has passed."""
    release: str | None
    passed: int
    failed: int
    ignored: int
    problems: list
    summaries: list = field(default_factory=list)
    seconds: int = 0
    acceleration: str = ""


def read_run(text, tests):
    """Judge a run from what the machine wrote to its results port."""
    results = read_results(text)
    summaries = [summary(test.name, block.status, block.seconds, block.lines)
                 for number, test in enumerate(tests, 1) if (block := results.blocks.get(number))]
    problems = []
    if results.release is None and not results.blocks:
        problems.append("the machine did not start: nothing came over its results port")
    elif len(summaries) < len(tests):
        missing = [test.name for number, test in enumerate(tests, 1) if number not in results.blocks]
        named = ", ".join(missing[:5]) + (f" and {len(missing) - 5} more" if len(missing) > 5 else "")
        problems.append(f"the machine did not finish: {len(summaries)} of {len(tests)} test executables reported; "
                        f"missing: {named}")
    for one in summaries:
        if one.status == 0:
            continue
        problems += [f"{one.name}: {test} failed" for test in one.failed_tests]
        # timeout reports a command that it stopped as 124 or as killed, by implementation and version
        if one.status == 124:
            problems.append(f"{one.name}: was stopped at its time limit after {one.seconds} s")
        elif one.status == 137:
            problems.append(f"{one.name}: was killed after {one.seconds} s (the time limit, or the machine ran out of memory)")
        elif not one.failed_tests:
            problems.append(f"{one.name}: ended with status {one.status}")
    passed = sum(one.passed for one in summaries)
    if not problems and passed == 0:
        problems.append("no test ran")
    return Run(results.release, passed, sum(one.failed for one in summaries), sum(one.ignored for one in summaries),
               problems, summaries)


def verdict(runs, report_only):
    """Whether the run as a whole passed: a kernel was run, and every one that must pass did."""
    gating = [name for name in runs if name not in report_only]
    return bool(runs) and all(runs[name] is not None and not runs[name].problems for name in gating)


def outcome(name, run, report_only):
    if run is None:
        text = "not available without building it"
    else:
        text = "failed" if run.problems else "passed"
    return f"{text} (reported only)" if name in report_only and text != "passed" else text


def markdown(runs, report_only, same=None):
    """The run as a Markdown table, with what went wrong under it.

    `same` names the kernels that were not run because an earlier name gave the same kernel.
    """
    lines = ["### Tests on other kernels", "",
             "| kernel | release | outcome | passed | failed | ignored | time |",
             "| --- | --- | --- | ---: | ---: | ---: | ---: |"]
    for name, run in runs.items():
        if run is None:
            lines.append(f"| `{name}` | | {outcome(name, run, report_only)} | | | | |")
        else:
            lines.append(f"| `{name}` | {run.release or ''} | {outcome(name, run, report_only)} | {run.passed} | {run.failed} "
                         f"| {run.ignored} | {run.seconds} s |")
    for name, first in (same or {}).items():
        release = runs[first].release if runs.get(first) is not None else None
        lines.append(f"| `{name}` | {release or ''} | the same kernel as `{first}` | | | | |")
    slow = sorted({name for name, run in runs.items() if run is not None and run.acceleration != "kvm"})
    if slow:
        lines += ["", "Without hardware virtualization, which is several times slower: " + ", ".join(f"`{name}`" for name in slow) + "."]
    for name, run in runs.items():
        if run is None or not run.problems:
            continue
        lines += ["", f"**`{name}`** ({run.release or 'no kernel reported'})", ""]
        lines += [f"- {problem}" for problem in run.problems]
        # the page of a job has a limit, and a kernel that breaks everything must not bury it
        printed = [one for one in run.summaries if one.excerpt]
        for one in printed[:5]:
            lines += ["", f"`{one.name}`:", "", "```", *one.excerpt, "```"]
        if len(printed) > 5:
            lines += ["", f"{len(printed) - 5} more test executables printed something: the log of the run has it."]
    return "\n".join(lines) + "\n"


def boot(command, results, *, start, stall, poll=1.0):
    """Run the machine until it powers itself off; None when it did, and else why it was stopped.

    A machine is stopped when nothing has come over its results port `start` seconds after it was
    started, or when nothing more has come for `stall` seconds.
    """
    try:
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL)
    except OSError as error:
        raise Failure(f"cannot run the emulator {command[0]}: {error}") from error
    with process:
        size, changed = 0, time.monotonic()
        while True:
            try:
                process.wait(timeout=poll)
                return None
            except subprocess.TimeoutExpired:
                pass
            now, sent = time.monotonic(), results.stat().st_size if results.exists() else 0
            if sent != size:
                size, changed = sent, now
            elif now - changed > (stall if size else start):
                process.kill()
                if size:
                    return f"the machine was stopped: it sent nothing for {stall} s"
                return f"the machine was stopped: nothing came from it within {start} s of its start"


def tail(path, count):
    try:
        return Path(path).read_text(errors="replace").splitlines()[-count:]
    except OSError:
        return []


def run_kernel(name, kernel, *, emulator, image, tests, work, cpus, memory_mb, limit):
    """Boot one kernel on the image and judge what its tests did."""
    console, results = work / f"console-{name}.log", work / f"results-{name}.log"
    for path in (console, results):
        path.unlink(missing_ok=True)
    how = acceleration()[0].split(",")[0]
    limit = executable_limit(limit, how)
    command = emulator_command(emulator, kernel=kernel / "bzImage", image=image, console=console, results=results,
                               cpus=cpus, memory_mb=memory_mb, limit=limit)
    started = time.monotonic()
    stopped = boot(command, results, start=START_LIMIT, stall=limit + RESULT_SLACK)
    run = read_run(results.read_text(errors="replace") if results.exists() else "", tests)
    run.seconds = round(time.monotonic() - started)
    run.acceleration = how
    if stopped:
        run.problems.insert(0, stopped)
    return run, console


def report(name, run, console, report_only):
    """Print what one kernel did, with what went wrong."""
    how = "with" if run.acceleration == "kvm" else "without"
    print(f"{name}, kernel {run.release or 'unknown'}: {outcome(name, run, report_only)} in {run.seconds} s {how} hardware "
          f"virtualization; {run.passed} tests passed, {run.failed} failed, {run.ignored} ignored", flush=True)
    for problem in run.problems:
        print(f"  {problem}")
    for one in run.summaries:
        if one.excerpt:
            print(f"  --- {one.name}")
            for line in one.excerpt:
                print(f"  | {line}")
    if run.problems and not run.summaries or any(problem.startswith("the machine") for problem in run.problems):
        print(f"  --- the end of the kernel's console ({console})")
        for line in tail(console, 40):
            print(f"  | {line}")
    sys.stdout.flush()


def parse(arguments):
    """Read the command line; a wrong one ends the script with the usage and status 2."""
    def positive(word):
        if not word.isdigit() or int(word) < 1:
            raise argparse.ArgumentTypeError(f"{word!r} is not a number above zero")
        return int(word)

    parser = argparse.ArgumentParser(prog="kernel-tests.py", description="Run the Nix sandbox test selection on other kernels.",
                                     epilog="The comment at the top of this script says more.")
    parser.add_argument("kernels", nargs="*", metavar="KERNEL", help="a kernel of nixpkgs that must pass, as linuxPackages_6_12")
    parser.add_argument("--report-only", action="append", default=[], metavar="KERNEL", help="a kernel that is reported and fails nothing")
    parser.add_argument("--cpus", type=positive, default=min(len(os.sched_getaffinity(0)), 8), metavar="N",
                        help="processors of the machine (default: those of this one, up to 8)")
    parser.add_argument("--memory", type=positive, default=MEMORY_MIB, metavar="MIB", help=f"memory of the machine (default: {MEMORY_MIB})")
    parser.add_argument("--limit", type=positive, metavar="SECONDS",
                        help=f"what one test executable may take (default: {EXECUTABLE_LIMIT['kvm']} with hardware "
                             f"virtualization, {EXECUTABLE_LIMIT['tcg']} without)")
    parser.add_argument("--summary", type=Path, metavar="FILE", help="append a Markdown table of the run to this file")
    parser.add_argument("--work", type=Path, default=ROOT / "target/kernel-tests", metavar="DIRECTORY",
                        help="where the image and the logs go (default: target/kernel-tests)")
    return parser.parse_args(arguments)


def main(arguments):
    options = parse(arguments)
    try:
        if platform.machine() != "x86_64":
            raise Failure(f"this machine is {platform.machine()}: the kernels are booted on x86-64 only")
        names, report_only = kernels_of([kernel_attribute(name) for name in options.kernels],
                                        [kernel_attribute(name) for name in options.report_only])
        options.work.mkdir(parents=True, exist_ok=True)
        if not shutil.which("nix"):
            raise Failure("nix is not installed: the kernels, the emulator and the tools of the image come from nixpkgs")
        tools = {}
        for attribute in ("bashNonInteractive", "coreutils", "busybox", EMULATOR):
            tools[attribute] = store_path(ROOT, attribute)
            if tools[attribute] is None:
                raise Failure(f"cannot fetch {attribute} of the pinned nixpkgs from the binary cache")
        kernels = {}
        for name in names:
            kernels[name] = store_path(ROOT, f"{name}.kernel")
            if kernels[name] is None and name not in report_only:
                raise Failure(f"cannot fetch the kernel {name} of the pinned nixpkgs from the binary cache, and none is built here")
        same = same_kernels(kernels)
        tests, programs = build(ROOT)
        image = options.work / "boot.cpio"
        guest = [tools["bashNonInteractive"], tools["coreutils"], tools["busybox"]]
        entries = write_image(image, repo=ROOT, tests=tests, programs=programs, closure=closure(ROOT, guest),
                              bash=guest[0], coreutils=guest[1], busybox=guest[2])
        print(f"{len(tests)} test executables in an image of {entries} entries and {image.stat().st_size / 2**20:.0f} MiB: "
              f"{image}", flush=True)
        runs = {}
        for name in names:
            if name in same:
                print(f"{name}: the same kernel as {same[name]} in the pinned nixpkgs, not run again", flush=True)
                continue
            if kernels[name] is None:
                runs[name] = None
                print(f"{name}: {outcome(name, None, report_only)}", flush=True)
                continue
            runs[name], console = run_kernel(name, kernels[name], emulator=tools[EMULATOR] / "bin/qemu-system-x86_64",
                                             image=image, tests=tests, work=options.work, cpus=options.cpus,
                                             memory_mb=options.memory, limit=options.limit)
            report(name, runs[name], console, report_only)
        if options.summary:
            with options.summary.open("a") as stream:
                stream.write(markdown(runs, report_only, same))
    except (Failure, OSError) as failure:
        print(f"error: {failure}", file=sys.stderr)
        return 2
    if os.environ.get("GITHUB_ACTIONS") == "true":
        # a kernel that fails nothing would otherwise be read by nobody
        for name in sorted(report_only & runs.keys()):
            if runs[name] is None or runs[name].problems:
                print(f"::warning title=Tests on {name}::{outcome(name, runs[name], report_only)}; the job summary says more")
    return 0 if verdict(runs, report_only) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
