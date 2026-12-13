"""Root-owned one-shot supervisor, baked into the AMI; never execute mailbox scripts."""

import argparse
import base64
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import errno
import io
import itertools
import json
import math
import os
from pathlib import Path
import pwd
import re
import signal
import socket
import stat
import struct
import subprocess
import threading
import time
import zipfile
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from benchmarks.run import load_manifest
from benchmarks import cache
from benchmarks.verification import METADATA_POLICY

from .common import (BINARIES, MAX_BINARY, MAX_RESULT, MAX_TRACES, RESERVE, SUITES, Budget, admission_contract, clients,
                     DIRECT_PROTOCOL, FULL_FILE_SET_SUITE, durable_worker_reserve, durable_plan_contract,
                     archive_name_supported, completed_status, digest, error_code, get_bytes, get_json,
                     measurement_contract, verification_contract, put_json, require, retry_io, retryable_io, timestamp,
                     validate_admission, validate_request, validate_window)
from .cache_client import SOCKET
from .maintenance import check_quiet
from .guest_security import check_ssm_absent
from .common import LARGE_SUITES, MATRIX_SUITES, matrix_contract, matrix_storage
from . import large_storage, other_storage, supervisor_notify
from .production_mailbox import MailboxPaths

ROOT = Path("/opt/rcp-benchmark")
STATE = Path("/run/rcp-benchmark")
DATA = Path("/mnt/rcp-benchmark")
UNIT = "rcp-measure"
DURABLE_STATE = Path("/var/lib/rcp-benchmark")
ASSIGNMENT_WAIT_SECONDS = 120
# the traces of a run are read and sent only while this is left of its time: what the results and
# the status had before there were traces to send first. A run that its allocation cut still has
# two or three minutes for them
TRACE_RESERVE = RESERVE
# files and directories read below the trace root: a run leaves some hundreds of trace segments
MAX_TRACE_ENTRIES = 4000
# the instance role's credentials last about six hours, and the SDK renews them from the instance
# metadata service when a request next needs them: for a longer run, at the upload of its results.
# The SDK asks that service once unless told otherwise, and one failed read there would cost the
# whole run its results
METADATA_ATTEMPTS = 5


def execute(argv, budget, **kwargs):
    return subprocess.run(argv, check=True, timeout=min(3600, budget.left(RESERVE)), **kwargs)


def prepare_storage(budget, uid, gid):
    large_storage.unused_targets(DATA)
    with ExitStack() as stack:
        disks, held = large_storage.open_disks(execute, budget, stack)
        selected = sorted(zip(disks, held), key=lambda value: value[0]["path"])[:2]
        # all four disks pass admission before any format; actions use the held devices
        for side, (_, (fd, number)) in zip(large_storage.SIDES, selected):
            mount = DATA / side
            large_storage.format_mount(fd, number, mount, budget, execute)
            os.chown(mount, uid, gid)
        large_storage.prepare_output(DATA, budget, uid, gid, execute)
        return [disk["path"] for disk, _ in selected]


class CacheHistory:
    """Keep bounded trusted observations even when the unprivileged peer disappears."""
    def __init__(self):
        self.lock = threading.Lock()
        self.events = []
        self.omitted = 0
        self.operations = 0

    def begin(self):
        with self.lock:
            self.operations += 1
            return self.operations

    def record(self, **event):
        with self.lock:
            if len(self.events) < 256:
                self.events.append(event)
            else:
                self.omitted += 1

    def snapshot(self):
        with self.lock:
            return {"events": list(self.events), "omitted": self.omitted, "operations": self.operations}


def handle_cache(connection, budget, uid, history=None):
    history = history if history is not None else CacheHistory()
    started = time.monotonic_ns()
    operation_id = history.begin()
    def record(**event):
        history.record(operation=operation_id,
                       elapsed_seconds=(time.monotonic_ns() - started) / 1_000_000_000, **event)
    stage, phases = "request", {}
    deadline = min(cache.deadline_after(60), started + int(budget.left(RESERVE) * 1_000_000_000))
    record(stage=stage, status="started")
    try:
        _, peer, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        require(peer == uid, "invalid cache peer")
        requested = cache.request_deadline(cache.receive(connection, deadline, cache.MAX_REQUEST))
        # the caller's deadline is not authority to extend the worker's reserve
        deadline = min(requested, cache.deadline_after(cache.MAX_BROKER_SECONDS),
                       time.monotonic_ns() + int(budget.left(RESERVE) * 1_000_000_000))
        for stage, operation in (("sync", os.sync),
                ("drop", lambda: Path("/proc/sys/vm/drop_caches").write_text("3\n"))):
            cache.remaining(deadline)
            budget.left(RESERVE)
            phase_started = time.monotonic_ns()
            record(stage=stage, status="started")
            operation()
            phases[stage] = (time.monotonic_ns() - phase_started) / 1_000_000_000
            record(stage=stage, status="returned", phase_seconds=phases[stage])
            # kernel sync/reclaim cannot be reliably cancelled by a socket timeout
            cache.remaining(deadline)
            budget.left(RESERVE)
        stage = "reply"
        result = {"version": cache.VERSION, "ok": True, "stage": stage, "phases_seconds": phases}
    except (OSError, ValueError) as error:
        result = {"version": cache.VERSION, "ok": False, "stage": stage,
                  "phases_seconds": phases, "error_type": type(error).__name__[:80]}
        if isinstance(error, OSError) and type(error.errno) is int and 0 <= error.errno <= 4095:
            result["errno"] = error.errno
        record(stage=stage, status="failed", error_type=result["error_type"])
    try:
        cache.send(connection, result, deadline, cache.MAX_REPLY)
        record(stage="reply", status="sent", ok=result["ok"])
    except (OSError, ValueError) as error:
        record(stage="reply", status="not-confirmed", error_type=type(error).__name__[:80])


def cache_server(budget, uid, history=None):
    server = socket.socket(socket.AF_UNIX)
    server.bind(SOCKET)
    os.chmod(SOCKET, 0o666)
    server.listen(2)
    server.settimeout(1)
    def serve():
        with server:
            while True:
                try:
                    budget.left(RESERVE)
                except TimeoutError:
                    return
                try:
                    connection, _ = server.accept()
                except socket.timeout:
                    continue
                with connection:
                    try:
                        handle_cache(connection, budget, uid, history)
                    except (OSError, ValueError, TimeoutError):
                        # failures before a request is decoded still leave a bounded record
                        if history is not None:
                            history.record(stage="request", status="not-confirmed")
    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return thread


# what the image provides for remote matrix cells, which run a private sshd on loopback
OPENSSH = ("--sshd", "/usr/sbin/sshd", "--ssh", "/usr/bin/ssh", "--ssh-keygen", "/usr/bin/ssh-keygen")
# and for reference cells, which copy with the cp and the rsync of the image
REFERENCE_TOOLS = ("--cp", "/usr/bin/cp", "--rsync", "/usr/bin/rsync")
ENVIRONMENT = ("--setenv=PATH=/opt/rcp-benchmark/bin:/usr/bin:/bin", "--setenv=PYTHONPATH=" + str(ROOT),
               "--setenv=LC_ALL=C", "--setenv=LANG=C")


def sandbox(seconds, file_limit, *, loopback=False, tracing=False):
    """Properties of the unprivileged measurement unit.

    The unit has a network of its own with nothing but a loopback device. A suite with remote
    cells may open IPv4 sockets on it, for a private sshd and for rcp's daemons; no other suite
    may open any network socket. A run that records traces may lock the memory its recorder
    maps: perf events have a buffer of two megabytes for each processor and each thread, far
    more than a unit may lock unless it is told, and a recorder that is refused one records
    less without saying so.
    """
    return {
        **({"LimitMEMLOCK": "infinity"} if tracing else {}),
        "User": "rcp-benchmark", "Group": "rcp-benchmark", "Type": "exec",
        "RuntimeMaxSec": str(max(1, int(seconds))), "TimeoutStopSec": "10",
        "KillMode": "control-group", "SendSIGKILL": "yes", "NoNewPrivileges": "yes",
        "CapabilityBoundingSet": "", "PrivateNetwork": "yes", "PrivateDevices": "yes",
        "ProtectSystem": "strict", "ProtectHome": "yes", "ProtectKernelTunables": "yes",
        "ProtectKernelModules": "yes", "ProtectControlGroups": "yes", "RestrictSUIDSGID": "yes",
        "RestrictNamespaces": "yes", "LockPersonality": "yes",
        "RestrictAddressFamilies": "AF_UNIX AF_INET" if loopback else "AF_UNIX",
        "MemoryMax": "180G", "TasksMax": "8192", "LimitNOFILE": "1048576",
        "LimitCORE": "0", "LimitFSIZE": file_limit, "UMask": "0077",
        "TemporaryFileSystem": "/tmp:size=64m,mode=1777 /var/tmp:size=64m,mode=1777",
        "ReadWritePaths": str(DATA), "InaccessiblePaths": "/root /home /var/lib/cloud",
        "WorkingDirectory": str(ROOT), "StandardOutput": "null", "StandardError": "null",
    }


def prepare_other_storage(cells, budget, uid, gid):
    """Prepare the storage beside the arrays that these cells measure on.

    A storage that cannot be prepared costs its own cells and no others: what went wrong is kept
    for the report, and the runner is told in place of the roots (`command`).
    """
    preparations = {"nfs": lambda: other_storage.prepare_nfs(DATA, STATE, budget, execute),
                    "memory": lambda: other_storage.prepare_memory(DATA, budget, uid, gid, execute),
                    "ebs": lambda: other_storage.prepare_ebs(DATA, budget, uid, gid, execute)}
    prepared = {}
    for kind in dict.fromkeys(matrix_storage(scenario) for _, scenario in cells):
        if kind in preparations:
            try:
                prepared[kind] = preparations[kind]()
            except Exception as error:
                prepared[kind] = {"error": error_detail(error)}
    return prepared


def unavailable(state):
    """Why a run has no roots on a storage, from what `error_detail` kept of the failure."""
    if state is None:
        return "the worker did not prepare this storage"
    error = state["error"]
    if "message" in error:
        what = error["message"]
    elif "command" in error and "returncode" in error:
        what = f"{error['command']} exited with status {error['returncode']}"
    elif "command" in error and "timeout" in error:
        what = f"{error['command']} did not finish"
    else:
        what = error["type"]
    return "the worker could not prepare this storage: " + what


def command(window, seconds, other=None, *, traces=False):
    """The measurement unit's command line.

    `other` is what `prepare_other_storage` returned, and `traces` whether the place for the
    traces of a suite that records them was prepared: without it such a suite measures all the same.
    """
    matrix = window["suite"] in MATRIX_SUITES
    contract = matrix_contract(window["suite"]) if matrix else measurement_contract(window["suite"])
    large = matrix or window["suite"] in LARGE_SUITES
    loopback = matrix and any(scenario == "remote" for _, scenario in contract["cells"])
    tracing = bool(matrix and traces and "trace" in contract)
    file_limit, timeout = "536870912", str(max(1, int(seconds)))
    source_storage, destination_storage = "c5d-local-ext4-source", "c5d-local-ext4-destination"
    if large:
        file_limit = "1073741824"
        source_storage, destination_storage = "c5d-raid0-ext4-source-v1", "c5d-raid0-ext4-destination-v1"
    argv = ["systemd-run", "--unit=" + UNIT, "--wait", "--quiet"]
    argv += ["--property=" + key + "=" + value
             for key, value in sandbox(seconds, file_limit, loopback=loopback, tracing=tracing).items()]
    argv += [*ENVIRONMENT,
             "--setenv=" + cache.WORKER_DEADLINE_ENV + "=" + str(time.monotonic_ns() + int(seconds * 1_000_000_000)),
             "--setenv=GITHUB_REPOSITORY=wykurz/rcp"]
    storage = ["--source-root", str(DATA / "source"), "--destination-root", str(DATA / "destination"),
               "--source-storage-id", source_storage, "--destination-storage-id", destination_storage,
               "--output", str(DATA / "output" / "results")]
    if matrix:
        # one build, a fixed hang-only limit per command and no verification; the allocation
        # reaches the runner only through the deadline above. CPU and memory are what rcp reports
        # about itself in its summary, so nothing wraps the copy commands
        argv += ["/usr/bin/python3", "-m", "benchmarks.matrix",
                 "--manifest", str(ROOT / "benchmarks/matrix-cases.json"), "--bin-dir", str(STATE / "candidate"),
                 "--cache", contract["cache_policy"], "--repetitions", str(contract["repetitions"]),
                 "--timeout", str(contract["timeout"]),
                 "--check-capacity", "--system-telemetry", "--purpose", contract["purpose"],
                 "--runner-label", contract["runner_label"], *storage]
        if loopback:
            argv += OPENSSH
        if "reference_limit" in contract:
            # the limit is the suite's, not the runner's default of the day
            argv += [*REFERENCE_TOOLS, "--reference-limit", str(contract["reference_limit"])]
        if tracing:
            # what a traced run records and may leave is the suite's to say, as the limit above is
            recorded = contract["trace"]
            argv += ["--trace-root", str(DATA / other_storage.TRACES), "--trace-scope", ",".join(recorded["scopes"]),
                     "--trace-max-size", str(recorded["max_size"]), "--trace-budget", str(recorded["budget"]),
                     "--trace-limit", str(recorded["limit"]), "--trace-grace", str(recorded["grace"])]
        # the storage beside the arrays that this suite measures on: where the supervisor put it,
        # or why there is none. Either way the cells there keep the names that identify them
        for kind in dict.fromkeys(matrix_storage(scenario) for _, scenario in contract["cells"]):
            if kind == "disks":
                continue
            state = (other or {}).get(kind)
            if state is not None and "error" not in state:
                for side in large_storage.SIDES:
                    argv += [f"--{kind}-{side}-root", str(DATA / other_storage.MOUNTS[kind][side])]
            else:
                argv += [f"--{kind}-unavailable", unavailable(state)]
            for side in large_storage.SIDES:
                argv += [f"--{kind}-{side}-storage-id", other_storage.STORAGE_IDS[kind][side]]
        for case, scenario in contract["cells"]:
            argv += ["--cell", case + ":" + scenario]
        return argv
    argv += ["--setenv=RCP_BENCH_BASELINE_COMMIT=" + window["baseline"], "/usr/bin/python3", "-m", "benchmarks.run",
             "--bin-dir", str(STATE / "candidate"), "--baseline-bin-dir", str(STATE / "baseline"),
             "--mode", "local", "--variant", "rcp-default",
             "--paired-seed", str(contract["paired_seed"]), "--repetitions", str(contract["repetitions"]),
             "--no-timings", "--local-resources", "--resource-time", "/usr/bin/time",
             "--purpose", contract["purpose"], "--cache", contract["cache_policy"],
             "--timeout", timeout,
             "--runner-label", contract["runner_label"], *storage]
    if large:
        verification = verification_contract(window["suite"])
        argv += ["--manifest", str(ROOT / "benchmarks/large-cases.json"),
                 "--streaming-verification", "--verification-workers", str(verification["workers"]),
                 "--verification-inline-bytes", str(verification["inline_bytes"]),
                 "--verification-read-bytes", str(verification["read_bytes"]),
                 "--verification-batch-depth", str(verification["batch_depth"]), "--check-capacity"]
        if verification["policy"] == METADATA_POLICY:
            argv += ["--verification-mode", "metadata-size"]
    if window["suite"] == FULL_FILE_SET_SUITE:
        argv += ["--system-telemetry"]
    for case in SUITES[window["suite"]]:
        argv += ["--case", case]
    return argv


def collect(output, metadata, budget):
    """Read held no-follow files after cgroup teardown; preserve bounded diagnostics."""
    archive = io.BytesIO()
    total, count, omitted = 0, 0, 0
    omissions = []
    # Reserve trusted metadata and its ZIP headers; every other entry is charged
    # both local and central headers, including its UTF-8 name, before writing.
    available = MAX_RESULT - 1024 * 1024
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    def omit(name, size, kept):
        nonlocal omitted
        omitted += 1
        if len(omissions) < 128:
            # a filesystem surrogate must not poison the trusted metadata JSON
            display_name = name.encode("utf-8", errors="backslashreplace").decode("utf-8")
            omissions.append(dict(name=display_name[:512], size=size, archived_bytes=kept))
    def priority(entry):
        return (entry.name not in ("results", "results.json", "summary.md"), entry.name)
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as result:
        def walk(fd, prefix):
            nonlocal total, count
            with os.scandir(fd) as entries:
                batch = list(itertools.islice(entries, 1001 - count))
            count += len(batch)
            require(count <= 1000, "result entry limit exceeded")
            for entry in sorted(batch, key=priority):
                name = entry.name
                budget.left(60)
                member = prefix + name
                # this snapshot only filters entries that need no content read.
                # opened files still pass the held-descriptor checks below.
                observed = entry.stat(follow_symlinks=False)
                if (not archive_name_supported(member)
                        or not (stat.S_ISREG(observed.st_mode) or stat.S_ISDIR(observed.st_mode))):
                    omit(member, observed.st_size, 0)
                    continue
                try:
                    child = os.open(name, flags, dir_fd=fd)
                except OSError as error:
                    if error.errno not in (errno.ELOOP, errno.ENXIO):
                        raise
                    omit(member, entry.stat(follow_symlinks=False).st_size, 0)
                    continue
                try:
                    info = os.fstat(child)
                    if stat.S_ISDIR(info.st_mode):
                        # do not enter a directory whose children cannot be archived
                        if archive_name_supported(member + "/_"):
                            walk(child, member + "/")
                        else:
                            omit(member, info.st_size, 0)
                        continue
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        omit(member, info.st_size, 0)
                        continue
                    overhead = 76 + 2 * len(member.encode("utf-8"))
                    remaining = max(0, available - total - overhead)
                    limit = min(1024 * 1024, remaining) if name.endswith(".log") else remaining
                    if info.st_size > limit and not name.endswith(".log") or limit == 0:
                        omit(member, info.st_size, 0)
                        continue
                    with os.fdopen(os.dup(child), "rb") as stream:
                        if info.st_size > limit:
                            # Logs retain their head and tail; the omission manifest
                            # makes this explicit, including the original size.
                            head = limit // 2
                            data = stream.read(head)
                            stream.seek(info.st_size - (limit - head))
                            data += stream.read(limit - head)
                            omit(member, info.st_size, len(data))
                        else:
                            data = stream.read(limit + 1)
                            require(len(data) <= limit, "result grew beyond byte limit")
                    total += overhead + len(data)
                    result.writestr(member, data)
                finally:
                    os.close(child)
        if output is not None:
            try:
                fd = os.open(output, flags | os.O_DIRECTORY)
            except FileNotFoundError:
                fd = None
            if fd is not None:
                try:
                    # Candidate names cannot duplicate trusted worker.json.
                    walk(fd, "benchmark/")
                finally:
                    os.close(fd)
        record = dict(metadata)
        if omitted:
            record.update(omitted_or_truncated=omissions, omitted_or_truncated_count=omitted)
        encoded = json.dumps(record, indent=2).encode()
        require(len(encoded) < 1024 * 1024 - 256, "worker metadata limit exceeded")
        result.writestr("worker.json", encoded)
    data = archive.getvalue()
    require(len(data) <= MAX_RESULT, "archive byte limit exceeded")
    return data


class Bounded(io.BytesIO):
    """The bytes of an upload, which can be read only while a share of the worker's time is left.

    A request has no limit on how long it lasts while bytes keep moving, so a path to S3 that
    trickles would take the time of whatever is sent after it. Reading into that share ends
    the request with a TimeoutError instead.
    """

    def __init__(self, data, budget, reserve):
        super().__init__(data)
        self._budget, self._reserve = budget, reserve

    def read(self, size=-1):
        self._budget.left(self._reserve)
        return super().read(size)

    def read1(self, size=-1):
        self._budget.left(self._reserve)
        return super().read1(size)

    def readinto(self, buffer):
        self._budget.left(self._reserve)
        return super().readinto(buffer)


def collect_traces(root, budget):
    """Archive what the traced runs left below the trace root; return the archive and what it holds.

    The files are read as the results are: only after every process of the candidate is gone,
    through held descriptors, and nothing is followed. A plain file with one name is taken, in
    the order of the paths, until the archive would pass what one object holds; whatever is
    left out is named. No more entries are read than a run could leave: a root with more is
    read so far, and the listing says that it was cut. The segments are compressed already, so
    they are stored as they are.
    """
    archive = io.BytesIO()
    files = size = total = seen = omitted = 0
    omissions, cut = [], False
    # the end of an archive that has grown past four gigabytes
    available = MAX_TRACES - 128
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK

    def omit(name, bytes_):
        nonlocal omitted
        omitted += 1
        if len(omissions) < 128:
            omissions.append(dict(name=name.encode("utf-8", errors="backslashreplace").decode("utf-8")[:512], size=bytes_))

    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as result:
        def walk(fd, prefix):
            nonlocal files, size, total, seen, cut
            allowed = MAX_TRACE_ENTRIES - seen
            with os.scandir(fd) as entries:
                batch = list(itertools.islice(entries, allowed + 1))
            if len(batch) > allowed:
                # more than is read: which entries of the directory these are is the kernel's order
                cut, batch = True, batch[:allowed]
            seen += len(batch)
            for entry in sorted(batch, key=lambda entry: entry.name):
                budget.left(TRACE_RESERVE)
                member = prefix + entry.name
                observed = entry.stat(follow_symlinks=False)
                if (not archive_name_supported(member)
                        or not (stat.S_ISREG(observed.st_mode) or stat.S_ISDIR(observed.st_mode))):
                    omit(member, observed.st_size)
                    continue
                try:
                    child = os.open(entry.name, flags, dir_fd=fd)
                except OSError as error:
                    if error.errno not in (errno.ELOOP, errno.ENXIO):
                        raise
                    omit(member, observed.st_size)
                    continue
                try:
                    info = os.fstat(child)
                    if stat.S_ISDIR(info.st_mode):
                        walk(child, member + "/")
                        continue
                    needed = info.st_size + 128 + 2 * len(member.encode("utf-8"))
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or total + needed > available:
                        omit(member, info.st_size)
                        continue
                    with os.fdopen(os.dup(child), "rb") as stream, \
                            result.open(zipfile.ZipInfo(member), "w", force_zip64=True) as stored:
                        left = info.st_size
                        while left:
                            block = stream.read(min(left, 4 * 1024 * 1024))
                            if not block:
                                break
                            stored.write(block)
                            left -= len(block)
                    files, size, total = files + 1, size + info.st_size - left, total + needed
                finally:
                    os.close(child)
        try:
            fd = os.open(root, flags | os.O_DIRECTORY)
        except FileNotFoundError:
            fd = None
        if fd is not None:
            try:
                walk(fd, "")
            finally:
                os.close(fd)
    listed = dict(files=files, file_bytes=size)
    if omitted:
        listed.update(omitted=omissions, omitted_count=omitted)
    if cut:
        listed["cut"] = True
    data = archive.getvalue()
    require(len(data) <= MAX_TRACES, "trace archive byte limit exceeded")
    return data, listed


def publish_traces(s3, bucket, root, budget, paths):
    """Send the traces of a run as one object and say what was sent; a failure costs the traces alone.

    They go before the results, whose metadata says what became of them, and only while the
    time that the results and the status are given is still there: the upload itself is cut
    when it reaches into that time.
    """
    try:
        # a mailbox that is no instance's own has no place for traces: nothing is read for it
        key = paths.traces
        data, listed = collect_traces(root, budget)
        if not listed["files"]:
            return listed
        put_report_object(s3, bucket, key, data, "application/zip", budget, paths, reserve=TRACE_RESERVE, bounded=True)
        return dict(listed, key=key, bytes=len(data), sha256=digest(data))
    except Exception as error:
        return dict(error=error_detail(error))


def stop_unit():
    # successful transient units can already have been unloaded by systemd
    subprocess.run(["systemctl", "stop", UNIT], timeout=30, check=False,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    state = subprocess.check_output(["systemctl", "show", UNIT, "--property=ActiveState", "--value"],
                                    timeout=10, text=True).strip()
    require(state in ("inactive", "failed"), "candidate service is still active")
    events = Path("/sys/fs/cgroup/system.slice/" + UNIT + ".service/cgroup.events")
    require(not events.exists() or "populated 0" in events.read_text().splitlines(),
            "candidate cgroup still contains processes")


class DeadlineExpired(BaseException):
    """Escape SDK/socket Exception handlers at the worker's absolute deadline."""


def expired(signum, frame):
    raise DeadlineExpired("absolute worker deadline exhausted")


def error_detail(error):
    # Supervisor-built command names and numeric outcomes are safe to retain.
    # Never copy argv, subprocess output, or transport request/response bodies.
    result = {"type": type(error).__name__[:128]}
    if isinstance(error, ValueError):
        result["message"] = str(error)[:512]
    if isinstance(error, (subprocess.CalledProcessError, subprocess.TimeoutExpired)):
        if isinstance(error.cmd, (list, tuple)) and error.cmd and isinstance(error.cmd[0], str):
            result["command"] = Path(error.cmd[0]).name[:128]
        if isinstance(error, subprocess.CalledProcessError):
            result["returncode"] = error.returncode
        elif isinstance(error.timeout, (int, float)) and math.isfinite(error.timeout):
            result["timeout"] = error.timeout
    code = error_code(error)
    if isinstance(code, str):
        result["code"] = code[:128]
    return result


def put_report_object(s3, bucket, key, data, content_type, budget, paths, *, reserve=0, bounded=False):
    """Preserve expected bytes after an ambiguous create; the collector proves delivery.

    `bounded` also holds the sending of the bytes to the time outside `reserve`, for an object
    large enough to take the time of what follows it.
    """
    ambiguous = False
    checksum = {"ChecksumSHA256": base64.b64encode(bytes.fromhex(digest(data))).decode("ascii")} if paths.scoped else {}
    def put():
        nonlocal ambiguous
        try:
            return s3.put_object(Bucket=bucket, Key=key, Body=Bounded(data, budget, reserve) if bounded else data,
                                 ContentType=content_type, **paths.write_conditions, **checksum)
        except Exception as error:
            if paths.scoped and ambiguous and error_code(error) in ("PreconditionFailed", "412"):
                # a retry cannot distinguish our committed write from another writer.
                # retain the expected digest; only independent collection can certify it.
                return None
            if retryable_io(error):
                ambiguous = True
            raise
    return retry_io(put, budget, reserve=reserve)


def publish_report(s3, bucket, output, metadata, status, budget, *, paths=MailboxPaths.legacy()):
    """Attempt bounded archives independently, then always attempt terminal status."""
    data = None
    for index, candidate_output in enumerate((output, None)):
        metadata["status"] = status.copy()
        try:
            data = collect(candidate_output, metadata, budget)
            break
        except Exception as error:
            field = "collection_error" if index == 0 else "fallback_error"
            status.update(success=False, **{field: error_detail(error)})
    if data is not None:
        try:
            put_report_object(s3, bucket, paths.results, data, "application/zip", budget, paths, reserve=30)
            status["sha256"] = digest(data)
        except Exception as error:
            status.update(success=False, upload_error=error_detail(error))
    # DeadlineExpired escapes both archive handlers. Ordinary archive failures
    # never prevent status publication; exhausted status retries power off.
    if paths.scoped:
        put_report_object(s3, bucket, paths.status, json.dumps(status).encode(), "application/json", budget, paths)
    else:
        retry_io(lambda: put_json(s3, bucket, paths.status, status), budget)


class NoMetadataRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, target):
        return None


def instance_identity(budget):
    """Read only the instance ID through IMDSv2, without proxy or credential access."""
    opener = build_opener(ProxyHandler({}), NoMetadataRedirect())
    endpoint = "http://169.254.169.254/latest/"
    request = Request(endpoint + "api/token", method="PUT",
                      headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"})
    with opener.open(request, timeout=min(2, budget.left(5))) as response:
        token = response.read(4097)
    require(0 < len(token) <= 4096 and all(32 < byte < 127 for byte in token), "invalid IMDSv2 token")
    request = Request(endpoint + "meta-data/instance-id",
                      headers={"X-aws-ec2-metadata-token": token.decode("ascii")})
    with opener.open(request, timeout=min(2, budget.left(5))) as response:
        identity = response.read(65).decode("ascii")
    require(re.fullmatch(r"i-[0-9a-f]{17}", identity), "invalid IMDS instance identity")
    return identity


def durable_window(s3, bucket, identity, budget, *, paths=MailboxPaths.legacy()):
    """Wait briefly for this instance's assignment; stale mail cannot admit any work."""
    require(not paths.scoped or paths.instance_id == identity, "mailbox and worker instance differ")
    while True:
        budget.left(5)
        try:
            value = retry_io(lambda: get_json(s3, bucket, paths.window), budget, reserve=5)
        except Exception as error:
            # without ListBucket, a missing fixed key is reported as AccessDenied
            # exhausted transient read retries may poll again, but only under the
            # original assignment budget and alarm; no new deadline is created
            if error_code(error) not in ("NoSuchKey", "404", "AccessDenied", "403") and not retryable_io(error):
                raise
        else:
            require(isinstance(value, dict), "invalid durable mailbox window")
            if value.get("protocol") == DIRECT_PROTOCOL and value.get("instance_id") == identity:
                return value
        time.sleep(min(3, budget.left(5)))


def consume_durable_assignment(window):
    """Persist one-shot admission on the root disk, so reboot cannot replay the same worker."""
    DURABLE_STATE.mkdir(mode=0o700, exist_ok=True)
    directory = os.open(DURABLE_STATE, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(directory)
        require(info.st_uid == os.geteuid() and not stat.S_IMODE(info.st_mode) & 0o077,
                "durable state directory is not private to the supervisor")
        descriptor = os.open("durable-started.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                             0o600, dir_fd=directory)
        with os.fdopen(descriptor, "w") as output:
            keys = ("protocol", "run", "instance_id", "launch_at", "deadline")
            if window["protocol"] == DIRECT_PROTOCOL:
                keys += ("attempt_id", "attempt_started_at")
            json.dump({key: window[key] for key in keys}, output)
            output.flush()
            os.fsync(output.fileno())
        os.fsync(directory)
    finally:
        os.close(directory)


def supervisor_notifier(budget):
    return supervisor_notify.Notifier(budget) if os.environ.get("NOTIFY_SOCKET") else None


def extend_supervisor_runtime(window, request, identity, budget, notifier):
    """Send one finite extension only after consuming a fully instance-bound assignment."""
    # the plan, not a suite name, says whether this run needs more than the initial bound
    contract = durable_plan_contract(window["plan"])
    if contract.get("runtime_profile") is None:
        return None
    require(os.geteuid() == 0, "supervisor runtime extension requires root")
    validate_window(window, minimum=0)
    validate_request(request, window)
    # a plan with a runtime profile runs for exactly the time its contract allows, no other
    require(window["protocol"] == DIRECT_PROTOCOL and window["instance_id"] == identity
            and window["runtime_seconds"] == contract["max_runtime"] and notifier is not None,
            "supervisor extension lacks exact instance/runtime/notification binding")
    microseconds = notifier.extend(budget, maximum_seconds=window["runtime_seconds"],
                                   shutdown_seconds=window["plan"]["shutdown_reserve_seconds"])
    return dict(extension_usec=microseconds, barrier_processed=True,
                note="finite same-main-PID notification; initial three-hour property remains unchanged")



def run(s3, bucket, *, direct=False, production_account=None, region=None):
    require(production_account is None or direct, "production mailbox requires direct launch mode")
    protocol = DIRECT_PROTOCOL if direct else None
    bounded = direct
    # A failed initial control read has no trustworthy run identity to report.
    # Bound it anyway; an uncaught failure powers off via the supervisor unit.
    started = datetime.now(timezone.utc)
    budget = Budget(started + timedelta(seconds=ASSIGNMENT_WAIT_SECONDS if bounded else 60))
    signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, budget.left())
    notifier = supervisor_notifier(budget)
    if notifier is not None:
        # Type=notify must become ready before potentially blocking assignment IO.
        notifier.ready(budget)
    identity = instance_identity(budget) if bounded else None
    paths = MailboxPaths.for_instance(production_account, region, identity) if production_account is not None \
        else MailboxPaths.legacy()
    window = durable_window(s3, bucket, identity, budget, paths=paths) if bounded else \
        retry_io(lambda: get_json(s3, bucket, paths.window), budget, reserve=5)
    require(isinstance(window, dict), "invalid worker window")
    require(window.get("protocol") == protocol, "worker launch protocol mismatch")
    # Trust no retained metadata or extended alarm until the complete window is
    # validated. Late valid windows still reach the admission failure report.
    deadline = validate_window(window, minimum=0)
    budget = Budget(deadline, ceiling_seconds=durable_plan_contract(window["plan"])["max_runtime"],
                    plan=window["plan"]) if bounded else Budget(deadline)
    signal.setitimer(signal.ITIMER_REAL, budget.left())
    status = completed_status(window["run"])
    metadata = {"window": window, "worker_started_at": timestamp(started)}
    cache_history = CacheHistory()
    if bounded:
        metadata.update(guest_instance_id=identity, timing_basis=durable_plan_contract(window["plan"])["timing_basis"],
                        runtime_origin="attempt_started_at")
    stopped = True
    # whether the place for the traces of a suite that records them was prepared
    traced = False
    try:
        request = retry_io(lambda: get_json(s3, bucket, paths.request), budget, reserve=RESERVE)
        validate_request(request, window)
        validate_admission(window, window=True)
        metadata["request"] = request
        worker_reserve = durable_worker_reserve(window["plan"]) if bounded else \
            admission_contract(window["suite"])["worker"]
        if bounded:
            consume_durable_assignment(window)
            extension = extend_supervisor_runtime(window, request, identity, budget, notifier)
            if extension is not None:
                metadata["supervisor_runtime"] = extension
        def admit_storage():
            remaining = budget.left()
            metadata["admission"] = {"checked_at": timestamp(datetime.now(timezone.utc)),
                "remaining_seconds": round(remaining, 3), "required_seconds": worker_reserve,
                "accepted": remaining >= worker_reserve}
            if remaining < worker_reserve:
                raise TimeoutError("suite worker admission deadline exhausted")
        admit_storage()
        metadata["guest_security"] = check_ssm_absent(
            timeout=lambda maximum: min(maximum, budget.left(RESERVE)))
        metadata["harness_revision"] = (ROOT / "revision.txt").read_text().strip()
        # what was prepared beside the arrays, for a suite that measures there
        other = {}
        STATE.mkdir(mode=0o755, exist_ok=False)
        account = pwd.getpwnam("rcp-benchmark")
        metadata["apt_units"] = check_quiet(lambda argv, *, timeout: subprocess.run(
            argv, check=True, text=True, capture_output=True,
            timeout=min(timeout, budget.left(RESERVE))).stdout)
        # a plan names what its suite runs; a window from before plans has the first three tools
        for key in durable_plan_contract(window["plan"])["binaries"] if bounded else BINARIES:
            data = retry_io(lambda: get_bytes(s3, bucket, paths.binary(key), MAX_BINARY), budget, reserve=RESERVE)
            require(digest(data) == request["sha256"][key], "binary digest mismatch")
            path = STATE / key
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(data)
            path.chmod(0o555)
        if window["suite"] in LARGE_SUITES or window["suite"] in MATRIX_SUITES:
            manifest = load_manifest(ROOT / ("benchmarks/matrix-cases.json" if window["suite"] in MATRIX_SUITES
                                             else "benchmarks/large-cases.json"))
            cases = {case["id"]: case for case in manifest["cases"]}
            case_ids = SUITES[window["suite"]]
            require(all(case_id in cases for case_id in case_ids), "suite case is missing from the large manifest")
            selected = tuple(cases[case_id] for case_id in case_ids)
            cells = matrix_contract(window["suite"])["cells"] if window["suite"] in MATRIX_SUITES else ()
            if cells:
                # the arrays hold what is kept on them, which the mounts of the network filesystem
                # show too; a file set in memory or on the volumes is not theirs to fit
                selected = tuple(case for case in selected if any(
                    matrix_storage(scenario) in ("disks", "nfs") for case_id, scenario in cells
                    if case_id == case["id"]))
            admit_storage()
            metadata["storage"] = large_storage.prepare(DATA, selected[0] if len(selected) == 1 else selected,
                budget, account.pw_uid, account.pw_gid, execute)
            other = prepare_other_storage(cells, budget, account.pw_uid, account.pw_gid)
            if other:
                metadata["other_storage"] = other
            if cells and "trace" in matrix_contract(window["suite"]):
                # traces are an aid: a run that has no place for them measures all the same
                try:
                    metadata["trace_storage"] = other_storage.prepare_traces(
                        DATA, budget, account.pw_uid, account.pw_gid, execute)
                    traced = True
                except Exception as error:
                    metadata["trace_storage"] = {"error": error_detail(error)}
        else:
            admit_storage()
            metadata["disks"] = prepare_storage(budget, account.pw_uid, account.pw_gid)
        cache_server(budget, account.pw_uid, cache_history)
        try:
            stopped = False
            argv = command(window, budget.left(RESERVE), other, traces=traced)
            metadata["command_timeout_seconds"] = int(argv[argv.index("--timeout") + 1])
            completed = subprocess.run(argv, timeout=budget.left(RESERVE) + 15, check=False)
            status["success"] = completed.returncode == 0
            metadata["service_returncode"] = completed.returncode
        except Exception as error:
            status["error"] = error_detail(error)
        finally:
            # Keep the measurement outcome even when stopping independently fails.
            try:
                stop_unit()
                stopped = True
            except Exception as error:
                status.update(success=False, stop_error=error_detail(error))
        # No disk traversal for cleanup: instance store dies with the instance.
    except Exception as error:
        status.update(success=False, error=error_detail(error))
    # Never read candidate-owned paths until all descendants are gone. Failed
    # teardown still reports the trusted outcome without touching those paths.
    metadata["cache_control"] = cache_history.snapshot()
    if stopped and traced:
        metadata["traces"] = publish_traces(s3, bucket, DATA / other_storage.TRACES, budget, paths)
    publish_report(s3, bucket, DATA / "output" if stopped else None, metadata, status, budget, paths=paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--region", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--direct", action="store_true", help="require an immutable attempt-bound direct assignment")
    parser.add_argument("--production-account", help="use this account and the IMDS instance ID for an isolated mailbox")
    args = parser.parse_args()
    require(args.production_account is None or args.direct, "production mailbox requires --direct")
    require(os.geteuid() == 0, "supervisor requires root")
    os.chdir(ROOT)
    os.environ.setdefault("AWS_METADATA_SERVICE_NUM_ATTEMPTS", str(METADATA_ATTEMPTS))
    if args.production_account is None:
        run(clients(args.region)["s3"], args.bucket, direct=args.direct)
    else:
        run(clients(args.region)["s3"], args.bucket, direct=args.direct,
            production_account=args.production_account, region=args.region)


if __name__ == "__main__":
    main()
