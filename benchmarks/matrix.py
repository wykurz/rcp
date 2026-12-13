"""Performance-only benchmark matrix: independent cells, hang-only timeouts, no verification.

A cell is one file set copied under one scenario. Each cell records its own
outcome, so a failed or hung cell never stops the others, and a cell that the
allocation leaves no time for is reported as not run rather than failed. A copy
counts when the command exits zero and its own summary reports the expected
transfer counts; trees are never walked or hashed. Correctness is covered
elsewhere; this runner only measures.

The `local` scenario copies between two directories. The `remote` scenario makes
the same copy through rcp's remote path on one host: rcp starts a source and a
destination rcpd over SSH, on a private sshd that this runner owns and that
listens on IPv4 loopback only (benchmarks/private_sshd.py). The time measured is
the rcp command's, as for a local copy.

Six more scenarios time the other tools: `local-rcmp`, `local-rlink` and
`local-rrm` after local copies, and the same three with `remote-` after remote
ones. A tool cell makes no copies of its own: each of its runs follows one copy
of the cell it is named after, of the same file set, and works on the tree that
copy has just written. rcmp compares it with the source by file size, rlink
hard-links it into a new tree beside it, and rrm removes it, in that order. No
cache is dropped for a tool: it finds whatever the copy left in memory. A run
counts as a copy does, on its exit status and the counts of its own summary.

Three more copy scenarios keep their trees elsewhere, and each has its three tool
scenarios as the others do. `nfs` copies between two mounts that show the run's
two roots: every operation then costs a request to a server. The file set is
generated and the trees are cleared through the direct paths; only what is
measured goes through the mounts. There a cache is dropped before every tool run
too, since what the client still remembers decides how many requests a tool
sends. `memory` copies between two roots of its own that live in memory, where no
cache is dropped at all. `ebs` copies between two roots of its own on two network
volumes, which answer a limited number of requests in a second: whatever the
cache does not hold costs one. There too a cache is dropped before every tool
run, or a tool would find the copy in memory and measure the memory. A file set
is generated once, so its cells share the disks (`local`, `remote`, `nfs`), are
all `memory` or are all `ebs`. The runner is given these mounts and roots and
makes none. A run that was given a reason in their place (`--nfs-unavailable`,
`--memory-unavailable`, `--ebs-unavailable`) fails the cells there with it and
measures the rest.

Nine more scenarios copy a file set with another tool, for reference: `local-cp`, `nfs-cp`,
`memory-cp` and `ebs-cp` with `cp -a`, and `local-rsync`, `remote-rsync`, `nfs-rsync`,
`memory-rsync` and `ebs-rsync` with `rsync -a`. Such a cell stands beside the copy cell it is
named after, which comes before it: the same file set between the same roots, with a cache
dropped before each copy where one is dropped before rcp's. cp copies between two directories of
one host. So does rsync, and beside remote copies it pulls the file set through the private
sshd, which starts the same rsync there. Neither tool says what it copied or what it used, so a
copy of theirs counts on its exit status alone and has no figures. On some file sets these tools
take many times what rcp takes, and how many times is not worth hours: a copy of theirs gets ten
times the median of rcp's copies in the cell beside it (`--reference-limit`), in place of the
fixed limit of every other command. One that is cut off there ends its cell as timed out and is
not repeated.

A run that has an rrm cell clears every tree with that rrm, as a user of the
tools would: what rlink made, a file set that is done with, a copy that no rrm
cell follows. Such a removal is not measured. Should rrm fail at one, `rm -rf`
clears that tree and every later one, so a build with a broken rrm cannot leave
the copies after it without space; the record says so (`rrm_fallback`). A run
without an rrm cell has no rrm and removes with `rm -rf`.

CPU time, peak memory, context switches and page faults are what a command
reports about itself: each copy and each tool run is asked for its summary as
JSON (--output-format=json), which carries exact figures for the process and,
after a remote copy, for the source and the destination rcpd. No wrapper runs
the commands, and only a command's duration is measured from outside. A build
from before rcp had the option is timed all the same: its transfer counts are
read from the text summary, and it has no figures.

A run that is given a place for them (`--trace-root`) also records traces: once a copy cell
and the tool cells on its copies are done, it makes one more copy with rcp's dial9 recorder on
(`--dial9-trace`), and each tool whose cell completed runs once more on that copy, recording
too. These traced runs are no measurements. They come after the ones that are, are no copy of
any cell, and whatever becomes of one is noted in the `trace` of its cell and changes no
outcome. One counts when its command exits zero: what its trace holds is for the reader of
the trace to see. It gets three times what the slowest command of its cell took and two
minutes to finish its trace (`--trace-limit`, `--trace-grace`), not the limit that catches
hangs: the cells after it are still to be measured. Each process leaves a directory of trace segments below the trace root, under
the file set and the scenario, of at most `--trace-max-size` bytes; a run stops recording
once its traces have filled `--trace-budget`. A cell of cp or rsync has no trace, and neither
has a cell that did not complete or a build from before the option.

The results are saved after every step, so a run that is stopped keeps the cells
it finished. Once the allocation has ended nothing more is removed: clearing
millions of files could outlast the time that is left, and the worker's storage
goes away with the machine. Command logs are cut to a bounded head and tail, so
one failing copy cannot fill a small output directory and take the results of
the other cells with it.
"""

import argparse
import copy
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import uuid

from benchmarks import cache, capacity, measurements, nfs_rpc, operations, private_sshd, run, strict_json, telemetry, work_progress
from benchmarks.signals import SignalCancellation
from benchmarks.verification import SUMMARY_POLICY

SCHEMA = "rcp-benchmark-matrix-v1"
POLICY = SUMMARY_POLICY
VARIANT = "rcp-default"
# the scenarios that copy a file set, and where each keeps its trees
STORAGE = {"local": "disks", "remote": "disks", "nfs": "nfs", "memory": "memory", "ebs": "ebs"}
COPIES = tuple(STORAGE)
# the storage a run is given roots for beside its two disks, and where the file sets of each are
# generated and cleared: `nfs` shows the disks' own roots through mounts, `memory` and `ebs` have
# their own
STORAGES = ("nfs", "memory", "ebs")
HOME = {"disks": "disks", "nfs": "disks", "memory": "memory", "ebs": "ebs"}
# where a cache is dropped before a tool run as before a copy, and where none is dropped at all
COLD_TOOLS = ("nfs", "ebs")
UNCACHED = ("memory",)
# the storage whose two roots are devices of their own: a mount shows the disks, and nothing in
# memory is a device
DEVICES = ("ebs",)
# the longest reason a run may be given for storage it has no roots on
MESSAGE_LIMIT = 1024
# what each of the other tools runs on a copy, in the order the tools run. `operands` names the
# trees of the command: the `source` of the copy, the `copy` itself, and a new `tree` beside the
# copy for a tool that makes one. `counts` are the figures of the tool's summary that must equal
# the file set's files or directories, by their dotted names. The tool that `removes` the copy
# is last.
TOOL_RUNS = {
    "rcmp": dict(variant=dict(id="rcmp-size", description="rcmp of the source and its copy, by file size",
                              tool="rcmp", args=["--summary", "--quiet", "--metadata-compare=f:size"], processes=1),
                 operands=("source", "copy"),
                 counts={"mismatch.file.same": "files", "mismatch.dir.same": "directories"}, removes=False),
    "rlink": dict(variant=dict(id="rlink-default", description="rlink of the copy into a new tree",
                               tool="rlink", args=["--summary"], processes=1),
                  operands=("copy", "tree"),
                  counts={"hard_links_created": "files", "copy_summary.directories_created": "directories"},
                  removes=False),
    "rrm": dict(variant=dict(id="rrm-default", description="rrm of the copy", tool="rrm", args=["--summary"],
                             processes=1),
                operands=("copy",), counts={"files_removed": "files", "directories_removed": "directories"},
                removes=True),
}


def _tool_cells(copies):
    """The scenarios of the tool cells that follow copies of the given scenarios.

    A tool cell is named after the copies it `follows` and its `tool`, as `local-rrm`, and runs
    what that tool runs after any copy.
    """
    return {followed + "-" + tool: dict(run, tool=tool, follows=followed)
            for followed in copies for tool, run in TOOL_RUNS.items()}


TOOLS = _tool_cells(COPIES)
# what each of the tools that copy a file set for reference runs, and the copy cells that its own
# can stand `beside`: cp copies between two directories of one host, and rsync also pulls from one
REFERENCE_RUNS = {
    "cp": dict(variant=dict(id="cp-a", description="cp -a of the file set", tool="cp", args=["-a"], processes=1),
               beside=("local", "nfs", "memory", "ebs")),
    "rsync": dict(variant=dict(id="rsync-a", description="rsync -a of the file set", tool="rsync", args=["-a"],
                               processes=1),
                  beside=COPIES),
}
# their cells. A reference cell is named after the copy cell it stands beside and its tool, as
# `local-cp`: it copies what that cell copies, and that cell's copies set its time limit
REFERENCES = {copies + "-" + tool: dict(variant=cell["variant"], tool=tool, beside=copies)
              for tool, cell in REFERENCE_RUNS.items() for copies in cell["beside"]}
# how many times the median of rcp's copies a copy by another tool may take, unless a run is told
REFERENCE_LIMIT = 10
SCENARIOS = (*COPIES, *TOOLS, *REFERENCES)
# how each scenario reaches its data: directly, or over this host's loopback, as rcp's remote copy
# does through rcpd and rsync's pull through sshd
TOPOLOGY = {scenario: "loopback" if "remote" in (scenario, REFERENCES.get(scenario, {}).get("beside")) else "local"
            for scenario in SCENARIOS}


def storage_of(scenario):
    """Where a scenario keeps its trees.

    A tool cell works where the copies it follows are, and a reference cell where the copies it
    stands beside are. A copy scenario that names no storage is on the disks.
    """
    named = (TOOLS[scenario]["follows"] if scenario in TOOLS else
             REFERENCES[scenario]["beside"] if scenario in REFERENCES else scenario)
    return STORAGE.get(named, "disks")


def reference_command(variant, executable, source, destination, host=None):
    """The copy of a tree that another tool makes, into a place that does not exist yet.

    cp is given the tree and its copy. rsync copies what is in one directory into another, which
    the trailing slashes say, and pulls the tree from `host` when one is named: the rsync that the
    host runs is this one, wherever a session there would look for it.
    """
    if variant["tool"] == "cp":
        return [executable, *variant["args"], str(source), str(destination)]
    there = [f"--rsync-path={executable}", f"{host}:{source}/"] if host else [f"{source}/"]
    return [executable, *variant["args"], *there, f"{destination}/"]
# what clears the trees of a run: its own rrm when it times one, the system's rm otherwise
REMOVALS = ("rrm", "rm -rf")
PURPOSES = ("performance", "commissioning")
CACHE_POLICIES = ("linux-drop-caches", "uncontrolled")
RUN_STATUSES = ("running", "complete", "partial", "failed")
CELL_OUTCOMES = ("complete", "failed", "timed_out", "interrupted", "not_run")
COPY_STATUSES = ("ok", "failed", "timed_out", "interrupted")
GENERATION_STATUSES = ("ok", "failed", "timed_out", "interrupted", "not_run")
# seconds kept before the worker deadline for cleanup and for persisting the results
DEADLINE_MARGIN = 120
# a command is not started when the allocation has less than this left for it
MINIMUM_COMMAND = 60
MAX_CELLS = 64
MAX_COPIES = 16
# bytes kept of each command log, as its head and its tail. A worker archives at most 1 MiB of a
# log, and its output directory holds 128 MiB for every cell together.
LOG_LIMIT = 1024 * 1024 - 4096
# how a copy is asked for its summary, and where its figures come from
SUMMARY_FORMAT = "--output-format=json"
RESOURCE_POLICY = "rcp-output-json-v1"
# seconds a build gets to say whether it knows the option, as it gets to print its version
PROBE_SECONDS = 10
ROLES = ("source", "destination")
# what a process reports about itself: the name it is recorded under, its key in rcp's summary
# and the divisor that turns the reported unit into the recorded one
STATISTICS = (("user_seconds", "cpu_time_user_ms", 1000), ("system_seconds", "cpu_time_kernel_ms", 1000),
              ("max_rss_kib", "peak_rss_bytes", 1024), ("voluntary_switches", "voluntary_context_switches", None),
              ("involuntary_switches", "involuntary_context_switches", None),
              ("minor_faults", "minor_page_faults", None), ("major_faults", "major_page_faults", None))
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00:00")
# how a command is told to record itself with dial9, what it may be told to record, and what a
# traced run records unless the run is told otherwise: the scheduler's events, stacks on and off
# the CPU and what the process used. `tracing` adds rcp's own spans, at a cost that shows
TRACE_OPTION = "--dial9-trace"
TRACE_SCOPES = ("tokio", "cpu", "sched", "process", "tracing")
TRACE_DEFAULT = "tokio,cpu,sched,process"
# bytes that one process may leave, and that the traces of a run may come to before it records no more
TRACE_MAX_SIZE = 512 * 1024 * 1024
TRACE_BUDGET = 4 * 1024 ** 3
TRACE_STATUSES = ("ok", "failed", "timed_out", "interrupted", "not_run")
# whether a build knows the option: it does, it refuses it, or it could not be asked
TRACE_CAPABILITIES = ("enabled", "unsupported", "unavailable")
# a remote copy leaves a directory for rcp and one for each daemon
MAX_TRACE_DIRECTORIES = 16
# what a traced command may take unless a run is told: this many times the slowest command of its
# cell, and these seconds for every process of it to finish its trace. Recording should cost a
# command a few percent, and the cells after a traced run are still to be measured
TRACE_LIMIT = 3
TRACE_GRACE = 120


class Allocation:
    """Time left before the worker's deadline; unlimited when the worker set none."""

    def __init__(self, environment):
        value = environment.get(cache.WORKER_DEADLINE_ENV)
        if value is not None and (not value.isascii() or not value.isdecimal() or len(value) > 19):
            raise ValueError("invalid worker deadline")
        self.deadline = None if value is None else int(value)

    def limit(self, timeout):
        """Return (seconds, clipped) for the next command, or None once the allocation has ended.

        The fixed timeout only catches hangs. When the allocation ends first the
        command is cut early, which is reported as an interruption, not a failure.
        """
        if self.deadline is None:
            return timeout, False
        left = (self.deadline - time.monotonic_ns()) / 1_000_000_000 - DEADLINE_MARGIN
        if left < MINIMUM_COMMAND:
            return None
        return (timeout, False) if timeout <= left else (left, True)


def _arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--cell", action="append", dest="cells", metavar="CASE:SCENARIO",
                        help="one file set under one scenario; repeat in the order to run")
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--destination-root", type=Path, required=True)
    parser.add_argument("--source-storage-id")
    parser.add_argument("--destination-storage-id")
    for kind, what in (("nfs", "the mount that shows the {} root, for nfs cells"),
                       ("memory", "the {} root in memory, for memory cells"),
                       ("ebs", "the {} root on a network volume, for ebs cells")):
        for side in ("source", "destination"):
            parser.add_argument(f"--{kind}-{side}-root", type=Path, help=what.format(side))
            parser.add_argument(f"--{kind}-{side}-storage-id")
        parser.add_argument(f"--{kind}-unavailable", metavar="WHY",
                            help=f"why this run has no {kind} roots: its {kind} cells fail with this message "
                                 "and every other cell is measured")
    parser.add_argument("--cache", choices=CACHE_POLICIES, default="linux-drop-caches")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=3600,
                        help="per-command limit that only catches hangs; a slow copy must still finish")
    parser.add_argument("--check-capacity", action="store_true", help="require free blocks and inodes before generating")
    parser.add_argument("--system-telemetry", action="store_true", help="sample bounded host and cgroup diagnostics")
    parser.add_argument("--sshd", type=Path, help="sshd for remote cells; by default the one on PATH or in /usr/sbin")
    parser.add_argument("--ssh", type=Path, help="ssh client for remote cells; by default the one on PATH")
    parser.add_argument("--ssh-keygen", type=Path, help="ssh-keygen for remote cells; by default the one on PATH")
    parser.add_argument("--cp", type=Path, help="cp for reference cells; by default the one on PATH")
    parser.add_argument("--rsync", type=Path, help="rsync for reference cells; by default the one on PATH")
    parser.add_argument("--reference-limit", type=float, default=REFERENCE_LIMIT,
                        help="a copy by cp or rsync is cut off after this many times the median of rcp's copies "
                             "in the cell beside it")
    parser.add_argument("--trace-root", type=Path,
                        help="an empty directory: each complete cell is run once more with dial9 recording, "
                             "and its traces are kept here")
    parser.add_argument("--trace-scope", default=TRACE_DEFAULT, help="what a traced run records, by the names of "
                        f"rcp's --dial9-trace-scope: of {', '.join(TRACE_SCOPES)}")
    parser.add_argument("--trace-max-size", type=int, default=TRACE_MAX_SIZE,
                        help="bytes of trace that one process of a traced run may leave")
    parser.add_argument("--trace-budget", type=int, default=TRACE_BUDGET,
                        help="a run records no further trace once its traces have come to this many bytes")
    parser.add_argument("--trace-limit", type=float, default=TRACE_LIMIT,
                        help="a traced command is cut off after this many times what the slowest command of its "
                             "cell took, and the seconds of --trace-grace; --timeout bounds it as every command")
    parser.add_argument("--trace-grace", type=float, default=TRACE_GRACE,
                        help="seconds a traced command has on top of that, for each process of it to finish its trace")
    parser.add_argument("--runner-label", default="local")
    parser.add_argument("--purpose", choices=PURPOSES, default="performance")
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args(argv)


def selection(manifest, cells):
    """Resolve CASE:SCENARIO selections, in order, before any work starts."""
    if not cells:
        raise ValueError("select at least one cell")
    cases = {case["id"]: case for case in manifest["cases"]}
    selected = []
    for cell in cells:
        case_id, separator, scenario = cell.partition(":")
        if not separator or not case_id or not scenario:
            raise ValueError(f"cell must be CASE:SCENARIO: {cell!r}")
        if case_id not in cases:
            raise ValueError(f"unknown file set: {case_id}")
        if scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario: {scenario}")
        if (case_id, scenario) in selected:
            raise ValueError(f"duplicate cell: {cell}")
        if cases[case_id].get("mode", "fresh") != "fresh":
            raise ValueError(f"matrix cells copy fresh fixtures only: {case_id}")
        selected.append((case_id, scenario))
    if len(selected) > MAX_CELLS:
        raise ValueError("too many cells")
    for position, (case_id, scenario) in enumerate(selected):
        if scenario in TOOLS and (case_id, TOOLS[scenario]["follows"]) not in selected:
            raise ValueError(f"a tool cell needs the {TOOLS[scenario]['follows']} cell of its file set: "
                             f"{case_id}:{scenario}")
        # the copies of the cell beside a reference cell set its time limit, so they are made first
        if scenario in REFERENCES and (case_id, REFERENCES[scenario]["beside"]) not in selected[:position]:
            raise ValueError(f"a reference cell needs the {REFERENCES[scenario]['beside']} cell of its file set "
                             f"before it: {case_id}:{scenario}")
    for case_id in cases:
        homes = sorted({HOME[storage_of(scenario)] for other, scenario in selected if other == case_id})
        if len(homes) > 1:
            raise ValueError(f"a file set is generated once, so its cells share one storage: {case_id} has cells on "
                             + " and ".join(homes))
    return [(cases[case_id], scenario) for case_id, scenario in selected]


def storages(planned, args):
    """The roots and identities of the storage the planned cells need beside the disks, by kind.

    A root keeps the path it was given: a mount is another path to the same tree, and resolving
    it would be the place to lose that. Storage that whoever starts the run could not prepare has
    no roots and says why instead: its cells keep their identity and fail.
    """
    found = {}
    for kind in STORAGES:
        if all(storage_of(scenario) != kind for _, scenario in planned):
            continue
        roots = {side: getattr(args, f"{kind}_{side}_root") for side in ("source", "destination")}
        why = getattr(args, f"{kind}_unavailable")
        if why is not None:
            if not _text(why, MESSAGE_LIMIT) or any(root is not None for root in roots.values()):
                raise ValueError(f"--{kind}-unavailable takes the reason, of at most {MESSAGE_LIMIT} characters, "
                                 f"and stands in place of the {kind} roots")
            found[kind] = dict(unavailable=why,
                               storage_ids={side: getattr(args, f"{kind}_{side}_storage_id") for side in roots})
            continue
        if None in roots.values():
            raise ValueError(f"{kind} cells need --{kind}-source-root and --{kind}-destination-root")
        for root in roots.values():
            if not root.is_dir():
                raise ValueError(f"{kind} root does not exist: {root}")
        found[kind] = dict({side: os.path.abspath(root) for side, root in roots.items()},
                           storage_ids={side: getattr(args, f"{kind}_{side}_storage_id") for side in roots})
    return found


def _variant(scenario, variant):
    """What a cell of this scenario runs: its tool for a tool cell or a reference cell, the manifest's copy otherwise."""
    cells = TOOLS if scenario in TOOLS else REFERENCES if scenario in REFERENCES else None
    return variant if cells is None else copy.deepcopy(cells[scenario]["variant"])


def _system_tool(name, given):
    """Where a tool that the system provides is: where the run was told, or on the search path."""
    path = given or shutil.which(name)
    if path is None:
        raise ValueError(f"{name} is not on the search path; name it with --{name}")
    return path


def cell_id(case, scenario, variant, context):
    """Identify the same cell across runs: its definition, never the code, machine or time.

    A cell is identified by the storage it works on: the disks for most, and for the others the
    storage named in the context, so another delay or another mount is another cell.
    """
    kind = storage_of(scenario)
    storage = context["storage_ids"] if kind == "disks" else context["storages"][kind]["storage_ids"]
    identity = [SCHEMA, {key: value for key, value in case.items() if key != "description"}, scenario,
                variant["args"], context["cache_policy"], context["verification"], context["runner_label"],
                storage]
    if context.get("work_progress", {}).get(variant["tool"]) == "enabled":
        identity.append(work_progress.OPTIONS)
    return hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _persist(output, record, sampler=None):
    if sampler is not None:
        record["system_setup"] = copy.deepcopy(sampler.system_setup)
        record["system_telemetry"] = sampler.snapshot(non_trial_only=True)
        for item in (item for cell in record["cells"] for item in cell["copies"]):
            item["system_telemetry"] = sampler.snapshot(item["trial_index"])
    temporary = output / "results.json.tmp"
    temporary.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    temporary.replace(output / "results.json")
    counting = ("Copies are not verified: a copy counts when the command exits zero and reports the expected "
                "transfer counts. A run of rcmp, rlink or rrm counts the same way, on the counts of its own summary.")
    if any(cell["scenario"] in REFERENCES for cell in record["cells"]):
        counting += " A copy by cp or rsync counts on its exit status alone: neither tool says what it copied."
    lines = [f"# Benchmark matrix {record['run_id']}", "", f"Status: **{record['status']}**", "", counting, ""]
    if record.get("error"):
        lines += [f"Error: {record['error']}", ""]
    lines += ["| File set | Scenario | Outcome | Median (s) | Min–max (s) | Runs | Note |",
              "| --- | --- | --- | ---: | ---: | ---: | --- |"]
    for cell in record["cells"]:
        summary = cell["summary"]
        numbers = (f"{summary['median']:.3f} | {summary['minimum']:.3f}–{summary['maximum']:.3f}"
                   if summary else "— | —")
        note = (cell["outcome"]["message"] or "").replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {cell['case_id']} | {cell['scenario']} | {cell['outcome']['status']} | {numbers} | "
                     f"{sum(item['status'] == 'ok' for item in cell['copies'])} | {note} |")
    traces = [cell for cell in record["cells"] if "trace" in cell]
    if traces:
        lines += ["", "Traced runs are no measurements: each is one more copy or run of a complete cell, with dial9 "
                  "recording.", "", "| File set | Scenario | Trace | Seconds | Bytes | Note |",
                  "| --- | --- | --- | ---: | ---: | --- |"]
        for cell in traces:
            trace = cell["trace"]
            seconds = f"{trace['elapsed_seconds']:.3f}" if trace.get("elapsed_seconds") is not None else "—"
            note = (trace["message"] or "").replace("|", "\\|").replace("\n", " ")
            lines.append(f"| {cell['case_id']} | {cell['scenario']} | {trace['status']} | {seconds} | "
                         f"{trace.get('bytes', '—')} | {note} |")
    (output / "summary.md").write_text("\n".join(lines) + "\n")


def _out_of_time(error):
    """Whether cache preparation ran out of time, as opposed to failing.

    The cache step wraps what went wrong in its own error and records the original type.
    """
    kind = (error.observation.get("error_type") if isinstance(error, cache.PreparationError)
            else type(error).__name__)
    return kind in ("TimeoutExpired", "TimeoutError")


def _remove(path, timeout):
    """Free a fixture or destination within a time limit: "removed", "failed" or "timed_out".

    A separate process does the work, so it can be cut when its time is up; millions of files
    take minutes. A stop signal raises here as anywhere else and ends the run.
    """
    try:
        done = subprocess.run(["rm", "-rf", "--", str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timed_out"
    return "removed" if done.returncode == 0 else "failed"


def _remove_with(rrm, path, timeout):
    """Clear a tree with the run's own rrm: "removed", "timed_out", or the exit code rrm failed with.

    This is housekeeping, not a measurement: nothing of the command is kept.
    """
    if not os.path.lexists(path):
        # rm -f takes a tree that is not there in its stride; rrm reports it as an error
        return "removed"
    try:
        done = subprocess.run([rrm, str(path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timed_out"
    return "removed" if done.returncode == 0 else done.returncode


def _end_daemons(endpoint, item, successful):
    """End any daemon of a remote copy that is still running, and record how many there were.

    This is housekeeping: a failure here is not the copy's.
    """
    try:
        # daemons of a good copy are on their way out; anything else is ended at once
        leftover = endpoint.reap(private_sshd.EXIT_SECONDS if successful else 0)
        if leftover:
            item["leftover_processes"] = leftover
    except InterruptedError:
        raise
    except OSError:
        pass


def _accepts_option(binary, option):
    """Whether this build accepts an option before printing its version.

    A build that knows the option goes on to print its version; an older one refuses the
    option. Nothing is read from the command, so a stop signal is not lost in a pipe.
    """
    return subprocess.run([binary, option, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, timeout=PROBE_SECONDS).returncode == 0


def _json_summary(text):
    """The summary object that is the last line of a copy's output, or None.

    Lines end at a newline only: JSON may carry other characters that look like line ends
    inside its strings. Duplicate keys and numbers that are not finite are refused, since
    either would leave it open which figure was meant.
    """
    try:
        value = strict_json.parse_json(text.rstrip().rpartition("\n")[2])
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _reported(summary, name):
    """A count of a summary by its dotted name, or None when it is missing or is not a count."""
    value = summary
    for key in name.split("."):
        value = value.get(key) if isinstance(value, dict) else None
    # true equals one: a count is a count by type
    return value if type(value) is int else None


def _figures(process):
    """What one process reported about itself, in the units of the results.

    Figures are a measuring aid: when one is missing or is not a count, the process has none.
    Nor does it when its peak memory is zero, which no process that measured itself reports:
    a figure that was not read is unavailable, never a zero.
    """
    if not isinstance(process, dict) or all(key not in process for _, key, _ in STATISTICS):
        return dict(status="unavailable", metrics=None, error="the summary has no statistics for this process")
    metrics = {}
    for name, key, divisor in STATISTICS:
        value = process.get(key)
        if type(value) is not int or not 0 <= value < 2 ** 63:
            return dict(status="unavailable", metrics=None, error=f"{key} is missing or is not a count")
        metrics[name] = value if divisor is None else value / divisor if divisor == 1000 else value // divisor
    if process["peak_rss_bytes"] == 0:
        return dict(status="unavailable", metrics=None,
                    error="peak_rss_bytes is zero: the process did not measure itself")
    # the summary is printed by a process that finished its work
    return dict(status="complete", metrics=dict(metrics, exit_code=0))


def _bound_logs(directory):
    """Cut every command log directly in a directory to a head and a tail, in place.

    Rewriting in place needs no free space, so it still works on a full output directory.
    """
    try:
        logs = sorted(Path(directory).glob("*.log"))
    except OSError:
        return
    for log in logs:
        try:
            with log.open("r+b") as stream:
                size = stream.seek(0, os.SEEK_END)
                marker = b"\n[... %d bytes omitted by the benchmark runner ...]\n"
                half = (LOG_LIMIT - len(marker) - 20) // 2
                if size <= LOG_LIMIT or half <= 0:
                    continue
                stream.seek(size - half)
                tail = stream.read(half)
                stream.seek(half)
                stream.write(marker % (size - 2 * half) + tail)
                stream.truncate()
        except InterruptedError:
            raise
        except OSError:
            # an unreadable log costs nothing but the log
            continue


def _trace_settings(args):
    """How a run records its traces, checked before any work; None for a run that records none."""
    if args.trace_root is None:
        return None
    if not args.trace_root.is_dir() or any(args.trace_root.iterdir()):
        raise ValueError(f"trace root must be an empty directory: {args.trace_root}")
    scopes = args.trace_scope.split(",")
    if len(set(scopes)) != len(scopes) or not set(scopes) <= set(TRACE_SCOPES):
        raise ValueError(f"trace scopes are of {', '.join(TRACE_SCOPES)}, each once: {args.trace_scope!r}")
    if "sched" in scopes and "tokio" not in scopes:
        # rcp refuses the one without the other, at the start of every traced command
        raise ValueError("the trace scope sched needs tokio")
    if args.trace_max_size <= 0 or args.trace_budget <= 0:
        raise ValueError("the size of a trace and the budget of a run's traces must be positive")
    if not (math.isfinite(args.trace_limit) and args.trace_limit > 0
            and math.isfinite(args.trace_grace) and args.trace_grace >= 0):
        raise ValueError("the trace limit must be finite and positive, and the time to finish a trace finite "
                         "and not negative")
    return dict(scopes=scopes, max_size_bytes=args.trace_max_size, budget_bytes=args.trace_budget,
                limit=args.trace_limit, grace_seconds=args.trace_grace, tools={})


def _trace_left(directory):
    """What the recorder left for one command: a directory of trace segments for each of its processes.

    Each is noted by its name, its files and their bytes. Nothing is followed out of the directory.
    A file that goes while the directory is read is not there: a process that was cut may still
    be replacing a segment by its compressed form.
    """
    found = []
    with os.scandir(directory) as entries:
        for entry in sorted(entries, key=lambda entry: entry.name):
            if not entry.is_dir(follow_symlinks=False):
                continue
            files = size = 0
            for parent, _, names in os.walk(entry.path):
                for name in names:
                    try:
                        observed = os.lstat(os.path.join(parent, name))
                    except FileNotFoundError:
                        continue
                    files += 1
                    size += observed.st_size
            found.append(dict(name=entry.name, files=files, bytes=size))
    return found


def _close_traces(record, stopped):
    """Say why a cell whose traced run never came up has no trace: `stopped` is why a complete cell has none."""
    for cell in record["cells"]:
        if cell.get("trace") == dict(status="not_run", message="not started"):
            cell["trace"]["message"] = stopped if cell["outcome"]["status"] == "complete" else "the cell did not complete"


def main(argv=None):
    args = _arguments(argv)
    manifest = run.load_manifest(args.manifest)
    planned = selection(manifest, args.cells)
    variant = next((item for item in manifest["variants"] if item["id"] == VARIANT), None)
    if variant is None or not operations.summary_supported(variant) or operations.uses_remote_transport(variant):
        raise ValueError(f"the manifest needs a single-process {VARIANT} variant with an exact transfer summary")
    if args.repetitions <= 0 or args.repetitions > MAX_COPIES or not math.isfinite(args.timeout) or args.timeout <= 0:
        raise ValueError(f"repetitions must be 1..{MAX_COPIES} and timeout finite and positive")
    if not math.isfinite(args.reference_limit) or args.reference_limit <= 0:
        raise ValueError("the reference limit must be finite and positive")
    for root in (args.source_root, args.destination_root):
        if not root.is_dir():
            raise ValueError(f"scratch parent does not exist: {root}")
    tracing = _trace_settings(args)
    elsewhere = storages(planned, args)
    # the storage beside the disks that this run has roots on, and why it has none on the rest
    usable = {kind: storage for kind, storage in elsewhere.items() if "unavailable" not in storage}
    missing = {kind: storage["unavailable"] for kind, storage in elsewhere.items() if "unavailable" in storage}
    allocation = Allocation(os.environ)
    run_started = time.monotonic()
    output = args.output.resolve()
    context = dict(runner_label=args.runner_label, purpose=args.purpose, cache_policy=args.cache,
        repetitions=args.repetitions, timeout_seconds=args.timeout, verification=dict(policy=POLICY),
        source=str(args.source_root.resolve()), destination=str(args.destination_root.resolve()),
        storage_ids=dict(source=args.source_storage_id, destination=args.destination_storage_id),
        repository=os.environ.get("GITHUB_REPOSITORY", ""), run_url=os.environ.get("BENCHMARK_RUN_URL", ""))
    if elsewhere:
        context["storages"] = elsewhere
    if any(scenario in REFERENCES for _, scenario in planned):
        context["reference_limit"] = args.reference_limit
    if tracing is not None:
        context["trace"] = tracing
    file_sets = []
    for case, _ in planned:
        if all(item["case"]["id"] != case["id"] for item in file_sets):
            file_sets.append(dict(case=case, expected_counts=operations.expected_counts(case),
                                  generation=dict(status="not_run")))
    with SignalCancellation():
        # reading the revision tolerates a missing git; a stop signal must not be tolerated with it
        revision = run._revision()
    record = dict(schema=SCHEMA, run_id=uuid.uuid4().hex, timestamp=datetime.now(timezone.utc).isoformat(),
        status="running", revision=revision, context=context, tools={}, file_sets=file_sets,
        cells=[dict(case_id=case["id"], scenario=scenario,
                    cell_id=cell_id(case, scenario, _variant(scenario, variant), context),
                    variant=_variant(scenario, variant),
                    outcome=dict(status="not_run", stage=None, message="not started"),
                    copies=[], summary=None,
                    # a cell of cp or rsync has no recorder to turn on
                    **(dict(trace=dict(status="not_run", message="not started"))
                       if tracing is not None and scenario not in REFERENCES else {}))
               for case, scenario in planned])
    # a selection or label that the results document cannot hold is refused before any work
    validate(record)
    output.mkdir(parents=True, exist_ok=False)
    (output / "logs").mkdir()
    sampler = endpoint = None
    # the run's own rrm, while it is what clears the trees of this run
    remover = None
    # why remote cells cannot be measured, once the private ssh endpoint is known to be unusable
    unreachable = None
    # every scratch directory this run made, and the pair that holds the trees of each home
    made, scratch = [], {}
    # ended: the allocation leaves no time for another command; finished: the plan ran to its end
    ended = finished = False
    # bytes of trace that the traced runs have left so far
    traced_bytes = 0
    _persist(output, record)
    try:
        # a tool is needed only when a cell selects it
        selected = [tool for tool in TOOL_RUNS
                    if any(TOOLS.get(scenario, {}).get("tool") == tool for _, scenario in planned)]
        tools = {name: run._tool(args.bin_dir.resolve() / name) for name in ("filegen", "rcp", "rcpd", *selected)}
        # the reference cells run what the system provides, and it too is needed only when selected
        for name in REFERENCE_RUNS:
            if any(REFERENCES.get(scenario, {}).get("tool") == name for _, scenario in planned):
                tools[name] = run._tool(_system_tool(name, getattr(args, name)))
        record["tools"] = tools
        paths = {name: tool["path"] for name, tool in tools.items()}
        # a run that times rrm clears its trees with it too, until rrm fails at one
        remover = paths.get("rrm")
        context["removal"] = REMOVALS[remover is None]
        # a build from before rcp could print its summary as JSON is timed all the same
        reports = _accepts_option(paths["rcp"], SUMMARY_FORMAT)
        context["summary_format"] = "json" if reports else "text"
        if reports:
            context["resources"] = dict(policy=RESOURCE_POLICY)
        if tracing is not None:
            trace_root = args.trace_root.resolve()
            # every tool of the suite has the recorder or none has, but each is asked for itself
            for name in ("rcp", *selected):
                try:
                    tracing["tools"][name] = ("enabled" if _accepts_option(paths[name], f"{TRACE_OPTION}={trace_root}/d9")
                                              else "unsupported")
                except InterruptedError:
                    raise
                except (OSError, subprocess.TimeoutExpired):
                    tracing["tools"][name] = "unavailable"
        context["environment"] = run.environment(args.source_root, args.destination_root)
        for storage in usable.values():
            storage["filesystem"] = {side: run._mount(storage[side]) for side in ("source", "destination")}
        if args.system_telemetry:
            capabilities = {}
            for name in work_progress.METRICS.keys() & paths.keys():
                try:
                    capabilities[name] = "enabled" if _accepts_option(paths[name], work_progress.FORMAT) else "unsupported"
                except InterruptedError:
                    raise
                except (OSError, subprocess.TimeoutExpired):
                    capabilities[name] = "unavailable"
            context["work_progress"] = capabilities
            for cell, (case, scenario) in zip(record["cells"], planned, strict=True):
                cell["cell_id"] = cell_id(case, scenario, cell["variant"], context)
            # a matrix run may take the longest allocation there is: its journal is bounded for that
            context["system_telemetry"] = telemetry.descriptor(telemetry.MATRIX_LIMITS)
            # the sampler reads the counters of two devices for the whole run: those of the one
            # storage that every cell is on when its roots are devices, and the disks otherwise
            kinds = {storage_of(scenario) for _, scenario in planned}
            followed = next((tuple(Path(usable[kind][side]) for side in ("source", "destination"))
                             for kind in DEVICES if kinds == {kind} and kind in usable),
                            (args.source_root, args.destination_root))
            sampler = telemetry.Sampler(output, *followed, limits=telemetry.MATRIX_LIMITS)
            with SignalCancellation():
                sampler.start()
        parents = dict(disks=(args.source_root, args.destination_root))
        # the storage that holds file sets of its own: the roots in memory, the volumes
        parents.update({kind: (Path(storage["source"]), Path(storage["destination"]))
                        for kind, storage in usable.items() if HOME[kind] == kind})
        for home, pair in parents.items():
            for side, parent in zip(("source", "destination"), pair):
                made.append(Path(tempfile.mkdtemp(prefix=f"rcp-matrix-{side}-", dir=parent)).resolve())
            scratch[home] = tuple(made[-2:])
        # the disks' roots as a mount shows them, for what is measured through it
        mounts = {side: (Path(direct).resolve(), Path(usable["nfs"][side]))
                  for side, direct in (("source", args.source_root), ("destination", args.destination_root))
                  } if "nfs" in usable else {}

        def seen(path, kind, side):
            """The path a measured command is given: through the mount of its side for `nfs`, itself otherwise.

            The side is named and never found from the path: the two roots of a run may overlap.
            """
            if kind != "nfs":
                return path
            direct, mount = mounts[side]
            return mount / path.relative_to(direct)
        _persist(output, record, sampler)
        trial_index = 0

        def remote(cell):
            return TOPOLOGY[cell["scenario"]] == "loopback"

        def barred(cell):
            """Why a copy cell cannot be measured at all, as the stage and message of its failure; None if it can."""
            kind = storage_of(cell["scenario"])
            if kind in missing:
                return "storage", missing[kind]
            if unreachable is not None and remote(cell):
                return "transport", unreachable
            return None

        def following(cell, cells):
            """The tool cells among `cells` that work on the copies of this copy cell."""
            return [other for other in cells if TOOLS.get(other["scenario"], {}).get("follows") == cell["scenario"]]

        if any(remote(cell) for cell in record["cells"]):
            if allocation.limit(args.timeout) is None:
                ended = True
            else:
                endpoint = private_sshd.Endpoint(log=output / "logs" / "sshd.log", sshd=args.sshd, ssh=args.ssh,
                                                 keygen=args.ssh_keygen)
                try:
                    endpoint.start()
                    context["remote"] = endpoint.descriptor()
                except InterruptedError:
                    raise
                except (private_sshd.EndpointError, OSError, subprocess.SubprocessError) as error:
                    # the cells that need no endpoint are still measured
                    unreachable = f"the private ssh endpoint could not be started: {error}"

        def mark(phase, case_index, trial=None):
            if sampler is not None:
                sampler.mark(phase, case_index, trial)

        def progress_args(tool):
            return work_progress.OPTIONS if context.get("work_progress", {}).get(tool) == "enabled" else ()

        def copy_commands(cell, source, destination, recorder=()):
            """The commands of one copy by rcp for a copy cell. Its options go before the two operands."""
            kind = storage_of(cell["scenario"])
            commands = run.plan_commands(variant, seen(source, kind, "source"),
                                         seen(destination, kind, "destination"), paths, "local")
            flags = (*progress_args("rcp"), *recorder, *((SUMMARY_FORMAT,) if reports else ()))
            if flags:
                commands = [[*command[:-2], *flags, *command[-2:]] for command in commands]
            if remote(cell):
                commands = [endpoint.command(command, paths["rcpd"]) for command in commands]
            return commands

        def tool_command(follower, places, recorder=()):
            """The command of one run of a tool cell's tool on the trees at `places`.

            Its options go before the operands, and the summary's is the last of them.
            """
            tool, kind = TOOLS[follower["scenario"]], storage_of(follower["scenario"])
            return [paths[tool["variant"]["tool"]], *tool["variant"]["args"],
                    *progress_args(tool["variant"]["tool"]), *recorder, SUMMARY_FORMAT,
                    # the copy and what a tool makes beside it are on the destination side
                    *(str(seen(places[name], kind, "source" if name == "source" else "destination"))
                      for name in tool["operands"])]

        def timed_command(cell, item, commands, directory, timeout, files, *,
                          nfs_root=None, prepared_root=None, **options):
            tool = cell["variant"]["tool"]
            capability = context.get("work_progress", {}).get(tool)
            if capability == "enabled":
                options["record_start"] = True
            before = nfs_rpc.snapshot(prepared_root) if nfs_root else None
            outcome = None
            try:
                try:
                    outcome = run.execute_commands(commands, directory, timeout, stable_summary_locale=True, **options)
                    return outcome
                except (InterruptedError, KeyboardInterrupt) as error:
                    # execute_commands attaches the elapsed time after reaping an interrupted child
                    outcome = getattr(error, "outcome", None)
                    raise
                finally:
                    if nfs_root:
                        item["nfs_rpc"] = nfs_rpc.difference(before, nfs_rpc.snapshot(nfs_root, resolve_after=True))
                    if outcome is not None:
                        item.update({key: outcome[key] for key in ("elapsed_seconds", "exit_codes", "timed_out", "logs")})
                        if capability == "enabled":
                            item["work_progress"] = work_progress.read(directory / "0.stderr.log", work_progress.METRICS[tool],
                                outcome["started_monotonic"], outcome["elapsed_seconds"], sampler.started, files)
                        elif capability is not None:
                            item["work_progress"] = {"status": capability}
            finally:
                _bound_logs(directory)

        def save():
            """Save the results. A save that fails is made up for by the next one: a full output
            directory must not end a run whose later cells can still be measured and saved."""
            try:
                _persist(output, record, sampler)
            except InterruptedError:
                raise
            except OSError:
                pass

        def free(path, case_index, trial=None, *, plain=False, phase="cleanup"):
            """Remove data whose space later cells need, within what is left of the allocation.

            A run that times rrm clears its trees with it. Once rrm fails at one, or `plain` says
            that a measured run of it has just failed on this tree, rm -rf clears this tree and
            every later one: a broken rrm must not leave the next copy without space, and one
            that hangs must not cost the run its hang limit for every tree. `phase` is what the
            removal is a part of, for the sampler.
            """
            nonlocal ended, remover
            limit = None if ended else allocation.limit(args.timeout)
            if limit is None:
                ended = True
                return
            mark(phase, case_index, trial)
            if plain and remover is not None:
                remover = None
                record["rrm_fallback"] = "a measured run of rrm failed"
            if remover is not None:
                outcome = _remove_with(remover, path, limit[0])
                if outcome == "removed":
                    return
                if outcome == "timed_out" and limit[1]:
                    # cut by the end of the allocation, which is not rrm failing: nothing more can start
                    record["removal_failures"] = record.get("removal_failures", 0) + 1
                    ended = True
                    return
                remover = None
                record["rrm_fallback"] = (f"rrm did not finish clearing a tree within {limit[0]:g} s"
                                          if outcome == "timed_out" else
                                          f"rrm exited with code {outcome} while clearing a tree")
                limit = allocation.limit(args.timeout)
                if limit is None:
                    ended = True
                    return
            outcome = _remove(path, limit[0])
            if outcome != "removed":
                record["removal_failures"] = record.get("removal_failures", 0) + 1
                # cut by the end of the allocation: nothing more can start
                ended = outcome == "timed_out" and limit[1]

        def settle(cells, status, stage, message):
            for cell in cells:
                cell["outcome"] = dict(status=status, stage=stage, message=message)

        def generate(case_index, file_set, cells, fixture):
            """Create one file set; return its tree, or None once its cells are settled as not measurable."""
            nonlocal ended
            case, generation = file_set["case"], file_set["generation"]
            limit = allocation.limit(args.timeout)
            if limit is None:
                ended = True
                settle(cells, "not_run", None, "allocation ended before this cell")
                return None
            try:
                if args.check_capacity:
                    mark("capacity", case_index)
                    # where this file set and its copies are kept: the disks, or the roots of its own storage
                    file_set["capacity_admission"] = capacity.check_pair(
                        *parents[HOME[storage_of(cells[0]["scenario"])]], case, **capacity.policy())
            except InterruptedError:
                # a stop signal is an OSError too; it ends the run instead of failing this file set
                raise
            except (OSError, ValueError) as error:
                generation.update(status="failed", message=str(error))
                settle(cells, "failed", "capacity", str(error))
                return None
            fixture.mkdir()
            leaf_files = "files_per_leaf" in case
            command = [paths["filegen"], str(fixture), ",".join(map(str, case["directory_widths"])),
                       str(case["files_per_leaf" if leaf_files else "files_per_directory"]), str(case["file_size_bytes"])]
            if leaf_files:
                command.append("--leaf-files")
            command.append(f"--bufsize={min(case['file_size_bytes'], 1048576)}")
            mark("generation", case_index)
            started = time.monotonic()
            log = output / "logs" / case["id"]
            log.mkdir()
            # what a stop finds on disk: generation was under way
            generation.update(status="interrupted", command=command)
            save()
            try:
                with (log / "filegen.stdout.log").open("wb") as stdout, (log / "filegen.stderr.log").open("wb") as stderr:
                    code = subprocess.run(command, stdout=stdout, stderr=stderr, timeout=limit[0]).returncode
                state, message = (("ok", None) if code == 0 else
                                  ("failed", f"file set generation failed with exit code {code}; "
                                             f"see logs/{case['id']}/filegen.stderr.log"))
            except subprocess.TimeoutExpired:
                code = None
                state, message = (("interrupted", "allocation ended during generation") if limit[1] else
                                  ("timed_out", f"file set generation did not finish within {args.timeout:g} s"))
            finally:
                _bound_logs(log)
            generation.update(status=state, elapsed_seconds=time.monotonic() - started, exit_code=code,
                              command=command, message=message)
            if state != "ok":
                ended = state == "interrupted"
                settle(cells, "not_run" if ended else state, "generation", message)
                free(fixture, case_index)
                return None
            return fixture / "filegen"

        def cool(case_index, cell, item, source, limit, what, total):
            """Prepare the cache before a measured command; return its time limit, or None once the cell is settled.

            `what` names the command in the cell's messages: a "copy", or a "run" of a tool.
            """
            nonlocal ended
            number = item["iteration"]
            settle([cell], "interrupted", "cache",
                   f"run stopped during cache preparation before {what} {number} of {total}")
            save()
            mark("cache", case_index, item["trial_index"])
            prepared = time.monotonic()
            try:
                diagnostics = item.setdefault("cache_preparation", {}) if args.cache == "linux-drop-caches" else None
                run._prepare_cache(args.cache, source, limit[0], diagnostics=diagnostics, cache_timeout=limit[0])
            except InterruptedError:
                # a stop signal ends the run; it is not this cell's failure
                raise
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                slow = _out_of_time(error)
                # a step that fails just as a clipped limit runs out is the allocation ending
                ended = limit[1] and (slow or allocation.limit(args.timeout) is None)
                item["status"] = "interrupted" if ended else "timed_out" if slow else "failed"
                settle([cell], item["status"], "cache",
                       f"allocation ended during cache preparation before {what} {number} of {total}"
                       if ended else f"cache preparation before {what} {number} failed: {error}")
                return None
            measurements.add_cost(item, "preparation", prepared)
            # the cache step took its share: the command gets what is left now, not what was left before it
            limit = allocation.limit(args.timeout)
            if limit is None:
                ended = True
                settle([cell], "interrupted", "cache",
                       f"allocation ended after cache preparation before {what} {number} of {total}")
            return limit

        def follow(case_index, waiting, copied, source, destination, counts):
            """Time each waiting tool on the copy just made; return whether rrm removed it or failed to.

            `copied` is the record of that copy. A tool that fails ends its own cell and nothing
            else: the tools after it still run, and so do the copies after this one.
            """
            nonlocal ended, trial_index
            runs, iteration, removed, failed = args.repetitions, copied["iteration"], False, False
            # every tool counts the root of the tree as a directory too
            numbers = dict(files=counts["files"], directories=counts["directories"] + 1)
            for follower in [item for name in TOOL_RUNS for item in waiting
                             if TOOLS[item["scenario"]]["tool"] == name]:
                limit = None if ended else allocation.limit(args.timeout)
                if limit is None:
                    # the cells still waiting are settled with the local cell, which ends here too
                    ended = True
                    break
                tool = TOOLS[follower["scenario"]]
                trial = Path(follower["case_id"]) / follower["scenario"] / str(iteration)
                kind = storage_of(follower["scenario"])
                places = dict(source=source, copy=destination, tree=scratch[HOME[kind]][1] / trial)
                makes = "tree" in tool["operands"]
                if makes:
                    places["tree"].parent.mkdir(parents=True, exist_ok=True)
                command = tool_command(follower, places)
                nfs_root = prepared_root = None
                if sampler is not None and follower["scenario"] == "nfs-rlink":
                    nfs_root = usable["nfs"]["destination"]
                    prepared_root = nfs_rpc.prepare_root(nfs_root)
                # until a step says otherwise the run is under way: that is what a stop finds on disk
                item = dict(iteration=iteration, trial_index=trial_index, follows_trial_index=copied["trial_index"],
                            status="interrupted", command=command)
                trial_index += 1
                follower["copies"].append(item)
                if kind in COLD_TOOLS:
                    # what the client remembers of the copy would spare the tool its requests
                    limit = cool(case_index, follower, item, source, limit, "run", runs)
                    if limit is None:
                        # the tool did not run, so the copy is still there and no tool failed on it;
                        # as after a run that failed, the cell is not tried again after the next copy
                        waiting.remove(follower)
                        save()
                        continue
                settle([follower], "interrupted", "command", f"run stopped during run {iteration} of {runs}")
                save()
                mark("command", case_index, item["trial_index"])
                outcome = timed_command(follower, item, [command], output / "logs" / trial, limit[0], numbers["files"],
                                        nfs_root=nfs_root, prepared_root=prepared_root)
                if outcome["timed_out"]:
                    ended = limit[1]
                    item["status"] = "interrupted" if ended else "timed_out"
                    settle([follower], item["status"], "command",
                           f"allocation ended during run {iteration} of {runs}" if ended else
                           f"run {iteration} did not finish within {args.timeout:g} s")
                elif not outcome["ok"]:
                    item["status"] = "failed"
                    settle([follower], "failed", "command",
                           f"run {iteration} could not be started: {outcome['launch_error']}"
                           if outcome["launch_error"] is not None else
                           f"run {iteration} failed with exit code {outcome['exit_codes'][0]}"
                           f"; see 0.stdout.log and 0.stderr.log in logs/{trial}")
                else:
                    reported = _json_summary(run._read(outcome["logs"][0]["stdout"]))
                    if reported is None:
                        item["status"] = "failed"
                        settle([follower], "failed", "summary", f"run {iteration} printed no JSON summary as its "
                               f"last line of output; see logs/{trial}/0.stdout.log")
                    else:
                        expected = {name: numbers[kind] for name, kind in tool["counts"].items()}
                        found = {name: _reported(reported, name) for name in expected}
                        # only the counts that the summary was checked for are recorded
                        item["tool_summary"] = {name: value for name, value in found.items() if value is not None}
                        # the run stands on its exit status and these counts, as a copy does
                        item["resources"] = _figures(reported)
                        wrong = [f"{name} is {'missing' if found[name] is None else found[name]}; "
                                 f"expected {expected[name]}" for name in expected if found[name] != expected[name]]
                        if wrong:
                            item["status"] = "failed"
                            settle([follower], "failed", "summary",
                                   f"run {iteration} reported an unexpected summary: " + "; ".join(wrong))
                        else:
                            item["status"] = "ok"
                if item["status"] != "ok":
                    # a broken cell is not retried after the next copy
                    waiting.remove(follower)
                elif iteration == runs:
                    waiting.remove(follower)
                    samples = [done["elapsed_seconds"] for done in follower["copies"]]
                    # in one step: a stop between two would leave a summary on an unfinished cell
                    follower.update(summary=dict(unit="seconds", median=statistics.median(samples), minimum=min(samples),
                                                 maximum=max(samples), samples=samples),
                                    outcome=dict(status="complete", stage=None, message=None))
                else:
                    settle([follower], "interrupted", "command", f"run stopped after run {iteration} of {runs}")
                # the measurement is on disk before the removal that a stop could interrupt
                save()
                if makes:
                    # what the tool made goes, whether it finished or not: later copies need the space
                    cleaned = time.monotonic()
                    free(places["tree"], case_index, item["trial_index"])
                    measurements.add_cost(item, "cleanup", cleaned)
                removed = removed or tool["removes"] and item["status"] == "ok"
                # a run that the end of the allocation cut is no failure of rrm, and needs no telling
                # apart: once the allocation has ended nothing more is cleared, with rrm or without
                failed = failed or tool["removes"] and item["status"] != "ok"
            return removed, failed

        def leave(cell, waiting):
            """Settle the tool cells that still waited for a copy when their local cell ended."""
            outcome, runs = cell["outcome"], args.repetitions
            for follower in waiting:
                done = len(follower["copies"])
                if outcome["status"] in ("failed", "timed_out"):
                    settle([follower], outcome["status"], "copy",
                           f"the {cell['scenario']} copy that this cell follows did not complete: "
                           f"{outcome['message']}")
                elif done:
                    settle([follower], "interrupted", "command", f"allocation ended before run {done + 1} of {runs}")
                else:
                    settle([follower], "not_run", None, "allocation ended before this cell")
            waiting.clear()

        def measure(case_index, cell, source, expected, waiting, contents):
            """Copy one cell's file set the configured number of times and settle the cell's outcome.

            `waiting` are the tool cells that work on each of these copies; `contents` is how many
            files and directories the file set holds. The copies of a reference cell are another
            tool's: each has the run's multiple of what rcp took in the cell beside it, and the
            first that takes longer ends the cell.
            """
            nonlocal ended, trial_index, unreachable
            copies, loopback = args.repetitions, remote(cell)
            reference = REFERENCES.get(cell["scenario"])
            reason = barred(cell)
            if reason is not None:
                settle([cell], "failed", *reason)
                return
            ceiling = None
            if reference is not None:
                beside = next(other for other in record["cells"]
                              if (other["case_id"], other["scenario"]) == (cell["case_id"], reference["beside"]))
                if beside["outcome"]["status"] != "complete":
                    # as for a tool cell whose copies did not complete; an allocation that ended
                    # there has settled this cell already
                    settle([cell], beside["outcome"]["status"], "copy",
                           f"the {reference['beside']} cell whose copies set this cell's time limit did not "
                           f"complete: {beside['outcome']['message']}")
                    return
                ceiling = cell["limit_seconds"] = args.reference_limit * beside["summary"]["median"]
            for iteration in range(1, copies + 1):
                limit = None if ended else allocation.limit(args.timeout)
                if limit is None:
                    ended = True
                    settle([cell], "not_run" if iteration == 1 else "interrupted", "copy" if iteration > 1 else None,
                           "allocation ended before this cell" if iteration == 1 else
                           f"allocation ended before copy {iteration} of {copies}")
                    return
                trial = Path(cell["case_id"]) / cell["scenario"] / str(iteration)
                kind = storage_of(cell["scenario"])
                destination = scratch[HOME[kind]][1] / trial
                destination.parent.mkdir(parents=True, exist_ok=True)
                if reference is None:
                    commands = copy_commands(cell, source, destination)
                else:
                    commands = [reference_command(reference["variant"], paths[reference["tool"]],
                                                  seen(source, kind, "source"), seen(destination, kind, "destination"),
                                                  private_sshd.ADDRESS if loopback else None)]
                restarted = False
                if loopback:
                    try:
                        restarted = endpoint.ensure()
                    except InterruptedError:
                        raise
                    except (private_sshd.EndpointError, OSError, subprocess.SubprocessError) as error:
                        # later remote cells fail at once instead of generating a file set for nothing
                        unreachable = f"the private ssh endpoint stopped and could not be started again: {error}"
                        settle([cell], "failed", "transport", "the private ssh endpoint stopped and could not be "
                               f"started again before copy {iteration}: {error}")
                        return
                # until a step says otherwise the copy is under way: that is what a stop finds on disk
                item = dict(iteration=iteration, trial_index=trial_index, status="interrupted", command=commands[0])
                if restarted:
                    item["endpoint_restarted"] = True
                trial_index += 1
                cell["copies"].append(item)
                if kind not in UNCACHED:
                    limit = cool(case_index, cell, item, source, limit, "copy", copies)
                    if limit is None:
                        return
                if ceiling is not None:
                    # a reference copy's limit is its own, and may be longer than the one that catches hangs
                    limit = allocation.limit(ceiling)
                    if limit is None:
                        ended = True
                        settle([cell], "interrupted", "copy", f"allocation ended before copy {iteration} of {copies}")
                        return
                settle([cell], "interrupted", "copy", f"run stopped during copy {iteration} of {copies}")
                save()
                mark("command", case_index, item["trial_index"])
                options = dict(environment=endpoint.environment()) if loopback else {}
                outcome = timed_command(cell, item, commands, output / "logs" / trial, limit[0], contents["files"],
                                        **options)
                succeeded = outcome["ok"]
                if loopback:
                    _end_daemons(endpoint, item, succeeded)
                if outcome["timed_out"]:
                    ended = limit[1]
                    item["status"] = "interrupted" if ended else "timed_out"
                    settle([cell], item["status"], "copy",
                           f"allocation ended during copy {iteration} of {copies}" if ended else
                           f"copy {iteration} did not finish within {args.timeout:g} s" if ceiling is None else
                           f"copy {iteration} did not finish within {ceiling:.1f} s, {args.reference_limit:g} times "
                           f"the median of the {reference['beside']} cell")
                elif not succeeded:
                    codes = outcome["exit_codes"]
                    item["status"] = "failed"
                    settle([cell], "failed", "copy",
                           f"copy {iteration} could not be started: {outcome['launch_error']}"
                           if outcome["launch_error"] is not None else
                           f"copy {iteration} failed with exit " +
                           (f"code {codes[0]}" if len(codes) == 1 else f"codes {codes}") +
                           # rcp reports what went wrong on its output; its argument parser on stderr
                           f"; see 0.stdout.log and 0.stderr.log in logs/{trial}")
                elif reference is not None:
                    # neither cp nor rsync says what it copied: its copy stands on its exit status
                    item["status"] = "ok"
                else:
                    # output is read as text with stand-ins for stray bytes: only the summary matters
                    text = run._read(outcome["logs"][0]["stdout"])
                    reported = (_json_summary(text) if reports else
                                operations.summary_proof(variant, text, expected)[0])
                    if reported is None:
                        item["status"] = "failed"
                        settle([cell], "failed", "summary", f"copy {iteration} printed no JSON summary as its "
                               f"last line of output; see logs/{trial}/0.stdout.log")
                    else:
                        # only the counts that the summary was checked for are recorded
                        counts = {key: reported[key] for key in ("files_copied", "files_unchanged")
                                  if type(reported.get(key)) is int}
                        item["copy_summary"] = counts
                        if reports:
                            # the copy stands on its exit status and these counts: figures that are
                            # missing leave CPU and memory unavailable and are not a failure of rcp
                            item["resources"] = _figures(reported)
                            if loopback:
                                daemons = reported.get("remote")
                                daemons = daemons if isinstance(daemons, dict) else {}
                                item["role_resources"] = {role: _figures(daemons.get(role)) for role in ROLES}
                        wrong = [f"{key} is {counts.get(key, 'missing')}; expected {expected[key]}"
                                 for key in ("files_copied", "files_unchanged") if counts.get(key) != expected[key]]
                        if wrong:
                            item["status"] = "failed"
                            settle([cell], "failed", "summary",
                                   f"copy {iteration} reported an unexpected summary: " + "; ".join(wrong))
                        else:
                            item["status"] = "ok"
                if item["status"] != "ok":
                    save()
                    free(destination, case_index, item["trial_index"])
                    return
                if iteration == copies:
                    samples = [item["elapsed_seconds"] for item in cell["copies"]]
                    # in one step: a stop between two would leave a summary on an unfinished cell
                    cell.update(summary=dict(unit="seconds", median=statistics.median(samples), minimum=min(samples),
                                             maximum=max(samples), samples=samples),
                                outcome=dict(status="complete", stage=None, message=None))
                else:
                    settle([cell], "interrupted", "copy", f"run stopped after copy {iteration} of {copies}")
                # the measurement is on disk before the removal that a stop could interrupt
                save()
                # the tools work on the copy before it goes, and rrm's run is what removes it
                removed, failed = (follow(case_index, waiting, item, source, destination, contents)
                                   if waiting else (False, False))
                cleaned = time.monotonic()
                if not removed:
                    free(destination, case_index, item["trial_index"], plain=failed)
                measurements.add_cost(item, "cleanup", cleaned)

        def unrecordable(tool):
            """Why a tool of this build cannot be told to record, or None when it can."""
            capability = tracing["tools"].get(tool)
            return (None if capability == "enabled" else
                    f"this build of {tool} does not know {TRACE_OPTION}" if capability == "unsupported" else
                    f"this build of {tool} could not be asked whether it knows {TRACE_OPTION}")

        def traced_command(case_index, cell, what, build, source, files, *, cold, loopback):
            """Run one command of a complete cell with the recorder on; return whether it ran clean.

            `what` names the command, a "copy" or a "run" of a tool, and `build` makes its
            commands from the recorder's options. What became of it is the cell's `trace`, and
            only that: no outcome changes here. Whatever the recorder left is noted, too, after a
            command that failed. The command has a limit of its own, from what the cell's
            commands took: one that hangs must not cost the cells after it their time.
            """
            nonlocal ended, traced_bytes
            tool, label = cell["variant"]["tool"], "the traced " + what
            bound = min(args.timeout, tracing["limit"] * cell["summary"]["maximum"] + tracing["grace_seconds"])

            def close(status, message, **more):
                cell["trace"] = dict(more, status=status, message=message)
                return status == "ok"

            if unrecordable(tool) is not None:
                return close("not_run", unrecordable(tool))
            if traced_bytes >= tracing["budget_bytes"]:
                return close("not_run", "the traces of this run have filled their budget of "
                                        f"{tracing['budget_bytes']} bytes")
            limit = None if ended else allocation.limit(bound)
            if limit is None:
                ended = True
                return close("not_run", f"allocation ended before {label}")
            where = Path(cell["case_id"]) / cell["scenario"]
            if loopback:
                try:
                    endpoint.ensure()
                except InterruptedError:
                    raise
                except (private_sshd.EndpointError, OSError, subprocess.SubprocessError) as error:
                    # the next remote cell finds the endpoint as it is and settles what that means
                    return close("failed", "the private ssh endpoint stopped and could not be started again "
                                           f"before {label}: {error}")
            mark("trace", case_index)
            if cold:
                # until a step says otherwise this is under way: that is what a stop finds on disk
                close("interrupted", f"run stopped during cache preparation before {label}")
                save()
                try:
                    run._prepare_cache(args.cache, source, limit[0], cache_timeout=limit[0])
                except InterruptedError:
                    raise
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                    slow = _out_of_time(error)
                    ended = limit[1] and (slow or allocation.limit(bound) is None)
                    return close("interrupted" if ended else "timed_out" if slow else "failed",
                                 f"allocation ended during cache preparation before {label}" if ended else
                                 f"cache preparation before {label} failed: {error}")
                limit = allocation.limit(bound)
                if limit is None:
                    ended = True
                    return close("not_run", f"allocation ended after cache preparation before {label}")
            kept = trace_root / where
            kept.mkdir(parents=True, exist_ok=True)
            commands = build((f"{TRACE_OPTION}={kept / 'd9'}", f"--dial9-trace-scope={','.join(tracing['scopes'])}",
                              f"--dial9-max-size={tracing['max_size_bytes']}"))
            close("interrupted", f"run stopped during {label}", command=commands[0], limit_seconds=bound)
            save()
            item = cell["trace"]

            def note():
                """Note what the recorder left: every byte of it counts against the budget, named or not."""
                nonlocal traced_bytes
                left = _trace_left(kept)
                named = left[:MAX_TRACE_DIRECTORIES]
                item.update(directories=named, bytes=sum(directory["bytes"] for directory in named))
                traced_bytes += sum(directory["bytes"] for directory in left)

            options = dict(environment=endpoint.environment()) if loopback else {}
            try:
                outcome = timed_command(cell, item, commands, output / "logs" / where / "trace", limit[0], files,
                                        **options)
            except BaseException:
                # a stop. What was left is noted if it can be, and nothing takes the place of the stop
                try:
                    note()
                except OSError:
                    pass
                raise
            if loopback:
                # a daemon finishes its trace after rcp has returned: what it left is read once it is gone
                _end_daemons(endpoint, item, outcome["ok"])
            note()
            if outcome["timed_out"]:
                ended = limit[1]
                item.update(status="interrupted" if ended else "timed_out",
                            message=f"allocation ended during {label}" if ended else
                            f"{label} did not finish within {bound:.1f} s" + (
                                "" if bound == args.timeout else
                                f", {tracing['limit']:g} times the slowest {what} of its cell and "
                                f"{tracing['grace_seconds']:g} s to finish its trace"))
            elif not outcome["ok"]:
                codes = outcome["exit_codes"]
                item.update(status="failed",
                            message=f"{label} could not be started: {outcome['launch_error']}"
                            if outcome["launch_error"] is not None else
                            f"{label} failed with exit " +
                            (f"code {codes[0]}" if len(codes) == 1 else f"codes {codes}") +
                            f"; see 0.stdout.log and 0.stderr.log in logs/{where}/trace")
            else:
                item.update(status="ok", message=None)
            save()
            return item["status"] == "ok"

        def trace_cells(case_index, cell, followers, source, contents):
            """Record a complete copy cell once more, and each of its complete tool cells on that copy.

            The traced copy is made as every copy of the cell is, in a place of its own, and the
            tools run on it in their order: rrm's traced run is what removes it. A tool cell that
            did not complete has no traced run, and none has one when the traced copy failed.
            """
            cells = [cell, *followers]
            complete = [item for item in cells if item["outcome"]["status"] == "complete"]
            for item in cells:
                if item not in complete:
                    item["trace"] = dict(status="not_run", message="the cell did not complete")
            if cell not in complete:
                return
            kind = storage_of(cell["scenario"])
            trial = Path(cell["case_id"]) / cell["scenario"] / "trace"
            destination = scratch[HOME[kind]][1] / trial
            destination.parent.mkdir(parents=True, exist_ok=True)
            copied = traced_command(case_index, cell, "copy",
                                    lambda recorder: copy_commands(cell, source, destination, recorder),
                                    source, contents["files"], cold=kind not in UNCACHED, loopback=remote(cell))
            removed = False
            for follower in [item for name in TOOL_RUNS for item in complete[1:]
                             if TOOLS[item["scenario"]]["tool"] == name]:
                tool = TOOLS[follower["scenario"]]
                if not copied:
                    # why there is no traced copy to work on: it was not made for the reason its
                    # cell gives, or it was made and did not complete
                    follower["trace"] = dict(status="not_run", message=unrecordable(tool["tool"]) or (
                        cell["trace"]["message"] if cell["trace"]["status"] == "not_run" else
                        f"the traced copy of the {cell['scenario']} cell did not complete"))
                    continue
                places = dict(source=source, copy=destination,
                              tree=scratch[HOME[kind]][1] / follower["case_id"] / follower["scenario"] / "trace")
                makes = "tree" in tool["operands"]
                if makes:
                    places["tree"].parent.mkdir(parents=True, exist_ok=True)
                ran = traced_command(case_index, follower, "run", lambda recorder, follower=follower, places=places:
                                     [tool_command(follower, places, recorder)],
                                     source, contents["files"], cold=kind in COLD_TOOLS, loopback=False)
                if makes:
                    free(places["tree"], case_index, phase="trace")
                removed = removed or tool["removes"] and ran
            if not removed:
                # a traced rrm that failed is the recorder's failure as likely as rrm's: rrm still clears
                free(destination, case_index, phase="trace")
            save()

        def fail(cells, error):
            """Charge an error nobody foresaw to the cells it interrupted; finished cells keep their result."""
            for cell in cells:
                if cell["outcome"]["status"] != "complete":
                    cell.update(summary=None, outcome=dict(status="failed", stage="harness",
                        message=f"unexpected {type(error).__name__}: {error}"))

        for case_index, file_set in enumerate(file_sets):
            case = file_set["case"]
            cells = [cell for cell in record["cells"] if cell["case_id"] == case["id"]]
            if ended:
                settle(cells, "not_run", None, "allocation ended before this cell")
                continue
            # a tool cell is measured and settled with the cell whose copies it works on
            copying = [cell for cell in cells if cell["scenario"] not in TOOLS]
            if all(barred(cell) is not None for cell in copying):
                # nothing here can be measured, the tools on these copies included: the file set is
                # not generated for it
                for cell in copying:
                    settle([cell], "failed", *barred(cell))
                    leave(cell, following(cell, cells))
                save()
                continue
            # the cells of a file set share one home (see `selection`)
            home = HOME[storage_of(cells[0]["scenario"])]
            fixture = scratch[home][0] / case["id"]
            # an error nobody foresaw costs the file set or the cell it happened in, never the
            # ones after it. A stop signal is an exception too, and still ends the run.
            try:
                source = generate(case_index, file_set, cells, fixture)
                expected = operations.transfer_counts("fresh", file_set["expected_counts"])
            except InterruptedError:
                raise
            except Exception as error:
                if file_set["generation"]["status"] in ("not_run", "interrupted"):
                    file_set["generation"].update(status="failed",
                                                  message=f"unexpected {type(error).__name__}: {error}")
                fail(cells, error)
                source = None
                free(fixture, case_index)
            save()
            if source is None:
                continue
            for cell in copying:
                followers = following(cell, cells)
                if ended:
                    settle([cell, *followers], "not_run", None, "allocation ended before this cell")
                    continue
                # the tool cells that still take a run after the next copy
                waiting = list(followers)
                try:
                    measure(case_index, cell, source, expected, waiting, file_set["expected_counts"])
                    leave(cell, waiting)
                except InterruptedError:
                    raise
                except Exception as error:
                    # a tool cell that had already ended for a reason of its own keeps that reason
                    fail([cell, *waiting], error)
                    if endpoint is not None and remote(cell):
                        _end_daemons(endpoint, {}, False)
                    for item in (cell, *followers):
                        _bound_logs(output / "logs" / case["id"] / item["scenario"] / str(len(item["copies"])))
                        free(scratch[home][1] / case["id"] / item["scenario"], case_index)
                save()
                if tracing is None or cell["scenario"] in REFERENCES:
                    continue
                # the cells are measured and settled: what happens to a traced run is its own affair
                try:
                    trace_cells(case_index, cell, followers, source, file_set["expected_counts"])
                except InterruptedError:
                    raise
                except Exception as error:
                    for item in (cell, *followers):
                        if item["trace"]["status"] == "interrupted" or item["trace"]["message"] == "not started":
                            item["trace"] = dict(item["trace"], status="failed",
                                                 message=f"unexpected {type(error).__name__}: {error}")
                    if endpoint is not None and remote(cell):
                        _end_daemons(endpoint, {}, False)
                    for item in (cell, *followers):
                        _bound_logs(output / "logs" / case["id"] / item["scenario"] / "trace")
                        free(scratch[home][1] / case["id"] / item["scenario"] / "trace", case_index, phase="trace")
                save()
            free(fixture, case_index)
        _close_traces(record, "the run ended before the traced run")
        complete = sum(cell["outcome"]["status"] == "complete" for cell in record["cells"])
        record["status"] = ("complete" if complete == len(record["cells"]) else "partial" if complete else "failed")
        finished = True
    except BaseException as error:
        record["status"] = "failed"
        record["error"] = str(error) or type(error).__name__
        for cell in record["cells"]:
            if cell["outcome"]["message"] == "not started":
                cell["outcome"] = dict(status="not_run", stage=None, message="the run stopped before this cell")
        _close_traces(record, "the run stopped before the traced run")
        raise
    finally:
        # save first; a stop signal that arrives now waits until the results are on disk
        with SignalCancellation():
            try:
                measurements.add_cost(record, "total", run_started)
                if sampler is not None:
                    sampler.finish(record["status"] != "failed")
                _persist(output, record, sampler)
            finally:
                if endpoint is not None:
                    # sshd runs in a session of its own and would outlive this process: it and the
                    # keys go with the run, whatever ended it, a save that failed included
                    endpoint.stop()
                    _bound_logs(output / "logs")
        # a stopped run must exit within seconds and an ended allocation has no time left to spend
        for directory in made:
            limit = allocation.limit(args.timeout) if finished and not ended else None
            if limit is not None and (remover is None or _remove_with(remover, directory, limit[0]) != "removed"):
                _remove(directory, limit[0])
    return record


class Invalid(ValueError):
    """A results document that fails validation. Messages name fields and never quote the document."""


def _check(condition, message):
    if not condition:
        raise Invalid(message)


def _number(value, name, *, positive=False):
    _check(type(value) in (int, float) and math.isfinite(value) and (value > 0 if positive else value >= 0),
           f"{name} must be a finite {'positive' if positive else 'non-negative'} number")
    return value


def _text(value, limit=256):
    return isinstance(value, str) and 0 < len(value) <= limit


def _identifier(value):
    return isinstance(value, str) and len(value) <= 64 and run.ID_PATTERN.fullmatch(value) is not None


def validate(record):
    """Check a results document before anything is concluded from it.

    Covers what qualification and the public record read: status, time, revision, context,
    tools, file sets, cells, copies and summaries. Environment, setup, per-copy resources and
    sampled telemetry are diagnostics that their readers check field by field. The only
    exception raised is Invalid.
    """
    try:
        return _validate(record)
    except Invalid:
        raise
    except (ArithmeticError, AttributeError, LookupError, TypeError, ValueError) as error:
        raise Invalid("malformed benchmark matrix result") from error


def _validate(record):
    _check(isinstance(record, dict) and record.get("schema") == SCHEMA, "not a benchmark matrix result")
    _check(record.get("status") in RUN_STATUSES, "invalid matrix status")
    _check(isinstance(record.get("run_id"), str) and re.fullmatch(r"[0-9a-f]{32}", record["run_id"]),
           "run_id must be 32 hexadecimal digits")
    stamp = record.get("timestamp")
    # exactly the spelling this runner writes: parsers differ on everything looser, and a time
    # that one reader accepts and the next rejects would stop a result from being collected
    try:
        moment = datetime.fromisoformat(stamp) if isinstance(stamp, str) and TIMESTAMP.fullmatch(stamp) else None
    except ValueError:
        moment = None
    _check(moment is not None, "timestamp must be an ISO 8601 UTC time")
    revision = record.get("revision")
    # no further keys: consumers copy the revision as it is
    _check(isinstance(revision, dict) and set(revision) == {"commit", "branch", "dirty"}
           and all(revision[key] is None or _text(revision[key]) for key in ("commit", "branch"))
           and (revision["dirty"] is None or type(revision["dirty"]) is bool), "invalid revision")
    context = record.get("context")
    _check(isinstance(context, dict) and context.get("verification") == dict(policy=POLICY), "invalid matrix context")
    repetitions = context.get("repetitions")
    _check(type(repetitions) is int and 1 <= repetitions <= MAX_COPIES, "invalid matrix repetitions")
    _number(context.get("timeout_seconds"), "context.timeout_seconds", positive=True)
    _check(context.get("purpose") in PURPOSES and context.get("cache_policy") in CACHE_POLICIES
           and _text(context.get("runner_label"))
           and all(isinstance(context.get(key), str) and len(context[key]) <= 4096
                   for key in ("repository", "run_url", "source", "destination")), "invalid matrix context")
    storage = context.get("storage_ids")
    _check(isinstance(storage, dict) and set(storage) == {"source", "destination"}
           and all(value is None or _text(value) for value in storage.values()), "invalid storage identities")
    # the storage beside the disks, for the cells that work there: what identifies it, and either
    # where it is or why this run has none
    elsewhere = context.get("storages", {})
    _check(isinstance(elsewhere, dict) and set(elsewhere) <= set(STORAGES) and all(
        isinstance(item, dict)
        and (_text(item["unavailable"], MESSAGE_LIMIT) and set(item) == {"unavailable", "storage_ids"}
             if "unavailable" in item else
             all(isinstance(item.get(side), str) and 0 < len(item[side]) <= 4096 for side in ("source", "destination")))
        and isinstance(item.get("storage_ids"), dict) and set(item["storage_ids"]) == {"source", "destination"}
        and all(value is None or _text(value) for value in item["storage_ids"].values())
        for item in elsewhere.values()), "invalid storages")
    # how a run that records traces does it, and which of its tools know the recorder's option
    tracing = context.get("trace")
    _check(tracing is None or isinstance(tracing, dict)
           and set(tracing) == {"scopes", "max_size_bytes", "budget_bytes", "limit", "grace_seconds", "tools"}
           and isinstance(tracing["scopes"], list) and tracing["scopes"]
           and all(isinstance(scope, str) for scope in tracing["scopes"])
           and len(set(tracing["scopes"])) == len(tracing["scopes"]) and set(tracing["scopes"]) <= set(TRACE_SCOPES)
           and all(type(tracing[key]) is int and tracing[key] > 0 for key in ("max_size_bytes", "budget_bytes"))
           and all(type(tracing[key]) in (int, float) and math.isfinite(tracing[key]) for key in ("limit", "grace_seconds"))
           and tracing["limit"] > 0 and tracing["grace_seconds"] >= 0
           and isinstance(tracing["tools"], dict) and set(tracing["tools"]) <= {"rcp", *TOOL_RUNS}
           and all(isinstance(value, str) and value in TRACE_CAPABILITIES for value in tracing["tools"].values()),
           "invalid trace settings")
    tools = record.get("tools")
    # a run that stops before it has read its tools still reports, with none recorded
    _check(isinstance(tools, dict)
           and set(tools) <= {"filegen", "rcp", "rcpd", *TOOL_RUNS, *REFERENCE_RUNS} and all(
        isinstance(tool, dict) and isinstance(tool.get("sha256"), str) and re.fullmatch(r"[0-9a-f]{64}", tool["sha256"])
        and _text(tool.get("path"), 4096) and _text(tool.get("version"), 4096) for tool in tools.values()),
        "invalid tools")
    cells = record.get("cells")
    _check(isinstance(cells, list) and 1 <= len(cells) <= MAX_CELLS, "matrix result needs 1..64 cells")
    file_sets = record.get("file_sets")
    _check(isinstance(file_sets, list) and len(file_sets) <= MAX_CELLS and all(
        isinstance(item, dict) and isinstance(item.get("case"), dict) and _identifier(item["case"].get("id"))
        and isinstance(item.get("expected_counts"), dict) and isinstance(item.get("generation"), dict)
        and item["generation"].get("status") in GENERATION_STATUSES for item in file_sets), "invalid matrix file sets")
    known = [item["case"]["id"] for item in file_sets]
    _check(len(set(known)) == len(known), "duplicate matrix file set")
    seen = set()
    for index, cell in enumerate(cells):
        name = f"cells[{index}]"
        _check(isinstance(cell, dict) and _identifier(cell.get("case_id")) and cell["case_id"] in known
               and _identifier(cell.get("scenario")), f"{name} has an invalid file set or scenario")
        key = (cell["case_id"], cell["scenario"])
        _check(key not in seen, f"{name} duplicates a cell")
        seen.add(key)
        kind = storage_of(cell["scenario"]) if cell["scenario"] in SCENARIOS else "disks"
        _check(kind == "disks" or kind in elsewhere, f"{name} is on storage that the context does not describe")
        _check(isinstance(cell.get("cell_id"), str) and re.fullmatch(r"[0-9a-f]{64}", cell["cell_id"]),
               f"{name}.cell_id must be a SHA256 hex digest")
        variant = cell.get("variant")
        # a tool cell and a reference cell run their tool; every other cell is a copy by the one copy variant
        expected = _variant(cell["scenario"], dict(id=VARIANT))["id"]
        _check(isinstance(variant, dict) and variant.get("id") == expected and isinstance(variant.get("args"), list)
               and all(isinstance(argument, str) for argument in variant["args"]), f"{name}.variant is invalid")
        outcome = cell.get("outcome")
        _check(isinstance(outcome, dict) and outcome.get("status") in CELL_OUTCOMES
               and all(field in outcome and (outcome[field] is None or isinstance(outcome[field], str))
                       for field in ("stage", "message")), f"{name}.outcome is invalid")
        copies = cell.get("copies")
        _check(isinstance(copies, list) and len(copies) <= repetitions, f"{name}.copies is invalid")
        _check(kind == "disks" or "unavailable" not in elsewhere[kind]
               or (not copies and outcome["status"] in ("failed", "not_run")),
               f"{name} holds a measurement on storage that the run did not have")
        for position, item in enumerate(copies, 1):
            label = f"{name}.copies[{position - 1}]"
            _check(isinstance(item, dict) and type(item.get("iteration")) is int and item["iteration"] == position
                   and item.get("status") in COPY_STATUSES and type(item.get("trial_index")) is int
                   and item["trial_index"] >= 0, f"{label} is invalid")
            if item["status"] == "ok":
                _number(item.get("elapsed_seconds"), f"{label}.elapsed_seconds")
                _check(item.get("exit_codes") == [0] and item.get("timed_out") is False,
                       f"{label} is ok without a clean exit")
            elif item.get("elapsed_seconds") is not None:
                _number(item["elapsed_seconds"], f"{label}.elapsed_seconds")
        summary = cell.get("summary")
        if outcome["status"] == "complete":
            _check(len(copies) == repetitions and all(item["status"] == "ok" for item in copies),
                   f"{name} is complete without every copy")
            samples = [item["elapsed_seconds"] for item in copies]
            _check(isinstance(summary, dict) and summary.get("unit") == "seconds"
                   and isinstance(summary.get("samples"), list), f"{name}.summary is invalid")
            # numbers by type: True equals 1, so a comparison alone would let booleans through
            for key in ("median", "minimum", "maximum"):
                _number(summary.get(key), f"{name}.summary.{key}")
            for sample in summary["samples"]:
                _number(sample, f"{name}.summary.samples")
            _check(summary["samples"] == samples and summary["minimum"] == min(samples)
                   and summary["maximum"] == max(samples) and summary["median"] == statistics.median(samples),
                   f"{name}.summary does not match its copies")
        else:
            _check(summary is None, f"{name} has a summary without completing")
        _validate_trace(cell, name, tracing)
    # a run with reference cells says what multiple of rcp's time their copies were given, and each
    # such cell that was measured was given that multiple of the median of the cell beside it
    if any(cell["scenario"] in REFERENCES for cell in cells):
        _number(context.get("reference_limit"), "context.reference_limit", positive=True)
    else:
        _check("reference_limit" not in context, "a run without reference cells names a reference limit")
    for index, cell in enumerate(cells):
        name = f"cells[{index}]"
        if cell["scenario"] not in REFERENCES:
            _check("limit_seconds" not in cell, f"{name} has a limit that only a reference cell has")
            continue
        beside = next((other for other in cells[:index] if (other["case_id"], other["scenario"]) ==
                       (cell["case_id"], REFERENCES[cell["scenario"]]["beside"])), None)
        _check(beside is not None, f"{name} has no copy cell beside it before it")
        if "limit_seconds" in cell:
            _number(cell["limit_seconds"], f"{name}.limit_seconds", positive=True)
            _check(beside["outcome"]["status"] == "complete"
                   and cell["limit_seconds"] == context["reference_limit"] * beside["summary"]["median"],
                   f"{name}.limit_seconds is not the run's multiple of the median beside it")
        else:
            _check(not cell["copies"], f"{name} was measured without a limit")
    complete = sum(cell["outcome"]["status"] == "complete" for cell in cells)
    expected = "complete" if complete == len(cells) else "partial" if complete else "failed"
    # a stopped run reports "running" or "failed" whatever its finished cells say
    _check(record["status"] in ("running", "failed", expected), "matrix status differs from its cells")
    _check(record.get("error") is None or isinstance(record["error"], str), "error must be a string")
    _check(type(record.get("removal_failures", 0)) is int and record.get("removal_failures", 0) >= 0,
           "removal_failures must be a count")
    # how the trees of the run were cleared, and why rrm stopped clearing them if it did
    _check(context.get("removal") in (None, *REMOVALS), "invalid removal tool")
    _check("rrm_fallback" not in record or _text(record["rrm_fallback"]), "rrm_fallback must be a short text")
    _check(isinstance(record.get("phase_seconds", {}), dict), "phase_seconds must be an object")
    return record


def _validate_trace(cell, name, tracing):
    """Check what a cell says of its traced run: every cell of the rcp tools says it in a run that records traces."""
    if tracing is None:
        _check("trace" not in cell, f"{name} has a trace in a run that records none")
        return
    if cell["scenario"] in REFERENCES:
        _check("trace" not in cell, f"{name} has a trace that only a cell of the rcp tools has")
        return
    trace = cell.get("trace")
    _check(isinstance(trace, dict) and trace.get("status") in TRACE_STATUSES and "message" in trace
           and (trace["message"] is None or isinstance(trace["message"], str)), f"{name}.trace is invalid")
    _check(trace["status"] == "not_run" or cell["outcome"]["status"] == "complete",
           f"{name} was traced without completing")
    if trace["status"] == "ok":
        _number(trace.get("elapsed_seconds"), f"{name}.trace.elapsed_seconds")
        _check(trace.get("exit_codes") == [0] and trace.get("timed_out") is False,
               f"{name}.trace is ok without a clean exit")
    elif trace.get("elapsed_seconds") is not None:
        _number(trace["elapsed_seconds"], f"{name}.trace.elapsed_seconds")
    if "limit_seconds" in trace:
        _number(trace["limit_seconds"], f"{name}.trace.limit_seconds", positive=True)
    if trace["status"] == "ok" or "directories" in trace:
        directories = trace.get("directories")
        _check(isinstance(directories, list) and len(directories) <= MAX_TRACE_DIRECTORIES and all(
            isinstance(item, dict) and set(item) == {"name", "files", "bytes"}
            and _text(item["name"], 255) and "/" not in item["name"] and item["name"] not in (".", "..")
            and all(type(item[key]) is int and item[key] >= 0 for key in ("files", "bytes"))
            for item in directories) and len({item["name"] for item in directories}) == len(directories),
            f"{name}.trace.directories is invalid")
        _check(type(trace.get("bytes")) is int and trace["bytes"] == sum(item["bytes"] for item in directories),
               f"{name}.trace.bytes is not the sum of its directories")


if __name__ == "__main__":
    def _sigterm(_signum, _frame):
        raise InterruptedError("SIGTERM")
    signal.signal(signal.SIGTERM, _sigterm)
    try:
        main()
    except Exception as exc:
        print(f"benchmark matrix failed: {exc}", file=sys.stderr)
        sys.exit(1)
