#!/usr/bin/env python3
"""Measure local directory scheduling and compare release copy tools on fresh destinations."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

REPO = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(REPO))
from benchmarks.operations import expected_counts
from benchmarks.run import _tool, environment, scan_tree, validate_tree

MANIFEST = REPO / "benchmarks/cases.json"
WINDOW = "RCP_EXPERIMENT_DIRECTORY_WINDOW"
CREATE = "RCP_EXPERIMENT_CREATE_TIMING"
WORKERS = ["--max-workers=4", "--max-blocking-threads=32"]
FILE_LIMIT = 32
DEEP = "deep-20x80"
DEFAULT_CASES = [DEEP, "tiny", "medium"]
VARIANTS = ["native", "w1", "w8", "w32", "cp-a"]
STOCK_VARIANTS = ["native", "stock-default", "stock-32", "cp-r", "cp-a"]
WINDOWS = {"w1": 1, "w8": 8, "w32": 32, "w1-f1": 1}


def case_shapes():
    deep = next(case for case in json.loads(MANIFEST.read_text())["cases"] if case["id"] == DEEP)
    if (deep["directory_widths"], deep["files_per_directory"], deep["file_size_bytes"]) != (
        [20] + [1] * 79, 1, 8
    ):
        raise ValueError("the repository deep fixture has changed")
    shapes = {
        "tiny": (32, 256, 1024),
        "medium": (32, 16, 262144),
        "flat": (1, 8192, 1024),
        "smoke": (2, 2, 16),
    }
    return {DEEP: deep, **{
        name: dict(id=name, directory_widths=[parents], files_per_leaf=files, file_size_bytes=size)
        for name, (parents, files, size) in shapes.items()
    }}


def schedule(case, repeats, variants):
    if case == DEEP:
        return [(1, 1, "w1-f1")]
    # every five rounds give each variant each position once. reverse the next five rounds
    # to balance directional carryover when running ten repetitions
    rows = []
    for index in range(repeats):
        offsets = [0, 1, 4, 2, 3]
        if index // 5 % 2:
            offsets.reverse()
        for position, offset in enumerate(offsets, 1):
            rows.append((index + 1, position, variants[(index + offset) % 5]))
    return rows


def generated_shape(scan, case):
    """Check fanout, depth, and file count in every directory, including the fixture root."""
    if scan["counts"] != expected_counts(case):
        raise ValueError(f"fixture counts differ from its definition: {scan['counts']}")
    directories = [""]
    children = defaultdict(Counter)
    for relative, entry in scan["entries"].items():
        parent = relative.rpartition("/")[0]
        kind = entry["type"]
        children[parent][kind] += 1
        if kind == "directory":
            directories.append(relative)
        elif entry["size"] != case["file_size_bytes"]:
            raise ValueError(f"unexpected fixture file size at {relative}")
    widths = case["directory_widths"]
    file_parents = 0
    for relative in directories:
        depth = relative.count("/") + 1 if relative else 0
        if depth > len(widths):
            raise ValueError(f"unexpected fixture depth at {relative}")
        subdirs = widths[depth] if depth < len(widths) else 0
        files = case.get("files_per_directory", 0) if subdirs else case.get(
            "files_per_leaf", case.get("files_per_directory", 0))
        if (children[relative]["directory"], children[relative]["file"]) != (subdirs, files):
            raise ValueError(f"unexpected fixture fanout or file count in {relative or '.'}")
        file_parents += int(files > 0)
    return {"counts": scan["counts"], "digest": scan["digest"], "file_parents": file_parents,
            "directory_depth": len(widths)}


def clean_environment():
    env = {key: value for key, value in os.environ.items() if not key.startswith("RCP_")}
    env.pop("RUST_LOG", None)
    env.pop("TOKIO_WORKER_THREADS", None)
    env["LC_ALL"] = "C"
    return env


def capture_copy(row, command, env, timeout):
    row["command"] = command
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.monotonic_ns()
    try:
        result = subprocess.run(command, env=env, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired as error:
        stdout, stderr = error.stdout or b"", error.stderr or b""
        row.update(returncode=None, timed_out=True)
    else:
        stdout, stderr = result.stdout, result.stderr
        row.update(returncode=result.returncode, timed_out=False)
    finally:
        row["wall_seconds"] = (time.monotonic_ns() - start) / 1e9
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        row["user_seconds"] = after.ru_utime - before.ru_utime
        row["system_seconds"] = after.ru_stime - before.ru_stime
        row["cpu_seconds"] = row["user_seconds"] + row["system_seconds"]
    row["stdout"] = stdout.decode(errors="replace")
    row["stderr"] = stderr.decode(errors="replace")
    if row["timed_out"]:
        raise TimeoutError(f"copy exceeded {timeout} seconds")
    if row["returncode"] != 0:
        raise RuntimeError(f"copy exited {row['returncode']}: {row['stderr'].strip()}")


def observation(stderr, marker, expected, integer_fields, float_fields=()):
    lines = [line for line in stderr.splitlines() if line.split(maxsplit=1)[:1] == [marker]]
    if len(lines) != int(expected):
        raise ValueError(f"expected {int(expected)} {marker} records, found {len(lines)}")
    if not lines:
        return None
    parts = [word.split("=", 1) for word in lines[0].split()[1:]]
    fields = dict(parts)
    if len(fields) != len(parts) or set(fields) != set(integer_fields) | set(float_fields):
        raise ValueError(f"unexpected fields in {marker}: {lines[0]}")
    data = {name: int(fields[name]) for name in integer_fields}
    data.update({name: float(fields[name]) for name in float_fields})
    if any(value < 0 or not math.isfinite(value) for value in data.values()):
        raise ValueError(f"invalid measurements in {marker}: {lines[0]}")
    return data


def validate_observations(row, source, create_timing):
    window = WINDOWS.get(row["variant"])
    file_limit = row["file_limit"]
    files = source["counts"]["files"]
    timings = observation(row["stderr"], "RCP_CREATE_TIMING", create_timing,
                          ("count", "sum_ns", "p50_upper_ns", "p95_upper_ns"))
    row["create_timing"] = timings
    if timings and (timings["count"] != files or timings["p50_upper_ns"] > timings["p95_upper_ns"]):
        raise ValueError(f"inconsistent exclusive destination create statistics: {timings}")
    directory = observation(row["stderr"], "RCP_DIRECTORY_WINDOW", window is not None,
                            ("window", "file_limit", "files", "peak_directories", "peak_files"),
                            ("mean_directories", "mean_siblings"))
    row["directory_window"] = directory
    if directory is None:
        return
    if (directory["window"], directory["file_limit"], directory["files"]) != (window, file_limit, files):
        raise ValueError(f"directory scheduler reported different controls or file count: {directory}")
    peak_dirs = directory["peak_directories"]
    peak_files = directory["peak_files"]
    if not (1 <= peak_dirs <= min(window, source["file_parents"])
            and 1 <= peak_files <= min(file_limit, files)):
        raise ValueError(f"scheduler reservation peaks exceed the fixture or limits: {directory}")
    if row["case"] == "flat" and peak_dirs != 1:
        raise ValueError(f"flat control reported {peak_dirs} active directories")


def sync_scratch(path, sync, timeout):
    # GNU sync -f uses syncfs on the filesystem containing path
    subprocess.run([sync, "-f", str(path)], check=True, capture_output=True, timeout=timeout)


def checkpoint(handle, report):
    # keep the exclusive output fd, including when another process renames its pathname
    encoded = json.dumps(report, indent=2, allow_nan=False) + "\n"
    handle.seek(0)
    handle.write(encoded)
    handle.truncate()
    handle.flush()


def summaries(rows):
    groups = defaultdict(lambda: defaultdict(list))
    for row in rows:
        if row["status"] == "ok":
            groups[row["case"]][row["variant"]].append(row)
    result = {}
    for case, variants in groups.items():
        result[case] = {}
        for variant, samples in variants.items():
            value = {"n": len(samples)}
            for field in ("wall_seconds", "cpu_seconds", "user_seconds", "system_seconds"):
                values = [sample[field] for sample in samples]
                value[field] = {"min": min(values), "median": statistics.median(values), "max": max(values)}
            result[case][variant] = value
    return result


def trial(row, source, destination, reference, fixture, tools, args):
    sync_scratch(destination.parent, tools["sync"]["path"], args.timeout)
    row["warmed_source_digest"] = scan_tree(source)["digest"]
    if row["warmed_source_digest"] != fixture["digest"]:
        raise ValueError("source tree changed since its initial verification")
    variant = row["variant"]
    file_limit = 1 if variant == "w1-f1" else FILE_LIMIT
    cp_mode = {"cp-a": "-a", "cp-r": "-R"}.get(variant)
    create_timing = not (args.no_create_timing or args.stock_rcp or cp_mode)
    window = WINDOWS.get(variant)
    env = clean_environment()
    if window is not None:
        env[WINDOW] = str(window)
    if create_timing:
        env[CREATE] = "1"
    row.update(file_limit=None if cp_mode or variant == "stock-default" else file_limit,
               experiment_env={WINDOW: env.get(WINDOW), CREATE: env.get(CREATE)})
    if cp_mode:
        command = [tools["cp"]["path"], cp_mode]
    elif variant == "stock-default":
        command = [tools["stock_rcp"]["path"]]
    else:
        tool = "stock_rcp" if variant == "stock-32" else "rcp"
        command = [tools[tool]["path"], *WORKERS, f"--max-files-in-flight={file_limit}"]
    start_to_sync = time.monotonic_ns()
    capture_copy(row, [*command, f"--reflink={args.reflink}", "--", str(source), str(destination)],
                 env, args.timeout)
    validate_observations(row, fixture, create_timing)
    sync_start = time.monotonic_ns()
    sync_scratch(destination.parent, tools["sync"]["path"], args.timeout)
    sync_end = time.monotonic_ns()
    row["post_copy_sync_seconds"] = (sync_end - sync_start) / 1e9
    row["copy_to_sync_seconds"] = (sync_end - start_to_sync) / 1e9
    row["destination"] = validate_tree(source, destination, reference)
    if not row["destination"]["ok"]:
        raise ValueError(f"copy verification failed: {row['destination']}")
    shutil.rmtree(destination)


def run_case(case, args, report, handle):
    name = case["id"]
    details = {"definition": case, "status": "running"}
    report["cases"][name] = details
    tools = report["tools"]
    with tempfile.TemporaryDirectory(prefix="rcp-loc-", dir=args.scratch) as scratch:
        work = Path(scratch)
        command = [tools["filegen"]["path"], str(work), ",".join(map(str, case["directory_widths"])),
                   str(case.get("files_per_leaf", case.get("files_per_directory"))),
                   str(case["file_size_bytes"]), f"--bufsize={min(case['file_size_bytes'], 1048576)}",
                   *WORKERS, f"--max-files-in-flight={FILE_LIMIT}"]
        if "files_per_leaf" in case:
            command.append("--leaf-files")
        details["filegen_command"] = command
        checkpoint(handle, report)
        print(f"Generating {name} on {args.scratch}", flush=True)
        subprocess.run(command, check=True, capture_output=True, timeout=args.timeout, env=clean_environment())
        source = work / "filegen"
        if source.stat().st_dev != work.stat().st_dev:
            raise ValueError("fixture source and fresh destination parent use different devices")
        reference = scan_tree(source)
        fixture = generated_shape(reference, case)
        details["source"] = fixture
        variants = STOCK_VARIANTS if args.stock_rcp else VARIANTS
        for sequence, (repeat, position, variant) in enumerate(schedule(name, args.repeats, variants), 1):
            row = dict(case=name, repeat=repeat, position=position, variant=variant, status="running")
            report["trials"].append(row)
            checkpoint(handle, report)
            print(f"  {name} round {repeat} position {position} {variant}", flush=True)
            try:
                trial(row, source, work / f"dst-{sequence:04d}", reference, fixture, tools, args)
            except (Exception, KeyboardInterrupt) as error:
                row.update(status="failed", error=str(error) or type(error).__name__)
                raise
            row["status"] = "ok"
            checkpoint(handle, report)
        details["final_source_digest"] = scan_tree(source)["digest"]
        if details["final_source_digest"] != fixture["digest"]:
            raise ValueError("source tree changed during the final copy")
    sync_scratch(args.scratch, tools["sync"]["path"], args.timeout)
    details["status"] = "ok"


def now():
    return datetime.now(timezone.utc).isoformat()


def run(args, handle):
    report = dict(schema_version=1, status="running", started_utc=now(), scratch=str(args.scratch),
                  argv=sys.argv, cases={}, trials=[])
    try:
        report["tools"] = {name: _tool(path) for name, path in (
            ("rcp", args.rcp), ("filegen", args.filegen), ("cp", shutil.which("cp") or "cp"),
            ("sync", shutil.which("sync") or "sync"))}
        if args.stock_rcp:
            report["tools"]["stock_rcp"] = _tool(args.stock_rcp)
        if any("GNU coreutils" not in report["tools"][name]["version"] for name in ("cp", "sync")):
            raise ValueError("the reference copy and filesystem sync require GNU coreutils")
        report["environment"] = environment(args.scratch, args.scratch)
        fs = os.statvfs(args.scratch)
        report["environment"].update(python=sys.version.split()[0], free_bytes=fs.f_bavail * fs.f_frsize,
                                     free_inodes=fs.f_favail, scratch_st_dev=os.stat(args.scratch).st_dev)
        report["driver_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        report["case_manifest_sha256"] = hashlib.sha256(MANIFEST.read_bytes()).hexdigest()
        report["protocol"] = {
            "suite": "stock" if args.stock_rcp else "window",
            "cases": args.case, "repeats": args.repeats, "timeout_per_command_seconds": args.timeout,
            "workers": WORKERS, "file_limit": FILE_LIMIT, "deep_window_and_file_limit": 1,
            "limits_apply_to": "RCP except stock-default. Each trial records the full command.",
            "reflink": args.reflink,
            "variant_order": "Latin square, position-balanced every five rounds, mirrored every other square",
            "create_timing_enabled": not (args.no_create_timing or args.stock_rcp),
            "cache": "Immediately before each copy, enumerate the same case source and read every byte. "
                     "Do not drop client, host, or device caches. Actual cache residency is unmeasured.",
            "fixture": "filegen random bytes without a seed. All variants and rounds within a case use one source.",
            "verification": "Exact relative directory and regular-file paths, sizes, and SHA-256 contents. "
                            "Verify each destination and recheck the source after its final trial. "
                            "Directory counts exclude the fixture root.",
            "copy": "One local foreground process. Unique absent destination per trial in the source filesystem. "
                    "RCP uses default preservation settings. GNU cp -a uses archive settings, and "
                    "cp -R uses recursive defaults. Each receives the explicitly selected --reflink policy.",
            "timing": "Wall clock from monotonic launch to subprocess return. User and system CPU are waited-child "
                      "getrusage deltas across that isolated command. Generation, pre-read, syncfs, verification, "
                      "and destination removal occur outside the timed interval.",
            "sync": "GNU sync -f on the scratch filesystem before every source pre-read, after each successful "
                    "copy before verification and deletion, and after removal of each case's temporary directory. "
                    "The separate copy_to_sync_seconds interval ends when the post-copy sync returns and includes "
                    "launch, copy, parsing the two diagnostic lines, and the filesystem flush.",
            "environment": "Unset inherited RCP_* variables, RUST_LOG and TOKIO_WORKER_THREADS. Set LC_ALL=C "
                           "and the experiment controls recorded per copy. A null control is unset.",
            "deep": "One window=1, files-in-flight=1 progress check with a deadline, outside the speed comparison.",
        }
        shapes = case_shapes()
        for name in args.case:
            run_case(shapes[name], args, report, handle)
        report["status"] = "ok"
    except (Exception, KeyboardInterrupt) as error:
        message = str(error) or type(error).__name__
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            message += "\n" + error.stderr.decode(errors="replace")
        report.update(status="failed", error=message)
        for details in report["cases"].values():
            if details["status"] == "running":
                details.update(status="failed", error=message)
        raise
    finally:
        report.update(finished_utc=now(), summaries=summaries(report["trials"]))
        checkpoint(handle, report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rcp", required=True, type=Path, help="candidate release rcp")
    parser.add_argument("--stock-rcp", type=Path,
                        help="compare an unpatched release with cp -R, cp -a and the inactive prototype")
    parser.add_argument("--filegen", required=True, type=Path, help="release filegen")
    parser.add_argument("--scratch", required=True, type=Path, help="existing writable directory")
    parser.add_argument("--output", required=True, type=Path,
                        help="new JSON file outside scratch, or an existing directory for results.json")
    parser.add_argument("--case", action="append", choices=[*DEFAULT_CASES, "flat", "smoke"],
                        help="repeat this option to select cases (default: deep-20x80, tiny, medium)")
    parser.add_argument("--repeats", type=int, default=5, help="rounds per performance case (default: 5)")
    parser.add_argument("--timeout", type=int, default=300, help="seconds per command (default: 300)")
    parser.add_argument("--reflink", choices=["auto", "never"], default="auto",
                        help="local copy acceleration policy for both rcp and cp (default: auto)")
    parser.add_argument("--no-create-timing", action="store_true",
                        help="disable destination create instrumentation for every rcp variant")
    args = parser.parse_args()
    args.case = args.case or (["tiny", "medium", "flat"] if args.stock_rcp else DEFAULT_CASES)
    if args.stock_rcp and DEEP in args.case:
        parser.error("the deep progress check exercises the directory window and belongs in the window suite")
    if len(args.case) != len(set(args.case)) or min(args.repeats, args.timeout) < 1:
        parser.error("cases must be unique, and repeats and timeout must be positive")
    args.scratch = args.scratch.resolve(strict=True)
    if not args.scratch.is_dir():
        parser.error("scratch must be an existing directory")
    output = args.output / "results.json" if args.output.is_dir() else args.output
    output = output.parent.resolve(strict=True) / output.name
    if output.is_relative_to(args.scratch):
        parser.error("choose an output location outside scratch")
    with output.open("x+", encoding="utf-8") as handle:
        run(args, handle)
    print(f"Saved verified samples to {output}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
