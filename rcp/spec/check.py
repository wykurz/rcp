#!/usr/bin/env python3
"""Model-check RCP's TLA+ protocol specifications and validate Rust execution traces.

Discovers TLC automatically from:
  1. --tlc-jar / RCP_TLC_JAR (invoked via `java -XX:+UseParallelGC -cp <jar> tlc2.TLC`)
  2. --tlc-bin / RCP_TLC_BIN
  3. `tlc` on PATH (provided by `nix develop` and CI's `.depot/actions/setup-tlc`)
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

if __package__:
    from . import trace_schema
else:
    import trace_schema


SPEC_ROOT = Path(__file__).resolve().parent

MODEL_CONFIGS: list[tuple[str, str, str]] = [
    ("remote-session", "RemoteSession", "RemoteSession.cfg"),
    ("remote-transfer", "RemoteTransferMC", "ReserveBranchMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "DryRunMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "RootRejectMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "ReserveDepthMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "ReserveLaneMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "SiblingTeardownMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "SourceJobsMC.cfg"),
    ("remote-transfer", "BoundedAdmissionMC", "BoundedReadyMC.cfg"),
    ("remote-transfer", "BoundedAdmissionMC", "BoundedStreamMC.cfg"),
    ("remote-transfer", "ManifestAdmissionMC", "ManifestAdmissionMC.cfg"),
    ("remote-transfer", "DirectoryCreditMC", "DirectoryCreditMC.cfg"),
    ("remote-transfer", "DirectoryCreditMC", "DirectoryCreditPathMC.cfg"),
    ("remote-transfer", "DirectoryCreditDisconnectMC", "DirectoryCreditDisconnectMC.cfg"),
    ("remote-transfer", "FileAccountingMC", "FileAccountingMC.cfg"),
    ("remote-transfer", "DeleteRetryMC", "DeleteRetryMC.cfg"),
    ("remote-transfer", "RemoteDeleteMC", "RemoteDeleteMC.cfg"),
    ("remote-transfer", "RemoteDeleteMC", "RemoteDeleteFailEarlyMC.cfg"),
    ("remote-transfer", "RemoteDeleteMC", "RemoteDeleteChainMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "TransferOutcomesMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "ContentHashRootMC.cfg"),
    ("remote-transfer", "RemoteTransferMC", "FailEarlyMC.cfg"),
]

SESSION_INVARIANTS = [
    "TypeOK",
    "HandshakeOrder",
    "NoDestAfterSourceBootstrapFail",
    "FallbackOnlyInAutoMaster",
    "NoFalseSuccess",
    "SourceSuccessRequiresDestDone",
    "NoPrematureGraceCutoff",
    "NoResourceLeaksOnMasterFinish",
    "TraceAccepted",
]

TRANSFER_INVARIANTS = [
    "TypeOK",
    "CreditBounds",
    "ReserveLaneExclusivity",
    "ManifestPrecedesReady",
    "NoPrematureFinalization",
    "BoundedChildAccounting",
    "ReleaseOrdering",
    "DoneSoundness",
    "SourceJobDrain",
    "NoFalseSourceSuccess",
    "TraceAccepted",
]

# Per-workload counts of watched jobs pending at Done that succeed, fail or are cancelled.
SOURCE_DRAIN_WORKLOADS = {
    "RemoteTransfer:source_job_drains_after_done": (2, 0, 0),
    "RemoteTransfer:source_job_fails_after_done": (0, 1, 0),
    "RemoteTransfer:source_job_failure_cancels_sibling": (0, 1, 1),
}

REJECTED_DRAIN_WORKLOADS = {
    "RemoteTransfer:rejected_file_drain_completes": "complete",
    "RemoteTransfer:rejected_file_drain_interrupted": "interrupted",
}

# Required effective file and stream limits, and the saturation state TLC must reach.
BOUNDED_ADMISSION_WORKLOADS = {
    "RemoteTransfer:bounded_admission_waits_for_ready": (1, 1, "ready"),
    "RemoteTransfer:bounded_admission_waits_for_stream": (2, 1, "stream"),
    "RemoteTransfer:ready_manifest_preserves_file_while_only_sender_is_blocked": (1, 1, "manifest"),
}
ADMISSION_INVARIANTS = ["AdmissionBounds", "TraceAccepted"]
DIRECTORY_CREDIT_WORKLOADS = {
    "RemoteTransfer:directory_credit_reuse_waits_for_local_close": "local",
    "RemoteTransfer:directory_credit_reuse_waits_for_peer_release": "peer",
    "RemoteTransfer:directory_credit_reuse_while_dereferenced_job_is_running": "path",
    "RemoteTransfer:directory_credit_disconnect_while_sibling_waits": "disconnect",
}
DIRECTORY_CREDIT_INVARIANTS = ["DirectoryCreditSafety", "TraceAccepted"]
# The same JSON history supplies the wire, file-job and directory-ownership views.
WIRE_EVENTS = trace_schema.transfer_ops("wire") | trace_schema.transfer_ops("drain")
ADMISSION_EVENTS = trace_schema.transfer_ops("admission")
DIRECTORY_CREDIT_EVENTS = trace_schema.transfer_ops("credit")
ADMISSION_LOCAL_EVENTS = ADMISSION_EVENTS - WIRE_EVENTS
DIRECTORY_CREDIT_LOCAL_EVENTS = DIRECTORY_CREDIT_EVENTS - WIRE_EVENTS - ADMISSION_EVENTS

# The native FUSE lane emits independent filesystem observations for this corpus.
ACCOUNTING_INVARIANTS = ["AccountingSafety", "TraceAccepted"]
DELETE_RETRY_INVARIANTS = ["DeleteRetrySafety", "TraceAccepted"]
ACCOUNTING_WORKLOADS = {
    "FileAccounting:metadata_failure", "FileAccounting:close_failure",
    "FileAccounting:metadata_and_close_failure",
    "DeleteRetry:partial_child_prune_then_retry",
}
DELETE_INVARIANTS = ["DeleteSafety", "TraceAccepted"]
DELETE_WORKLOADS = {
    "RemoteDelete:cancelled_finalizer",
    "RemoteDelete:child_metadata_error_blocks_root",
    "RemoteDelete:collect_errors_prune_failure_blocks_root",
    "RemoteDelete:empty_fresh_and_child_dir_skipped",
    "RemoteDelete:fail_early_metadata_failure",
    "RemoteDelete:fail_early_prune_failure",
    "RemoteDelete:happy_with_extra_keep",
    "RemoteDelete:late_file_skipped_sibling_independent",
    "RemoteDelete:unauthorized_and_rejected_block_root",
}

# Required by the CI workload corpus. Additional seeds or repeats of another
# scenario cannot replace the workload that exercises a specific transition.
HASH_DISCONNECT_WORKLOAD = "RemoteTransfer:disconnect_with_unanswered_content_hash"
COPY_WORKLOADS = {
    *BOUNDED_ADMISSION_WORKLOADS,
    *DIRECTORY_CREDIT_WORKLOADS,
    *REJECTED_DRAIN_WORKLOADS,
    *SOURCE_DRAIN_WORKLOADS,
    *DELETE_WORKLOADS,
    HASH_DISCONNECT_WORKLOAD,
    "DirectoryTracker:blocked_sibling_commit",
    "DirectoryTracker:cancelled_finalizer",
    "DirectoryTracker:collected_metadata_error",
    "DirectoryTracker:fatal_metadata_error",
    "DirectoryTracker:rejected_acknowledgement",
    "DirectoryTracker:secured_after_discovery",
    "RemoteTransfer:delete_error_propagation_healthy_sibling",
    "RemoteTransfer:delete_mirror_with_skip_specials_and_excludes",
    "RemoteTransfer:destination_write_failure_collect_errors",
    "RemoteTransfer:directory_write_failure_collect_errors",
    "RemoteTransfer:dry_run_delete_preview",
    "RemoteTransfer:dry_run_preview",
    "RemoteTransfer:full_tree_happy",
    "RemoteTransfer:mid_transfer_partition",
    "RemoteTransfer:overwrite_content_compare_directory",
    "RemoteTransfer:overwrite_content_compare_root_unchanged",
    "RemoteTransfer:overwrite_manifest_unchanged",
    "RemoteTransfer:rejected_subtree_collect_errors",
    "RemoteTransfer:reserve_depth_collect_errors",
    "RemoteTransfer:reserve_depth_fail_early",
    "RemoteTransfer:short_data_teardown",
    "RemoteTransfer:sparse_then_raw_reused_stream",
    "RemoteTransfer:symlink_creation_failure_collect_errors",
    "RemoteTransfer:tight_credit_reserve_lane",
    "RemoteTransfer:trace_teardown_loopback",
    "RemoteTransfer:trace_teardown_turmoil",
}


SESSION_CANCELLATION_WORKLOADS = {
    "RemoteSession:three_host_source_timeout_cancels_fallback": "source_timeout",
    "RemoteSession:three_host_destination_crash_cancels_fallback": "destination_crash",
    "RemoteSession:three_host_destination_crash_cancels_bandwidth_wait": "bandwidth_wait",
}

VALID_SESSION_MODES = {"direct", "master_ssh", "auto_master"}


def transfer_invariants(pressure: str) -> list[str]:
    return TRANSFER_INVARIANTS + (["CopyOutcomes"] if pressure == "manifest" else [])


def directory_credit_invariants(pressure: str) -> list[str]:
    return DIRECTORY_CREDIT_INVARIANTS + (["DisconnectSafety"] if pressure == "disconnect" else [])


def _jar_cmd(jar_path: Path) -> list[str]:
    jar = jar_path.resolve(strict=True)
    java = shutil.which("java")
    if java is None:
        raise FileNotFoundError(
            f"Java runtime ('java') not found on PATH; required to run TLC JAR {jar}."
        )
    return [java, "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC"]


def _bin_cmd(bin_name: str) -> list[str]:
    resolved = shutil.which(bin_name)
    if resolved is None:
        raise FileNotFoundError(
            f"TLC executable '{bin_name}' not found on PATH and RCP_TLC_JAR is unset. "
            "Enter `nix develop` or pass `--tlc-jar /path/to/tla2tools.jar`."
        )
    return [resolved]


def resolve_tlc_cmd(tlc_jar: Path | None, tlc_bin: str | None) -> list[str]:
    if tlc_jar is not None:
        return _jar_cmd(tlc_jar)
    if tlc_bin is not None:
        return _bin_cmd(tlc_bin)
    jar_env = os.environ.get("RCP_TLC_JAR")
    if jar_env:
        return _jar_cmd(Path(jar_env))
    bin_env = os.environ.get("RCP_TLC_BIN")
    return _bin_cmd(bin_env or "tlc")


def tla_str(value: str) -> str:
    escaped = (
        value.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        .replace("\f", "\\f")
    )
    return f'"{escaped}"'


def tla_bool(value: bool) -> str:
    if not isinstance(value, bool):
        raise ValueError(f"expected bool, got {value!r}")
    return "TRUE" if value else "FALSE"


def tla_set(values: list[str]) -> str:
    return "{" + ", ".join(tla_str(v) for v in values) + "}"


def tla_map(mapping: dict[str, str] | dict[str, int], encode=tla_str) -> str:
    if not mapping:
        return '[x \\in {} |-> "NONE"]'
    domain = tla_set(list(mapping.keys()))
    if len(mapping) == 1:
        val = next(iter(mapping.values()))
        return f"[x \\in {domain} |-> {encode(val)}]"
    branches = " [] ".join(
        f"x = {tla_str(k)} -> {encode(v)}" for k, v in mapping.items()
    )
    return f"[x \\in {domain} |-> CASE {branches}]"


def tla_record(fields: dict[str, object]) -> str:
    parts = []
    for key, value in fields.items():
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", key):
            raise ValueError(f"invalid TLA+ record field name: {key!r}")
        if isinstance(value, bool):
            encoded = tla_bool(value)
        elif isinstance(value, int):
            encoded = str(value)
        elif isinstance(value, str):
            encoded = tla_str(value)
        elif value is None and trace_schema.FIELD_TYPES.get(key) == "null or nonnegative integer":
            encoded = '"none"'
        elif isinstance(value, list) and trace_schema.FIELD_TYPES.get(key) == "array of distinct strings":
            if not trace_schema.distinct_strings(value):
                raise ValueError(f"{key} must contain distinct strings")
            encoded = tla_set(value)
        else:
            raise ValueError(f"unsupported TLA+ trace value for {key}: {value!r}")
        parts.append(f"{key} |-> {encoded}")
    return "[" + ", ".join(parts) + "]"


def parse_tlc_state_counts(output: str) -> tuple[int, int] | None:
    states_match = re.search(
        r"(\d+)\s+states generated,\s+(\d+)\s+distinct states found", output
    )
    if not states_match:
        return None
    return int(states_match.group(1)), int(states_match.group(2))


def verify_tlc_success(rc: int, output: str, min_distinct: int) -> tuple[bool, str]:
    if rc != 0:
        return False, output
    if "Model checking completed. No error has been found." not in output:
        return False, f"TLC exited 0 without completion banner:\n{output}"
    counts = parse_tlc_state_counts(output)
    if counts is None:
        return False, f"TLC exited 0 without reporting state counts:\n{output}"
    generated, distinct = counts
    if distinct < min_distinct:
        return (
            False,
            f"TLC vacuous run: expected at least {min_distinct} distinct states, "
            f"found {distinct} distinct / {generated} generated:\n{output}",
        )
    return True, f"{distinct} distinct / {generated} generated states"


def run_tlc(
    tlc_cmd: list[str],
    work: Path,
    cfg_name: str,
    module_name: str,
    workers: str,
) -> tuple[int, str]:
    metadir = work / f"meta-{cfg_name}"
    java_tmp = work / "java-tmp"
    java_tmp.mkdir(exist_ok=True)
    cmd = [
        *tlc_cmd,
        "-workers",
        workers,
        "-metadir",
        str(metadir),
        "-cleanup",
        "-noGenerateSpecTE",
        "-nowarning",
        "-config",
        str(work / cfg_name),
        str(work / f"{module_name}.tla"),
    ]
    env = os.environ.copy()
    existing_opts = env.get("JAVA_TOOL_OPTIONS", "").strip()
    tmpdir_opt = f'"-Djava.io.tmpdir={java_tmp}"'
    env["JAVA_TOOL_OPTIONS"] = f"{existing_opts} {tmpdir_opt}".strip()
    proc = subprocess.run(
        cmd,
        cwd=work,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    return proc.returncode, proc.stdout


def check_one_model(
    tlc_cmd: list[str], subdir: str, module: str, cfg: str, workers: str
) -> tuple[str, bool, float, str]:
    started = time.monotonic()
    label = f"{subdir}/{cfg}"
    with tempfile.TemporaryDirectory(prefix="rcp-tla-mc-") as tmp:
        work = Path(tmp)
        src_dir = SPEC_ROOT / subdir
        for src in src_dir.iterdir():
            if src.suffix in {".tla", ".cfg"}:
                shutil.copyfile(src, work / src.name)
        rc, output = run_tlc(tlc_cmd, work, cfg, module, workers)
        elapsed = time.monotonic() - started
        ok, detail = verify_tlc_success(rc, output, min_distinct=1)
        return label, ok, elapsed, detail


def cmd_check_models(tlc_cmd: list[str], only: list[str], workers: str) -> int:
    selected = MODEL_CONFIGS
    if only:
        selected = [
            entry
            for entry in MODEL_CONFIGS
            if any(f in f"{entry[0]}/{entry[2]}" for f in only)
        ]
        if not selected:
            print(f"No model configs matched filters: {only}", file=sys.stderr)
            return 2

    all_ok = True
    started_all = time.monotonic()
    for subdir, module, cfg in selected:
        label, ok, elapsed, detail = check_one_model(tlc_cmd, subdir, module, cfg, workers)
        if ok:
            print(f"  PASS {label} ({detail}, {elapsed:.2f}s)")
        else:
            all_ok = False
            print(f"  FAIL {label} ({elapsed:.2f}s)", file=sys.stderr)
            print(detail, file=sys.stderr)
    total = time.monotonic() - started_all
    if all_ok:
        print(f"All {len(selected)} TLA+ model checks passed in {total:.2f}s.")
        return 0
    return 1


def generate_session_trace_module(work: Path, trace_data: dict) -> tuple[str, str]:
    cfg = trace_data.get("config", {})
    mode = cfg["mode"]
    if mode not in VALID_SESSION_MODES:
        raise ValueError(
            f"invalid RemoteSession config.mode {mode!r}; expected one of {sorted(VALID_SESSION_MODES)}"
        )
    events = trace_data["events"]
    scenario = f"RemoteSession:{trace_data.get('scenario')}"
    cancellation = SESSION_CANCELLATION_WORKLOADS.get(scenario, "none")
    encoded_events = ",\n  ".join(tla_record(ev) for ev in events)
    tla_src = (
        "---- MODULE RunSessionTrace ----\n"
        "EXTENDS RemoteSessionTrace\n"
        f"RunMode == {tla_str(mode)}\n"
        f"RunCancellation == {tla_str(cancellation)}\n"
        f"RunTrace == <<\n  {encoded_events}\n>>\n"
        "====\n"
    )
    cfg_src = (
        "INIT TraceInit\n"
        "NEXT TraceNext\n"
        "CHECK_DEADLOCK TRUE\n"
        "CONSTANTS\n"
        "  TraceMode <- RunMode\n"
        "  RequiredCancellation <- RunCancellation\n"
        "  Trace <- RunTrace\n"
        + "".join(f"INVARIANT {inv}\n" for inv in SESSION_INVARIANTS)
    )
    (work / "RunSessionTrace.tla").write_text(tla_src, encoding="utf-8")
    (work / "RunSessionTrace.cfg").write_text(cfg_src, encoding="utf-8")
    return "RunSessionTrace", "RunSessionTrace.cfg"


def generate_transfer_trace_module(work: Path, trace_data: dict, pressure: str = "none") -> tuple[str, str]:
    cfg = trace_data.get("config", {})
    dirs: list[str] = list(cfg.get("dirs", []))
    root_dir: str = cfg.get("root_dir", "NONE")
    parent: dict[str, str] = dict(cfg.get("parent", {}))
    files: list[str] = list(cfg.get("files", []))
    file_parent: dict[str, str] = dict(cfg.get("file_parent", {}))
    file_kind: dict[str, str] = dict(cfg.get("file_kind", {}))
    watched = cfg.get("observed_source_jobs", [])
    if (
        not isinstance(watched, list)
        or not all(isinstance(path, str) for path in watched)
        or len(watched) != len(set(watched))
        or any(path not in files or file_kind.get(path) != "file" for path in watched)
    ):
        raise ValueError("observed_source_jobs must list distinct regular files in the trace")
    normal_limit: int = int(cfg["normal_limit"])
    reserve_limit: int = int(cfg["reserve_limit"])
    dry_run: bool = bool(cfg.get("dry_run", False))
    fail_early: bool = bool(cfg.get("fail_early", False))
    allow_manifests: bool = bool(cfg.get("allow_manifests", False))
    allow_content_hash: bool = bool(cfg.get("allow_content_hash", False))
    delete_enabled = trace_schema.delete_enabled(cfg)
    events = trace_data["events"]
    if not isinstance(events, list) or not events:
        raise ValueError("RemoteTransfer trace must contain a non-empty events list")

    rejected_in_trace = sorted(
        {
            ev["dir"]
            for ev in events
            if ev.get("op") == "DestSendSkipped" and "dir" in ev
        }
    )
    workload = f"RemoteTransfer:{trace_data.get('scenario')}"
    drain_mode = REJECTED_DRAIN_WORKLOADS.get(workload)
    drain_fixture = ""
    if drain_mode:
        fields = {k: cfg[k] for k in ("drain_file", "drain_size", "sibling_file", "sibling_size", "data_streams")}
        drain_fixture = f"RunDrain == {tla_record({**fields, 'mode': drain_mode})}\n"
    encoded_events = ",\n  ".join(tla_record(ev) for ev in events)
    tla_src = (
        "---- MODULE RunTransferTrace ----\n"
        f"EXTENDS {'RejectedDrainTrace' if drain_mode else 'RemoteTransferTrace'}\n"
        f"{drain_fixture}"
        f"RunDirs == {tla_set(dirs)}\n"
        f"RunRootDir == {tla_str(root_dir)}\n"
        f"RunParent == {tla_map(parent)}\n"
        f"RunFiles == {tla_set(files)}\n"
        f"RunFileParent == {tla_map(file_parent)}\n"
        f"RunFileKind == {tla_map(file_kind)}\n"
        f"RunObservedSourceJobs == {tla_set(watched)}\n"
        f"RunRejected == {tla_set(rejected_in_trace)}\n"
        f"RunTrace == <<\n  {encoded_events}\n>>\n"
        "====\n"
    )
    cfg_src = (
        "INIT TraceInit\n"
        f"NEXT {'DrainTraceNext' if drain_mode else 'TraceNext'}\n"
        "CHECK_DEADLOCK TRUE\n"
        "CONSTANTS\n"
        "  Dirs <- RunDirs\n"
        "  RootDir <- RunRootDir\n"
        "  Parent <- RunParent\n"
        "  Files <- RunFiles\n"
        "  FileParent <- RunFileParent\n"
        "  FileKind <- RunFileKind\n"
        "  ObservedSourceJobs <- RunObservedSourceJobs\n"
        f"  NormalLimit = {normal_limit}\n"
        f"  ReserveLimit = {reserve_limit}\n"
        f"  DryRun = {tla_bool(dry_run)}\n"
        f"  FailEarly = {tla_bool(fail_early)}\n"
        f"  AllowManifests = {tla_bool(allow_manifests)}\n"
        f"  AllowContentHash = {tla_bool(allow_content_hash)}\n"
        f"  DeleteEnabled = {tla_bool(delete_enabled)}\n"
        "  RejectableDirs <- RunDirs\n"
        "  StrictReserveEntry = FALSE\n"
        "  RejectedInTrace <- RunRejected\n"
        "  Trace <- RunTrace\n"
        + ("  Drain <- RunDrain\nINVARIANT DrainAccepted\n" if drain_mode else "")
        + ("INVARIANT UnansweredRootHashAtShutdown\n" if workload == HASH_DISCONNECT_WORKLOAD else "")
        + "".join(f"INVARIANT {inv}\n" for inv in transfer_invariants(pressure))
    )
    (work / "RunTransferTrace.tla").write_text(tla_src, encoding="utf-8")
    (work / "RunTransferTrace.cfg").write_text(cfg_src, encoding="utf-8")
    return "RunTransferTrace", "RunTransferTrace.cfg"


def generate_tracker_trace_module(work: Path, data: dict) -> tuple[str, str]:
    events = data["events"]
    encoded = ",\n  ".join(tla_record(event) for event in events)
    module = "RunDirectoryTrackerTrace"
    (work / f"{module}.tla").write_text(
        f"---- MODULE {module} ----\n"
        "EXTENDS DirectoryTrackerTrace\n"
        f"RunDirs == {tla_set(data['dirs'])}\n"
        f"RunRoot == {tla_str(data['root'])}\n"
        f"RunParent == {tla_map(data['parent'])}\n"
        f"RunTrace == <<\n  {encoded}\n>>\n"
        "====\n",
        encoding="utf-8",
    )
    (work / f"{module}.cfg").write_text(
        "INIT TraceInit\nNEXT TraceNext\nCHECK_DEADLOCK TRUE\n"
        "CONSTANTS\n  Dirs <- RunDirs\n  Root <- RunRoot\n  Parent <- RunParent\n"
        f"  FailEarly = {tla_bool(data['fail_early'])}\n  Trace <- RunTrace\n"
        "INVARIANT TrackerSnapshotMatches\n",
        encoding="utf-8",
    )
    return module, f"{module}.cfg"


def generate_delete_trace_module(work: Path, data: dict) -> tuple[str, str]:
    events = data["events"]
    dirs = data["dirs"]
    if not isinstance(dirs, list) or not dirs:
        raise ValueError("RemoteDelete trace must contain a non-empty dirs list")
    dir_set = set(dirs)
    raw_extras = data.get("extra_names", {})
    if not isinstance(raw_extras, dict):
        raise ValueError("RemoteDelete extra_names must be a JSON object")
    unknown_extra_dirs = set(raw_extras) - dir_set
    if unknown_extra_dirs:
        raise ValueError(f"RemoteDelete extra_names references unknown dirs: {sorted(unknown_extra_dirs)}")
    reused_dirs = data["reused_dirs"]
    if not isinstance(reused_dirs, list) or not set(reused_dirs).issubset(dir_set):
        raise ValueError("RemoteDelete reused_dirs must be a subset of dirs")
    keep_if_empty_dirs = data.get("keep_if_empty_dirs", dirs)
    if not isinstance(keep_if_empty_dirs, list) or not set(keep_if_empty_dirs).issubset(dir_set):
        raise ValueError("RemoteDelete keep_if_empty_dirs must be a subset of dirs")
    extra_names = {d: raw_extras.get(d, []) for d in dirs}
    encoded = ",\n  ".join(tla_record(event) for event in events)
    module = "RunRemoteDeleteTrace"
    (work / f"{module}.tla").write_text(
        f"---- MODULE {module} ----\n"
        "EXTENDS RemoteDeleteTrace\n"
        f"RunDirs == {tla_set(dirs)}\n"
        f"RunRoot == {tla_str(data['root'])}\n"
        f"RunParent == {tla_map(data['parent'])}\n"
        f"RunReusedDirs == {tla_set(reused_dirs)}\n"
        f"RunKeepIfEmptyDirs == {tla_set(keep_if_empty_dirs)}\n"
        f"RunFiles == {tla_set(data.get('files', []))}\n"
        f"RunFileParent == {tla_map(data.get('file_parent', {}))}\n"
        f"RunExtraNames == {tla_map(extra_names, tla_set)}\n"
        f"RunTrace == <<\n  {encoded}\n>>\n"
        "====\n",
        encoding="utf-8",
    )
    (work / f"{module}.cfg").write_text(
        "INIT TraceInit\nNEXT TraceNext\nCHECK_DEADLOCK TRUE\n"
        "CONSTANTS\n"
        "  Dirs <- RunDirs\n  Root <- RunRoot\n  Parent <- RunParent\n"
        "  ReusedDirs <- RunReusedDirs\n"
        "  KeepIfEmptyDirs <- RunKeepIfEmptyDirs\n"
        "  Files <- RunFiles\n  FileParent <- RunFileParent\n"
        "  ExtraNames <- RunExtraNames\n"
        f"  FailEarly = {tla_bool(data['fail_early'])}\n"
        "  Trace <- RunTrace\n"
        + "".join(f"INVARIANT {inv}\n" for inv in DELETE_INVARIANTS),
        encoding="utf-8",
    )
    return module, f"{module}.cfg"


def generate_accounting_trace_module(work: Path, data: dict) -> tuple[str, str]:
    spec = data["spec"]
    sizes = data["files"]
    if not isinstance(sizes, dict) or not sizes or any(type(n) is not int or n < 0 for n in sizes.values()):
        raise ValueError(f"{spec} requires a nonempty map of file paths to nonnegative lengths")
    events = data["events"]
    scenario = data.get("scenario")
    required = f"{spec}:{scenario}" in ACCOUNTING_WORKLOADS
    if spec == "FileAccounting":
        constants = (
            f"  RequiredFault = {tla_str(scenario if required else 'none')}\n"
            f"  FaultFile = {tla_str(data['fault_file'] if required else '')}\n"
        )
        invariants = ACCOUNTING_INVARIANTS
    else:
        constants = f"  RequirePartial = {tla_bool(required)}\n"
        invariants = DELETE_RETRY_INVARIANTS
    module = f"Run{spec}Trace"
    encoded = ",\n  ".join(tla_record(event) for event in events)
    (work / f"{module}.tla").write_text(
        f"---- MODULE {module} ----\nEXTENDS {spec}Trace\n"
        f"RunSizes == {tla_map(sizes, str)}\nRunTrace == <<\n  {encoded}\n>>\n====\n", encoding="utf-8",
    )
    (work / f"{module}.cfg").write_text(
        "INIT TraceInit\nNEXT TraceNext\nCHECK_DEADLOCK TRUE\nCONSTANTS\n"
        f"  FileSizes <- RunSizes\n  Trace <- RunTrace\n{constants}"
        + "".join(f"INVARIANT {inv}\n" for inv in invariants), encoding="utf-8",
    )
    return module, f"{module}.cfg"


def source_admission_limits(config: dict) -> tuple[int, int] | None:
    keys = ("pending_limit", "stream_limit", "scan_limit")
    if all(key not in config for key in keys):
        return None
    for key in keys:
        value = config.get(key)
        if type(value) is not int or value <= 0:
            raise ValueError(f"{key} must be a positive integer for bounded admission replay")
    if config["scan_limit"] != 1:
        raise ValueError("bounded admission replay currently models scan_limit=1")
    return config["pending_limit"], config["stream_limit"]


def generate_admission_trace_module(
    work: Path, config: dict, events: list[dict], limits: tuple[int, int], pressure: str
) -> tuple[str, str]:
    files = config["files"]
    if set(config.get("observed_source_jobs", ())) != set(files) or any(
        config["file_kind"][f] != "file" for f in files
    ):
        raise ValueError("bounded admission replay requires observations for every regular payload job")
    module = "RunBoundedAdmissionTrace"
    encoded = ",\n  ".join(tla_record(event) for event in events)
    (work / f"{module}.tla").write_text(
        f"---- MODULE {module} ----\nEXTENDS BoundedAdmissionTrace\n"
        f"RunDirs == {tla_set(config.get('dirs', []))}\nRunFiles == {tla_set(files)}\n"
        f"RunFileParent == {tla_map(config['file_parent'])}\nRunTrace == <<\n  {encoded}\n>>\n====\n",
        encoding="utf-8",
    )
    (work / f"{module}.cfg").write_text(
        "INIT TraceInit\nNEXT TraceNext\nCHECK_DEADLOCK TRUE\nCONSTANTS\n"
        "  Dirs <- RunDirs\n  Files <- RunFiles\n  FileParent <- RunFileParent\n  Trace <- RunTrace\n"
        f"  PendingLimit = {limits[0]}\n  StreamLimit = {limits[1]}\n  ScanLimit = {config['scan_limit']}\n"
        f"  RequiredPressure = {tla_str(pressure)}\n"
        + "".join(f"INVARIANT {inv}\n" for inv in ADMISSION_INVARIANTS),
        encoding="utf-8",
    )
    return module, f"{module}.cfg"


def source_directory_limits(config: dict) -> tuple[int, int] | None:
    observed = config.get("observe_directory_lifetimes", False)
    if not isinstance(observed, bool):
        raise ValueError("observe_directory_lifetimes must be a boolean")
    if not observed:
        if "source_normal_limit" in config or "source_reserve_limit" in config:
            raise ValueError("source directory limits require observe_directory_lifetimes")
        return None
    for kind in ("normal_limit", "reserve_limit"):
        source, offered = config.get(f"source_{kind}"), config.get(kind)
        if type(source) is not int or type(offered) is not int or not 0 < source <= offered:
            raise ValueError(f"source_{kind} must be a positive integer within the receiver's {kind}")
    return config["source_normal_limit"], config["source_reserve_limit"]


def generate_directory_credit_trace_module(
    work: Path, config: dict, events: list[dict], limits: tuple[int, int], pressure: str
) -> tuple[str, str]:
    module = "RunDirectoryCreditTrace"
    encoded = ",\n  ".join(tla_record(event) for event in events)
    (work / f"{module}.tla").write_text(
        f"---- MODULE {module} ----\nEXTENDS DirectoryCreditTrace\n"
        f"RunDirs == {tla_set(config['dirs'])}\nRunParent == {tla_map(config['parent'])}\n"
        f"RunFiles == {tla_set(config['files'])}\nRunFileParent == {tla_map(config['file_parent'])}\n"
        f"RunTrace == <<\n  {encoded}\n>>\n====\n",
        encoding="utf-8",
    )
    (work / f"{module}.cfg").write_text(
        "INIT TraceInit\nNEXT TraceNext\nCHECK_DEADLOCK TRUE\nCONSTANTS\n"
        "  Dirs <- RunDirs\n  Parent <- RunParent\n  Files <- RunFiles\n  FileParent <- RunFileParent\n"
        "  Trace <- RunTrace\n"
        f"  RootDir = {tla_str(config['root_dir'])}\n  Dereference = {tla_bool(config['dereference'])}\n"
        f"  NormalLimit = {limits[0]}\n  ReserveLimit = {limits[1]}\n"
        f"  RequiredPressure = {tla_str(pressure)}\n"
        + "".join(f"INVARIANT {inv}\n" for inv in directory_credit_invariants(pressure)),
        encoding="utf-8",
    )
    return module, f"{module}.cfg"


def required_admission_pressure(
    data: dict, limits: tuple[int, int] | None, expected: tuple[int, int, str]
) -> str:
    pending, streams, pressure = expected
    if limits != (pending, streams):
        raise ValueError(f"expected bounded workload limits Q={pending}, E={streams}; got {limits}")
    events = data["events"]
    success = pressure != "disconnect"
    if not success:
        cut = next((i for i, e in enumerate(events) if e["op"] == "ControlDestEOF"), None)
        if cut is None or any(e["op"] in {"SourceOutcome", "DestOutcome"} for e in events[:cut]):
            raise ValueError("the control disconnect must precede both endpoints' failure")
    for op in ("SourceOutcome", "DestOutcome"):
        outcomes = [e["ok"] for e in events if e["op"] == op]
        if len(outcomes) != 1 or outcomes[0] is not success:
            raise ValueError(f"bounded workload requires exactly one {op} with ok={success}")
    return pressure


def transfer_replays(work: Path, data: dict, required_workload: str | None) -> list[tuple[str, str, int]]:
    config, events = data["config"], data["events"]
    admission = source_admission_limits(config)
    directories = source_directory_limits(config)
    if directories:
        if admission is None:
            raise ValueError("directory lifetime replay requires the single-scanner source job observations")
        if admission[0] + config["scan_limit"] > directories[0]:
            raise ValueError("pending files and scanners exceed the negotiated source_normal_limit")

    file_witness = BOUNDED_ADMISSION_WORKLOADS.get(required_workload)
    last_owner = DIRECTORY_CREDIT_WORKLOADS.get(required_workload, "none")
    if last_owner != "none":
        dereference = last_owner == "path"
        if directories != (2, 2) or config.get("dereference") is not dereference:
            raise ValueError(
                f"directory credit workload requires two credits in each source pool and dereference={dereference}"
            )
        file_witness = (1, 1, "disconnect" if last_owner == "disconnect" else "none")
    if file_witness:
        pressure = required_admission_pressure(data, admission, file_witness)
    elif directories and any(e["op"] == "ControlDestEOF" for e in events):
        if admission != (1, 1):
            raise ValueError("bounded directory disconnect replay requires one file slot and one stream")
        pressure = "disconnect"
    else:
        pressure = "none"
    if admission is None:
        return [(*generate_transfer_trace_module(work, data), len(events))]

    # Only strip a local event when another validator will consume it.
    local = ADMISSION_LOCAL_EVENTS
    if directories:
        local = local | DIRECTORY_CREDIT_LOCAL_EVENTS
    wire = [e for e in events if e["op"] not in local]
    jobs = [e for e in events if e["op"] in ADMISSION_EVENTS
            and (e["op"] != "DestProcessLeaf" or e["outcome"] == "unchanged")]
    replays = [
        (*generate_transfer_trace_module(work, {**data, "events": wire}, pressure), len(wire)),
        (*generate_admission_trace_module(work, config, jobs, admission, pressure), len(jobs)),
    ]
    if directories:
        credits = [e for e in events if e["op"] in DIRECTORY_CREDIT_EVENTS]
        module = generate_directory_credit_trace_module(work, config, credits, directories, last_owner)
        replays.append((*module, len(credits)))
    return replays


def require_source_drain_witness(data: dict, expected: tuple[int, int, int]) -> None:
    """Keep a named workload from passing after its intended ordering disappears."""
    watched = data["config"].get("observed_source_jobs", [])
    pending = set()
    at_done = set()
    succeeded = set()
    failed = set()
    for event in data["events"]:
        if event["op"] == "SourceRecvDone":
            at_done = pending.copy()
        elif event["op"] == "SourceJobAdmit" and event["file"] in watched:
            pending.add(event["file"])
        elif event["op"] == "SourceJobResult":
            file = event["file"]
            pending.discard(file)
            if file in at_done:
                (succeeded if event["ok"] else failed).add(file)
    actual = len(succeeded), len(failed), len(at_done & pending)
    if actual != expected:
        raise ValueError(f"post-Done jobs (succeeded, failed, cancelled): expected {expected}, got {actual}")
    if not any(ev["op"] == "DestOutcome" and ev["ok"] for ev in data["events"]):
        raise ValueError("expected a successful destination in the source drain workload")


def require_delete_workload_witness(data: dict, required: str) -> None:
    """Keep each named RemoteDelete workload from passing if its target transition disappears."""
    events = data["events"]
    ops = {ev.get("op") for ev in events}
    if required == "RemoteDelete:happy_with_extra_keep":
        if not any(ev.get("op") == "ExtraKeep" for ev in events):
            raise ValueError("happy_with_extra_keep must record an ExtraKeep event")
        if not any(ev.get("op") == "Prune" and ev.get("ok") is True for ev in events):
            raise ValueError("happy_with_extra_keep must record a successful Prune")
        if not any(ev.get("op") == "Secure" and ev.get("was_created") is True for ev in events):
            raise ValueError("happy_with_extra_keep must include a fresh directory")
    elif required == "RemoteDelete:late_file_skipped_sibling_independent":
        if not any(ev.get("op") == "Leaf" and ev.get("ok") is False for ev in events):
            raise ValueError("late_file_skipped_sibling_independent must record a failed Leaf")
        if not any(ev.get("op") == "Prune" and ev.get("ok") is True for ev in events):
            raise ValueError("late_file_skipped_sibling_independent must prune the healthy sibling")
        if not any(ev.get("op") == "SkipPrune" and ev.get("dir") == data["root"] for ev in events):
            raise ValueError("late_file_skipped_sibling_independent must SkipPrune root")
    elif required == "RemoteDelete:unauthorized_and_rejected_block_root":
        if not any(ev.get("op") == "End" and ev.get("delete_authorized") is False for ev in events):
            raise ValueError("unauthorized_and_rejected_block_root must record delete_authorized=false")
        if "Reject" not in ops:
            raise ValueError("unauthorized_and_rejected_block_root must record a Reject")
        if not any(ev.get("op") == "SkipPrune" and ev.get("dir") == data["root"] for ev in events):
            raise ValueError("unauthorized_and_rejected_block_root must SkipPrune root")
    elif required == "RemoteDelete:child_metadata_error_blocks_root":
        if not any(ev.get("op") == "Metadata" and ev.get("ok") is False for ev in events):
            raise ValueError("child_metadata_error_blocks_root must record a failed Metadata")
        if not any(ev.get("op") == "SkipPrune" and ev.get("dir") == data["root"] for ev in events):
            raise ValueError("child_metadata_error_blocks_root must SkipPrune root")
    elif required == "RemoteDelete:collect_errors_prune_failure_blocks_root":
        if data.get("fail_early") is not False:
            raise ValueError("collect_errors_prune_failure_blocks_root must run with fail_early=false")
        if not any(ev.get("op") == "Prune" and ev.get("ok") is False for ev in events):
            raise ValueError("collect_errors_prune_failure_blocks_root must record a failed Prune")
        if not any(ev.get("op") == "SkipPrune" and ev.get("dir") == data["root"] for ev in events):
            raise ValueError("collect_errors_prune_failure_blocks_root must SkipPrune root")
    elif required == "RemoteDelete:fail_early_prune_failure":
        if data.get("fail_early") is not True:
            raise ValueError("fail_early_prune_failure must run with fail_early=true")
        if not any(
            ev.get("op") == "Prune" and ev.get("ok") is False and ev.get("closing") is True
            for ev in events
        ):
            raise ValueError("fail_early_prune_failure must record Prune(ok=false, closing=true)")
    elif required == "RemoteDelete:fail_early_metadata_failure":
        if data.get("fail_early") is not True:
            raise ValueError("fail_early_metadata_failure must run with fail_early=true")
        if not any(
            ev.get("op") == "Metadata" and ev.get("ok") is False and ev.get("closing") is True
            for ev in events
        ):
            raise ValueError(
                "fail_early_metadata_failure must record Metadata(ok=false, closing=true)"
            )
    elif required == "RemoteDelete:empty_fresh_and_child_dir_skipped":
        if "EmptyRemove" not in ops:
            raise ValueError("empty_fresh_and_child_dir_skipped must record an EmptyRemove")
        if "ChildDirSkipped" not in ops:
            raise ValueError("empty_fresh_and_child_dir_skipped must record a ChildDirSkipped")
        if not any(ev.get("op") == "SkipPrune" and ev.get("dir") == data["root"] for ev in events):
            raise ValueError("empty_fresh_and_child_dir_skipped must SkipPrune root")
    elif required == "RemoteDelete:cancelled_finalizer":
        if not any(ev.get("op") == "Cancel" and ev.get("closing") is True for ev in events):
            raise ValueError("cancelled_finalizer must record Cancel(closing=true)")


def require_transfer_delete_witness(data: dict, required: str) -> None:
    """Ensure the remote --delete transfer workloads exercise their wire frames."""
    events = data["events"]
    if required == "RemoteTransfer:delete_mirror_with_skip_specials_and_excludes":
        if not any(ev.get("op") == "DestRecvExtraKeep" for ev in events):
            raise ValueError(
                "delete_mirror_with_skip_specials_and_excludes must emit DestRecvExtraKeep"
            )
    elif required == "RemoteTransfer:delete_error_propagation_healthy_sibling":
        if not any(
            ev.get("op") == "DestRecvEnd" and ev.get("delete_authorized") is False
            for ev in events
        ):
            raise ValueError(
                "delete_error_propagation_healthy_sibling must emit DestRecvEnd(delete_authorized=false)"
            )
    elif required == "RemoteTransfer:dry_run_delete_preview":
        ops = {ev.get("op") for ev in events}
        for needed in (
            "DestRecvDryRunDeleteBegin",
            "DestRecvDryRunDeleteKeepNames",
            "DestRecvDryRunDeleteEnd",
        ):
            if needed not in ops:
                raise ValueError(f"dry_run_delete_preview must emit {needed}")


def require_transfer_content_hash_witness(data: dict, required: str) -> None:
    """Ensure the remote content-compare workloads exercise ContentHashRequest/Response."""
    events = data["events"]
    if not any(ev.get("op") == "DestRecvContentHashRequest" for ev in events):
        raise ValueError(f"{required} must emit DestRecvContentHashRequest")
    if not any(ev.get("op") == "DestSendContentHashResponse" for ev in events):
        raise ValueError(f"{required} must emit DestSendContentHashResponse")
    if required == "RemoteTransfer:overwrite_content_compare_root_unchanged":
        if not any(
            ev.get("op") == "DestProcessLeaf"
            and ev.get("file") == "."
            and ev.get("outcome") == "unchanged"
            for ev in events
        ):
            raise ValueError(
                f"{required} must emit DestProcessLeaf(file='.', outcome='unchanged')"
            )


def validate_one_trace(
    tlc_cmd: list[str], trace_path: Path, *, required_scenarios: set[str] | None = None
) -> tuple[str, bool, float, str]:
    started = time.monotonic()
    label = trace_path.stem
    try:
        data = json.loads(trace_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"trace root must be a JSON object, got {type(data).__name__}")
        spec = data.get("spec")
        scenario = data.get("scenario", "<unnamed>")
        label = f"{spec}:{scenario}"
        trace_schema.validate_events(data)
        required = label if required_scenarios and label in required_scenarios else None
        if required in SOURCE_DRAIN_WORKLOADS:
            require_source_drain_witness(data, SOURCE_DRAIN_WORKLOADS[required])
        if required in DELETE_WORKLOADS:
            require_delete_workload_witness(data, required)
        if required in {
            "RemoteTransfer:delete_mirror_with_skip_specials_and_excludes",
            "RemoteTransfer:delete_error_propagation_healthy_sibling",
            "RemoteTransfer:dry_run_delete_preview",
        }:
            require_transfer_delete_witness(data, required)
        if required in {
            "RemoteTransfer:overwrite_content_compare_directory",
            "RemoteTransfer:overwrite_content_compare_root_unchanged",
        }:
            require_transfer_content_hash_witness(data, required)
        if spec == "RemoteSession":
            subdir = "remote-session"
            generator = generate_session_trace_module
        elif spec == "RemoteTransfer":
            subdir = "remote-transfer"
        elif spec == "DirectoryTracker":
            subdir = "remote-transfer"
            generator = generate_tracker_trace_module
        elif spec == "RemoteDelete":
            subdir = "remote-transfer"
            generator = generate_delete_trace_module
        elif spec in {"FileAccounting", "DeleteRetry"}:
            subdir = "remote-transfer"
            generator = generate_accounting_trace_module
        else:
            raise ValueError(f"no replay configured for {spec!r}")

        with tempfile.TemporaryDirectory(prefix="rcp-tla-trace-") as tmp:
            work = Path(tmp)
            for src in (SPEC_ROOT / subdir).iterdir():
                if src.suffix == ".tla":
                    shutil.copyfile(src, work / src.name)
            events = data["events"]
            if spec == "RemoteTransfer":
                replays = transfer_replays(work, data, required)
            else:
                replays = [(*generator(work, data), len(events))]
            details = []
            for module, cfg_name, count in replays:
                rc, output = run_tlc(tlc_cmd, work, cfg_name, module, workers="1")
                ok, detail = verify_tlc_success(rc, output, min_distinct=count + 1)
                if not ok:
                    return label, False, time.monotonic() - started, f"{module}: {detail}"
                details.append(detail if len(replays) == 1 else f"{module}: {detail}")
            return label, True, time.monotonic() - started, f"{len(events)} events, {', '.join(details)}"
    except Exception as exc:
        return label, False, time.monotonic() - started, f"invalid trace {trace_path}: {exc}"


def collect_trace_files(paths: list[Path]) -> list[Path]:
    found: list[Path] = []
    seen: set[Path] = set()
    for path in paths:
        if path.is_dir():
            candidates = sorted(path.rglob("*.json"))
        elif path.is_file():
            candidates = [path]
        else:
            raise FileNotFoundError(f"trace path does not exist: {path}")
        for candidate in candidates:
            resolved = candidate.resolve()
            if resolved not in seen:
                seen.add(resolved)
                found.append(candidate)
    return found


def cmd_validate_traces(
    tlc_cmd: list[str], paths: list[Path], jobs: int, min_traces: int, required_scenarios: set[str]
) -> int:
    trace_files = collect_trace_files(paths)
    if len(trace_files) < min_traces:
        print(
            f"Expected at least {min_traces} trace file(s), found {len(trace_files)} in {paths}",
            file=sys.stderr,
        )
        return 2

    started_all = time.monotonic()
    results: list[tuple[str, bool, float, str]] = []
    passed_scenarios = set()
    with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
        futures = {
            pool.submit(validate_one_trace, tlc_cmd, path, required_scenarios=required_scenarios): path
            for path in trace_files
        }
        for future in as_completed(futures):
            scenario, ok, elapsed, detail = future.result()
            if ok:
                passed_scenarios.add(scenario)
            results.append((f"{scenario} ({futures[future].name})", ok, elapsed, detail))

    results.sort(key=lambda item: item[0])
    all_ok = True
    for label, ok, elapsed, detail in results:
        if ok:
            print(f"  PASS {label} ({detail}, {elapsed:.2f}s)")
        else:
            all_ok = False
            print(f"  FAIL {label} ({elapsed:.2f}s)", file=sys.stderr)
            print(detail, file=sys.stderr)
    missing = required_scenarios - passed_scenarios
    if missing:
        all_ok = False
        print("Missing passing workload traces: " + ", ".join(sorted(missing)), file=sys.stderr)
    total = time.monotonic() - started_all
    if all_ok:
        print(f"All {len(results)} TLA+ traces validated in {total:.2f}s.")
        return 0
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tlc-jar",
        type=Path,
        default=None,
        help="Path to tla2tools.jar (overrides RCP_TLC_JAR and PATH `tlc`)",
    )
    parser.add_argument(
        "--tlc-bin",
        default=None,
        help="Name or path of TLC wrapper binary (default: `tlc` on PATH)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_models = sub.add_parser("check-models", help="Exhaustively model-check all TLA+ specs")
    p_models.add_argument(
        "--only",
        action="append",
        default=[],
        help="Substring filter on '<subdir>/<cfg>' (repeatable)",
    )
    p_models.add_argument(
        "--workers",
        default="auto",
        help="TLC -workers value (default: auto)",
    )

    p_traces = sub.add_parser("validate-traces", help="Validate JSON execution traces via TLC")
    p_traces.add_argument(
        "paths",
        nargs="+",
        type=Path,
        help="Trace .json files or directories containing trace .json files",
    )
    p_traces.add_argument(
        "--jobs",
        type=int,
        default=min(4, os.cpu_count() or 1),
        help="Parallel TLC trace validation workers (default: min(4, CPUs))",
    )
    p_traces.add_argument(
        "--min-traces",
        type=int,
        default=1,
        help="Minimum number of trace files required (default: 1)",
    )
    p_traces.add_argument(
        "--require-workloads", "--require-copy-workloads",
        action="store_true",
        help="Require all named transfer, directory tracker and session workloads used by CI",
    )
    p_traces.add_argument(
        "--require-accounting-workloads", action="store_true",
        help="Require the native FUSE file accounting and partial delete retry workloads",
    )

    args = parser.parse_args(argv)
    try:
        tlc_cmd = resolve_tlc_cmd(args.tlc_jar, args.tlc_bin)
        if args.command == "check-models":
            return cmd_check_models(tlc_cmd, args.only, args.workers)
        required = COPY_WORKLOADS.union(SESSION_CANCELLATION_WORKLOADS) if args.require_workloads else set()
        if args.require_accounting_workloads:
            required.update(ACCOUNTING_WORKLOADS)
        return cmd_validate_traces(tlc_cmd, args.paths, args.jobs, args.min_traces, required)
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
