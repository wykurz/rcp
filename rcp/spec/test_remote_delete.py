"""Unit tests for RemoteDelete TLA+ models and trace replay (positive, negative, reachability)."""

from pathlib import Path
import shutil
import tempfile
import unittest

import check as tla_check
from test_check import find_tlc_cmd, validate_payload


def ev(
    op: str,
    dir_id: str | None = None,
    *,
    phase: str,
    has_error: bool = False,
    prune_state: str = "none",
    metadata_state: str = "none",
    closing: bool = False,
    done: bool = False,
    **extra: object,
) -> dict:
    record: dict[str, object] = {
        "op": op,
        "phase": phase,
        "has_error": has_error,
        "prune_state": prune_state,
        "metadata_state": metadata_state,
        "closing": closing,
        "done": done,
    }
    if dir_id is not None:
        record["dir"] = dir_id
    record.update(extra)
    return record


def base_trace(
    *,
    fail_early: bool = False,
    reused: list[str] | None = None,
    extra_names: dict | None = None,
    keep_if_empty: list[str] | None = None,
) -> dict:
    dirs = ["root", "root/a", "root/b"]
    return {
        "spec": "RemoteDelete",
        "scenario": "unit_test",
        "root": "root",
        "dirs": dirs,
        "parent": {"root": "root", "root/a": "root", "root/b": "root"},
        "reused_dirs": reused if reused is not None else list(dirs),
        "keep_if_empty_dirs": keep_if_empty if keep_if_empty is not None else list(dirs),
        "files": ["root/a/fa", "root/b/fb"],
        "file_parent": {"root/a/fa": "root/a", "root/b/fb": "root/b"},
        "extra_names": extra_names if extra_names is not None else {"root/a": ["root/a/sp"]},
        "fail_early": fail_early,
        "events": [],
    }


def healthy_sibling_with_late_file_skipped_trace() -> dict:
    """Sibling `root/a` receives late FileSkipped AFTER End(delete_authorized=True), so `root/a`
    and `root` MUST skip pruning while healthy sibling `root/b` STILL prunes cleanly."""
    trace = base_trace(extra_names={"root/a": ["root/a/sp"]})
    trace["events"] = [
        ev("Admit", "root", phase="preparing"),
        ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
        ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
        ev("Admit", "root/a", phase="preparing", parent_keep_set=["root/a"]),
        ev("Secure", "root/a", phase="secured", was_created=False, keep_set=[]),
        ev("Ready", "root/a", phase="announced", was_created=False, keep_set=[]),
        ev("ExtraKeep", "root/a", name="root/a/sp", phase="announced", keep_set=["root/a/sp"]),
        # Source authorized root/a before its file job later failed with FileSkipped
        ev("End", "root/a", delete_authorized=True, expected=1, phase="announced", keep_set=["root/a/sp"]),
        ev("Admit", "root/b", phase="preparing", parent_keep_set=["root/a", "root/b"]),
        ev("Secure", "root/b", phase="secured", was_created=False, keep_set=[]),
        ev("Ready", "root/b", phase="announced", was_created=False, keep_set=[]),
        ev("End", "root/b", delete_authorized=True, expected=1, phase="announced", keep_set=[]),
        ev("End", "root", delete_authorized=True, expected=2, phase="announced", keep_set=["root/a", "root/b"]),
        ev("Discover", "root", phase="announced"),
        # Healthy sibling root/b completes cleanly and prunes
        ev("Leaf", file="root/b/fb", ok=True, phase="announced", keep_set=["root/b/fb"]),
        ev("Claim", "root/b", phase="finalizing", was_created=False, keep_set=["root/b/fb"]),
        ev("Prune", "root/b", ok=True, phase="finalizing", prune_state="pruned_ok",
           was_created=False, keep_set=["root/b/fb"]),
        ev("Metadata", "root/b", ok=True, phase="finalizing", prune_state="pruned_ok", metadata_state="ok",
           was_created=False, keep_set=["root/b/fb"]),
        ev("Commit", "root/b", phase="absent", prune_state="pruned_ok", metadata_state="ok", parent_has_error=False),
        # Late FileSkipped arrives for root/a/fa -> poisons root/a, blocks prune on root/a and root
        ev("Leaf", file="root/a/fa", ok=False, phase="announced", has_error=True, keep_set=["root/a/fa", "root/a/sp"]),
        ev("Claim", "root/a", phase="finalizing", has_error=True,
           was_created=False, keep_set=["root/a/fa", "root/a/sp"]),
        ev("SkipPrune", "root/a", phase="finalizing", has_error=True, prune_state="skipped",
           was_created=False, keep_set=["root/a/fa", "root/a/sp"]),
        ev("Metadata", "root/a", ok=True, phase="finalizing", has_error=True, prune_state="skipped",
           metadata_state="ok", was_created=False, keep_set=["root/a/fa", "root/a/sp"]),
        ev("Commit", "root/a", phase="absent", has_error=True, prune_state="skipped", metadata_state="ok", parent_has_error=True),
        # Root inherits has_error from root/a and MUST skip pruning too
        ev("Claim", "root", phase="finalizing", has_error=True, was_created=False, keep_set=["root/a", "root/b"]),
        ev("SkipPrune", "root", phase="finalizing", has_error=True, prune_state="skipped",
           was_created=False, keep_set=["root/a", "root/b"]),
        ev("Metadata", "root", ok=True, phase="finalizing", has_error=True, prune_state="skipped",
           metadata_state="ok", was_created=False, keep_set=["root/a", "root/b"]),
        ev("Commit", "root", phase="absent", has_error=True, prune_state="skipped", metadata_state="ok", done=True),
    ]
    return trace


class TestRemoteDelete(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assert_replay(self, trace: dict, failure: str | None = None) -> None:
        ok, detail = validate_payload(self.tlc, trace)
        self.assertEqual(ok, failure is None, detail)
        if failure is not None:
            self.assertIn(failure, detail)

    def test_late_file_skipped_blocks_dir_and_ancestor_while_healthy_sibling_prunes(self) -> None:
        self.assert_replay(healthy_sibling_with_late_file_skipped_trace())

    def test_pruning_after_late_file_skipped_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        idx = next(i for i, e in enumerate(trace["events"]) if e["op"] == "SkipPrune" and e["dir"] == "root/a")
        trace["events"][idx].update(op="Prune", ok=True, prune_state="pruned_ok")
        self.assert_replay(trace, "Deadlock reached")

    def test_ancestor_pruning_after_descendant_error_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        idx = next(i for i, e in enumerate(trace["events"]) if e["op"] == "SkipPrune" and e["dir"] == "root")
        trace["events"][idx].update(op="Prune", ok=True, prune_state="pruned_ok")
        self.assert_replay(trace, "Deadlock reached")

    def test_child_admission_must_sample_a_pending_parents_keep_set(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        child = next(e for e in trace["events"] if e["op"] == "Admit" and e["dir"] == "root/a")
        del child["parent_keep_set"]
        self.assert_replay(trace, "TraceAccepted is violated")

    def test_pruning_without_delete_authorized_is_rejected(self) -> None:
        trace = base_trace(reused=["root"], extra_names={}, keep_if_empty=["root"])
        trace["dirs"] = ["root"]
        trace["parent"] = {"root": "root"}
        trace["files"] = []
        trace["file_parent"] = {}
        trace["events"] = [
            ev("Admit", "root", phase="preparing"),
            ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
            ev("End", "root", delete_authorized=False, expected=0, phase="announced", has_error=True, keep_set=[]),
            ev("Discover", "root", phase="announced", has_error=True),
            ev("Claim", "root", phase="finalizing", has_error=True, was_created=False, keep_set=[]),
            ev("Prune", "root", ok=True, phase="finalizing", has_error=True, prune_state="pruned_ok",
               was_created=False, keep_set=[]),
        ]
        self.assert_replay(trace, "Deadlock reached")

    def test_skip_prune_when_authorized_and_error_free_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        idx = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Prune" and e["dir"] == "root/b")
        prune = trace["events"][idx]
        prune.update(op="SkipPrune", prune_state="skipped")
        del prune["ok"]
        self.assert_replay(trace, "Deadlock reached")

    def test_metadata_before_prune_on_reused_dir_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        prune_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Prune" and e["dir"] == "root/b")
        prune, metadata = trace["events"][prune_i:prune_i + 2]
        trace["events"][prune_i:prune_i + 2] = [
            dict(metadata, prune_state="none"), dict(prune, metadata_state="ok"),
        ]
        self.assert_replay(trace, "Deadlock reached")

    def test_commit_before_metadata_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        meta_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Metadata" and e["dir"] == "root/b")
        trace["events"].pop(meta_i)
        self.assert_replay(trace, "Deadlock reached")

    def test_discover_before_sealing_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        disc_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Discover")
        end_root_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "End" and e["dir"] == "root")
        trace["events"][end_root_i], trace["events"][disc_i] = trace["events"][disc_i], trace["events"][end_root_i]
        self.assert_replay(trace, "Deadlock reached")

    def test_wrong_keep_set_snapshot_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        prune_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Prune" and e["dir"] == "root/b")
        trace["events"][prune_i]["keep_set"] = []
        self.assert_replay(trace, "Invariant TraceAccepted is violated")

    def test_wrong_was_created_snapshot_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        sec_i = next(i for i, e in enumerate(trace["events"]) if e["op"] == "Secure" and e["dir"] == "root")
        trace["events"][sec_i]["was_created"] = True
        self.assert_replay(trace, "Invariant TraceAccepted is violated")

    def test_pruning_without_extra_keep_name_is_rejected(self) -> None:
        trace = base_trace(reused=["root", "root/a"], extra_names={"root/a": ["root/a/sp"]}, keep_if_empty=["root", "root/a"])
        trace["dirs"] = ["root", "root/a"]
        trace["parent"] = {"root": "root", "root/a": "root"}
        trace["files"] = ["root/a/fa"]
        trace["file_parent"] = {"root/a/fa": "root/a"}
        trace["events"] = [
            ev("Admit", "root", phase="preparing"),
            ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
            ev("Admit", "root/a", phase="preparing", parent_keep_set=["root/a"]),
            ev("Secure", "root/a", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root/a", phase="announced", was_created=False, keep_set=[]),
            ev("End", "root/a", delete_authorized=True, expected=1, phase="announced", keep_set=[]),
            ev("Leaf", file="root/a/fa", ok=True, phase="announced", keep_set=["root/a/fa"]),
            ev("Claim", "root/a", phase="finalizing", was_created=False, keep_set=["root/a/fa"]),
            ev("Prune", "root/a", ok=True, phase="finalizing", prune_state="pruned_ok",
               was_created=False, keep_set=["root/a/fa"]),
        ]
        self.assert_replay(trace, "Deadlock reached")

    def test_fresh_dir_skips_prune_and_metadata_error_blocks_parent_prune(self) -> None:
        trace = base_trace(reused=["root"], extra_names={}, keep_if_empty=["root", "root/fresh"])
        trace["dirs"] = ["root", "root/fresh"]
        trace["parent"] = {"root": "root", "root/fresh": "root"}
        trace["files"] = []
        trace["file_parent"] = {}
        trace["events"] = [
            ev("Admit", "root", phase="preparing"),
            ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
            ev("Admit", "root/fresh", phase="preparing", parent_keep_set=["root/fresh"]),
            ev("Secure", "root/fresh", phase="secured", was_created=True, keep_set=[]),
            ev("Ready", "root/fresh", phase="announced", was_created=True, keep_set=[]),
            ev("End", "root/fresh", delete_authorized=True, expected=0, phase="announced", keep_set=[]),
            ev("End", "root", delete_authorized=True, expected=1, phase="announced", keep_set=["root/fresh"]),
            ev("Discover", "root", phase="announced"),
            ev("Claim", "root/fresh", phase="finalizing", was_created=True, keep_set=[]),
            ev("Metadata", "root/fresh", ok=False, phase="finalizing", has_error=True, metadata_state="err",
               was_created=True, keep_set=[]),
            ev("Commit", "root/fresh", phase="absent", has_error=True, metadata_state="err", parent_has_error=True),
            ev("Claim", "root", phase="finalizing", has_error=True, was_created=False, keep_set=["root/fresh"]),
            ev("SkipPrune", "root", phase="finalizing", has_error=True, prune_state="skipped",
               was_created=False, keep_set=["root/fresh"]),
            ev("Metadata", "root", ok=True, phase="finalizing", has_error=True, prune_state="skipped",
               metadata_state="ok", was_created=False, keep_set=["root/fresh"]),
            ev("Commit", "root", phase="absent", has_error=True, prune_state="skipped", metadata_state="ok", done=True),
        ]
        self.assert_replay(trace)
        bad = {**trace, "events": list(trace["events"])}
        claim_i = next(i for i, e in enumerate(bad["events"]) if e["op"] == "Claim" and e["dir"] == "root/fresh")
        bad["events"].insert(claim_i + 1, dict(bad["events"][claim_i], op="Prune", ok=True, prune_state="pruned_ok"))
        self.assert_replay(bad, "Deadlock reached")

    def test_empty_fresh_remove_and_child_dir_skipped_block_root(self) -> None:
        trace = base_trace(reused=["root"], extra_names={}, keep_if_empty=["root", "root/locked"])
        trace["dirs"] = ["root", "root/empty", "root/locked"]
        trace["parent"] = {"root": "root", "root/empty": "root", "root/locked": "root"}
        trace["files"] = []
        trace["file_parent"] = {}
        trace["events"] = [
            ev("Admit", "root", phase="preparing"),
            ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
            # End(root) arrives BEFORE child Admit(root/empty) and ChildDirSkipped(root/locked)
            ev("End", "root", delete_authorized=True, expected=2, phase="announced", keep_set=[]),
            ev("Admit", "root/empty", phase="preparing", parent_keep_set=["root/empty"]),
            ev("Secure", "root/empty", phase="secured", was_created=True, keep_set=[]),
            ev("Ready", "root/empty", phase="announced", was_created=True, keep_set=[]),
            ev("End", "root/empty", delete_authorized=True, expected=0, phase="announced", keep_set=[]),
            ev("Claim", "root/empty", phase="finalizing", was_created=True, keep_set=[]),
            ev("EmptyRemove", "root/empty", phase="finalizing", metadata_state="removed", was_created=True, keep_set=[]),
            ev("Commit", "root/empty", phase="absent", metadata_state="removed", parent_has_error=False),
            ev("ChildDirSkipped", "root/locked", phase="announced", has_error=True, keep_set=["root/empty", "root/locked"]),
            ev("Claim", "root", phase="finalizing", has_error=True, was_created=False, keep_set=["root/empty", "root/locked"]),
            ev("SkipPrune", "root", phase="finalizing", has_error=True, prune_state="skipped",
               was_created=False, keep_set=["root/empty", "root/locked"]),
            ev("Metadata", "root", ok=True, phase="finalizing", has_error=True, prune_state="skipped",
               metadata_state="ok", was_created=False, keep_set=["root/empty", "root/locked"]),
            ev("Commit", "root", phase="absent", has_error=True, prune_state="skipped", metadata_state="ok"),
            ev("Discover", "root", phase="absent", has_error=True, prune_state="skipped", metadata_state="ok", done=True),
        ]
        self.assert_replay(trace)

    def test_fail_early_prune_failure_and_cancel_latch_closing(self) -> None:
        trace = base_trace(fail_early=True, reused=["root", "root/a"], extra_names={}, keep_if_empty=["root", "root/a"])
        trace["dirs"] = ["root", "root/a"]
        trace["parent"] = {"root": "root", "root/a": "root"}
        trace["files"] = []
        trace["file_parent"] = {}
        trace["events"] = [
            ev("Admit", "root", phase="preparing"),
            ev("Secure", "root", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root", phase="announced", was_created=False, keep_set=[]),
            ev("Admit", "root/a", phase="preparing", parent_keep_set=["root/a"]),
            ev("Secure", "root/a", phase="secured", was_created=False, keep_set=[]),
            ev("Ready", "root/a", phase="announced", was_created=False, keep_set=[]),
            ev("End", "root/a", delete_authorized=True, expected=0, phase="announced", keep_set=[]),
            ev("End", "root", delete_authorized=True, expected=1, phase="announced", keep_set=["root/a"]),
            ev("Claim", "root/a", phase="finalizing", was_created=False, keep_set=[]),
            ev("Prune", "root/a", ok=False, phase="finalizing", prune_state="pruned_err", closing=True,
               was_created=False, keep_set=[]),
        ]
        self.assert_replay(trace)
        cancelled = {**trace, "events": list(trace["events"][:-1])}
        cancelled["events"].append(ev("Cancel", "root/a", phase="finalizing", closing=True, was_created=False))
        self.assert_replay(cancelled)

    def test_unknown_extra_names_dir_key_is_rejected(self) -> None:
        trace = healthy_sibling_with_late_file_skipped_trace()
        trace["extra_names"]["root/ghost"] = ["root/ghost/sp"]
        self.assert_replay(trace, "unknown dirs")

    def test_transfer_dry_run_delete_stack_validation(self) -> None:
        trace = {
            "spec": "RemoteTransfer",
            "scenario": "unit_dry_run_delete",
            "config": {
                "dirs": [],
                "root_dir": "NONE",
                "parent": {},
                "files": [],
                "file_parent": {},
                "file_kind": {},
                "observed_source_jobs": [],
                "normal_limit": 2,
                "reserve_limit": 2,
                "dry_run": True,
                "fail_early": False,
                "allow_manifests": True,
                "delete": True,
            },
            "events": [
                {"op": "DestRecvDryRunReady"},
                {"op": "DestRecvDryRunDeleteBegin", "dir": ".", "is_root": True},
                {"op": "DestRecvDryRunDeleteKeepNames", "dir": ".", "count": 1},
                {"op": "DestRecvDryRunDeleteEnd", "dir": ".", "delete_authorized": True},
                {"op": "DestRecvDiscoveryComplete", "has_root": False},
                {"op": "DestSendDone"},
                {"op": "ControlSrcEOF"},
                {"op": "SourceOutcome", "ok": True},
                {"op": "DestOutcome", "ok": True},
            ],
        }
        self.assert_replay(trace)
        # Dropping DryRunDeleteDirEnd leaves an unclosed frame at DiscoveryComplete -> deadlock
        unclosed = {**trace, "events": [e for e in trace["events"] if e["op"] != "DestRecvDryRunDeleteEnd"]}
        self.assert_replay(unclosed, "Deadlock reached")
        # Mismatched KeepNames dir -> deadlock
        bad_keep = {**trace, "events": list(trace["events"])}
        bad_keep["events"][2] = {"op": "DestRecvDryRunDeleteKeepNames", "dir": "other", "count": 1}
        self.assert_replay(bad_keep, "Deadlock reached")


class TestRemoteDeleteReachability(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tlc = find_tlc_cmd()

    def assertReachable(self, config: str, predicate: str) -> None:
        source = tla_check.SPEC_ROOT / "remote-transfer"
        model = next(
            module
            for group, module, cfg in tla_check.MODEL_CONFIGS
            if group == source.name and cfg == config
        )
        with tempfile.TemporaryDirectory(prefix="rcp-tla-delete-witness-") as tmp:
            work = Path(tmp)
            for module_file in source.glob("*.tla"):
                shutil.copyfile(module_file, work / module_file.name)
            (work / "Witness.tla").write_text(
                f"---- MODULE Witness ----\nEXTENDS {model}\n"
                f"Unreachable == ~({predicate})\n====\n",
                encoding="utf-8",
            )
            (work / "Witness.cfg").write_text(
                (source / config).read_text() + "\nINVARIANT Unreachable\n",
                encoding="utf-8",
            )
            rc, output = tla_check.run_tlc(self.tlc, work, "Witness.cfg", "Witness", "1")
        self.assertNotEqual(rc, 0)
        self.assertIn("Invariant Unreachable is violated", output)

    def test_late_child_admit_after_parent_end_is_reachable(self) -> None:
        self.assertReachable(
            "RemoteDeleteMC.cfg",
            r'"root" \in sealed /\ phase["a"] = "absent"',
        )

    def test_empty_fresh_removal_and_child_dir_skipped_are_reachable(self) -> None:
        self.assertReachable(
            "RemoteDeleteMC.cfg",
            r'metadataState["b"] = "removed" /\ phase["a"] = "skipped" /\ pruneState["root"] = "skipped"',
        )

    def test_racing_authorized_end_on_rejected_dir_is_reachable(self) -> None:
        self.assertReachable(
            "RemoteDeleteMC.cfg",
            r'phase["a"] = "rejected" /\ "a" \in sealed /\ srcAuthorized["a"]',
        )

    def test_fail_early_concurrent_sibling_prune_after_closing_is_reachable(self) -> None:
        self.assertReachable(
            "RemoteDeleteFailEarlyMC.cfg",
            r'closing /\ pruneState["a"] = "pruned_err" /\ pruneState["b"] = "pruned_ok"',
        )

    def test_chain_fresh_intermediate_propagates_grandchild_error_to_reused_root(self) -> None:
        self.assertReachable(
            "RemoteDeleteChainMC.cfg",
            r'Done /\ wasCreated["mid"] /\ pruneState["mid"] = "none" '
            r'/\ pruneState["leaf"] = "pruned_err" /\ pruneState["root"] = "skipped"',
        )


if __name__ == "__main__":
    unittest.main()
