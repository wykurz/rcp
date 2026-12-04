"""Check the event names shared by the JSON schema and the TLA+ replay dispatchers."""

from collections import defaultdict
import json
from pathlib import Path
import re
import unittest


SPEC_ROOT = Path(__file__).resolve().parent

# Most dispatchers use CASE with a literal name or set of names. These three
# entry points also consume an event directly in an IF branch.
IF_GUARDS = {
    ("BoundedAdmission", "TraceNext"): r"\bIF",
    ("DirectoryCredit", "TraceNext"): r"\bIF\s+pc\s*=\s*0\s+THEN",
    ("DirectoryCredit", "TraceStep"): r"\bELSE\s+IF",
}


def dispatched_ops(path: Path, module: str, operators: list[str]) -> set[str]:
    # Limit the vocabulary to literal guards in the named replay operators.
    # Other operators mention the same events in lookahead and witness predicates.
    source = re.sub(r"\(\*.*?\*\)|\\\*[^\n]*", "", path.read_text(encoding="utf-8"), flags=re.S)
    parts = re.split(r"(?m)^(\w+)(?:\([^)\n]*\))?[ \t]*==", source)
    bodies = dict(zip(parts[1::2], parts[2::2]))
    names = set()
    for operator in operators:
        guards = r"\bCASE|\[\]"
        if extra := IF_GUARDS.get((module, operator)):
            guards += "|" + extra
        pattern = rf'(?:{guards})\s+\w+\.op\s*(?:=|\\in)\s*("[^"]+"|\{{[^}}]*\}})'
        for literals in re.findall(pattern, bodies[operator]):
            names.update(re.findall(r'"([^"]+)"', literals))
    return names


class TestTraceDispatch(unittest.TestCase):
    def test_schema_matches_each_replay_dispatcher(self):
        specs = json.loads((SPEC_ROOT / "trace_events.json").read_text(encoding="utf-8"))["specs"]
        declared = defaultdict(set)
        for spec, definition in specs.items():
            for op, event in definition["events"].items():
                for view in event.get("views", ["wire"]):
                    declared[spec, view].add(op)
        paths = {path.stem.removesuffix("Trace"): path for path in SPEC_ROOT.glob("*/*Trace.tla")}
        checked = set()
        for module, transfer_view, *operators in (
            ("RemoteSession", None, "StepEvent"),
            ("DirectoryTracker", None, "Enabled"),
            ("DirectoryTracker", None, "Advance"),
            ("RemoteDelete", None, "StepEvent"),
            ("FileAccounting", None, "TraceNext"),
            ("DeleteRetry", None, "Step"),
            ("RemoteTransfer", "wire", "StepTransferEvent", "StepEvent"),
            ("RejectedDrain", "drain", "DrainTraceNext"),
            ("BoundedAdmission", "admission", "TraceNext", "TraceStep", "FileStep"),
            ("DirectoryCredit", "credit", "TraceNext", "TraceStep", "RunningStep"),
        ):
            key = ("RemoteTransfer", transfer_view) if transfer_view else (module, "wire")
            with self.subTest(module=module, operators=operators):
                self.assertEqual(dispatched_ops(paths[module], module, operators), declared[key])
            checked.add(key)
        self.assertEqual(checked, set(declared))
