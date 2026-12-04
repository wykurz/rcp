"""Validate raw Rust and fixture events against trace_events.json before projection or TLC.

Each record contains a string op, the family's required fields, and the operation's fields.
required_when and optional_when add fields when their named conditions hold. The views on a
transfer operation select its replay modules and default to the wire replay.
"""

import json
from pathlib import Path


SCHEMA = json.loads(Path(__file__).with_name("trace_events.json").read_text(encoding="utf-8"))
SPECS = SCHEMA["specs"]
FIELD_TYPES = SCHEMA["field_types"]


def transfer_ops(view: str) -> set[str]:
    return {
        op for op, shape in SPECS["RemoteTransfer"]["events"].items()
        if view in shape.get("views", ["wire"])
    }


def distinct_strings(value: object) -> bool:
    return (
        isinstance(value, list)
        and all(isinstance(item, str) for item in value)
        and len(value) == len(set(value))
    )


def nonnegative_integer(value: object) -> bool:
    return type(value) is int and value >= 0


FIELD_CHECKS = {
    "string": lambda value: isinstance(value, str),
    "boolean": lambda value: isinstance(value, bool),
    "nonnegative integer": nonnegative_integer,
    "null or nonnegative integer": lambda value: value is None or nonnegative_integer(value),
    "array of distinct strings": distinct_strings,
}


def delete_enabled(config: dict) -> bool:
    value = config.get("delete", False)
    if not isinstance(value, bool):
        raise ValueError(f"RemoteTransfer config.delete must be a boolean, got {value!r}")
    return value


# Conditions refer only to the current record and its trace header. TLC checks transitions.
CONDITIONS = {
    "delete_enabled": lambda trace, event: delete_enabled(trace.get("config", {})),
    "nonroot": lambda trace, event: event.get("dir") != trace["root"],
    "pending": lambda trace, event: event.get("phase") in ("preparing", "secured", "announced"),
}


def validate_events(trace: dict) -> None:
    spec = trace.get("spec")
    if not isinstance(spec, str) or spec not in SPECS:
        raise ValueError(f"unknown spec {spec!r}")
    events = trace.get("events")
    if not isinstance(events, list) or not events:
        raise ValueError(f"{spec} trace must contain a non-empty events list")
    family = SPECS[spec]
    common = set(family.get("required", []))
    for index, event in enumerate(events, 1):
        where = f"{spec} event {index}"
        if not isinstance(event, dict) or not isinstance(event.get("op"), str):
            raise ValueError(f"{where}: expected an object with a string op")
        op = event["op"]
        if op not in family["events"]:
            raise ValueError(f"{where}: unknown op {op!r}")
        shape = family["events"][op]
        required = common.union(shape.get("required", []))
        optional = set(shape.get("optional", []))
        for key, fields in (("required_when", required), ("optional_when", optional)):
            for field, condition in shape.get(key, {}).items():
                if CONDITIONS[condition](trace, event):
                    fields.add(field)
        supplied = event.keys() - {"op"}
        problems = []
        if missing := required - supplied:
            problems.append("missing: " + ", ".join(sorted(missing)))
        if extra := supplied - required - optional:
            problems.append("unexpected: " + ", ".join(sorted(extra)))
        if problems:
            raise ValueError(f"{where} ({op}): " + "; ".join(problems))
        for field in sorted(supplied):
            kind = FIELD_TYPES[field]
            if not FIELD_CHECKS[kind](event[field]):
                raise ValueError(f"{where} ({op}): {field} must be {kind}, got {event[field]!r}")
