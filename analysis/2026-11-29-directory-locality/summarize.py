#!/usr/bin/env python3
"""Check completed experiment records and print per-workload comparisons."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median

WINDOW = ["native", "w1", "w8", "w32", "cp-a"]
STOCK = ["stock-default", "stock-32", "native", "cp-r", "cp-a"]
LIMITS = {"w1": 1, "w8": 8, "w32": 32, "w1-f1": 1}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def read_cases(path):
    record = json.loads(path.read_text())
    protocol = record["protocol"]
    check(record["status"] == "ok", f"{path}: incomplete run")
    suite = protocol.get("suite", "window")
    check(suite in {"window", "stock"}, f"{path}: unknown suite {suite}")
    grouped = defaultdict(lambda: defaultdict(dict))
    for row in record["trials"]:
        case, variant, repeat = row["case"], row["variant"], row["repeat"]
        source = record["cases"][case]["source"]
        check(row["status"] == "ok" and row["returncode"] == 0 and not row["timed_out"],
              f"{path}: unsuccessful trial")
        check(row["copy_to_sync_seconds"] >= row["wall_seconds"] and row["post_copy_sync_seconds"] > 0,
              f"{path}: invalid post-copy flush timing")
        check(row["destination"]["ok"] and row["destination"]["counts"] == source["counts"]
              and row["destination"]["digest"] == row["warmed_source_digest"] == source["digest"],
              f"{path}: destination or warmed source differs")
        stats = row["directory_window"]
        if variant in LIMITS:
            file_limit = 1 if variant == "w1-f1" else protocol["file_limit"]
            check(stats["files"] == source["counts"]["files"] and stats["window"] == LIMITS[variant]
                  and stats["file_limit"] == file_limit
                  and 1 <= stats["peak_directories"] <= min(stats["window"], source["file_parents"])
                  and 1 <= stats["peak_files"] <= min(file_limit, stats["files"]),
                  f"{path}: inconsistent admissions")
        else:
            check(stats is None, f"{path}: unexpected directory window")
        if not variant.startswith("cp-") and protocol["create_timing_enabled"]:
            check(row["create_timing"]["count"] == source["counts"]["files"],
                  f"{path}: incomplete create timings")
        else:
            check(row["create_timing"] is None, f"{path}: unexpected create timings")
        check(repeat not in grouped[case][variant], f"{path}: duplicate round")
        grouped[case][variant][repeat] = row

    check(set(grouped) == set(protocol["cases"]), f"{path}: missing case")
    for case, variants in grouped.items():
        fixture = record["cases"][case]
        check(fixture["status"] == "ok" and fixture["source"]["digest"] == fixture["final_source_digest"],
              f"{path}: source changed")
        if case == "deep-20x80":
            check(set(variants) == {"w1-f1"} and set(variants["w1-f1"]) == {1},
                  f"{path}: missing deep progress check")
            deep = variants["w1-f1"][1]["directory_window"]
            check(deep["window"] == deep["file_limit"] == 1 and deep["files"] == 1601,
                  f"{path}: invalid deep progress check")
            continue
        check(set(variants) == set(STOCK if suite == "stock" else WINDOW), f"{path}: missing control")
        rounds = set(range(1, protocol["repeats"] + 1))
        for samples in variants.values():
            check(set(samples) == rounds, f"{path}: incomplete repetitions")
            if len(rounds) % 5 == 0:
                positions = Counter(row["position"] for row in samples.values())
                check(positions == {i: len(rounds) // 5 for i in range(1, 6)},
                      f"{path}: unbalanced order")
    return record, grouped


def describe(variant, samples, baseline):
    wall = [r["wall_seconds"] for r in samples.values()]
    ratios = [100 * (r["wall_seconds"] / baseline[n]["wall_seconds"] - 1) for n, r in samples.items()]
    synced = [100 * (r["copy_to_sync_seconds"] / baseline[n]["copy_to_sync_seconds"] - 1)
              for n, r in samples.items()]
    timing = [r["create_timing"] for r in samples.values() if r["create_timing"]]
    observed = [r["directory_window"] for r in samples.values() if r["directory_window"]]
    return {
        "variant": variant, "n": len(wall), "wall_median_s": median(wall),
        "wall_range_s": [min(wall), max(wall)],
        "paired_wall_change_pct": median(ratios), "faster_rounds": sum(x < 0 for x in ratios),
        "paired_wall_change_range_pct": [min(ratios), max(ratios)],
        "copy_to_sync_median_s": median(r["copy_to_sync_seconds"] for r in samples.values()),
        "paired_copy_to_sync_change_pct": median(synced),
        "cpu_median_s": median(r["cpu_seconds"] for r in samples.values()),
        "create_mean_us": median(t["sum_ns"] / t["count"] / 1000 for t in timing) if timing else None,
        "create_p95_upper_us": median(t["p95_upper_ns"] / 1000 for t in timing) if timing else None,
        "mean_reserved_dirs_at_admission": median(v["mean_directories"] for v in observed) if observed else None,
        "mean_files_in_same_parent_at_admission": median(v["mean_siblings"] for v in observed) if observed else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("records", nargs="+", type=Path)
    args = parser.parse_args()
    inputs, stock_binaries = set(), set()
    drivers = defaultdict(set)
    pooled = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))
    protocols = {}
    comparison = {}
    for path in args.records:
        record, cases = read_cases(path)
        inputs.add((record["case_manifest_sha256"],
                    *(record["tools"][name]["sha256"] for name in ("rcp", "filegen", "cp", "sync"))))
        if "stock_rcp" in record["tools"]:
            stock_binaries.add(record["tools"]["stock_rcp"]["sha256"])
        drivers[path.resolve().parent].add(record["driver_sha256"])
        protocol, env = record["protocol"], record["environment"]
        suite = protocol.get("suite", "window")
        signature = (suite, protocol["reflink"], protocol["create_timing_enabled"], protocol["workers"],
                     protocol["file_limit"], env["kernel"], env["cpu_model"], env["effective_parallelism"],
                     env["filesystem"], {case: record["cases"][case]["definition"] for case in cases})
        check(protocols.setdefault(path.stem, signature) == signature, f"{path}: protocols differ")
        for case, variants in cases.items():
            for variant, samples in variants.items():
                group = pooled[path.stem][case][variant]
                for repeat, sample in samples.items():
                    key = (path.resolve(), repeat)
                    check(key not in group, f"{path}: duplicate input")
                    group[key] = sample
    check(len(inputs) == 1 and len(stock_binaries) <= 1, "executables or fixture definitions differ")
    check(all(len(values) == 1 for values in drivers.values()), "driver changed within a boot")
    for name, cases in pooled.items():
        stock = protocols[name][0] == "stock"
        order = STOCK if stock else WINDOW
        comparison[name] = {
            case: [describe(v, rows[v], rows[order[0]]) for v in order]
            for case, rows in cases.items() if case != "deep-20x80"
        }
    print(json.dumps(comparison, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
