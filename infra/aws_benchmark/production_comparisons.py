"""Compare one manual weekly run with earlier, scheduled runs of main.

The site passes validated records and companions, partitioned by the trigger in
the authenticated observations. Each cell keeps its own trials. In particular,
the tool runs after local and remote copies never share a median here.
"""

from html import escape
import math

from . import production_history as history
from .common import SUITE_PROFILES, utc


def model(value, scheduled, companions):
    """Collect the manual point and each earlier weekly result, newest first, per cell."""
    if not value["benchmark_valid"]:
        return {}
    started = utc(value["timestamp"])
    suite = value["identity"]["suite"]
    earlier = []
    for record in scheduled.values():
        identity = record["identity"]
        if (record["benchmark_valid"] and identity["suite"] == suite and
                identity["candidate"] == identity["controller"] == identity["baseline"]):
            at = utc(record["timestamp"])
            if at < started:
                earlier.append((at, int(identity["run"].split("-")[0]), record))
    chronological = [record for _, _, record in sorted(earlier)]
    # the same hardware and contract boundaries as the dashboard. A failed cell can fall
    # back to an older measurement, but never across a boundary
    runs = [dict(record=record, series_contract=record["series_contract"],
                 setup=companions.get(record["run_key"], {}).get("setup")) for record in (*chronological, value)]
    history.link(runs)
    hardware = set(runs[-1]["hardware_fields"])
    repeats = SUITE_PROFILES[suite]["repetitions"]
    cell = lambda item: (item["case_id"], item["scenario"], item["variant_id"])
    series = {cell(item): item["series_id"] for item in value["measurements"] if len(item["samples"]) == repeats}
    groups = {}
    for run in reversed(runs):
        if run["segment"] != runs[-1]["segment"]:
            break
        record = run["record"]
        missing = hardware.isdisjoint(run["hardware_fields"])
        for item in record["measurements"]:
            key = cell(item)
            if key not in series or len(item["samples"]) != repeats:
                continue
            # a worker image update changes frozen series IDs. Without hardware
            # observations on both sides, require the same frozen series
            changed = item["series_id"] != series[key]
            if changed and missing:
                continue
            metrics = history.metrics([item], companions.get(record["run_key"]))
            groups.setdefault(key[:2], []).append(dict(record=record, changed=changed, **metrics))
    return groups


def _duration(point):
    figures = point["duration"]
    return (history.exact(figures["value"]) + "<small>" + history.exact(figures["low"]) + "–" +
            history.exact(figures["high"]) + "</small>")


def _signed(value, decimals):
    """Keep the sign of small changes without printing signed zeros or unbounded decimals."""
    if not value:
        return f"{0:.{decimals}f}"
    if abs(value) >= 1e6 or not round(value, decimals):
        return f"{value:+.3g}"
    return f"{value:+.{decimals}f}"


def _difference(current, previous):
    """Signed difference in wall time. A zero baseline still permits an absolute difference."""
    before = previous["duration"]["value"]
    seconds = current["duration"]["value"] - before
    percent = seconds / before * 100 if before else None
    change = _signed(percent, 2) + "%" if percent is not None and math.isfinite(percent) else "—"
    direction = "less" if seconds < 0 else "more" if seconds > 0 else "same"
    return ("<strong class='" + direction + "'>" + change + "</strong><small>" +
            _signed(seconds, 3) + " s</small>")


def _date(record):
    timestamp = record["timestamp"]
    day = history.moment(utc(timestamp)).rsplit(" ", 2)[0]
    return "<time datetime='" + escape(timestamp) + "'>" + day + "</time>"


def _commit(record):
    identity = record["identity"]
    return history.commit_html(identity, identity["candidate"])


def _row(cell, title, points, target):
    name = "<a href='#" + target + "'>" + title + "</a>" if points else title
    row = "<tr><th scope='row'>" + name + "</th>"
    if not points:
        reason = cell["outcome"].replace("_", " ") if cell["outcome"] != "complete" else "incomplete trials"
        return row + "<td colspan='4'>" + escape(reason) + "</td></tr>"
    row += "<td class='number'>" + _duration(points[0]) + "</td>"
    if len(points) == 1:
        return row + "<td class='number'>No match</td><td class='number'>—</td><td>—</td></tr>"
    latest = points[1]["record"]
    return (row + "<td class='number'>" + _duration(points[1]) + "</td><td class='number'>" +
            _difference(points[0], points[1]) + "</td><td><a href='" + escape(latest["run_key"]) +
            ".html'>" + _date(latest) + "</a><small>" + _commit(latest) + "</small></td></tr>")


def _details(title, target, points, scenario):
    """Keep each remote daemon's CPU time and peak RSS separate from the command."""
    columns = history.COLUMNS[history.REMOTE if scenario == history.REMOTE else history.LOCAL][1:]
    header = ("<th>Run</th><th>Commit</th><th class='number'>Median s</th>" +
              "".join("<th>" + label + "</th>" for _, label in columns))
    rows = []
    for point in points:
        record = point["record"]
        run = ("This run" if point is points[0] else "<a href='" + escape(record["run_key"]) + ".html'>" +
               escape(record["identity"]["run"]) + "</a>")
        series = "<small>Series changed</small>" if point["changed"] else ""
        rows.append("<tr><th scope='row'>" + run + "<small>" + _date(record) + "</small></th><td>" +
                    _commit(record) + series + "</td><td class='number'>" + _duration(point) + "</td>" +
                    "".join("<td class='number'>" + ("unavailable" if point[metric] is None else
                            history.exact(point[metric]["value"])) + "</td>" for metric, _ in columns) + "</tr>")
    return ("<details><summary>" + title + " · " + history.plural(len(points) - 1, "earlier run", "earlier runs") +
            "</summary><div class='table-scroll' id='" + target + "' tabindex='0' role='region' aria-label='" +
            title + "'><table class='data dense'><thead><tr>" + header + "</tr></thead><tbody>" +
            "".join(rows) + "</tbody></table></div></details>")


def render(value, groups):
    """Show changes against the latest match and the earlier measurements behind each row."""
    html = "<section class='comparison' aria-labelledby='comparison'><h2 id='comparison'>Compared with main</h2>"
    if not groups:
        return html + "<p>No completed measurements to compare. See the results below.</p></section>"
    html += ("<p>Each row compares this run with the last matching scheduled run of <code>main</code>. "
             "Times are medians in seconds, with the fastest and slowest trials below. "
             "Negative changes mean less time. Open a workload for its earlier runs and resource use.</p>")
    if not any(len(points) > 1 for points in groups.values()):
        html += "<p class='empty'>No earlier matching weekly measurements are available in this snapshot.</p>"
    rows, details = [], []
    limit = history.MAX_PLOT_RUNS
    for number, cell in enumerate(value["cells"], 1):
        case, scenario = cell["case_id"], cell["scenario"]
        title = escape(history.NAMES.get(case, case)) + " · " + escape(history.SCENARIOS.get(scenario, scenario))
        target = f"weekly-{number}"
        points = groups.get((case, scenario), [])
        rows.append(_row(cell, title, points, target))
        if points:
            details.append(_details(title, target, points[:limit + 1], scenario))
    html += ("<div class='table-scroll' role='region' aria-label='Duration changes' tabindex='0'>"
             "<table class='data dense'><thead><tr><th>Workload</th><th class='number'>This run · s</th>"
             "<th class='number'>main · s</th><th class='number'>Change</th><th>Previous run</th></tr></thead>"
             "<tbody>" + "".join(rows) + "</tbody></table></div><h3>Weekly history and resources</h3>"
             "<p class='reading'>Runs are ordered by their recorded start time in UTC. Each table uses the same "
             "suite, file set and command. A change in hardware or measurement contract starts a new history. "
             "Where hardware observations are unavailable, the frozen series must match.</p>"
             "<p class='reading'>CPU time and peak RSS are medians for each process. Missing trials leave that "
             "metric unavailable.</p>")
    if any(point["changed"] for points in groups.values() for point in points[1:limit + 1]):
        html += ("<p class='reading'>A different frozen series can reflect a new worker image or source revision. "
                 "The measurement contract matches and the hardware details recorded in both runs agree.</p>")
    if any(len(points) > limit + 1 for points in groups.values()):
        html += f"<p class='window'>Showing at most the {limit} most recent matches for each workload.</p>"
    return html + "".join(details) + "</section>"
