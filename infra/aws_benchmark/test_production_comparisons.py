"""Weekly comparisons use older measurements from the same hardware and workload."""

import unittest

from . import production_comparisons as comparisons, production_diagnostics as diagnostics
from . import production_history as history
from .test_matrix_pages import FAILED, NOT_RUN, matrix_example
from .test_production_history import split

LARGE = "bulk-1g-200gb"
SMALL = "tiny-1k-2048k"
LOCAL = (LARGE, "local")
REMOTE = (LARGE, "remote")


def weekly(day, run=None, *, suite="matrix-weekly-3", revision="a", **kwargs):
    record, extra = matrix_example(suite, run=run or str(48000 + day),
                                   at=f"2026-12-{day:02d}T08:30:00+00:00", **kwargs)
    record["identity"].update(candidate=revision * 40, baseline=revision * 40, controller=revision * 40)
    return record, extra


def compare(current, *earlier):
    records, _ = split(earlier)
    companions = {record["run_key"]: extra for record, extra in (current, *earlier) if extra is not None}
    return comparisons.model(current[0], records, companions)


def runs(groups, key=LOCAL):
    return [point["record"]["identity"]["run"] for point in groups[key]]


class ComparisonTests(unittest.TestCase):
    def test_only_strictly_earlier_scheduled_main_results_from_the_same_suite_can_match(self):
        current = weekly(21)
        branch = weekly(19)
        branch[0]["identity"]["controller"] = "b" * 40
        older = weekly(17, suite="matrix-weekly-2")
        groups = compare(current, weekly(21, "12345"), weekly(22), branch, older, weekly(7), weekly(14))
        self.assertEqual(runs(groups), ["48021-1", "48014-1", "48007-1"])
        # a worker start is the ordering key, even when run numbers and collection dates disagree
        figures = compare(current, weekly(14, "99"), weekly(14, "112"), weekly(7, "5555"))
        self.assertEqual(runs(figures), ["48021-1", "112-1", "99-1", "5555-1"])

    def test_each_measured_cell_uses_its_last_completed_baseline_and_keeps_earlier_ones(self):
        current, recent = weekly(21, outcomes={3: NOT_RUN}), weekly(14, outcomes={0: FAILED})
        groups = compare(current, weekly(7), recent)
        self.assertEqual(runs(groups), ["48021-1", "48007-1"])
        self.assertEqual(runs(groups, REMOTE), ["48021-1", "48014-1", "48007-1"])
        self.assertNotIn(("bulk-1m-200gb", "remote"), groups)
        page = comparisons.render(current[0], groups)
        self.assertIn("not run", page)
        self.assertIn("7 Dec 2026", page)
        self.assertIn("14 Dec 2026", page)

    def test_failed_trials_are_not_filled_in_from_history(self):
        failed = weekly(21, outcomes={index: FAILED for index in range(14)})
        groups = compare(failed, weekly(14))
        self.assertFalse(groups)
        page = comparisons.render(failed[0], groups)
        self.assertIn("No completed measurements", page)
        self.assertNotIn("48014-1", page)
        self.assertNotIn("<b>bold</b>", page)

    def test_file_set_variant_and_scenario_must_all_match(self):
        current, earlier = weekly(21), weekly(14)
        earlier[0]["measurements"][0]["variant_id"] = "another-variant"
        groups = compare(current, earlier)
        self.assertEqual(runs(groups), ["48021-1"])
        self.assertEqual(runs(groups, REMOTE), ["48021-1", "48014-1"])
        page = comparisons.render(current[0], groups)
        self.assertIn("No match", page)

    def test_a_change_of_hardware_or_measurement_contract_breaks_the_history(self):
        current, changed, original = weekly(21), weekly(14), weekly(7)
        changed[1]["setup"].update(cpu_model="AMD EPYC")
        changed[1]["setup_id"] = diagnostics.setup_id(changed[1]["setup"])
        self.assertEqual(runs(compare(current, changed, original)), ["48021-1"])
        changed = weekly(14)
        changed[0]["series_contract"] = "different-generation"
        self.assertEqual(runs(compare(current, changed, original)), ["48021-1"])

    def test_different_worker_series_needs_hardware_evidence_and_a_visible_note(self):
        current, previous = weekly(21), weekly(14)
        previous[0]["measurements"][0]["series_id"] = "f" * 64
        previous[1]["setup"].update(host_memory_total_bytes=198479409152)
        previous[1]["setup_id"] = diagnostics.setup_id(previous[1]["setup"])
        groups = compare(current, previous)
        self.assertEqual(runs(groups), ["48021-1", "48014-1"])
        self.assertIn("worker image", comparisons.render(current[0], groups))
        # a missing companion can never erase a duration from the very same frozen series
        for first, second in ((current, (previous[0], None)), ((current[0], None), previous)):
            groups = compare(first, second)
            self.assertEqual(runs(groups), ["48021-1"])
            self.assertEqual(runs(groups, REMOTE), ["48021-1", "48014-1"])
            self.assertIn("unavailable", comparisons.render(first[0], groups))
        # a companion can carry just the method, without any observed hardware
        previous[1]["setup"] = diagnostics.setup({}, {})
        previous[1]["setup_id"] = diagnostics.setup_id(previous[1]["setup"])
        self.assertEqual(runs(compare(current, previous)), ["48021-1"])

    def test_changed_series_note_limits_hardware_agreement_to_shared_observations(self):
        current, previous = weekly(21), weekly(14)
        previous[0]["measurements"][0]["series_id"] = "f" * 64
        previous[1]["setup"] = diagnostics.setup({"context": {"environment": {"architecture": "x86_64"}}}, {})
        previous[1]["setup_id"] = diagnostics.setup_id(previous[1]["setup"])
        groups = compare(current, previous)
        self.assertEqual(runs(groups), ["48021-1", "48014-1"])
        self.assertIn("The measurement contract matches and the hardware details recorded in both runs agree.",
                      comparisons.render(current[0], groups))

    def test_short_trials_and_missing_process_metrics_do_not_supply_partial_medians(self):
        current, latest, older = weekly(21), weekly(14), weekly(7)
        latest[0]["measurements"][0]["samples"].pop()
        current[1]["trials"][0].update(metrics=None, status="unavailable")
        older[1]["trials"][0]["iteration"] = 4
        groups = compare(current, latest, older)
        self.assertEqual(runs(groups), ["48021-1", "48007-1"])
        self.assertIsNone(groups[LOCAL][0]["cpu"])
        self.assertIsNone(groups[LOCAL][0]["memory"])
        self.assertIsNone(groups[LOCAL][1]["cpu"])
        self.assertIsNotNone(groups[REMOTE][0]["cpu"])

    def test_median_ties_and_sub_millisecond_differences_do_not_show_signed_zero(self):
        current, earlier = weekly(21), weekly(14)
        earlier[0]["measurements"][0]["median"] += .0001
        page = comparisons.render(current[0], compare(current, earlier))
        self.assertIn("0.00%", page)
        self.assertNotIn("+0.00%", page)
        self.assertNotIn("-0.00%", page)
        self.assertNotIn("-0.000 s", page)

    def test_measured_medians_ranges_and_deltas_use_the_latest_matching_run(self):
        current, latest, oldest = weekly(21), weekly(14, revision="b"), weekly(7, revision="c")
        for run, median in ((current, 90), (latest, 100), (oldest, 110)):
            run[0]["measurements"][0].update(median=median, samples=[median - 1, median + 2, median])
        groups = compare(current, latest, oldest)
        page = comparisons.render(current[0], groups)
        self.assertIn("-10.00%", page)
        self.assertIn("-10.000 s", page)
        self.assertIn("89.000–92.000", page)
        self.assertIn("99.000–102.000", page)
        self.assertIn("109.000–112.000", page)
        self.assertIn("repo-655073755-run-48007.html", page)
        for revision in "abc":
            self.assertIn("https://github.com/wykurz/rcp/commit/" + revision * 40, page)
        self.assertIn("750.000", page)  # source rcpd CPU seconds
        self.assertIn("900.000", page)  # destination rcpd CPU seconds
        self.assertIn("87.891", page)   # command peak RSS in MiB
        self.assertNotIn("<script", page)

    def test_rrm_after_local_and_remote_copies_never_pool_trials_or_resources(self):
        current, latest = weekly(21), weekly(14)
        for index, median in ((7, 1), (9, 3)):
            current[0]["measurements"][index].update(median=median, samples=[median] * 3)
            latest[0]["measurements"][index].update(median=2, samples=[2] * 3)
        for trial in current[1]["trials"]:
            if trial["scenario"] == "local-rrm":
                trial["metrics"].update(user_seconds=4, system_seconds=6)
        groups = compare(current, latest)
        local = groups[SMALL, "local-rrm"][0]
        remote = groups[SMALL, "remote-rrm"][0]
        self.assertEqual((local["cpu"]["value"], remote["cpu"]["value"]), (10, 882.5))
        self.assertEqual((local["duration"]["value"], remote["duration"]["value"]), (1, 3))
        page = comparisons.render(current[0], groups)
        self.assertIn("-50.00%", page)
        self.assertIn("+50.00%", page)
        self.assertIn("after a local copy", page)
        self.assertIn("after a remote copy", page)

    def test_zero_and_extreme_baselines_do_not_give_unbounded_percentage_changes(self):
        current, earlier = weekly(21), weekly(14)
        for index, median in enumerate((0.0, 5e-324)):
            earlier[0]["measurements"][index].update(median=median, samples=[median] * 3)
        page = comparisons.render(current[0], compare(current, earlier))
        self.assertIn("+600.200 s", page)
        self.assertNotIn("inf%", page)
        self.assertNotIn("nan%", page)

    def test_long_history_is_bounded_and_keeps_the_newest_matches(self):
        from unittest.mock import patch
        current = weekly(21)
        with patch.object(history, "MAX_PLOT_RUNS", 1):
            page = comparisons.render(current[0], compare(current, weekly(7), weekly(14)))
        self.assertIn("48014-1", page)
        self.assertNotIn("48007-1", page)
        self.assertIn("most recent", page)
