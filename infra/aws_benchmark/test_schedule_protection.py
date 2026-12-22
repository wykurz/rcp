"""Manual submissions share the production ledger and owner with scheduled work."""

import copy
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import datetime, timedelta
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from . import production_client as client, production_handler as handler
from .common import suite_binaries
from .production_policy import WorkflowRun
from .production_store import ReconciliationRequired
from .test_matrix_admission import weekly
from .test_production_admission import Cloud
from .test_production_handler import TOKEN, environment
from .test_production_policy import identity, inputs, run_json
from .test_production_store import close_run


WEEKLY = "matrix-weekly-3"
ORDINARY = "bulk-1g-metadata"
MONTH = "budget#month#2026-11"
TOTAL = "budget#total"


def configured(at="2026-11-01T12:00:00Z", **changes):
    # five Mondays remain in November. The cumulative ledger already carries $64.
    cloud = Cloud()
    cloud.now = datetime.fromisoformat(at)
    cloud.reader.read.side_effect = lambda who: WorkflowRun.verify(
        run_json(who, created_at=cloud.now.isoformat()), who, cloud.now)
    cloud.policy = weekly(**(dict(scheduled_suite=WEEKLY, schedule_slots=((0, 8, 17),),
        manual_suites=(WEEKLY, ORDINARY), manual_runtime_seconds=28_800,
        extended_manual_not_after="2027-02-01T00:00:00+00:00",
        monthly_cap_microusd=300_000_000, total_cap_microusd=364_000_000) | changes))
    return cloud


def manifest(suite):
    return inputs(suite=suite, binaries={key: dict(sha256="b" * 64, bytes=100) for key in suite_binaries(suite)})


def begin(cloud, suite=WEEKLY):
    return cloud.service.begin("not-a-token", manifest(suite))


class ScheduleProtectionTests(unittest.TestCase):
    def refused(self, cloud, reason, suite=WEEKLY):
        before = copy.deepcopy(cloud.ddb.items)
        with self.assertRaisesRegex(ValueError, reason):
            begin(cloud, suite)
        self.assertEqual(cloud.ddb.items, before)
        self.assertEqual(cloud.ddb.writes, [])
        cloud.api["s3"].generate_presigned_url.assert_not_called()

    def test_manual_run_leaves_each_remaining_monday_under_both_caps(self):
        cloud = configured()
        self.assertEqual(begin(cloud)["reserve_microusd"], 50_000_000)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "50000000")
        self.assertEqual(cloud.ddb.items[TOTAL]["reserved"]["N"], "114000000")
        recorded = cloud.service.store(cloud.who).read().admission
        self.assertEqual(recorded["total_cap_microusd"], 364_000_000)
        self.assertEqual(recorded["monthly_cap_microusd"], 300_000_000)
        for changes in (dict(monthly_cap_microusd=299_999_999), dict(total_cap_microusd=363_999_999)):
            with self.subTest(changes=changes):
                self.refused(configured(**changes), "scheduled budget")

    def test_a_concurrent_charge_cannot_take_the_scheduled_allowance(self):
        for key, new_value in ((TOTAL, "64000001"), (MONTH, "1")):
            with self.subTest(key=key):
                cloud = configured()
                def charge():
                    cloud.ddb.items[key] = {"pk": {"S": key}, "reserved": {"N": new_value}}
                cloud.ddb.before_write = charge
                with self.assertRaises(ReconciliationRequired):
                    begin(cloud)
                self.assertEqual(len(cloud.ddb.writes), 1)
                self.assertEqual(cloud.ddb.items[key]["reserved"]["N"], new_value)
                self.assertNotIn("active", cloud.ddb.items)

    def test_schedule_is_priced_independently_of_the_manual_suite(self):
        self.refused(configured(monthly_cap_microusd=269_999_999), "scheduled budget", ORDINARY)
        self.assertEqual(begin(configured(monthly_cap_microusd=270_000_000), ORDINARY)["reserve_microusd"],
                         20_000_000)
        # two Fridays and two Wednesdays remain, each priced at the ordinary $20
        settings = dict(scheduled_suite=ORDINARY, scheduled_runtime_seconds=0,
                        schedule_slots=((4, 13, 30), (2, 4, 5)))
        at = "2026-11-14T10:00:00Z"
        self.refused(configured(at, monthly_cap_microusd=129_999_999, **settings), "scheduled budget")
        self.assertEqual(begin(configured(at, monthly_cap_microusd=130_000_000, **settings))["reserve_microusd"],
                         50_000_000)

    def test_one_per_utc_day_protects_even_a_slot_outside_the_manual_window(self):
        for at in ("2026-11-02T00:01:00Z", "2026-11-02T23:59:59Z"):
            with self.subTest(at=at):
                self.refused(configured(at, schedule_slots=((0, 18, 0),)), "scheduled time")

    def test_two_slots_on_the_same_day_need_only_one_reservation_at_the_daily_limit(self):
        # at 21:40 even the full 30-minute schedule delay leaves exactly ten minutes
        # at midnight for upload. Admission needs strictly more.
        for hour, minute in ((20, 0), (21, 40)):
            with self.subTest(hour=hour, minute=minute):
                cloud = configured(schedule_slots=((0, 8, 17), (0, hour, minute)))
                self.assertEqual(begin(cloud)["reserve_microusd"], 50_000_000)

    def test_late_slot_can_use_the_next_utc_day_inside_the_month(self):
        # five Mondays, four Tuesdays. The last Monday's second slot can only use
        # December's budget. Including this manual run, November needs ten reservations.
        for late in ((0, 23, 55), (0, 21, 41)):
            with self.subTest(late=late):
                settings = dict(schedule_slots=(late, (0, 8, 17)),
                                monthly_cap_microusd=500_000_000, total_cap_microusd=564_000_000)
                self.assertEqual(begin(configured(**settings))["reserve_microusd"], 50_000_000)
                for short in (dict(monthly_cap_microusd=499_999_999), dict(total_cap_microusd=563_999_999)):
                    with self.subTest(short=short):
                        self.refused(configured(**(settings | short)), "scheduled budget")

    def test_late_and_regular_slots_share_the_next_days_limit(self):
        cloud = configured(schedule_slots=((0, 8, 17), (0, 23, 55), (1, 14, 0)),
                           monthly_cap_microusd=500_000_000, total_cap_microusd=564_000_000)
        self.assertEqual(begin(cloud)["reserve_microusd"], 50_000_000)

    def test_a_higher_daily_limit_can_fit_both_runs_but_cannot_be_spent_twice(self):
        def today():
            return configured("2026-11-02T01:00:00Z", schedule_slots=((0, 18, 0),), daily_run_limit=2)
        cloud = today()
        self.assertEqual(begin(cloud)["reserve_microusd"], 50_000_000)
        key = "rate#day#2026-11-02"
        self.assertEqual(cloud.ddb.items[key]["runs"]["N"], "1")
        cloud = today()
        def spend():
            cloud.ddb.items[key] = {"pk": {"S": key}, "runs": {"N": "1"}}
        cloud.ddb.before_write = spend
        with self.assertRaises(ReconciliationRequired):
            begin(cloud)
        self.assertNotIn("active", cloud.ddb.items)

    def test_monday_allows_one_schedule_and_one_manual_run_after_retirement(self):
        cloud = configured("2026-11-02T08:17:00Z", daily_run_limit=2)
        cloud.who = identity(event_name="schedule")
        begin(cloud)
        scheduled = cloud.service.store(cloud.who)
        cloud.now = datetime.fromisoformat("2026-11-02T19:00:00Z")
        cloud.who = identity(run_id="101")
        with self.assertRaises(ReconciliationRequired):
            begin(cloud)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "50000000")
        close_run(scheduled)
        first = begin(cloud)
        self.assertEqual(begin(cloud), first)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "100000000")
        self.assertEqual(cloud.ddb.items["rate#day#2026-11-02"]["runs"]["N"], "2")
        self.assertIn("schedule#2026-11-02T08:17Z", cloud.ddb.items)
        self.assertIn("schedule#manual/2026-11-02", cloud.ddb.items)

    def test_manual_start_leaves_the_later_schedule_both_time_and_a_start(self):
        settings = dict(schedule_slots=((0, 18, 0),), daily_run_limit=2)
        self.refused(configured("2026-11-02T08:00:00Z", **settings), "scheduled time")
        cloud = configured("2026-11-02T01:00:00Z", **settings)
        begin(cloud)
        close_run(cloud.service.store(cloud.who))
        cloud.now = datetime.fromisoformat("2026-11-02T18:00:00Z")
        cloud.who = identity(run_id="101", event_name="schedule")
        begin(cloud)
        self.assertEqual(cloud.ddb.items["rate#day#2026-11-02"]["runs"]["N"], "2")

    def test_manual_start_survives_retirement_and_suite_changes_until_midnight_utc(self):
        cloud = configured("2026-11-03T12:00:00Z", daily_run_limit=2)
        begin(cloud)
        close_run(cloud.service.store(cloud.who))
        cloud.who = identity(run_id="101")
        cloud.now = datetime.fromisoformat("2026-11-03T23:59:59Z")
        cloud.ddb.writes.clear()
        cloud.api["s3"].reset_mock()
        self.refused(cloud, "manual.*UTC day", ORDINARY)
        cloud.now += timedelta(seconds=1)
        begin(cloud, ORDINARY)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "70000000")

    def test_racing_manual_start_cannot_spend_the_spare_start_even_if_the_owner_retires(self):
        cloud = configured("2026-11-03T12:00:00Z", daily_run_limit=2, schedule_slots=())
        def win_and_retire():
            cloud.ddb.before_write = None
            cloud.who = identity(run_id="101")
            begin(cloud)
            close_run(cloud.service.store(cloud.who))
            cloud.who = identity()
        cloud.ddb.before_write = win_and_retire
        with self.assertRaises(ReconciliationRequired):
            begin(cloud)
        self.assertIsNone(cloud.service.store(cloud.who).read())
        self.assertNotIn("active", cloud.ddb.items)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "50000000")
        self.assertEqual(cloud.ddb.items["rate#day#2026-11-03"]["runs"]["N"], "1")

    def test_accounting_and_protection_use_the_day_of_the_final_request(self):
        for before_midnight in (1, 2, 3):
            with self.subTest(before_midnight=before_midnight):
                cloud = configured("2026-10-31T23:59:59Z")
                times = iter([cloud.now] * before_midnight)
                cloud.service.now = lambda: next(times, cloud.now + timedelta(seconds=1))
                begin(cloud)
                request = cloud.service.store(cloud.who).read().state["request"]
                self.assertIn("budget#month#" + request["created_at"][:7], cloud.ddb.items)
                self.assertIn("rate#day#" + request["created_at"][:10], cloud.ddb.items)
                self.assertIn("schedule#manual/" + request["created_at"][:10], cloud.ddb.items)

    def test_run_must_still_have_upload_time_at_request_creation(self):
        cloud = configured()
        created = (cloud.now - timedelta(seconds=6599)).isoformat()
        cloud.reader.read.side_effect = lambda who: WorkflowRun.verify(
            run_json(who, created_at=created), who, cloud.now)
        times = iter([cloud.now, cloud.now])
        cloud.service.now = lambda: next(times, cloud.now + timedelta(seconds=1))
        self.refused(cloud, "insufficient time")

    def test_capacity_runtime_and_drain_cannot_span_a_slot_in_the_next_month(self):
        # Monday 1 February at 08:17 UTC, with a two-hour search, eight hours and 15 minutes of drain
        for at in ("2027-01-31T22:02:00Z", "2027-01-31T22:10:00Z", "2027-01-31T23:00:00Z"):
            with self.subTest(at=at):
                self.refused(configured(at), "scheduled time")
        clear = configured("2027-01-31T22:01:59Z", monthly_cap_microusd=50_000_000)
        self.assertEqual(begin(clear)["outer_deadline"], "2027-02-01T08:01:59+00:00")
        # the ordinary suite has a 12-hour search and three hours of execution
        self.refused(configured("2027-01-31T18:00:00Z"), "scheduled time", ORDINARY)
        short = configured("2027-01-31T18:00:00Z", capacity_seconds=3600)
        self.assertEqual(begin(short, ORDINARY)["outer_deadline"], "2027-01-31T22:00:00+00:00")

    def test_a_delayed_slot_can_still_be_admitted_after_midnight(self):
        self.refused(configured("2026-11-01T00:20:00Z", schedule_slots=((5, 23, 55),)), "scheduled time")

    def test_scheduled_runs_can_use_the_last_allowance(self):
        cloud = configured("2026-11-02T08:17:00Z", monthly_cap_microusd=50_000_000,
                           total_cap_microusd=114_000_000)
        cloud.who = identity(event_name="schedule")
        self.assertEqual(begin(cloud)["reserve_microusd"], 50_000_000)
        self.assertIn("schedule#2026-11-02T08:17Z", cloud.ddb.items)

    def test_a_past_slot_is_charged_only_once(self):
        cloud = configured("2026-11-02T08:17:00Z")
        cloud.who = identity(event_name="schedule")
        begin(cloud)
        close_run(cloud.service.store(cloud.who))
        cloud.now = datetime.fromisoformat("2026-11-03T09:00:00Z")
        cloud.who = identity(run_id="101")
        begin(cloud)
        self.assertEqual(cloud.ddb.items[MONTH]["reserved"]["N"], "100000000")

    def test_no_schedule_or_replay_cannot_create_a_new_hold(self):
        cloud = configured(schedule_slots=(), monthly_cap_microusd=50_000_000)
        first = begin(cloud)
        cloud.policy = replace(cloud.policy, version="changed", schedule_slots=((6, 12, 30),))
        self.assertEqual(begin(cloud), first)
        self.assertEqual(len(cloud.ddb.writes), 1)

    def test_malformed_accounting_does_not_look_like_a_budget_refusal(self):
        for key, malformed in ((TOTAL, None), (MONTH, {"S": "0"}), (TOTAL, {"N": "-1"}),
                               (MONTH, {"N": "0.5"})):
            with self.subTest(key=key, malformed=malformed):
                cloud = configured()
                if malformed is None:
                    del cloud.ddb.items[key]
                else:
                    cloud.ddb.items[key] = {"pk": {"S": key}, "reserved": malformed}
                with self.assertRaises(ReconciliationRequired):
                    begin(cloud)
                self.assertEqual(cloud.ddb.writes, [])


class SubmissionRefusalTests(unittest.TestCase):
    def request(self, cloud, suite):
        event = dict(action="begin", token=TOKEN, manifest=manifest(suite))
        log = io.StringIO()
        with patch.dict(os.environ, environment(cloud), clear=True), \
                patch.object(handler, "build_admission", return_value=cloud.service), redirect_stdout(log):
            envelope = handler.lambda_handler(event, None)
        self.assertNotIn(TOKEN, log.getvalue() + json.dumps(envelope))
        return envelope

    def test_only_known_protection_refusals_give_actionable_guidance_before_any_write(self):
        used = configured("2026-11-03T12:00:00Z", daily_run_limit=2)
        begin(used)
        close_run(used.service.store(used.who))
        used.who = identity(run_id="101")
        used.ddb.writes.clear()
        for cloud, suite, code, hint in (
                (used, WEEKLY, "manual_day_used", "next UTC day"),
                (configured("2026-11-02T09:00:00Z"), WEEKLY, "scheduled_time_protected", "another UTC"),
                (configured(total_cap_microusd=363_999_999), WEEKLY, "scheduled_budget_protected", "monthly"),
                (configured(monthly_cap_microusd=40_000_000), ORDINARY, "scheduled_budget_protected", "monthly")):
            with self.subTest(suite=suite, code=code), tempfile.TemporaryDirectory() as temp:
                result = self.request(cloud, suite)
                self.assertEqual(result, {"ok": False, "error": code})
                self.assertEqual(cloud.ddb.writes, [])
                api = Mock()
                api.invoke.return_value = dict(StatusCode=200, Payload=io.BytesIO(json.dumps(result).encode()))
                receipt = Path(temp) / "receipt.json"
                with self.assertRaisesRegex(ValueError, hint) as refused:
                    client.submit(api, "function", manifest(suite), {}, receipt, audience="test", bucket="test",
                                  region="us-east-1", token_reader=lambda _: TOKEN, expected_run="100-1",
                                  sleep=self.fail)
                self.assertNotIn(TOKEN, str(refused.exception))
                self.assertEqual(api.invoke.call_count, 1)
                self.assertFalse(receipt.exists())

    def test_uncertain_outcomes_keep_the_reconciliation_response(self):
        cloud = configured()
        cloud.ddb.before_write = Mock(side_effect=RuntimeError(TOKEN))
        self.assertEqual(self.request(cloud, WEEKLY), {"ok": False, "error": "admission_unavailable"})
        self.assertEqual(len(cloud.ddb.writes), 1)

    def test_a_claim_missing_its_own_run_is_not_a_daily_refusal(self):
        cloud = configured(daily_run_limit=2)
        begin(cloud)
        del cloud.ddb.items["run#repo-123-run-100"]
        self.assertEqual(self.request(cloud, WEEKLY), {"ok": False, "error": "admission_unavailable"})
        self.assertEqual(len(cloud.ddb.writes), 1)

    def test_seal_or_untrusted_envelopes_cannot_claim_a_pre_write_refusal(self):
        refusal = dict(ok=False, error="scheduled_time_protected")
        for action, envelope in (("seal", refusal), ("begin", refusal | {"other": TOKEN}),
                                 ("begin", dict(ok=0, error="scheduled_time_protected")),
                                 ("begin", dict(ok=False, error=TOKEN))):
            with self.subTest(action=action, envelope=envelope):
                api = Mock()
                api.invoke.return_value = dict(StatusCode=200, Payload=io.BytesIO(json.dumps(envelope).encode()))
                with self.assertRaisesRegex(ValueError, "reconciliation") as caught:
                    client.invoke(api, "function", {"action": action})
                self.assertNotIn(TOKEN, str(caught.exception))


if __name__ == "__main__":
    unittest.main()
