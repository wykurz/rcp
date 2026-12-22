"""Server-owned production admission policy; no caller can supply prices or allowances.

Money is integer micro-USD. Reservations accumulate until an explicitly reviewed
accounting operation reconciles them; successful work does not refund a reservation.
"""

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re

from .common import MAX_BINARY, DURABLE_SUITES, durable_plan_for_suite, durable_plan_contract, require, timestamp, utc, validate_durable_pins
from . import durable

MAX_RUN_AGE_SECONDS = 7200
UPLOAD_SECONDS = 600
# a year plus slack: the price is confirmed yearly, and a recurring allowance needs no monthly
# visit. A reservation is bounded by its runtime, not by how recent this evidence is.
MAX_PRICE_AGE_SECONDS = 400 * 86400
SCHEDULE_MAIN_AA = "triggering-main-aa"
# an explicit, bounded list: every file set that may be started by hand is named in the policy
MAX_MANUAL_SUITES = 8
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"[0-9a-f]{64}")
PRODUCER_FIELDS = ("repository", "repository_id", "repository_owner_id", "ref", "workflow_ref",
                   "workflow_sha", "sha", "run_id", "run_attempt", "actor_id", "event_name")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def launch_pins_sha256(pins):
    """Bind an admission envelope to the exact validated worker launch configuration."""
    validate_durable_pins(pins, durable.PLAN)
    return hashlib.sha256(canonical({"schema": "rcp-production-launch-pins-v1", "pins": pins})).hexdigest()


def integer(value, minimum, maximum, message):
    require(type(value) is int and minimum <= value <= maximum, message)
    return value


class ManualDayConflict(ValueError):
    """A different manual request has already claimed this UTC day."""


class ScheduledTimeConflict(ValueError):
    """The manual request would occupy a scheduled time or its daily allowance."""


class ScheduledBudgetConflict(ValueError):
    """The manual reservation would leave too little for scheduled work."""


@dataclass(frozen=True)
class ScheduledAllowance:
    """Capacity to leave unused in a new manual admission transaction."""

    microusd: int = 0
    runs_today: int = 0


@dataclass(frozen=True)
class Policy:
    version: str
    owner_id: str
    enabled: bool = False
    manual_actor_ids: tuple = ()
    manual_suites: tuple = ("bulk-1g-metadata",)
    schedule_slots: tuple = ()  # weekday (Monday=0), hour, minute in UTC
    scheduled_baseline: str = ""
    total_cap_microusd: int = 0
    monthly_cap_microusd: int = 0
    daily_run_limit: int = 0
    hourly_microusd: int = 0
    ancillary_microusd: int = 0
    priced_at: str = "1970-01-01T00:00:00+00:00"
    price_evidence: str = ""
    runtime_seconds: int = durable.RUNTIME_SECONDS
    manual_runtime_seconds: int = 0
    extended_manual_not_after: str = ""
    capacity_seconds: int = durable.CAPACITY_SECONDS
    shutdown_seconds: int = durable.SHUTDOWN_ALLOWANCE_SECONDS
    schedule_delay_seconds: int = 1800
    # the one file set that scheduled runs may request, and, when its plan needs more than the
    # ordinary runtime, the separate approval of that runtime. Neither grants manual authority.
    scheduled_suite: str = "bulk-1g-metadata"
    scheduled_runtime_seconds: int = 0

    def __post_init__(self):
        require(isinstance(self.version, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", self.version),
                "invalid production policy version")
        require(isinstance(self.owner_id, str) and re.fullmatch(r"[1-9][0-9]{0,19}", self.owner_id),
                "invalid immutable owner ID")
        require(type(self.enabled) is bool, "enabled must be a boolean")
        require(type(self.manual_actor_ids) is tuple and len(self.manual_actor_ids) <= 20
                and len(set(self.manual_actor_ids)) == len(self.manual_actor_ids)
                and all(isinstance(v, str) and re.fullmatch(r"[1-9][0-9]{0,19}", v)
                        for v in self.manual_actor_ids), "invalid explicit manual maintainer IDs")
        require(type(self.manual_suites) is tuple and len(self.manual_suites) <= MAX_MANUAL_SUITES
                and all(isinstance(suite, str) and suite in DURABLE_SUITES for suite in self.manual_suites)
                and len(set(self.manual_suites)) == len(self.manual_suites),
                "invalid explicit manual file-set allowlist")
        require(type(self.schedule_slots) is tuple and len(self.schedule_slots) <= 3,
                "at most three explicit weekly schedule slots are supported")
        for slot in self.schedule_slots:
            require(type(slot) is tuple and len(slot) == 3, "invalid schedule slot")
            integer(slot[0], 0, 6, "invalid schedule weekday")
            integer(slot[1], 0, 23, "invalid schedule hour")
            integer(slot[2], 0, 59, "invalid schedule minute")
        require(len(set(self.schedule_slots)) == len(self.schedule_slots), "duplicate schedule slots")
        # this server-only tagged value explicitly opts into a main A/A trend series.
        # a stored SHA retains its old pin; missing/empty policy never follows main.
        require(isinstance(self.scheduled_baseline, str) and (self.scheduled_baseline == ""
                or self.scheduled_baseline == SCHEDULE_MAIN_AA or SHA.fullmatch(self.scheduled_baseline)),
                "invalid scheduled baseline policy")
        require(not self.schedule_slots or self.scheduled_baseline != "",
                "scheduled runs need an approved baseline policy")
        for field in ("total_cap_microusd", "monthly_cap_microusd", "hourly_microusd", "ancillary_microusd"):
            integer(getattr(self, field), 0, 10**12, "invalid server money limit")
        integer(self.daily_run_limit, 0, 10, "invalid daily admission limit")
        integer(self.runtime_seconds, durable.minimum_runtime(), durable.RUNTIME_SECONDS,
                "runtime must fit the recorded workload plan")
        integer(self.capacity_seconds, 60, durable.CAPACITY_SECONDS, "capacity window exceeds 12 hours")
        maximum = max(durable_plan_contract(durable_plan_for_suite(suite))["max_runtime"]
                      for suite in DURABLE_SUITES)
        integer(self.manual_runtime_seconds, 0, maximum, "invalid extended manual runtime")
        require(self.manual_runtime_seconds == 0 or any(
            durable_plan_contract(durable_plan_for_suite(suite))["max_runtime"] > durable.RUNTIME_SECONDS
            for suite in self.manual_suites), "extended manual runtime has no approved file set")
        require(type(self.extended_manual_not_after) is str and len(self.extended_manual_not_after) <= 40,
                "invalid extended manual admission expiry")
        if self.extended_manual_not_after:
            require(timestamp(utc(self.extended_manual_not_after)) == self.extended_manual_not_after,
                    "extended manual admission expiry must be canonical UTC")
        for suite in self.manual_suites:
            self.execution(suite)
        require(isinstance(self.scheduled_suite, str) and self.scheduled_suite in DURABLE_SUITES,
                "invalid scheduled file set")
        integer(self.scheduled_runtime_seconds, 0, maximum, "invalid extended scheduled runtime")
        # an approval that applies to nothing is a mistake in the policy, not a harmless extra
        require(self.scheduled_runtime_seconds == 0 or durable_plan_contract(
            durable_plan_for_suite(self.scheduled_suite))["max_runtime"] > durable.RUNTIME_SECONDS,
            "extended scheduled runtime has no approved file set")
        # checked as soon as either is given: a slot needs a runnable scheduled suite, and an
        # approved runtime must be the suite's own even before any slot exists
        if self.schedule_slots or self.scheduled_runtime_seconds:
            self.execution(self.scheduled_suite, scheduled=True)
        integer(self.shutdown_seconds, durable.SHUTDOWN_ALLOWANCE_SECONDS, 3600,
                "shutdown allowance is below the reviewed margin")
        integer(self.schedule_delay_seconds, 1, 3600, "invalid schedule lateness allowance")
        require(isinstance(self.priced_at, str), "price timestamp must be a string")
        utc(self.priced_at)
        require(isinstance(self.price_evidence, str) and len(self.price_evidence.encode()) <= 2048,
                "invalid price evidence")

    def execution(self, suite, *, scheduled=False):
        """Derive one suite-bound runtime/capacity selection for admission and pricing.

        A manual and a scheduled request are approved separately: neither opt-in to a
        runtime beyond the ordinary one stands in for the other.
        """
        contract = durable_plan_contract(durable_plan_for_suite(suite))
        extended = contract["max_runtime"] > durable.RUNTIME_SECONDS
        if extended and scheduled:
            require(suite == self.scheduled_suite and self.scheduled_runtime_seconds > 0,
                    "extended scheduled run is not explicitly approved")
        elif extended:
            require(suite in self.manual_suites and self.manual_runtime_seconds > 0,
                    "extended manual qualification is not explicitly approved")
        runtime = (self.scheduled_runtime_seconds if scheduled else self.manual_runtime_seconds) if extended \
            else self.runtime_seconds
        require(durable.minimum_runtime(contract["plan"]) <= runtime <= contract["max_runtime"],
                "file set does not fit its explicit qualification budget")
        require(runtime == durable.profile_runtime(contract, runtime),
                "file set needs exactly its recorded runtime profile")
        return runtime, min(self.capacity_seconds, contract["max_provisioning"])

    def check_admission_time(self, now, *, runtime_seconds, scheduled=False):
        """Bound only new extended manual admissions; existing runs keep their original deadlines.

        A scheduled extended run recurs by design: it is bounded by its explicit policy
        fields, the schedule slots and the cost allowances instead of an expiry.
        """
        if runtime_seconds > durable.RUNTIME_SECONDS and not scheduled:
            require(bool(self.extended_manual_not_after) and utc(now) < utc(self.extended_manual_not_after),
                    "extended manual admission window is closed")

    def reservation(self, now, *, suite="bulk-1g-metadata", scheduled=False):
        return self.quote(now, suite=suite, scheduled=scheduled)["reserve_microusd"]

    def scheduled_allowance(self, request):
        """Protect scheduled work from a manual request with its final UTC deadlines.

        A slot can still arrive after midnight. Look back through its admission window
        and ahead through the manual run's earliest possible retirement, even across
        month boundaries. Only future slots this month need money set aside.
        """
        if not self.schedule_slots:
            return ScheduledAllowance()
        start = utc(request["created_at"])
        window = timedelta(seconds=self.schedule_delay_seconds + MAX_RUN_AGE_SECONDS - UPLOAD_SECONDS)
        earliest = start - window
        drain = durable_plan_contract(request["plan"])["delivery_drain_seconds"]
        retirement = utc(request["outer_deadline"]) + timedelta(seconds=drain)
        today = start.replace(hour=0, minute=0, second=0, microsecond=0)
        day = earliest.replace(hour=0, minute=0, second=0, microsecond=0)
        admissions = Counter()
        while day.month == start.month or day <= retirement:
            tomorrow = day + timedelta(days=1)
            slots = sorted(day.replace(hour=h, minute=m) for w, h, m in self.schedule_slots if day.weekday() == w)
            if any(earliest < slot <= retirement for slot in slots):
                raise ScheduledTimeConflict("manual allocation overlaps a scheduled time")
            # each slot takes the earliest available admission date. A late slot can
            # use tomorrow's limit if there is still time for upload after midnight.
            for slot in slots:
                if slot <= start:
                    continue
                for admission in (day, tomorrow):
                    if (admission.month == start.month and admission < slot + window
                            and admissions[admission] < self.daily_run_limit):
                        admissions[admission] += 1
                        break
            if slots and day == today and (self.daily_run_limit == 1 or admissions[today] == self.daily_run_limit):
                raise ScheduledTimeConflict("daily allowance protects a scheduled time")
            day = tomorrow
        count = admissions.total()
        if not count:
            return ScheduledAllowance()
        # the store checks whether this entire amount plus the manual quote fits
        amount = self._priced_execution(start, self.scheduled_suite, scheduled=True)["reserve_microusd"]
        return ScheduledAllowance(count * amount, admissions[today])

    def quote(self, now, *, suite="bulk-1g-metadata", scheduled=False):
        """Bind the reservation to the same normalized execution parameters."""
        quote = self._priced_execution(now, suite, scheduled=scheduled)
        require(quote["reserve_microusd"] <= min(self.total_cap_microusd, self.monthly_cap_microusd),
                "full possible allocation does not fit policy allowances")
        return quote

    def _priced_execution(self, now, suite, *, scheduled):
        require(self.enabled, "production admission is disabled")
        require(0 <= (utc(now) - utc(self.priced_at)).total_seconds() <= MAX_PRICE_AGE_SECONDS,
                "server price evidence is stale")
        require(self.hourly_microusd > 0 and self.ancillary_microusd > 0 and self.price_evidence.strip(),
                "server price and ancillary allowances are not configured")
        require(self.total_cap_microusd > 0 and self.monthly_cap_microusd > 0 and self.daily_run_limit > 0,
                "server cost and run allowances are not configured")
        runtime, capacity = self.execution(suite, scheduled=scheduled)
        seconds = runtime + self.shutdown_seconds
        amount = (self.hourly_microusd * seconds + 3599) // 3600 + self.ancillary_microusd
        fixed = durable_plan_contract(durable_plan_for_suite(suite)).get("reservation_microusd")
        if fixed is not None:
            require(type(fixed) is int and 0 < amount <= fixed,
                    "price exceeds the fixed qualification reservation")
            amount = fixed
        return dict(runtime_seconds=runtime, capacity_seconds=capacity, reserve_microusd=amount)


def producer_identity(identity):
    return {key: getattr(identity, key) for key in PRODUCER_FIELDS}


def producer_fingerprint(identity):
    return hashlib.sha256(canonical(producer_identity(identity))).hexdigest()


@dataclass(frozen=True)
class WorkflowRun:
    created_at: str
    observed_at: str
    producer_fingerprint: str

    @classmethod
    def verify(cls, value, identity, now):
        require(isinstance(value, dict), "invalid GitHub workflow run")
        repository = value.get("repository", {})
        owner = repository.get("owner", {})
        require(str(value.get("id")) == identity.run_id
                and str(value.get("run_attempt")) == identity.run_attempt
                and str(repository.get("id")) == identity.repository_id
                and repository.get("full_name") == identity.repository
                and str(owner.get("id")) == identity.repository_owner_id,
                "GitHub run identity differs from signed claims")
        require(value.get("head_sha") == identity.sha and value.get("head_branch") == "main"
                and value.get("event") == identity.event_name
                and str(value.get("actor", {}).get("id")) == identity.actor_id,
                "GitHub run producer differs from signed claims")
        path = identity.workflow_ref[len(identity.repository) + 1:].split("@", 1)[0]
        require(value.get("path") == path and value.get("status") in ("queued", "in_progress")
                and value.get("conclusion") is None, "GitHub run is not an active approved workflow")
        created = value.get("created_at")
        require(isinstance(created, str) and 0 <= (utc(now) - utc(created)).total_seconds() <= MAX_RUN_AGE_SECONDS,
                "workflow run is stale or created in the future")
        return cls(created_at=timestamp(created), observed_at=timestamp(now),
                   producer_fingerprint=producer_fingerprint(identity))


def manifest(value):
    require(isinstance(value, dict) and set(value) == {"baseline", "candidate", "suite", "binaries"},
            "unexpected benchmark manifest fields")
    require(all(isinstance(value[side], str) and SHA.fullmatch(value[side]) for side in ("baseline", "candidate")),
            "benchmark revisions must be pinned full SHAs")
    require(value["suite"] in DURABLE_SUITES, "production suite is not allowlisted")
    # all file sets here remain A/A. A/B admission needs a separately reviewed
    # contract and must not reinterpret historical A/A proof.
    require(value["baseline"] == value["candidate"], "initial production acceptance requires A/A")
    binaries = value["binaries"]
    # exactly what the suite's plan sends to the worker: its tools too, and never a spare binary
    contract = durable_plan_contract(durable_plan_for_suite(value["suite"]))
    require(isinstance(binaries, dict) and set(binaries) == set(contract["binaries"]), "unexpected binary manifest")
    for item in binaries.values():
        require(isinstance(item, dict) and set(item) == {"sha256", "bytes"}
                and isinstance(item["sha256"], str) and DIGEST.fullmatch(item["sha256"]),
                "invalid binary manifest entry")
        integer(item["bytes"], 1, MAX_BINARY, "binary exceeds size bound")
    require(all(binaries["baseline/" + name] == binaries["candidate/" + name]
                for name in contract["binary_names"]), "A/A executable bytes differ")
    return json.loads(canonical(value))


def manual_slot(day):
    """Share one daily claim across manual suites, distinct from every cron timestamp."""
    return "manual/" + day


def schedule_slot(policy, created, now):
    created, now = utc(created), utc(now)
    candidates = []
    for weekday, hour, minute in policy.schedule_slots:
        day = created.date() - timedelta(days=(created.weekday() - weekday) % 7)
        slot = datetime(day.year, day.month, day.day, hour, minute, tzinfo=timezone.utc)
        if 0 <= (created - slot).total_seconds() <= policy.schedule_delay_seconds:
            candidates.append(slot)
    require(len(candidates) == 1, "no unique approved schedule slot matches this run")
    slot = candidates[0]
    require(0 <= (now - slot).total_seconds() <= policy.schedule_delay_seconds + MAX_RUN_AGE_SECONDS,
            "approved schedule slot expired")
    return slot.strftime("%Y-%m-%dT%H:%MZ")


def authorize(policy, identity, run, value, now):
    """Derive authorization solely from verified claims/run metadata and server policy."""
    require(isinstance(run, WorkflowRun) and run.producer_fingerprint == producer_fingerprint(identity)
            and 0 <= (utc(now) - utc(run.observed_at)).total_seconds() <= 60
            and 0 <= (utc(now) - utc(run.created_at)).total_seconds() <= MAX_RUN_AGE_SECONDS,
            "workflow run observation is stale")
    require(identity.repository_owner_id == policy.owner_id, "policy owner differs from repository owner")
    checked = manifest(value)
    day = utc(now).date().isoformat()
    scheduled = identity.event_name == "schedule"
    if identity.event_name == "workflow_dispatch":
        require(identity.actor_id in (policy.owner_id, *policy.manual_actor_ids), "manual requester is not approved")
        require(checked["suite"] in policy.manual_suites, "manual file set is not explicitly approved")
        slot = manual_slot(day)
    elif scheduled:
        require(checked["suite"] == policy.scheduled_suite, "scheduled file set is not approved")
        slot = schedule_slot(policy, run.created_at, now)
        require(identity.actor_id == policy.owner_id, "scheduled requester is not the approved owner")
        baseline = identity.sha if policy.scheduled_baseline == SCHEDULE_MAIN_AA else policy.scheduled_baseline
        require(checked["baseline"] == baseline and checked["candidate"] == identity.sha,
                "scheduled revisions differ from approved baseline and main")
    else:
        raise ValueError("only approved manual and scheduled requests may enter admission")
    quote = policy.quote(now, suite=checked["suite"], scheduled=scheduled)
    policy.check_admission_time(now, runtime_seconds=quote["runtime_seconds"], scheduled=scheduled)
    if quote["runtime_seconds"] > durable.RUNTIME_SECONDS:
        # a scheduled request reaches here only as the owner and only with the scheduled approval
        require(identity.actor_id == policy.owner_id, "extended qualification requires the immutable owner")
    producer = producer_identity(identity)
    producer["created_at"] = run.created_at
    run_key = "repo-" + identity.repository_id + "-run-" + identity.run_id
    epoch = hashlib.sha256(run_key.encode()).hexdigest()
    intent = dict(producer=producer, manifest=checked, policy_version=policy.version)
    return dict(run_key=run_key, epoch=epoch, fingerprint=hashlib.sha256(canonical(intent)).hexdigest(),
        producer=producer, manifest=checked, schedule_slot=slot, **quote,
        month=day[:7], day=day)
