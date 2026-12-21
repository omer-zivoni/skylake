"""Running the checks, recording the verdict, and deciding whether gold may publish.

The gate is the point of Step 6. Checks that merely report are a dashboard nobody opens;
a gate changes what the pipeline *does*.

**Fail closed, and keep the last known good.** When a blocking check fails the day is
not written — which, because the writer uses ``replaceWhere``, leaves the previous
version of that partition exactly where it was. Downstream keeps serving yesterday's
answer for that day rather than today's wrong one, and nothing is deleted while a human
decides.

That is the opposite of the usual instinct, which is to publish and alert. Publishing
bad data and alerting means the bad number is already in someone's report by the time
the alert is read.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame

from skylake.common.mongo import DATABASE, mongo_client
from skylake.quality.checks import (
    CheckResult,
    check_completeness,
    check_no_null_keys,
    check_temperature_ordering,
    check_unique_key,
    check_volume_change,
)

#: Every check run against gold, in reporting order.
DQ_RUNS = "dq_runs"


def run_checks(gold: DataFrame, previous: DataFrame | None = None) -> list[CheckResult]:
    """Run the full suite. Always runs every check — never short-circuits.

    A failing check does not stop the others. "Completeness failed" is one data point;
    "completeness failed AND volume halved AND one station is duplicated" is a
    diagnosis. Stopping at the first failure throws away the shape of the problem.
    """
    return [
        check_no_null_keys(gold),
        check_unique_key(gold),
        check_temperature_ordering(gold),
        check_completeness(gold),
        check_volume_change(gold, previous),
    ]


def blocking_failures(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.blocking]


def record(day: date, results: list[CheckResult], published: bool) -> None:
    """Persist the verdict to Mongo, pass or fail.

    Recording failures is the whole value. One failed check is an incident; the same
    check failing every Tuesday is a pattern, and you only see patterns in a history.

    Keyed on the day and upserted, so a re-run replaces its own previous verdict rather
    than appending a second one — the same idempotency the backfill has.
    """
    document = {
        "dt": day.isoformat(),
        "published": published,
        "passed": all(r.passed for r in results),
        "checks": [
            {
                "name": r.name,
                "passed": r.passed,
                "severity": r.severity,
                "detail": r.detail,
            }
            for r in results
        ],
    }
    try:
        with mongo_client() as client:
            client[DATABASE][DQ_RUNS].update_one(
                {"dt": day.isoformat()}, {"$set": document}, upsert=True
            )
    except Exception as exc:  # noqa: BLE001 - a recording failure must not mask the verdict
        print(f"WARNING: could not record the quality run ({type(exc).__name__})")


def gate(gold: DataFrame, previous: DataFrame | None, day: date) -> bool:
    """Run the suite, print it, record it, and return whether gold may publish."""
    results = run_checks(gold, previous)
    print(f"--- quality gate: {day.isoformat()} ---")
    for result in results:
        print(f"  {result}")

    blocked = blocking_failures(results)
    record(day, results, published=not blocked)

    if blocked:
        names = ", ".join(r.name for r in blocked)
        print(
            f"  BLOCKED: {names}. Gold for {day.isoformat()} was NOT written; the "
            f"previous version of that partition is untouched and still being served."
        )
        return False

    print("  gate passed; publishing")
    return True
