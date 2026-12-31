"""Data-quality checks on the gold table, and the gate that decides what publishes.

Hand-written rather than Great Expectations, deliberately — see docs/DESIGN.md §9.
~350 lines across this module and `runner.py`, every one of them explicable line by
line — which a framework is not.

**A check is not a test.** A test asks "is this code correct?" and runs in CI against
fixtures. A check asks "is *today's data* correct?" and runs in production against data
nobody has seen. The code can be perfect and the check still fire, because a sensor
froze or an upstream team changed a unit. That difference is why checks record their
results rather than just passing or failing: the history is the signal.

**Severity decides policy, not importance.**

    ERROR  the number would be misleading if published. Refuse, keep the last known
           good, and make someone look.
    WARN   something changed that a human should see, but publishing is still better
           than a gap in the series.

Getting that split right is most of the work. Make everything an ERROR and the gate
fires so often it gets disabled; make everything a WARN and it is decoration.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ERROR = "error"
WARN = "warn"

#: Below this, a day's numbers are not worth publishing: too much of the input was
#: unusable for an average to mean anything. The chaos injector corrupts ~2%, so healthy
#: days land near 98% and this fires only on a genuine problem.
MIN_COMPLETENESS_PCT = 95.0

#: Day-over-day change in reading volume beyond this is suspicious — a station dropping
#: out, a producer misconfigured, a backfill run against the wrong date. A WARN, because
#: stations legitimately go offline and a gap in the series helps nobody.
MAX_VOLUME_CHANGE_PCT = 50.0


@dataclass(frozen=True)
class CheckResult:
    """One check, one verdict, and enough context to act on it."""

    name: str
    passed: bool
    severity: str
    detail: str

    @property
    def blocking(self) -> bool:
        return not self.passed and self.severity == ERROR

    def __str__(self) -> str:
        mark = "PASS" if self.passed else self.severity.upper()
        return f"[{mark:5}] {self.name}: {self.detail}"


def check_no_null_keys(gold: DataFrame) -> CheckResult:
    """``station_id`` and ``dt`` identify a row. Neither may be null.

    Every check in this module has the same shape: measure, compare, and return a
    ``CheckResult`` whose ``detail`` says what was actually observed.

    ``detail`` matters as much as ``passed``. "check failed" sends someone to read the
    code; "3 rows have a null station_id" sends them to the data.
    """
    nulls = gold.filter(F.col("station_id").isNull() | F.col("dt").isNull()).count()
    return CheckResult(
        name="no_null_keys",
        passed=nulls == 0,
        severity=ERROR,
        detail=f"{nulls} row(s) with a null station_id or dt",
    )


def check_unique_key(gold: DataFrame) -> CheckResult:
    """One row per (station_id, dt). Severity ERROR.

    Gold is keyed on that pair, and `metrics_daily` in Mongo has a unique index on it.
    A duplicate here means the upsert would silently overwrite rather than insert, so
    one of the two rows would vanish without anything reporting it.

    Measured as total rows minus distinct ``(station_id, dt)`` pairs, which is two
    separate actions over ``gold``. INCIDENTS §3 is the argument against exactly that
    habit — but it applies to a *live* source, where two actions read two different
    snapshots. ``gold`` here is a committed Delta version and will not move underneath
    the check, so the two counts describe the same table.
    """
    uniqs = gold.select(F.col("station_id"), F.col("dt")).distinct().count()
    total = gold.count()
    return CheckResult(
        name="unique_key",
        passed=total - uniqs == 0,
        severity=ERROR,
        detail=f"{total - uniqs} row(s) are duplicates of other row(s)",
    )


def check_temperature_ordering(gold: DataFrame) -> CheckResult:
    """``min_temp_c <= avg_temp_c <= max_temp_c`` on every row. Severity ERROR.

    A business invariant that cannot fail unless something upstream is genuinely broken
    — a mis-aliased aggregate, a bad join, a column swapped during a refactor. Cheap to
    check and it would have caught two of the bugs already in INCIDENTS.

    Mind the nulls. A station whose readings were all invalid has null aggregates, and
    null comparisons are null, not false. Such a row is not a violation; excluding it
    deliberately is different from excluding it by accident.
    """
    temp_misorder = gold.filter(
        (F.col("avg_temp_c") < F.col("min_temp_c")) | (F.col("max_temp_c") < F.col("avg_temp_c"))
    ).count()
    return CheckResult(
        name="temperature_ordering",
        passed=temp_misorder == 0,
        severity=ERROR,
        detail=f"{temp_misorder} row(s) temperature misorder",
    )


def check_completeness(gold: DataFrame, minimum_pct: float = MIN_COMPLETENESS_PCT) -> CheckResult:
    """No station below ``minimum_pct`` usable readings. Severity ERROR.

    This is the check that makes gold's exclusions honest. The aggregates already drop
    invalid readings; without this, a station could report 10% usable data and its daily
    average would publish looking exactly as authoritative as a healthy one.

    ``detail`` should name the worst offender. "2 stations below 95%" prompts a second
    question; "IL-EIL-01 at 31.2% (2 stations below 95%)" does not.
    """
    low_cmp_pct = gold.filter(F.col("completeness_pct") < minimum_pct)
    worst = (
        low_cmp_pct.orderBy(F.col("completeness_pct").asc())
        .select("station_id", "completeness_pct")
        .first()
    )
    low_cmp_pct_cnt = low_cmp_pct.count()

    if worst is None:
        detail = f"all stations at or above {minimum_pct}%"
    else:
        worst_station, worst_pct = worst
        detail = (
            f"{worst_station} at {worst_pct}% ({low_cmp_pct_cnt} station(s) below {minimum_pct}%)"
        )

    return CheckResult(
        name="completeness",
        passed=low_cmp_pct_cnt == 0,
        severity=ERROR,
        detail=detail,
    )


def check_station_metadata_present(silver: DataFrame) -> CheckResult:
    """Every silver row carries the station it belongs to. Severity ERROR.

    A **silver-tier** check, unlike the rest of this module -- it runs on the modelling
    layer, not on gold, because gold aggregates the metadata away and by then the
    evidence is gone.

    This exists because the as-of join against the station dimension is a *left* join.
    When an observation predates every version of its station, the row survives with the
    right count and null metadata: row counts reconcile, the gold gate passes all five
    checks, and the data is hollow. That is not hypothetical -- see INCIDENTS.md 12,
    where 33 of 922 rows arrived this way and nothing reported it.

    Null metadata means one of two things, and both are worth stopping for: the
    dimension is missing a version that should exist, or a station is in the lake that
    nobody has registered.
    """
    orphans = silver.filter(F.col("station_name").isNull())
    count = orphans.count()
    if count == 0:
        return CheckResult(
            name="station_metadata_present",
            passed=True,
            severity=ERROR,
            detail="every row resolved to a station version",
        )

    worst = orphans.groupBy("station_id").count().orderBy(F.col("count").desc()).first()
    return CheckResult(
        name="station_metadata_present",
        passed=False,
        severity=ERROR,
        detail=(
            f"{count} row(s) joined to no station version; worst is "
            f"{worst['station_id']} with {worst['count']}. Either the dimension is "
            f"missing a version, or the observation predates the dimension entirely "
            f"-- run `make dimension`."
        ),
    )


def check_volume_change(
    gold: DataFrame,
    previous: DataFrame | None,
    max_change_pct: float = MAX_VOLUME_CHANGE_PCT,
) -> CheckResult:
    """Total readings within ``max_change_pct`` of the previous day. Severity **WARN**.

    Catches what range checks cannot: a station that stopped reporting, a producer
    pointed at the wrong topic, a backfill run against a date with no data. Every
    individual row can be perfectly valid while half of them are missing.

    WARN rather than ERROR, and the reasoning is the interesting part. A volume swing is
    often legitimate — a station goes offline for maintenance, a day is reprocessed. A
    gap in the published series helps nobody, so this informs rather than blocks. The
    opposite call is defensible; what is not defensible is making the call by accident.

    ``previous`` is None for the first day ever processed. Nothing to compare against is
    not a failure — pass, and say why.
    """
    if previous is None:
        return CheckResult(
            name="volume_change",
            passed=True,
            severity=WARN,
            detail="No previous data",
        )
    curr_cnt = gold.agg(F.sum("reading_count")).first()[0] or 0
    prev_cnt = previous.agg(F.sum("reading_count")).first()[0] or 0

    if prev_cnt == 0:
        return CheckResult(
            name="volume_change",
            passed=True,
            severity=WARN,
            detail="previous day had no readings; nothing to compare",
        )

    vol_changed = 100 * (curr_cnt - prev_cnt) / prev_cnt
    return CheckResult(
        name="volume_change",
        passed=abs(vol_changed) <= max_change_pct,
        severity=WARN,
        detail=f"{curr_cnt} readings vs {prev_cnt} yesterday ({vol_changed:+.1f}%)",
    )
