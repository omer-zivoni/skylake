"""Compaction and retention: the chores that keep a lakehouse usable.

Two operations, and the distinction between them matters.

**OPTIMIZE** rewrites many small files into few large ones, as a single Delta commit.
Nothing logically changes — same rows, same table version semantics — but reads get
faster, because every file costs an open, a footer read and a scheduling decision. This
project's gold table on 2026-12-25 reached **124 Parquet files holding 16 rows**: one commit per
micro-batch, one rewrite per backfill, and nothing ever tidying up.

**VACUUM** deletes the files OPTIMIZE (and every `replaceWhere`) left behind. Delta's
`remove` action only marks a file as no longer current; the bytes stay, which is what
makes time travel work and what makes a lake grow without bound if nobody ever cleans.

They are opposites in risk. OPTIMIZE is safe and reversible — the old files are still
there. VACUUM is **irreversible**: it destroys the ability to time-travel past the
retention window, and a reader that started before the vacuum can fail mid-query. Delta
refuses intervals below 7 days unless you override a safety flag, and this module does
not override it.
"""

from __future__ import annotations

import glob
import os

from pyspark.sql import SparkSession

from skylake.common import catalog
from skylake.common.catalog import TABLES


def files_on_disk(table_path: str) -> int:
    """Every Parquet file present, current or tombstoned.

    **This is not the number OPTIMIZE reduces.** Compaction writes new files and marks
    the old ones removed in the log; the bytes stay until VACUUM. So this count goes
    *up* after an OPTIMIZE, which is surprising the first time and is why both numbers
    are reported.
    """
    return len(glob.glob(os.path.join(table_path, "**", "*.parquet"), recursive=True))


def files_in_snapshot(spark: SparkSession, table_path: str) -> int:
    """Files a reader actually opens -- the current version, per the transaction log.

    This is what compaction is for. Every file costs an open, a footer read and a
    scheduling decision, and this is the number that turns into query time.
    """
    return len(spark.read.format("delta").load(table_path).inputFiles())


def size_mb(table_path: str) -> float:
    total = sum(
        os.path.getsize(f)
        for f in glob.glob(os.path.join(table_path, "**", "*"), recursive=True)
        if os.path.isfile(f)
    )
    return total / 1_048_576


def optimize(spark: SparkSession, name: str) -> dict:
    """Compact one table. Returns before/after counts so the effect is measurable.

    Deliberately reports rather than just doing it. "Compaction ran" is not information;
    "124 files became 2" is.
    """
    from delta.tables import DeltaTable

    table_path = catalog.path(name)
    if not os.path.isdir(table_path):
        return {"table": name, "skipped": "does not exist yet"}

    before_active = files_in_snapshot(spark, table_path)
    before_disk, before_mb = files_on_disk(table_path), size_mb(table_path)

    DeltaTable.forPath(spark, table_path).optimize().executeCompaction()

    return {
        "table": name,
        "active_before": before_active,
        "active_after": files_in_snapshot(spark, table_path),
        "disk_before": before_disk,
        "disk_after": files_on_disk(table_path),
        "mb_before": round(before_mb, 1),
        "mb_after": round(size_mb(table_path), 1),
    }


def vacuum(spark: SparkSession, name: str, retain_hours: int | None = None) -> dict:
    """Delete superseded files older than the table's retention.

    ``retain_hours`` defaults to the catalog's ``retention_days``. A table declared with
    ``retention_days = None`` -- gold -- is **never vacuumed**: its history is small and
    it is the only layer anyone reports from, so the ability to answer "what did this
    say last month?" is worth more than the disk.
    """
    from delta.tables import DeltaTable

    table = TABLES[name]
    if table.retention_days is None:
        return {"table": name, "skipped": "retention is indefinite"}

    table_path = table.path
    if not os.path.isdir(table_path):
        return {"table": name, "skipped": "does not exist yet"}

    hours = retain_hours if retain_hours is not None else table.retention_days * 24
    before_disk, before_mb = files_on_disk(table_path), size_mb(table_path)
    DeltaTable.forPath(spark, table_path).vacuum(hours)

    return {
        "table": name,
        "retained_hours": hours,
        "disk_before": before_disk,
        "disk_after": files_on_disk(table_path),
        "mb_before": round(before_mb, 1),
        "mb_after": round(size_mb(table_path), 1),
    }


def run(do_vacuum: bool = False) -> None:
    """Entry point for ``skylake maintain [--vacuum]``.

    VACUUM is opt-in because it is the irreversible one. Compaction every night is
    routine; deleting history should be a thing somebody typed.
    """
    from skylake.common import spark as spark_common

    spark = spark_common.build_session("skylake-maintenance")

    print("=== OPTIMIZE ===")
    for name in TABLES:
        report = optimize(spark, name)
        if "skipped" in report:
            print(f"  {name}: skipped ({report['skipped']})")
        else:
            print(
                f"  {name}: a reader opens {report['active_before']} files -> "
                f"{report['active_after']};  on disk {report['disk_before']} -> "
                f"{report['disk_after']} ({report['mb_after']} MB, superseded files "
                f"await VACUUM)"
            )

    if not do_vacuum:
        print(
            "\n(VACUUM not run -- it is irreversible. Pass --vacuum to delete "
            "superseded files past each table's retention.)"
        )
        return

    print("\n=== VACUUM ===")
    for name in TABLES:
        report = vacuum(spark, name)
        if "skipped" in report:
            print(f"  {name}: skipped ({report['skipped']})")
        else:
            print(
                f"  {name}: retain {report['retained_hours']}h, on disk "
                f"{report['disk_before']} files -> {report['disk_after']}"
                f"   ({report['mb_before']} MB -> {report['mb_after']} MB)"
            )
