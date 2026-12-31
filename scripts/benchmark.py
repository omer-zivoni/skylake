"""The same question, through both engines, timed.

Not a benchmark in the marketing sense — DuckDB is obviously faster at this and the
numbers are not close. The point is to make the *shape* of the cost visible. Spark's
time goes almost entirely on machinery rather than work: starting a JVM, replaying the
Delta log, planning, scheduling tasks, collecting a result. On a two-dozen-row table
that machinery is the whole cost.

It is amortised to nothing by a job that streams for hours, and paid in full by a
question typed into a terminal. Same data, same files, same correctness — the only
difference is which tool was asked.

    make benchmark
"""

from __future__ import annotations

import time

QUESTION = "how many rows are in gold, and what is the average completeness?"


def main() -> None:
    from skylake.common.spark import bronze_path, build_session, gold_path  # noqa: F401
    from skylake.query.duck import connect

    print(f"question: {QUESTION}\n")

    # --- DuckDB ---
    t0 = time.perf_counter()
    con = connect()
    t_connect = time.perf_counter() - t0
    t0 = time.perf_counter()
    duck_answer = con.execute(
        "SELECT count(*), round(avg(completeness_pct), 2) FROM gold"
    ).fetchone()
    t_duck_query = time.perf_counter() - t0

    # --- Spark ---
    t0 = time.perf_counter()
    spark = build_session("benchmark")
    t_session = time.perf_counter() - t0
    t0 = time.perf_counter()
    from pyspark.sql import functions as F

    spark_answer = (
        spark.read.format("delta")
        .load(gold_path())
        .agg(F.count("*"), F.round(F.avg("completeness_pct"), 2))
        .first()
    )
    t_spark_query = time.perf_counter() - t0

    print(f"  duckdb : {duck_answer}")
    print(f"  spark  : {tuple(spark_answer)}")
    # Both elements, not just the row count. The one divergence this project has
    # actually seen was an average differing in the 16th digit (INCIDENTS 10), which a
    # count comparison cannot see. Both sides are rounded to 2dp before they get here.
    assert tuple(duck_answer) == tuple(spark_answer), (
        f"engines disagree: duckdb={tuple(duck_answer)} spark={tuple(spark_answer)}"
    )

    # Round first, then divide. The ratio has to be the one a reader gets from the two
    # totals printed above it -- computing it from the unrounded floats gave 153x under
    # a table that divided to 147x, which is a table arguing against its own conclusion.
    # Three decimals because at two, DuckDB's total rounds to 0.09s and the rounding
    # error alone moves the answer by several percent.
    duck_total = round(t_connect + t_duck_query, 3)
    spark_total = round(t_session + t_spark_query, 3)

    print(f"\n  {'':<10}{'startup':>11}{'query':>11}{'total':>11}")
    print(f"  {'duckdb':<10}{t_connect:>10.3f}s{t_duck_query:>10.3f}s{duck_total:>10.3f}s")
    print(f"  {'spark':<10}{t_session:>10.3f}s{t_spark_query:>10.3f}s{spark_total:>10.3f}s")
    print(
        f"\n  {spark_total / duck_total:.0f}x, on {duck_answer[0]} rows. Almost none of "
        f"Spark's time is the work itself:\n  building a session, replaying the Delta log, "
        f"planning, scheduling and collecting\n  a single row dominate completely. That "
        f"overhead is amortised to nothing by a job\n  that runs for hours, and paid in "
        f"full by a question typed into a terminal."
    )


if __name__ == "__main__":
    main()
