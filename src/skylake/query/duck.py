"""DuckDB over the lakehouse: the right tool for asking it a question.

Spark is a distributed engine. Using it to count rows on one machine means starting a
JVM, building a session and resolving jars — about fifteen seconds before any work
begins. DuckDB answers the same question in milliseconds, in-process, reading the very
same Parquet files. Nothing is copied, exported or synchronised.

**The point is tool choice, not speed.** Spark earns its cost on the pipeline: streaming,
fault handling, windowing, work that spans machines. It does not earn it on "how many
rows landed yesterday?". Reaching for the distributed engine reflexively is the habit
worth losing, and having both in one project is the cheapest way to show the difference.

    make query              a few useful questions, answered
    make query SQL="..."    your own
    make benchmark          the same question through both engines, timed

**Always `delta_scan`, never a glob.** Reading `dt=*/*.parquet` directly ignores the
transaction log, so it includes files that Delta has logically deleted — every
superseded version left behind by a `replaceWhere` rewrite, until `VACUUM` removes them.
Measured on this project's own gold table after a few backfills:

    glob   160 rows   across 118 parquet files
    delta   24 rows   the three days that are actually current

Ten times wrong, silently, with no error. The glob is faster to type and it is the
reason people distrust lakehouses.
"""

from __future__ import annotations

import os

import duckdb


#: Short names for the SQL prompt -- `gold` rather than `gold.daily_station_metrics`.
#: Derived from the catalog rather than restated, so a table added there appears here
#: without anyone remembering to update two lists.
def _views() -> dict[str, str]:
    from skylake.common.catalog import TABLES as CATALOG

    return {t.layer.value: t.path for t in CATALOG.values()}


EXAMPLES = {
    "rows per layer": """
        SELECT 'bronze' AS layer, count(*) AS rows FROM bronze
        UNION ALL SELECT 'silver', count(*) FROM silver
        UNION ALL SELECT 'gold',   count(*) FROM gold
    """,
    "gold, newest day first": """
        SELECT dt, station_id, round(avg_temp_c, 1) AS avg_c,
               reading_count, completeness_pct
        FROM gold ORDER BY dt DESC, station_id LIMIT 10
    """,
    "quality flags in silver": """
        SELECT coalesce(quality_flag, 'ok') AS flag, count(*) AS rows,
               round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct
        FROM silver GROUP BY 1 ORDER BY rows DESC
    """,
}


def connect(data_dir: str | None = None) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with the three Delta tables registered as views.

    In-memory because there is nothing to persist: the lake is the storage and this is
    only a lens over it. Nothing here can corrupt a table — `delta_scan` is read-only,
    so the worst a bad query can do is return a wrong answer to the person who typed it.
    """
    if data_dir:
        os.environ["SKYLAKE_DATA_DIR"] = data_dir
    con = duckdb.connect()
    con.execute("INSTALL delta; LOAD delta;")
    for name, table_path in _views().items():
        absolute = os.path.abspath(table_path)
        if os.path.isdir(absolute):
            con.execute(f"CREATE VIEW {name} AS SELECT * FROM delta_scan('{absolute}')")
    return con


def run(sql: str | None = None, data_dir: str | None = None) -> None:
    con = connect(data_dir)
    available = [r[0] for r in con.execute("SHOW TABLES").fetchall()]
    if not available:
        print("no tables yet — run `make batch DATE=...` first")
        return

    if sql:
        print(con.sql(sql))
        return

    for title, query in EXAMPLES.items():
        try:
            print(f"\n--- {title} ---")
            print(con.sql(query))
        except duckdb.Error as exc:
            # A layer that has not been built yet is not an error worth stopping for.
            print(f"  (skipped: {str(exc).splitlines()[0]})")


if __name__ == "__main__":
    # Entry point for `make query`.
    #
    # The SQL arrives through the environment rather than as an argument, for two
    # reasons. Make does not export its variables to the shell, so a `${SQL:+...}`
    # expansion inside a recipe silently sees nothing -- the first version of this
    # target accepted a query and quietly ran the examples instead. And embedding
    # user SQL in a `python -c` string breaks the moment the query contains a quote,
    # which is most interesting queries.
    run(os.environ.get("SKYLAKE_SQL") or None)
