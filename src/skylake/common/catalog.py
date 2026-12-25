"""The lakehouse, declared.

Until now each layer's location lived in a function — `bronze_path()`, `silver_path()`,
`gold_path()` — and the relationships between layers lived only in whichever job
happened to read which. The shape of the architecture was real but implicit: you could
only discover that gold reads silver by opening `jobs.py`.

This file makes it explicit. One declaration per table, naming its layer, its location,
its partitioning, its retention, and **what it is allowed to read**. That last field is
the one with teeth: `tests/unit/test_catalog.py` fails if a table reads across more than
one layer boundary, so "gold must not read bronze" stops being a convention somebody
remembers and becomes a test.

**Why Python and not YAML.** The design sketched a `catalog.yaml`. A module is better
here: it is typed, importable, refactorable, and needs no parsing step or schema of its
own. YAML earns its place when non-engineers edit the file or when it is read by
something that is not this codebase — neither is true. Config-as-code is only an
improvement when the config outgrows the code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from enum import Enum


class Layer(str, Enum):
    """Ordered. The ordinal is what the boundary rule is expressed in terms of."""

    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"

    @property
    def depth(self) -> int:
        return list(Layer).index(self)


class Kind(str, Enum):
    """Facts and dimensions obey different rules, so the catalog has to know which.

    Added when `silver.station_dim` failed two checks that had been written assuming
    every table was a fact: "only bronze has no upstream" and "everything is partitioned
    by date". Both are true of facts and neither is true of a dimension -- it is sourced
    from a reference registry rather than from the layer above, and eight rows do not
    want partitioning.

    The rules were too crude, not the dimension. A layer contract that cannot express
    "this is a dimension" will be worked around rather than obeyed.
    """

    FACT = "fact"
    DIMENSION = "dimension"


@dataclass(frozen=True)
class Table:
    name: str
    layer: Layer
    kind: Kind
    relative_path: str
    #: Partition columns, in order. Empty for an unpartitioned table.
    partition_by: tuple[str, ...]
    #: Which catalog tables this one reads. Empty means it comes from outside the lake
    #: (Kafka, in bronze's case), which is the only legitimate way to have no upstream.
    reads_from: tuple[str, ...]
    #: Days to retain before VACUUM may remove superseded files. None means forever.
    retention_days: int | None
    description: str

    @property
    def path(self) -> str:
        return os.path.join(data_dir(), self.relative_path)


def data_dir() -> str:
    return os.environ.get("SKYLAKE_DATA_DIR", "./data")


#: Every table in the lake. Adding one here is what makes it exist as far as the rest of
#: the project is concerned.
TABLES: dict[str, Table] = {
    "bronze.observations": Table(
        name="bronze.observations",
        kind=Kind.FACT,
        layer=Layer.BRONZE,
        relative_path="bronze/observations",
        partition_by=("dt",),
        reads_from=(),  # from Kafka, outside the lake
        retention_days=90,
        description=(
            "Everything that could be represented, exactly as it arrived. Append-only, "
            "never edited, no judgement: 999 C is stored, duplicates are stored twice."
        ),
    ),
    "silver.observations": Table(
        name="silver.observations",
        kind=Kind.FACT,
        layer=Layer.SILVER,
        relative_path="silver/observations",
        partition_by=("dt",),
        reads_from=("bronze.observations",),
        retention_days=730,
        description=(
            "One row per real observation: de-duplicated, conformed, station metadata "
            "joined, bad readings flagged rather than removed."
        ),
    ),
    "silver.station_dim": Table(
        name="silver.station_dim",
        kind=Kind.DIMENSION,
        layer=Layer.SILVER,
        relative_path="silver/station_dim",
        partition_by=(),  # eight rows; partitioning would be pure overhead
        reads_from=(),  # from the station registry, outside the lake
        retention_days=None,  # the history IS the table
        description=(
            "Slowly-changing dimension, type 2. One row per (station, period of "
            "validity): when a station's metadata changes the old row is closed and a "
            "new one opened, so a historical rebuild sees the values that were true "
            "at the time."
        ),
    ),
    "gold.daily_station_metrics": Table(
        name="gold.daily_station_metrics",
        kind=Kind.FACT,
        layer=Layer.GOLD,
        relative_path="gold/daily_station_metrics",
        partition_by=("dt",),
        reads_from=("silver.observations",),
        retention_days=None,  # business numbers are kept
        description=(
            "One row per station per day. Invalid readings excluded from the "
            "aggregates and counted in completeness_pct."
        ),
    ),
}


def table(name: str) -> Table:
    try:
        return TABLES[name]
    except KeyError:
        raise KeyError(f"{name!r} is not in the catalog. Known: {sorted(TABLES)}") from None


def path(name: str) -> str:
    """Where a table lives. The only sanctioned way to find out.

    Jobs reference `catalog.path("gold.daily_station_metrics")` rather than building a
    string, so moving a table is one edit here rather than a search across the codebase
    that misses the one in a shell script.
    """
    return table(name).path


def tables_in(layer: Layer) -> list[Table]:
    return [t for t in TABLES.values() if t.layer is layer]


# --- named accessors ---------------------------------------------------------------
# Thin wrappers so call sites read `bronze_path()` rather than a string key, and so a
# typo is an ImportError at startup instead of a KeyError somewhere in a job.


def bronze_path() -> str:
    return path("bronze.observations")


def silver_path() -> str:
    return path("silver.observations")


def gold_path() -> str:
    return path("gold.daily_station_metrics")


def checkpoint_path(name: str) -> str:
    """Where Spark records which Kafka offsets it has committed.

    Not a table, so not in TABLES -- but it lives under the same root, and nothing else
    should be inventing paths under there either.
    """
    return os.path.join(data_dir(), "_checkpoints", name)
