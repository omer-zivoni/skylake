"""The layer contract, enforced.

A medallion architecture is a set of rules about what may read what. Written in a
document, those rules last until the first deadline. Written as a test, they last.

Three things are checked here, and none of them needs Spark, Docker or data — they are
assertions about the *shape* of the project, so they run in milliseconds and in CI.
"""

from __future__ import annotations

import pathlib
import re

import pytest

from skylake.common import catalog
from skylake.common.catalog import TABLES, Kind, Layer

FACTS = sorted(n for n, t in TABLES.items() if t.kind is Kind.FACT)
DIMENSIONS = sorted(n for n, t in TABLES.items() if t.kind is Kind.DIMENSION)

SRC = pathlib.Path(__file__).resolve().parents[2] / "src" / "skylake"


# --- the declared DAG -------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(TABLES))
def test_every_upstream_exists(name):
    """A typo in `reads_from` would otherwise be invisible."""
    for upstream in TABLES[name].reads_from:
        assert upstream in TABLES, f"{name} reads unknown table {upstream!r}"


@pytest.mark.parametrize("name", sorted(TABLES))
def test_no_table_skips_a_layer(name):
    """THE RULE THAT MAKES IT AN ARCHITECTURE.

    Gold reads silver. Silver reads bronze. Nothing reads two layers up.

    A gold job reading bronze directly is the single most common way a medallion
    architecture rots: it works, it is faster to write, and it quietly duplicates
    silver's de-duplication and conforming logic in a second place. Six months later
    the two disagree and nobody knows which is right.

    Writing the rule down does not prevent it. Failing the build does.
    """
    downstream = TABLES[name]
    for upstream_name in downstream.reads_from:
        gap = downstream.layer.depth - TABLES[upstream_name].layer.depth
        assert gap == 1, (
            f"{name} ({downstream.layer.value}) reads {upstream_name} "
            f"({TABLES[upstream_name].layer.value}) -- that is {gap} layers, not 1"
        )


@pytest.mark.parametrize("name", FACTS)
def test_only_bronze_facts_have_no_upstream(name):
    """Every fact is fed by the layer above it, except the entry point.

    A silver or gold *fact* with no declared upstream is either reading from outside the
    lake -- which should go through bronze -- or has an undeclared dependency, which
    makes the catalog a lie.

    Dimensions are exempt: they come from a reference registry, not from the layer
    above, and routing eight rows through bronze to satisfy a rule would be ceremony.
    """
    table = TABLES[name]
    if table.layer is Layer.BRONZE:
        assert table.reads_from == (), f"{name} is bronze but reads {table.reads_from}"
    else:
        assert table.reads_from, f"{name} is a {table.layer.value} fact but reads nothing"


def test_the_dag_is_acyclic():
    """Cheap to check, impossible to debug if it ever happens."""
    seen: set[str] = set()

    def visit(name: str, stack: tuple[str, ...]) -> None:
        assert name not in stack, f"cycle: {' -> '.join((*stack, name))}"
        if name in seen:
            return
        seen.add(name)
        for upstream in TABLES[name].reads_from:
            visit(upstream, (*stack, name))

    for name in TABLES:
        visit(name, ())


# --- the catalog is the only place that knows where tables live -------------------


#: Matches a layer directory being assembled into a path by hand.
HARDCODED = re.compile(r"""["'][^"']*\b(bronze|silver|gold)/[a-z_]+["']""")

#: The catalog declares the paths, so it is allowed to contain them.
EXEMPT = {"catalog.py"}


def test_no_module_builds_a_table_path_by_hand():
    """The catalog is only a single source of truth if nothing bypasses it.

    Without this, `catalog.path(...)` becomes one of two ways to find a table and the
    other one drifts. The failure mode is not dramatic -- someone moves a table, nine
    call sites are updated and the tenth is in a script nobody ran this month.
    """
    offenders = []
    for module in SRC.rglob("*.py"):
        if module.name in EXEMPT:
            continue
        for number, line in enumerate(module.read_text().splitlines(), start=1):
            if line.lstrip().startswith("#"):
                continue  # prose about paths is fine
            if HARDCODED.search(line):
                offenders.append(f"{module.relative_to(SRC)}:{number}: {line.strip()}")

    assert not offenders, "build these through catalog.path():\n  " + "\n  ".join(offenders)


# --- declarations that must stay true ---------------------------------------------


@pytest.mark.parametrize("name", FACTS)
def test_every_fact_is_partitioned_by_date(name):
    """Every table in this lake is time-series, and every maintenance operation --
    backfill, retention, OPTIMIZE -- is scoped to a day. A table partitioned some other
    way would need all three reconsidered, so it should be a deliberate decision rather
    than an accident."""
    assert TABLES[name].partition_by == ("dt",)


@pytest.mark.parametrize("name", DIMENSIONS)
def test_dimensions_are_not_partitioned(name):
    """A dimension is small by definition. Partitioning eight rows would create more
    directories than data and slow every join that reads it."""
    assert TABLES[name].partition_by == ()


def test_retention_increases_down_the_layers():
    """Bronze is the biggest and the most reproducible-from-source; gold is the
    smallest and the only one anyone reports from. Keeping raw data longer than the
    business numbers derived from it would be the wrong way round."""
    bronze = TABLES["bronze.observations"].retention_days
    silver = TABLES["silver.observations"].retention_days
    gold = TABLES["gold.daily_station_metrics"].retention_days
    assert bronze is not None and silver is not None
    assert silver > bronze
    assert gold is None, "gold is kept indefinitely"


def test_path_rejects_an_unknown_table():
    with pytest.raises(KeyError, match="not in the catalog"):
        catalog.path("gold.nonexistent")
