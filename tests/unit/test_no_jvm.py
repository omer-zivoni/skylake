"""The unit suite must stay JVM-free. This is the test that keeps it that way.

``make test`` advertises "no JVM, no Docker, ~2s", and CI installs ``.[dev]`` without
pyspark at all so the claim is load-bearing rather than aspirational. It stopped being
true once ``streaming/serving.py`` grew a module-level ``from pyspark.sql import
DataFrame``: ``tests/unit/test_mongo_operations.py`` imports that module for two pure
functions, and collection aborted in CI with an ImportError while passing locally, where
``.[dev,spark]`` is installed and hides it.

The fix was to move the import under ``TYPE_CHECKING`` and into the function bodies.
This test is what stops the next one.

Note that it only has teeth where pyspark *is* installed -- a developer laptop. In CI,
where it is absent, an accidental import fails loudly on its own. Between the two, both
environments are covered, which is the point: the check that catches the mistake has to
run in the environment that cannot feel it.
"""

from __future__ import annotations

import importlib
import subprocess
import sys

import pytest

#: Modules the unit tests import, directly or transitively. Each must be importable
#: without pyspark, because the thing being tested in it is pure Python.
JVM_FREE_MODULES = [
    "skylake.cli",
    "skylake.common.catalog",
    "skylake.common.config",
    "skylake.common.models",
    "skylake.common.mongo",
    "skylake.common.versions",
    "skylake.ingest.chaos",
    "skylake.ingest.open_meteo",
    "skylake.ingest.simulator",
    "skylake.ingest.stations",
    "skylake.streaming.serving",
]


@pytest.mark.parametrize("module", JVM_FREE_MODULES)
def test_importing_it_does_not_drag_in_pyspark(module):
    """Import in a clean interpreter and check ``sys.modules`` afterwards.

    A subprocess rather than ``importlib.import_module`` here, because by the time this
    file runs pytest has already imported half the project and ``sys.modules`` in *this*
    interpreter says nothing about who imported what.
    """
    code = f"import {module}; import sys; sys.exit(1 if 'pyspark' in sys.modules else 0)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, (
        f"importing {module} pulled in pyspark.\n"
        "Move the import under `if TYPE_CHECKING:` for annotations, or inside the "
        "function body for runtime use.\n"
        f"{result.stderr}"
    )


def test_the_guard_itself_is_not_vacuous():
    """If pyspark is not installed the test above passes for the wrong reason.

    Then it is checking "the import failed" rather than "the import was avoided", and
    would keep passing after someone reintroduced a module-level ``import pyspark``.
    Skipping is honest; passing silently is not.
    """
    if importlib.util.find_spec("pyspark") is None:
        pytest.skip("pyspark is not installed, so the no-pyspark assertions prove nothing")

    code = "import pyspark.sql; import sys; sys.exit(1 if 'pyspark' in sys.modules else 0)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 1, "the detection itself is broken; it cannot see pyspark"
