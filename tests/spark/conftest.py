"""A SparkSession shared by every test in this directory.

Session-scoped on purpose: starting a JVM costs a few seconds, and paying that per test
would make the suite slow enough that you stop running it.

**There is exactly one session, and no test may stop it.** ``build_session`` calls
``getOrCreate``, so a test that builds "its own" session gets this one back -- with this
one's configuration, not the one it asked for -- and ``stop()`` on it takes the whole
suite down. That is INCIDENTS §7, and it happened a second time while adding
``test_quality_gate.py``: a module-scoped fixture that built and stopped a session left
every later test failing with ``'NoneType' object has no attribute 'sc'``, forty lines
away from the cause.

Which is also why the packages are loaded here rather than per-test. The gate test needs
real Delta to say anything about "the previous version is untouched", and one JVM cannot
hold two different configurations. Resolving the jars from a warm Ivy cache costs about
2.6 seconds once, against a suite that takes well over a minute.
"""

from __future__ import annotations

import pytest

from skylake.common.spark import build_session

pytestmark = pytest.mark.spark


@pytest.fixture(scope="session")
def spark():
    session = build_session("skylake-tests")
    yield session
    session.stop()
