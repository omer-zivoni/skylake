"""A SparkSession shared by every test in this directory.

Session-scoped on purpose: starting a JVM costs a few seconds, and paying that per test
would make the suite slow enough that you stop running it.

No Maven packages here (``with_packages=False``). These tests only exercise DataFrame
transformations, so they need neither the Kafka connector nor Delta — which means no Ivy
resolution, no network, and a session that starts in about three seconds instead of
thirty.
"""

from __future__ import annotations

import pytest

from skylake.common.spark import build_session

pytestmark = pytest.mark.spark


@pytest.fixture(scope="session")
def spark():
    session = build_session("skylake-tests", with_packages=False)
    yield session
    session.stop()
