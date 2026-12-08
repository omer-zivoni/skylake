"""The Python contract and the Spark contract must not drift.

``Observation`` and ``OBSERVATION_SCHEMA`` describe the same record in two languages.
Nothing but this test stops someone adding a field to the dataclass and getting a column
of silent nulls in bronze six weeks later.

Needs no SparkSession — it is pure reflection over type definitions.
"""

from __future__ import annotations

import dataclasses

from skylake.common.models import Observation
from skylake.streaming.schema import OBSERVATION_SCHEMA


def test_field_names_and_order_match_the_dataclass():
    dataclass_fields = [f.name for f in dataclasses.fields(Observation)]
    schema_fields = [f.name for f in OBSERVATION_SCHEMA.fields]
    assert schema_fields == dataclass_fields


def test_python_types_map_to_the_declared_spark_types():
    expected = {
        "str": "string",
        "float": "double",
        "int": "int",
        "datetime": "timestamp",
    }
    spark_types = {f.name: f.dataType.simpleString() for f in OBSERVATION_SCHEMA.fields}
    for field in dataclasses.fields(Observation):
        python_type = field.type if isinstance(field.type, str) else field.type.__name__
        assert spark_types[field.name] == expected[python_type], field.name


def test_every_field_is_nullable():
    """Not laziness. from_json in PERMISSIVE mode writes null into absent fields; a
    non-nullable column would turn a recoverable data problem into a job crash."""
    assert all(f.nullable for f in OBSERVATION_SCHEMA.fields)
