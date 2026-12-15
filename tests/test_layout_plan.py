"""Unit tests for the scenario plan model (no JVM)."""

import dataclasses
import datetime as dt
import json
import math
from decimal import Decimal

import pytest

from iceberg_conformance.exhaustive.layout.plan import (
    AddColumn,
    Column,
    Commit,
    DataFile,
    DeletionVector,
    DropColumn,
    EqualityDeleteFile,
    PartitionField,
    PartitionSpec,
    Plan,
    PlanError,
    PositionDeleteFile,
    RenameColumn,
    SchemaUpdate,
    SpecUpdate,
    decode_value,
    encode_value,
    validate,
    walk,
)

ID = Column(1, "id", "long", required=True)
V = Column(2, "v", "string")


def _plan(*steps, format_version=2, **kwargs) -> Plan:
    return Plan(
        name="t",
        family="test",
        format_version=format_version,
        title="t",
        expectation="t",
        spec_refs=(),
        schema=kwargs.pop("schema", (ID, V)),
        steps=steps,
        **kwargs,
    )


def _data(name="d1", ids=(1, 2, 3), **kwargs) -> DataFile:
    return DataFile(name, tuple({"id": i, "v": f"v{i}"} for i in ids), **kwargs)


def _every_kind_of_step(format_version: int) -> Plan:
    deletes = (
        PositionDeleteFile("pos", "d1", (0,))
        if format_version == 2
        else DeletionVector("dv", "d1", (0,))
    )
    return _plan(
        Commit("S1", add=(_data(), deletes)),
        SpecUpdate(PartitionSpec(1, (PartitionField(1, "id"),))),
        Commit(
            "S2",
            add=(
                _data("d2", ids=(4,), partition={"id": 4}),
                EqualityDeleteFile(
                    "eq", (1,), ({"id": 2, "v": "x"},), partition={"id": 2}
                ),
            ),
        ),
        SchemaUpdate(
            1,
            (
                AddColumn(Column(3, "w", "decimal(9, 2)")),
                RenameColumn("v", "u"),
                DropColumn("w"),
            ),
        ),
        Commit(
            "S3",
            add=(DataFile("d3", ({"id": 5, "u": None},), spec_id=0),),
            remove=("d1", deletes.name),
            data_sequence_number=1,
        ),
        format_version=format_version,
        tags=("interpretation:any",),
    )


@pytest.mark.parametrize("format_version", [2, 3])
def test_json_round_trip(format_version):
    plan = _every_kind_of_step(format_version)
    validate(plan)
    again = Plan.from_json(json.loads(json.dumps(plan.to_json())))
    assert again == plan
    assert again.interpretations() == ["any"]


def test_value_encoding_round_trip():
    values = [
        None,
        1,
        "s",
        True,
        1.5,
        float("inf"),
        float("-inf"),
        -0.0,
        b"\x00\xff",
        Decimal("1.10"),
        dt.date(1969, 12, 31),
        dt.datetime(2024, 1, 1, 0, 0, 0, 1),
        dt.datetime(2024, 1, 1, 9, tzinfo=dt.timezone(dt.timedelta(hours=9))),
    ]
    for value in values:
        decoded = decode_value(json.loads(json.dumps(encode_value(value))))
        assert decoded == value and type(decoded) is type(value)
    assert math.copysign(1, decode_value(encode_value(-0.0))) == -1
    assert math.isnan(decode_value(json.loads(json.dumps(encode_value(float("nan"))))))
    assert str(decode_value(encode_value(Decimal("1.10")))) == "1.10"


def test_unknown_plan_version_rejected():
    data = _plan(Commit("S1", add=(_data(),))).to_json()
    data["plan_version"] = 99
    with pytest.raises(PlanError, match="plan_version"):
        Plan.from_json(data)


def test_walk_applies_schema_updates_before_later_steps():
    plan = _plan(
        Commit("S1", add=(_data(),)),
        SchemaUpdate(1, (DropColumn("v"),)),
        Commit("S2", add=(DataFile("d2", ({"id": 4},)),)),
    )
    seen = [
        (type(step).__name__, [c.name for c in model.schema()])
        for step, model in walk(plan)
    ]
    assert seen == [
        ("Commit", ["id", "v"]),
        ("SchemaUpdate", ["id"]),
        ("Commit", ["id"]),
    ]


@pytest.mark.parametrize(
    "plan, message",
    [
        (_plan(Commit("S1", add=(_data(),)), format_version=1), "format version 1"),
        (_plan(), "at least one commit"),
        (
            _plan(Commit("S1", add=(_data(),)), Commit("S1", add=(_data("d2"),))),
            "duplicate commit",
        ),
        (_plan(Commit("S1", add=(_data(), _data()))), "duplicate file name"),
        (_plan(Commit("S1", add=(_data(),), remove=("nope",))), "not live"),
        (
            _plan(
                Commit("S1", add=(_data(),)),
                Commit("S2", add=(_data("d2"),), data_sequence_number=1),
            ),
            "needs a rewrite",
        ),
        (
            _plan(
                Commit("S1", add=(_data(),)),
                Commit(
                    "S2", add=(_data("d2"),), remove=("d1",), data_sequence_number=2
                ),
            ),
            "older one",
        ),
        (
            _plan(
                Commit("S1", add=(_data(), EqualityDeleteFile("eq", (), ({"id": 1},))))
            ),
            "no equality ids",
        ),
        (
            _plan(
                Commit(
                    "S1", add=(_data(), EqualityDeleteFile("eq", (9,), ({"id": 1},)))
                )
            ),
            "not a column",
        ),
        (
            _plan(
                Commit(
                    "S1", add=(_data(), EqualityDeleteFile("eq", (1,), ({"v": "x"},)))
                )
            ),
            "lacks delete columns",
        ),
        (
            _plan(
                Commit("S1", add=(_data(), PositionDeleteFile("pos", "d1", (0,)))),
                format_version=3,
            ),
            "must not be added to v3",
        ),
        (
            _plan(Commit("S1", add=(_data(), DeletionVector("dv", "d1", (0,))))),
            "format version 3",
        ),
        (_plan(Commit("S1", add=(PositionDeleteFile("pos", "d1", (0,)),))), "not live"),
        (
            _plan(Commit("S1", add=(_data(), PositionDeleteFile("pos", "d1", (3,))))),
            "out of range",
        ),
        (
            _plan(Commit("S1", add=(_data(), PositionDeleteFile("pos", "d1", (1, 1))))),
            "repeats",
        ),
        (
            _plan(
                Commit("S1", add=(_data(),)),
                Commit(
                    "S2",
                    add=(
                        DeletionVector("dv1", "d1", (0,)),
                        DeletionVector("dv2", "d1", (1,)),
                    ),
                ),
                format_version=3,
            ),
            "a second DV",
        ),
        (
            _plan(Commit("S1", add=(DataFile("d1", ({"id": None, "v": "x"},)),))),
            "required column",
        ),
        (
            _plan(Commit("S1", add=(DataFile("d1", ({"id": 1, "w": "x"},)),))),
            "not in the schema",
        ),
        (
            _plan(Commit("S1", add=(_data(),)), schema=(ID, Column(2, "v", "uuid"))),
            "unsupported",
        ),
        (
            _plan(Commit("S1", add=(_data(),)), schema=(ID, Column(1, "v", "string"))),
            "duplicate",
        ),
        (
            _plan(
                Commit("S1", add=(_data(partition={"v": "a"}),)),
                partition_spec=PartitionSpec(0, (PartitionField(2, "v"),)),
            ),
            "is not in partition",
        ),
    ],
)
def test_invalid_plans_rejected(plan, message):
    with pytest.raises(PlanError, match=message):
        validate(plan)


def test_a_dv_replacing_the_previous_one_is_valid():
    plan = _plan(
        Commit("S1", add=(_data(), DeletionVector("dv1", "d1", (0,)))),
        Commit("S2", add=(DeletionVector("dv2", "d1", (0, 1)),), remove=("dv1",)),
        format_version=3,
    )
    validate(plan)


def test_plans_are_immutable():
    plan = _plan(Commit("S1", add=(_data(),)))
    with pytest.raises(dataclasses.FrozenInstanceError):
        plan.name = "other"
