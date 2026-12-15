"""Declarative table plans.

A plan fixes everything about a table that a read result depends on: the schema and
its changes, the partition specs, every commit, and the data and delete files each
commit adds or removes, down to their rows. So a writer can commit exactly the plan,
and an oracle can compute the expected rows of every snapshot from the plan alone.

Plans serialize to JSON, so a built table can be checked later without the code that
planned it.
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import math
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

PLAN_VERSION = 1

PRIMITIVE_TYPES = frozenset(
    {
        "boolean",
        "int",
        "long",
        "float",
        "double",
        "date",
        "timestamp",
        "timestamptz",
        "string",
        "binary",
    }
)
_DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")

# The row-lineage metadata columns and their reserved field ids (spec "Row Lineage").
ROW_ID = "_row_id"
LAST_UPDATED_SEQUENCE_NUMBER = "_last_updated_sequence_number"
ROW_ID_FIELD_ID = 2147483540
LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2147483539


class PlanError(ValueError):
    """A plan that is malformed or breaks a rule of the format."""


def decimal_type(type_name: str) -> tuple[int, int] | None:
    """(precision, scale) of a `decimal(P,S)` type string, or None for other types."""
    match = _DECIMAL.match(type_name)
    return (int(match.group(1)), int(match.group(2))) if match else None


def check_type(type_name: str) -> None:
    if type_name not in PRIMITIVE_TYPES and decimal_type(type_name) is None:
        raise PlanError(f"unsupported column type {type_name!r}")


@dataclass(frozen=True)
class Column:
    id: int
    name: str
    type: str
    required: bool = False


@dataclass(frozen=True)
class PartitionField:
    """An identity partition field over the column with id `source_id`."""

    source_id: int
    name: str
    transform: str = "identity"


@dataclass(frozen=True)
class PartitionSpec:
    spec_id: int
    fields: tuple[PartitionField, ...] = ()

    @property
    def is_unpartitioned(self) -> bool:
        return not self.fields


@dataclass(frozen=True)
class AddColumn:
    """Add an optional column. Rows of older data files read it as null."""

    column: Column


@dataclass(frozen=True)
class RenameColumn:
    name: str
    new_name: str


@dataclass(frozen=True)
class DropColumn:
    name: str


SchemaChange = AddColumn | RenameColumn | DropColumn


@dataclass(frozen=True)
class SchemaUpdate:
    """Evolve the schema; `schema_id` is the id the new schema must get."""

    schema_id: int
    changes: tuple[SchemaChange, ...]


@dataclass(frozen=True)
class SpecUpdate:
    """Make `spec` the table's default partition spec."""

    spec: PartitionSpec


Row = Mapping[str, Any]


@dataclass(frozen=True)
class DataFile:
    """A data file. Rows are keyed by column name in the schema at its commit.

    `spec_id` None means the default spec at the commit. `partition` maps each
    partition field name to its value.
    """

    name: str
    rows: tuple[Row, ...]
    partition: Mapping[str, Any] = field(default_factory=dict)
    spec_id: int | None = None


@dataclass(frozen=True)
class EqualityDeleteFile:
    """An equality delete file (spec "Equality Delete Files").

    Each row is keyed by column name in the schema at its commit. The columns whose
    ids are in `equality_ids` are the delete columns; any other columns are stored
    in the file but are not used for matching.
    """

    name: str
    equality_ids: tuple[int, ...]
    rows: tuple[Row, ...]
    partition: Mapping[str, Any] = field(default_factory=dict)
    spec_id: int | None = None


@dataclass(frozen=True)
class PositionDeleteFile:
    """A v2 position delete file holding `positions` of the data file `target`."""

    name: str
    target: str
    positions: tuple[int, ...]


@dataclass(frozen=True)
class DeletionVector:
    """A v3 deletion vector for the data file `target`, in its own Puffin file."""

    name: str
    target: str
    positions: tuple[int, ...]


ContentFile = DataFile | EqualityDeleteFile | PositionDeleteFile | DeletionVector


@dataclass(frozen=True)
class Commit:
    """One snapshot: the files it adds and the names of the files it removes.

    A commit that removes data files is a rewrite. `data_sequence_number`, when set,
    is given explicitly to the data files a rewrite adds instead of the new snapshot's
    sequence number ("Sequence Number Inheritance").

    A row a rewrite adds that equals a row of a data file it removes is that row,
    moved: at v3 it keeps its `_row_id` and `_last_updated_sequence_number` (spec
    "Row Lineage"). Any other row is new.
    """

    label: str
    add: tuple[ContentFile, ...] = ()
    remove: tuple[str, ...] = ()
    data_sequence_number: int | None = None


Step = Commit | SchemaUpdate | SpecUpdate


@dataclass(frozen=True)
class Plan:
    name: str
    family: str
    format_version: int
    title: str
    expectation: str
    spec_refs: tuple[str, ...]
    schema: tuple[Column, ...]
    steps: tuple[Step, ...]
    partition_spec: PartitionSpec = PartitionSpec(0)
    tags: tuple[str, ...] = ()

    def commits(self) -> list[Commit]:
        return [s for s in self.steps if isinstance(s, Commit)]

    def interpretations(self) -> list[str]:
        return [
            t.split(":", 1)[1] for t in self.tags if t.startswith("interpretation:")
        ]

    def to_json(self) -> dict[str, Any]:
        return {
            "plan_version": PLAN_VERSION,
            "name": self.name,
            "family": self.family,
            "format_version": self.format_version,
            "title": self.title,
            "expectation": self.expectation,
            "spec_refs": list(self.spec_refs),
            "tags": list(self.tags),
            "schema": [_column_to_json(c) for c in self.schema],
            "partition_spec": _spec_to_json(self.partition_spec),
            "steps": [_step_to_json(s) for s in self.steps],
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> Plan:
        if data.get("plan_version") != PLAN_VERSION:
            raise PlanError(f"unsupported plan_version {data.get('plan_version')!r}")
        plan = cls(
            name=data["name"],
            family=data["family"],
            format_version=data["format_version"],
            title=data["title"],
            expectation=data["expectation"],
            spec_refs=tuple(data["spec_refs"]),
            tags=tuple(data.get("tags", ())),
            schema=tuple(_column_from_json(c) for c in data["schema"]),
            partition_spec=_spec_from_json(data["partition_spec"]),
            steps=tuple(_step_from_json(s) for s in data["steps"]),
        )
        validate(plan)
        return plan


class TableModel:
    """The schema and partition specs of a plan's table as its steps apply.

    Columns are kept by field id, including dropped ones, so that delete files
    written before a drop can still be resolved.
    """

    def __init__(self, plan: Plan):
        self.columns: dict[int, Column] = {}
        self.order: list[int] = []
        for column in plan.schema:
            check_type(column.type)
            if column.id in self.columns:
                raise PlanError(f"duplicate field id {column.id}")
            self.columns[column.id] = column
            self.order.append(column.id)
        if len({self.columns[i].name for i in self.order}) != len(self.order):
            raise PlanError("duplicate column name")
        self.schema_id = 0
        self.last_column_id = max(self.order, default=0)
        self.specs: dict[int, PartitionSpec] = {}
        self._add_spec(plan.partition_spec)
        self.default_spec_id = plan.partition_spec.spec_id

    def schema(self) -> tuple[Column, ...]:
        return tuple(self.columns[i] for i in self.order)

    def column(self, name: str) -> Column:
        for i in self.order:
            if self.columns[i].name == name:
                return self.columns[i]
        raise PlanError(f"no column {name!r} in schema {self.schema_id}")

    def spec(self, spec_id: int | None) -> PartitionSpec:
        spec_id = self.default_spec_id if spec_id is None else spec_id
        if spec_id not in self.specs:
            raise PlanError(f"unknown partition spec {spec_id}")
        return self.specs[spec_id]

    def partition_tuple(
        self, spec: PartitionSpec, partition: Mapping[str, Any]
    ) -> tuple:
        names = [f.name for f in spec.fields]
        if sorted(partition) != sorted(names):
            raise PlanError(
                f"partition {dict(partition)} does not match spec {spec.spec_id} fields {names}"
            )
        return tuple(partition[n] for n in names)

    def apply(self, step: SchemaUpdate | SpecUpdate) -> None:
        if isinstance(step, SchemaUpdate):
            for change in step.changes:
                self._apply_schema_change(change)
            if step.schema_id != self.schema_id + 1:
                raise PlanError(
                    f"schema update must create schema {self.schema_id + 1}, not {step.schema_id}"
                )
            self.schema_id = step.schema_id
        else:
            self._add_spec(step.spec)
            self.default_spec_id = step.spec.spec_id

    def _apply_schema_change(self, change: SchemaChange) -> None:
        if isinstance(change, AddColumn):
            column = change.column
            check_type(column.type)
            if column.required:
                raise PlanError("added columns must be optional")
            if column.id != self.last_column_id + 1:
                raise PlanError(
                    f"added column {column.name!r} must get id {self.last_column_id + 1}"
                )
            if any(self.columns[i].name == column.name for i in self.order):
                raise PlanError(f"column {column.name!r} already exists")
            self.columns[column.id] = column
            self.order.append(column.id)
            self.last_column_id = column.id
        elif isinstance(change, RenameColumn):
            old = self.column(change.name)
            if any(self.columns[i].name == change.new_name for i in self.order):
                raise PlanError(f"column {change.new_name!r} already exists")
            self.columns[old.id] = Column(
                old.id, change.new_name, old.type, old.required
            )
        else:
            old = self.column(change.name)
            if any(
                f.source_id == old.id for f in self.specs[self.default_spec_id].fields
            ):
                raise PlanError(f"cannot drop partition source column {old.name!r}")
            self.order.remove(old.id)

    def _add_spec(self, spec: PartitionSpec) -> None:
        if spec.spec_id in self.specs:
            raise PlanError(f"partition spec {spec.spec_id} already exists")
        if spec.spec_id != len(self.specs):
            raise PlanError(
                f"partition spec ids must be consecutive, got {spec.spec_id}"
            )
        for f in spec.fields:
            if f.transform != "identity":
                raise PlanError(f"unsupported partition transform {f.transform!r}")
            if f.source_id not in self.order:
                raise PlanError(f"partition source {f.source_id} is not in the schema")
        self.specs[spec.spec_id] = spec


def walk(plan: Plan) -> Iterator[tuple[Step, TableModel]]:
    """Yield each step with the table model in effect for it.

    For a commit the model is the one the commit's files are written against; for a
    schema or spec update it is the model after the update.
    """
    model = TableModel(plan)
    for step in plan.steps:
        if not isinstance(step, Commit):
            model.apply(step)
        yield step, model


def validate(plan: Plan) -> None:
    """Raise PlanError unless the plan is well formed and valid for its version."""
    if plan.format_version not in (2, 3):
        raise PlanError(f"format version {plan.format_version} is not supported")
    if not plan.commits():
        raise PlanError("a plan needs at least one commit")
    seen: set[str] = set()
    labels: set[str] = set()
    data_rows: dict[str, int] = {}
    data_spec: dict[str, tuple[int, tuple]] = {}
    live: set[str] = set()
    dv_target: dict[str, str] = {}
    sequence_number = 0
    for step, model in walk(plan):
        if not isinstance(step, Commit):
            continue
        sequence_number += 1
        if step.label in labels:
            raise PlanError(f"duplicate commit label {step.label!r}")
        labels.add(step.label)
        if not step.add and not step.remove:
            raise PlanError(f"commit {step.label} changes nothing")
        for name in step.remove:
            if name not in live:
                raise PlanError(
                    f"commit {step.label} removes {name!r}, which is not live"
                )
            live.discard(name)
            dv_target.pop(name, None)
        if step.data_sequence_number is not None:
            if not step.remove:
                raise PlanError("an explicit data sequence number needs a rewrite")
            if not 0 < step.data_sequence_number < sequence_number:
                raise PlanError("an explicit data sequence number must be an older one")
        for content in step.add:
            if content.name in seen:
                raise PlanError(f"duplicate file name {content.name!r}")
            seen.add(content.name)
            live.add(content.name)
            if isinstance(content, DataFile):
                spec = model.spec(content.spec_id)
                partition = model.partition_tuple(spec, content.partition)
                schema_names = {c.name for c in model.schema()}
                for row in content.rows:
                    _check_row(row, schema_names, model, content.name, full=True)
                    for pf, value in zip(spec.fields, partition):
                        source = model.columns[pf.source_id].name
                        if row.get(source) != value:
                            raise PlanError(
                                f"{content.name}: row {dict(row)} is not in partition {partition}"
                            )
                data_rows[content.name] = len(content.rows)
                data_spec[content.name] = (spec.spec_id, partition)
            elif isinstance(content, EqualityDeleteFile):
                spec = model.spec(content.spec_id)
                model.partition_tuple(spec, content.partition)
                if not content.equality_ids:
                    raise PlanError(f"{content.name}: no equality ids")
                schema_names = {c.name for c in model.schema()}
                delete_names = set()
                for field_id in content.equality_ids:
                    if field_id not in model.order:
                        raise PlanError(
                            f"{content.name}: equality id {field_id} is not a column"
                        )
                    delete_names.add(model.columns[field_id].name)
                for row in content.rows:
                    _check_row(row, schema_names, model, content.name, full=False)
                    missing = delete_names - set(row)
                    if missing:
                        raise PlanError(
                            f"{content.name}: row lacks delete columns {missing}"
                        )
            else:
                kind = (
                    "position delete file"
                    if isinstance(content, PositionDeleteFile)
                    else "DV"
                )
                if isinstance(content, PositionDeleteFile) and plan.format_version != 2:
                    raise PlanError(
                        "position delete files must not be added to v3 tables"
                    )
                if isinstance(content, DeletionVector) and plan.format_version < 3:
                    raise PlanError("deletion vectors need format version 3")
                if content.target not in data_rows or content.target not in live:
                    raise PlanError(
                        f"{kind} {content.name} targets {content.target!r}, not live"
                    )
                if not content.positions:
                    raise PlanError(f"{kind} {content.name} deletes nothing")
                if any(
                    not 0 <= p < data_rows[content.target] for p in content.positions
                ):
                    raise PlanError(
                        f"{kind} {content.name} has a position out of range"
                    )
                if len(set(content.positions)) != len(content.positions):
                    raise PlanError(f"{kind} {content.name} repeats a position")
                if isinstance(content, DeletionVector):
                    if content.target in dv_target.values():
                        raise PlanError(
                            f"a second DV for {content.target} in one snapshot"
                        )
                    dv_target[content.name] = content.target


def _check_row(
    row: Row, schema_names: set[str], model: TableModel, file_name: str, full: bool
) -> None:
    """Check a row's columns. A data file (`full`) stores every column, so a required
    column it omits would be null; a delete file stores only the columns it names."""
    unknown = set(row) - schema_names
    if unknown:
        raise PlanError(f"{file_name}: columns {sorted(unknown)} are not in the schema")
    for column in model.schema():
        if (
            column.required
            and (full or column.name in row)
            and row.get(column.name) is None
        ):
            raise PlanError(f"{file_name}: required column {column.name!r} is null")


# JSON encoding. JSON has no bytes, decimals, dates, timestamps or non-finite floats,
# so those values are tagged.


def encode_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value):
            return {"$float": "NaN"}
        if math.isinf(value):
            return {"$float": "Infinity" if value > 0 else "-Infinity"}
        return value
    if isinstance(value, bytes):
        return {"$binary": base64.b64encode(value).decode("ascii")}
    if isinstance(value, decimal.Decimal):
        return {"$decimal": str(value)}
    if isinstance(value, dt.datetime):
        return {"$timestamp": value.isoformat()}
    if isinstance(value, dt.date):
        return {"$date": value.isoformat()}
    raise PlanError(f"cannot encode {value!r}")


def decode_value(value: Any) -> Any:
    if not isinstance(value, dict):
        return value
    ((tag, text),) = value.items()
    if tag == "$float":
        return float(text.lower().replace("infinity", "inf"))
    if tag == "$binary":
        return base64.b64decode(text)
    if tag == "$decimal":
        return decimal.Decimal(text)
    if tag == "$timestamp":
        return dt.datetime.fromisoformat(text)
    if tag == "$date":
        return dt.date.fromisoformat(text)
    raise PlanError(f"unknown value tag {tag!r}")


def _rows_to_json(rows: tuple[Row, ...]) -> list[dict[str, Any]]:
    return [{k: encode_value(v) for k, v in row.items()} for row in rows]


def _rows_from_json(rows: list[Mapping[str, Any]]) -> tuple[Row, ...]:
    return tuple({k: decode_value(v) for k, v in row.items()} for row in rows)


def _column_to_json(column: Column) -> dict[str, Any]:
    return {
        "id": column.id,
        "name": column.name,
        "type": column.type,
        "required": column.required,
    }


def _column_from_json(data: Mapping[str, Any]) -> Column:
    return Column(data["id"], data["name"], data["type"], data.get("required", False))


def _spec_to_json(spec: PartitionSpec) -> dict[str, Any]:
    return {
        "spec_id": spec.spec_id,
        "fields": [
            {"source_id": f.source_id, "name": f.name, "transform": f.transform}
            for f in spec.fields
        ],
    }


def _spec_from_json(data: Mapping[str, Any]) -> PartitionSpec:
    return PartitionSpec(
        data["spec_id"],
        tuple(
            PartitionField(f["source_id"], f["name"], f["transform"])
            for f in data["fields"]
        ),
    )


def _content_to_json(content: ContentFile) -> dict[str, Any]:
    if isinstance(content, DataFile):
        return {
            "content": "data",
            "name": content.name,
            "spec_id": content.spec_id,
            "partition": {k: encode_value(v) for k, v in content.partition.items()},
            "rows": _rows_to_json(content.rows),
        }
    if isinstance(content, EqualityDeleteFile):
        return {
            "content": "equality_deletes",
            "name": content.name,
            "spec_id": content.spec_id,
            "partition": {k: encode_value(v) for k, v in content.partition.items()},
            "equality_ids": list(content.equality_ids),
            "rows": _rows_to_json(content.rows),
        }
    kind = (
        "position_deletes"
        if isinstance(content, PositionDeleteFile)
        else "deletion_vector"
    )
    return {
        "content": kind,
        "name": content.name,
        "target": content.target,
        "positions": list(content.positions),
    }


def _content_from_json(data: Mapping[str, Any]) -> ContentFile:
    kind = data["content"]
    if kind in ("data", "equality_deletes"):
        partition = {k: decode_value(v) for k, v in data.get("partition", {}).items()}
        rows = _rows_from_json(data["rows"])
        if kind == "data":
            return DataFile(data["name"], rows, partition, data.get("spec_id"))
        return EqualityDeleteFile(
            data["name"],
            tuple(data["equality_ids"]),
            rows,
            partition,
            data.get("spec_id"),
        )
    if kind == "position_deletes":
        return PositionDeleteFile(
            data["name"], data["target"], tuple(data["positions"])
        )
    if kind == "deletion_vector":
        return DeletionVector(data["name"], data["target"], tuple(data["positions"]))
    raise PlanError(f"unknown content kind {kind!r}")


def _step_to_json(step: Step) -> dict[str, Any]:
    if isinstance(step, Commit):
        return {
            "kind": "commit",
            "label": step.label,
            "add": [_content_to_json(c) for c in step.add],
            "remove": list(step.remove),
            "data_sequence_number": step.data_sequence_number,
        }
    if isinstance(step, SchemaUpdate):
        changes = []
        for change in step.changes:
            if isinstance(change, AddColumn):
                changes.append({"op": "add", "column": _column_to_json(change.column)})
            elif isinstance(change, RenameColumn):
                changes.append(
                    {"op": "rename", "name": change.name, "new_name": change.new_name}
                )
            else:
                changes.append({"op": "drop", "name": change.name})
        return {"kind": "schema", "schema_id": step.schema_id, "changes": changes}
    return {"kind": "spec", "spec": _spec_to_json(step.spec)}


def _step_from_json(data: Mapping[str, Any]) -> Step:
    kind = data["kind"]
    if kind == "commit":
        return Commit(
            label=data["label"],
            add=tuple(_content_from_json(c) for c in data["add"]),
            remove=tuple(data.get("remove", ())),
            data_sequence_number=data.get("data_sequence_number"),
        )
    if kind == "schema":
        changes: list[SchemaChange] = []
        for change in data["changes"]:
            if change["op"] == "add":
                changes.append(AddColumn(_column_from_json(change["column"])))
            elif change["op"] == "rename":
                changes.append(RenameColumn(change["name"], change["new_name"]))
            elif change["op"] == "drop":
                changes.append(DropColumn(change["name"]))
            else:
                raise PlanError(f"unknown schema change {change['op']!r}")
        return SchemaUpdate(data["schema_id"], tuple(changes))
    if kind == "spec":
        return SpecUpdate(_spec_from_json(data["spec"]))
    raise PlanError(f"unknown step kind {kind!r}")
