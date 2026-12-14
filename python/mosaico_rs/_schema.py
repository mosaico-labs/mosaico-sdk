from __future__ import annotations

import operator
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from mosaicolabs import IMU, CompressedImage, Image, Message, Serializable
from pydantic import BaseModel

from ._errors import InvalidArgumentError
from ._rows import submodel, validated
from ._views import (
    Columns,
    CompressedImageView,
    ImageView,
    IMUView,
    compressed_image_model,
    image_model,
    imu_model,
)

_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def is_int64(value: Any) -> bool:
    try:
        return _INT64_MIN <= operator.index(value) <= _INT64_MAX
    except TypeError:
        return False


def int64_arg(label: str, value: Any) -> int:
    if not is_int64(value):
        raise InvalidArgumentError(f"'{label}' must be an int64, got {value!r}")
    return operator.index(value)


def optional_int64(label: str, value: Any) -> int | None:
    if value is None:
        return None
    if not is_int64(value):
        raise InvalidArgumentError(f"'{label}' must be an int64 or None, got {value!r}")
    return operator.index(value)


def check_ontology(ontology: object) -> type[Serializable]:
    if not (isinstance(ontology, type) and issubclass(ontology, Serializable)):
        raise InvalidArgumentError(f"ontology must be an ontology class such as IMU, not {ontology!r}")
    if ontology.__ontology_tag__ is None:
        raise InvalidArgumentError(f"{ontology.__name__} has no ontology tag")
    return ontology


def wire_schema(ontology: type[Serializable]) -> pa.Schema:
    return pa.schema([*Message.__msco_pyarrow_struct__, *ontology.__msco_pyarrow_struct__])


_LEAVES = frozenset({"int", "float", "str", "bool", "bytes", "enum", "literal"})
_WRAPPERS = frozenset({"default", "nullable", "model-field", "function-after", "function-before", "function-wrap"})
_CONFIG = frozenset(
    {
        "title",
        "strict",
        "extra_fields_behavior",
        "typed_dict_total",
        "from_attributes",
        "loc_by_alias",
        "revalidate_instances",
        "validate_default",
        "str_max_length",
        "str_min_length",
        "str_strip_whitespace",
        "str_to_lower",
        "str_to_upper",
        "allow_inf_nan",
        "ser_json_timedelta",
        "ser_json_temporal",
        "ser_json_bytes",
        "ser_json_inf_nan",
        "val_json_bytes",
        "hide_input_in_errors",
        "validation_error_cause",
        "coerce_numbers_to_str",
        "regex_engine",
        "cache_strings",
        "validate_by_alias",
        "validate_by_name",
        "serialize_by_alias",
        "url_preserve_empty_path",
    }
)


def encodes_by_fields(ontology: type[Serializable], schema: pa.Schema) -> bool:
    if ontology._encode is not Serializable._encode or ontology.model_dump is not BaseModel.model_dump:
        return False
    payload = pa.struct([f for f in schema if f.name != "timestamp_ns"])
    node = ontology.__dict__.get("__pydantic_core_schema__")
    try:
        return _plain(node, payload, {}, frozenset())
    except RecursionError:
        return False


def _plain(node: Any, t: pa.DataType, defs: dict[str, Any], seen: frozenset[str]) -> bool:
    if not isinstance(node, dict) or any(str(key).startswith("serialization") for key in node):
        return False
    ref = node.get("ref")
    if isinstance(ref, str):
        if ref in seen:
            return False
        seen = seen | {ref}
    kind = node.get("type")
    if kind == "definitions":
        for definition in node.get("definitions") or ():
            if isinstance(definition, dict) and isinstance(definition.get("ref"), str):
                defs[definition["ref"]] = definition
        return _plain(node.get("schema"), t, defs, seen)
    if kind == "definition-ref":
        return _plain(defs.get(node.get("schema_ref", "")), t, defs, seen)
    if kind in _WRAPPERS:
        return _plain(node.get("schema"), t, defs, seen)
    if kind == "model":
        config = node.get("config") or {}
        return (
            not node.get("root_model")
            and isinstance(config, dict)
            and config.keys() <= _CONFIG
            and config.get("extra_fields_behavior") != "allow"
            and _plain(node.get("schema"), t, defs, seen)
        )
    if kind == "model-fields":
        fields = node.get("fields")
        return (
            isinstance(t, pa.StructType)
            and isinstance(fields, dict)
            and not node.get("computed_fields")
            and node.get("extra_behavior") != "allow"
            and set(fields) == {f.name for f in t}
            and all(_plain(fields[f.name], f.type, defs, seen) for f in t)
        )
    if kind == "list":
        return (pa.types.is_list(t) or pa.types.is_fixed_size_list(t)) and _plain(
            node.get("items_schema"), t.value_type, defs, seen
        )
    return kind in _LEAVES


@dataclass(frozen=True)
class OntologySpec:
    ontology: type[Serializable]
    tag: str
    schema: pa.Schema
    optional: frozenset[str]
    view: Callable[[Columns, int], Any]
    build: Callable[[Any], Serializable]


def _spec(
    ontology: type[Serializable], view: Callable[[Columns, int], Any], build: Callable[[Any], Serializable]
) -> OntologySpec:
    tag = ontology.__ontology_tag__
    assert tag is not None, ontology
    return OntologySpec(ontology, tag, wire_schema(ontology), frozenset(_optional(ontology, "")), view, build)


def _optional(model: type[BaseModel], path: str) -> Iterable[str]:
    for name, info in model.model_fields.items():
        name = f"{path}.{name}" if path else name
        if not info.is_required():
            yield name
        nested = submodel(info.annotation)
        if nested is not None:
            yield from _optional(nested, name)


SPECS: dict[type[Serializable], OntologySpec] = {
    IMU: _spec(IMU, IMUView, validated(IMU, imu_model)),
    Image: _spec(Image, ImageView, validated(Image, image_model)),
    CompressedImage: _spec(CompressedImage, CompressedImageView, validated(CompressedImage, compressed_image_model)),
}


_VIEWS = {pa.string_view(): pa.string(), pa.binary_view(): pa.binary()}
_SERVED = {
    pa.string(): pa.string_view(),
    pa.large_string(): pa.string_view(),
    pa.binary(): pa.binary_view(),
    pa.large_binary(): pa.binary_view(),
}


def served_schema(ontology: type[Serializable]) -> pa.Schema:
    return pa.schema([_served(field) for field in wire_schema(ontology)])


def _served(field: pa.Field) -> pa.Field:
    return field.with_type(_SERVED.get(field.type, field.type))


def schema_problem(spec: OntologySpec, actual: pa.Schema) -> str | None:
    return _fields_problem(spec.schema, actual, "", spec.optional)


def _fields_problem(
    expected: Iterable[pa.Field], actual: pa.Schema | pa.StructType, path: str, optional: frozenset[str]
) -> str | None:
    for field in expected:
        name = f"{path}.{field.name}" if path else field.name
        i = actual.get_field_index(field.name)
        if i < 0:
            if name in optional:
                continue
            return f"missing field '{name}'"
        problem = _type_problem(field.type, actual.field(i).type, name, optional)
        if problem is not None:
            return problem
    return None


def _type_problem(expected: pa.DataType, found: pa.DataType, name: str, optional: frozenset[str]) -> str | None:
    if isinstance(expected, pa.StructType) and isinstance(found, pa.StructType):
        return _fields_problem(expected.fields, found, name, optional)
    if isinstance(expected, pa.ListType) and isinstance(found, pa.ListType):
        compatible = _type_problem(expected.value_type, found.value_type, name, optional) is None
    else:
        compatible = found == expected or _VIEWS.get(found) == expected
    if compatible:
        return None
    return f"field '{name}' is {_type_name(found)}, expected {_type_name(expected)}"


def extra_field(spec: OntologySpec, actual: pa.Schema) -> str | None:
    return _extra_in(spec.schema, actual, "")


def _extra_in(expected: pa.Schema | pa.StructType, actual: pa.Schema | pa.StructType, path: str) -> str | None:
    for field in actual:
        name = f"{path}.{field.name}" if path else field.name
        i = expected.get_field_index(field.name)
        if i < 0:
            return name
        extra = _extra_type(expected.field(i).type, field.type, name)
        if extra is not None:
            return extra
    return None


def _extra_type(expected: pa.DataType, found: pa.DataType, name: str) -> str | None:
    if isinstance(expected, pa.StructType) and isinstance(found, pa.StructType):
        return _extra_in(expected, found, name)
    if isinstance(expected, pa.ListType) and isinstance(found, pa.ListType):
        return _extra_type(expected.value_type, found.value_type, name)
    return None


def _type_name(t: pa.DataType) -> str:
    return "struct" if isinstance(t, pa.StructType) else str(t)


def conform(expected: pa.Schema, actual: pa.Schema) -> pa.Schema:
    fields = _conform_fields(expected, actual)
    schema = pa.schema([f if actual.get_field_index(f.name) >= 0 else _served(f) for f in fields])
    return schema.with_metadata(actual.metadata) if actual.metadata else schema


def _conform_fields(expected: Iterable[pa.Field], actual: pa.Schema | pa.StructType) -> list[pa.Field]:
    fields = list(actual)
    at = 0
    for field in expected:
        i = actual.get_field_index(field.name)
        if i < 0:
            fields.insert(at, field)
            at += 1
            continue
        found = actual.field(i)
        at = fields.index(found) + 1
        if isinstance(field.type, pa.StructType) and isinstance(found.type, pa.StructType):
            fields[at - 1] = found.with_type(pa.struct(_conform_fields(field.type, found.type)))
    return fields


def fill(batch: pa.RecordBatch, schema: pa.Schema) -> pa.RecordBatch:
    if batch.schema.equals(schema):
        return batch
    array = _fill(batch.to_struct_array(), pa.struct(list(schema)))
    assert isinstance(array, pa.StructArray)
    return pa.RecordBatch.from_struct_array(array).replace_schema_metadata(schema.metadata)


def _fill(array: pa.Array, target: pa.DataType) -> pa.Array:
    if array.type.equals(target) or not isinstance(target, pa.StructType):
        return array
    assert isinstance(array, pa.StructArray)
    n = len(array)
    children = [
        _fill(array.field(f.name), f.type) if array.type.get_field_index(f.name) >= 0 else pa.nulls(n, f.type)
        for f in target
    ]
    mask = array.is_null() if array.null_count else None
    return pa.StructArray.from_arrays(children, fields=list(target), mask=mask)
