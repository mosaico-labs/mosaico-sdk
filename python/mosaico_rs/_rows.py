from __future__ import annotations

import enum
import typing
from collections.abc import Callable, Container
from typing import Any, TypeVar

import numpy as np
import pyarrow as pa
from mosaicolabs import Serializable
from pydantic import BaseModel, ValidationError

from ._errors import SchemaError
from ._views import LISTS, Columns, _project, has_map, pylist, words

S = TypeVar("S", bound=Serializable)
R = TypeVar("R")
Fix = Callable[[Any], Any]


def submodel(annotation: Any) -> type[BaseModel] | None:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    for arg in typing.get_args(annotation):
        model = submodel(arg)
        if model is not None:
            return model
    return None


def enum_of(annotation: Any) -> type[enum.Enum] | None:
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        return annotation
    for arg in typing.get_args(annotation):
        kind = enum_of(arg)
        if kind is not None:
            return kind
    return None


def single_row(c: Columns, row: int, fields: pa.StructType) -> dict[str, Any]:
    value = pylist(_project(c._array.slice(row, 1), fields), has_map(fields))[0]
    assert isinstance(value, dict)
    return value


def fix_rows(c: Columns, fields: pa.StructType) -> Container[int]:
    rows = c._fix
    if rows is None:
        projected = _project(c._array, fields)
        assert isinstance(projected, pa.StructArray)
        rows = c._fix = _collapsing(projected, fields)
    return rows


def _collapsing(array: pa.StructArray, fields: pa.StructType) -> Container[int]:
    if has_map(fields):
        return range(len(array))
    found: np.ndarray | None = None
    rows = np.ones(len(array), dtype=bool)
    for k in range(array.type.num_fields):
        child = array.field(k)
        if isinstance(child, pa.StructArray):
            _, fix = _empty(child, rows & _valid(child))
            if fix is not None:
                found = fix if found is None else found | fix
    return frozenset() if found is None else frozenset(np.flatnonzero(found).tolist())


def _empty(array: pa.StructArray, valid: np.ndarray) -> tuple[np.ndarray | None, np.ndarray | None]:
    empty: np.ndarray | None = valid if valid.any() else None
    found: np.ndarray | None = None
    for k in range(array.type.num_fields):
        child = array.field(k)
        if isinstance(child, pa.StructArray):
            child_valid = valid & _valid(child)
            collapsed, fix = _empty(child, child_valid)
            if fix is not None:
                found = fix if found is None else found | fix
            if empty is not None:
                empty = empty & (~child_valid if collapsed is None else ~child_valid | collapsed)
        elif empty is not None:
            empty = None if child.null_count == 0 else empty & child.is_null().to_numpy(zero_copy_only=False)
        if empty is not None and not empty.any():
            empty = None
    if empty is not None:
        found = empty if found is None else found | empty
    return empty, found


def _valid(array: pa.Array) -> np.ndarray:
    if array.null_count == 0:
        return np.ones(len(array), dtype=bool)
    return array.is_valid().to_numpy(zero_copy_only=False)


def fixer(fields: pa.StructType) -> Callable[[dict[str, Any]], dict[str, Any]]:
    steps = {f.name: step for f in fields if (step := _fix_of(f.type)) is not None}

    def fix(row: dict[str, Any]) -> dict[str, Any]:
        return {k: v if v is None or (step := steps.get(k)) is None else step(v) for k, v in row.items()}

    return fix


def _fix_of(t: pa.DataType) -> Fix | None:
    if isinstance(t, pa.StructType):
        inner = {f.name: step for f in t if (step := _fix_of(f.type)) is not None}

        def struct(d: dict[str, Any]) -> dict[str, Any] | None:
            out = {k: v if v is None or (step := inner.get(k)) is None else step(v) for k, v in d.items()}
            return None if all(v is None for v in out.values()) else out

        return struct
    if isinstance(t, pa.MapType):
        return _fix_any
    if isinstance(t, LISTS):
        return _list_copy(_copy_of(t.value_type))
    return None


def _copy_of(t: pa.DataType) -> Fix | None:
    if isinstance(t, pa.StructType):
        inner = {f.name: step for f in t if (step := _copy_of(f.type)) is not None}
        if not inner:
            return dict

        def struct(d: dict[str, Any]) -> dict[str, Any]:
            return {k: v if v is None or (step := inner.get(k)) is None else step(v) for k, v in d.items()}

        return struct
    if isinstance(t, pa.MapType):
        return _copy_any
    if isinstance(t, LISTS):
        return _list_copy(_copy_of(t.value_type))
    return None


def _list_copy(item: Fix | None) -> Fix:
    if item is None:
        return list
    return lambda v: [None if x is None else item(x) for x in v]


def _fix_any(v: Any) -> Any:
    if isinstance(v, dict):
        out = {k: _fix_any(x) for k, x in v.items()}
        return None if all(x is None for x in out.values()) else out
    if isinstance(v, list):
        return [_copy_any(x) for x in v]
    return v


def _copy_any(v: Any) -> Any:
    if isinstance(v, dict):
        return {k: _copy_any(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_copy_any(x) for x in v]
    return v


def checked(validate: Callable[[Any], R], row: dict[str, Any], c: Columns, i: int, model: type[BaseModel]) -> R:
    try:
        return validate(row)
    except ValidationError as e:
        error = schema_error(e, c, i, model)
        if error is None:
            raise
        raise error from None


def schema_error(e: ValidationError, c: Columns, row: int, model: type[BaseModel]) -> SchemaError | None:
    for item in e.errors(include_url=False):
        names = [p for p in item["loc"] if isinstance(p, str)]
        path = ".".join([c._path, *names] if c._path else names)
        at = f"at timestamp_ns={c._timestamps[row]}"
        if item["input"] is None:
            return SchemaError(f"null in required field {path} {at}")
        if item["type"] == "enum":
            kind = enum_of(_annotation(model, names))
            label = "value" if kind is None else words(kind.__name__)
            return SchemaError(f"unknown {label} {item['input']!r} in {path} {at}")
    return None


def _annotation(model: type[BaseModel] | None, names: list[str]) -> Any:
    annotation = None
    for name in names:
        if model is None:
            return None
        info = model.model_fields.get(name)
        if info is None:
            return None
        annotation = info.annotation
        model = submodel(annotation)
    return annotation


def validated(model: type[S], build: Callable[[Any], S]) -> Callable[[Any], S]:
    validate = model.__pydantic_validator__.validate_python
    fields = pa.struct(list(model.__msco_pyarrow_struct__))
    fix = fixer(fields)

    def fast(view: Any) -> S:
        c, i = view._c, view._i
        if not c._whole():
            if i in fix_rows(c, fields):
                return checked(validate, fix(single_row(c, i, fields)), c, i, model)
            return build(view)
        row = c._row(i, fields)
        if i in fix_rows(c, fields):
            return checked(validate, fix(row), c, i, model)
        try:
            return validate(row)
        except ValidationError:
            return build(view)

    return fast
