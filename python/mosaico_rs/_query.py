from __future__ import annotations

import operator
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar, overload

from mosaicolabs.proto.v1 import query_pb2
from mosaicolabs.query import builders as _sdk
from mosaicolabs.query.expressions import (
    _QueryCatalogExpression,
    _QueryExpression,
    _QuerySequenceExpression,
    _QueryTopicExpression,
)
from mosaicolabs.query.topic_cluster import TimestampRange, TopicCluster

from . import _core
from ._errors import InvalidArgumentError

_U64_MAX = 2**64 - 1
_I64_MIN = -(2**63)
_I64_MAX = 2**63 - 1
_SCALARS = (int, float, str, bool)
_ORDERED = (int, float, str)
_SDK_OPERATORS = {
    query_pb2.OPERATOR_EQ: "eq",
    query_pb2.OPERATOR_NE: "neq",
    query_pb2.OPERATOR_LT: "lt",
    query_pb2.OPERATOR_LE: "leq",
    query_pb2.OPERATOR_GT: "gt",
    query_pb2.OPERATOR_GE: "geq",
    query_pb2.OPERATOR_BETWEEN: "between",
    query_pb2.OPERATOR_OUTSIDE: "outside",
    query_pb2.OPERATOR_IN: "in",
    query_pb2.OPERATOR_MATCH: "match",
    query_pb2.OPERATOR_EX: "ex",
    query_pb2.OPERATOR_NEX: "nex",
}
_SDK_AGGREGATORS = {
    query_pb2.AGGREGATOR_MAX: "max",
    query_pb2.AGGREGATOR_MIN: "min",
    query_pb2.AGGREGATOR_RANGE: "range",
    query_pb2.AGGREGATOR_COUNT: "count",
    query_pb2.AGGREGATOR_COUNT_VALID: "count_valid",
    query_pb2.AGGREGATOR_MEAN: "mean",
    query_pb2.AGGREGATOR_VAR: "var",
    query_pb2.AGGREGATOR_STD: "std",
    query_pb2.AGGREGATOR_FIRST: "first",
    query_pb2.AGGREGATOR_LAST: "last",
    query_pb2.AGGREGATOR_RATE: "rate",
}
_OPERATOR_NAMES = tuple(_SDK_OPERATORS.values())
_AGGREGATOR_NAMES = tuple(_SDK_AGGREGATORS.values())
_SDK_EXPRESSIONS: dict[str, type[_QueryExpression]] = {
    "ontology": _QueryCatalogExpression,
    "topic": _QueryTopicExpression,
    "sequence": _QuerySequenceExpression,
}


class QueryExpression:
    __slots__ = ("key", "op", "value", "aggregator", "_scope")

    def __init__(
        self,
        key: str,
        op: str,
        value: Any,
        aggregator: str | None = None,
        scope: str = "ontology",
    ) -> None:
        if op not in _OPERATOR_NAMES:
            raise InvalidArgumentError(f"unknown query operator {op!r}, expected one of {', '.join(_OPERATOR_NAMES)}")
        if aggregator is not None and aggregator not in _AGGREGATOR_NAMES:
            raise InvalidArgumentError(
                f"unknown aggregator {aggregator!r}, expected one of {', '.join(_AGGREGATOR_NAMES)}"
            )
        self.key = key
        self.op = op
        self.value = value
        self.aggregator = aggregator
        self._scope = scope

    def get_expr_tag(self) -> str:
        return self.key.split(".")[0]

    def __repr__(self) -> str:
        field = self.key if self.aggregator is None else f"{self.key}.{self.aggregator}()"
        if self.value is None:
            return f"QueryExpression({field} {self.op})"
        return f"QueryExpression({field} {self.op} {self.value!r})"


def _sdk_expression(expr: Any, scope: str) -> QueryExpression:
    if not isinstance(expr, _SDK_EXPRESSIONS[scope]):
        raise TypeError(
            f"Invalid expression type: expected a {_SDK_EXPRESSIONS[scope].__name__}, "
            f"but got '{type(expr).__name__}'."
        )
    key = expr.key
    op = _SDK_OPERATORS.get(expr.op) if type(expr.op) is int else None
    if op is None:
        raise InvalidArgumentError(f"unsupported operator {expr.op!r} on field '{key}'")
    aggregator = None
    if expr.aggregator is not None and expr.aggregator != query_pb2.AGGREGATOR_UNSPECIFIED:
        if scope != "ontology":
            raise InvalidArgumentError(f"aggregator error on field `{key}`: only data fields can be aggregated")
        aggregator = _SDK_AGGREGATORS.get(expr.aggregator) if type(expr.aggregator) is int else None
        if aggregator is None:
            raise InvalidArgumentError(f"aggregator error on field `{key}`: unsupported aggregator")
    value = list(expr.value) if isinstance(expr.value, (list, tuple)) else expr.value
    return QueryExpression(key, op, value, aggregator, scope)


def _names(types: tuple[type, ...]) -> str:
    return ", ".join(f"'{kind.__name__}'" for kind in types)


def _check_types(owner: str, value: Any, allowed: tuple[type, ...] | None) -> None:
    values = list(value) if isinstance(value, (list, tuple)) else [value]
    if not values:
        raise TypeError(f"Invalid value for '{owner}' comparison: an empty {type(value).__name__}")
    first = type(values[0])
    if any(type(item) is not first for item in values):
        got = ", ".join(f"'{type(item).__name__}'" for item in values)
        raise TypeError(f"All values must be of the same type. Got: [{got}]")
    if allowed is not None and first not in allowed:
        raise TypeError(
            f"Invalid type for '{owner}' comparison: '{first.__name__}'. Expected: {_names(allowed)}"
        )


def _unpack(values: tuple[Any, ...]) -> list[Any]:
    if len(values) == 1 and isinstance(values[0], (list, tuple)):
        return list(values[0])
    return list(values)


def _in_values(owner: str, values: tuple[Any, ...], allowed: tuple[type, ...] | None) -> list[Any]:
    items = _unpack(values)
    if not items:
        raise InvalidArgumentError("'in_' operator requires at least one value.")
    _check_types(owner, items, allowed)
    return items


def _pair(owner: str, op: str, values: tuple[Any, ...], allowed: tuple[type, ...] | None) -> list[Any]:
    items = _unpack(values)
    if len(items) != 2:
        raise InvalidArgumentError(f"'{op}' operator requires exactly two values.")
    _check_types(owner, items, allowed)
    if items[0] > items[1]:
        raise InvalidArgumentError(
            f"'{op}' operator expects the first value less than (or equal to) the second."
        )
    return items


class _Field:
    __slots__ = ("_path", "_aggregator")
    _types: tuple[type, ...] = ()

    def __init__(self, path: str) -> None:
        if not isinstance(path, str):
            raise TypeError(f"the field path must be a str, not {type(path).__name__}")
        self._path = path
        self._aggregator: str | None = None

    def _expression(self, op: str, value: Any) -> QueryExpression:
        return QueryExpression(self._path, op, value, self._aggregator)

    def _one(self, op: str, value: Any) -> QueryExpression:
        _check_types(type(self).__name__, value, self._types)
        return self._expression(op, value)

    def _in(self, values: tuple[Any, ...]) -> QueryExpression:
        return self._expression("in", _in_values(type(self).__name__, values, self._types))

    def _range(self, op: str, values: tuple[Any, ...]) -> QueryExpression:
        return self._expression(op, _pair(type(self).__name__, op, values, self._types))

    def _aggregate(self, name: str, kind: type[_Field] | None = None) -> Any:
        if self._aggregator is not None:
            raise TypeError(f"Field '{self._path}' is already aggregated with '{self._aggregator}()'.")
        if "[" in self._path:
            raise TypeError(
                f"Aggregators are not supported on list elements selected with .any(), .all() "
                f"or [i]: '{self._path}'. Aggregate the list as a whole instead, e.g. .max()."
            )
        field = object.__new__(kind or type(self))
        field._path = self._path
        field._aggregator = name
        return field

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        available = sorted(member for member in dir(type(self)) if not member.startswith("_"))
        raise AttributeError(
            f"'{type(self).__name__}' object has no operator '{name}'. "
            f"Available methods: {', '.join(repr(member) for member in available)}"
        )

    def __repr__(self) -> str:
        if self._aggregator is None:
            return f"{type(self).__name__}({self._path!r})"
        return f"{type(self).__name__}({self._path!r}).{self._aggregator}()"


class QueryableNumeric(_Field):
    __slots__ = ()
    _types = (int, float)

    def eq(self, value: int | float) -> QueryExpression:
        return self._one("eq", value)

    def neq(self, value: int | float) -> QueryExpression:
        return self._one("neq", value)

    def lt(self, value: int | float) -> QueryExpression:
        return self._one("lt", value)

    def leq(self, value: int | float) -> QueryExpression:
        return self._one("leq", value)

    def gt(self, value: int | float) -> QueryExpression:
        return self._one("gt", value)

    def geq(self, value: int | float) -> QueryExpression:
        return self._one("geq", value)

    def in_(self, *values: Any) -> QueryExpression:
        return self._in(values)

    def between(self, *values: Any) -> QueryExpression:
        return self._range("between", values)

    def outside(self, *values: Any) -> QueryExpression:
        return self._range("outside", values)

    def max(self) -> QueryableNumeric:
        return self._aggregate("max")

    def min(self) -> QueryableNumeric:
        return self._aggregate("min")

    def range(self) -> QueryableNumeric:
        return self._aggregate("range")

    def count(self) -> QueryableNumeric:
        return self._aggregate("count")

    def count_valid(self) -> QueryableNumeric:
        return self._aggregate("count_valid")

    def mean(self) -> QueryableNumeric:
        return self._aggregate("mean")

    def var(self) -> QueryableNumeric:
        return self._aggregate("var")

    def std(self) -> QueryableNumeric:
        return self._aggregate("std")

    def first(self) -> QueryableNumeric:
        return self._aggregate("first")

    def last(self) -> QueryableNumeric:
        return self._aggregate("last")

    def rate(self) -> QueryableNumeric:
        return self._aggregate("rate")


class QueryableString(_Field):
    __slots__ = ()
    _types = (str,)

    def eq(self, value: str) -> QueryExpression:
        return self._one("eq", value)

    def match(self, value: str) -> QueryExpression:
        return self._one("match", value)

    def lt(self, value: str) -> QueryExpression:
        return self._one("lt", value)

    def leq(self, value: str) -> QueryExpression:
        return self._one("leq", value)

    def gt(self, value: str) -> QueryExpression:
        return self._one("gt", value)

    def geq(self, value: str) -> QueryExpression:
        return self._one("geq", value)

    def in_(self, *values: str | list[str] | tuple[str, ...]) -> QueryExpression:
        return self._in(values)

    def between(self, *values: str | list[str] | tuple[str, ...]) -> QueryExpression:
        return self._range("between", values)

    def outside(self, *values: str | list[str] | tuple[str, ...]) -> QueryExpression:
        return self._range("outside", values)

    def max(self) -> QueryableString:
        return self._aggregate("max")

    def min(self) -> QueryableString:
        return self._aggregate("min")

    def first(self) -> QueryableString:
        return self._aggregate("first")

    def last(self) -> QueryableString:
        return self._aggregate("last")

    def count(self) -> QueryableNumeric:
        return self._aggregate("count", QueryableNumeric)

    def count_valid(self) -> QueryableNumeric:
        return self._aggregate("count_valid", QueryableNumeric)

    def rate(self) -> QueryableNumeric:
        return self._aggregate("rate", QueryableNumeric)


class QueryableBool(_Field):
    __slots__ = ()
    _types = (bool,)

    def eq(self, value: bool) -> QueryExpression:
        return self._one("eq", value)

    def max(self) -> QueryableBool:
        return self._aggregate("max")

    def min(self) -> QueryableBool:
        return self._aggregate("min")


def _metadata_condition(op: str, value: Any) -> tuple[str, Any]:
    owner = "with_user_metadata"
    if op in ("eq", "neq"):
        _check_types(owner, value, _SCALARS)
        return op, value
    if op in ("lt", "leq", "gt", "geq"):
        _check_types(owner, value, _ORDERED)
        return op, value
    if op == "match":
        _check_types(owner, value, (str,))
        return op, value
    if op == "in_":
        return "in", _in_values(owner, (value,), None)
    if op in ("between", "outside"):
        return op, _pair(owner, op, (value,), None)
    if op == "ex":
        _check_types(owner, value, (bool,))
        return ("ex" if value else "nex"), None
    available = "'between', 'eq', 'ex', 'geq', 'gt', 'in_', 'leq', 'lt', 'match', 'neq', 'outside'"
    raise AttributeError(f"'with_user_metadata' has no operator '{op}'. Available operators: {available}")


def _text(name: str, value: Any) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str, not {type(value).__name__}")
    return value


def _number(value: int) -> str:
    return str(value) if value.bit_length() <= 256 else f"an integer of {value.bit_length()} bits"


def _timestamp(name: str, value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not bool")
    try:
        number = operator.index(value)
    except TypeError:
        raise TypeError(f"{name} must be an int, not {type(value).__name__}") from None
    if not _I64_MIN <= number <= _I64_MAX:
        raise InvalidArgumentError(f"{name} must fit in an int64, got {_number(number)}")
    return number


class _CatalogQuery:
    __slots__ = ("_expressions",)
    _scope = ""

    def __init__(self) -> None:
        self._expressions: list[QueryExpression] = []

    def _with(self, key: str, op: str, value: Any) -> Any:
        if any(expression.key == key for expression in self._expressions):
            raise InvalidArgumentError(
                f"Query builder already contains the key '{key}'. "
                "The current implementation allows a key can appear only once per query."
            )
        self._expressions.append(QueryExpression(key, op, value, None, self._scope))
        return self

    def with_user_metadata(self, key: str, **operator_kwargs: Any) -> Any:
        if len(operator_kwargs) != 1:
            raise InvalidArgumentError("'with_user_metadata' accepts exactly one operator key.")
        ((op, value),) = operator_kwargs.items()
        name, operand = _metadata_condition(op, value)
        return self._with(f"user_metadata.{key}", name, operand)

    def with_name(self, name: str) -> Any:
        return self._with("name", "eq", _text("name", name))

    def with_name_match(self, name: str) -> Any:
        return self._with("name", "match", _text("name", name))

    def with_created_timestamp(self, time_start: int | None = None, time_end: int | None = None) -> Any:
        if time_start is None and time_end is None:
            raise InvalidArgumentError("At least one among 'time_start' and 'time_end' is mandatory")
        start = _timestamp("time_start", time_start)
        end = _timestamp("time_end", time_end)
        if start is None:
            return self._with("created_at_ns", "leq", end)
        if end is None:
            return self._with("created_at_ns", "geq", start)
        if start > end:
            raise InvalidArgumentError("'time_start' must be less than 'time_end'.")
        return self._with("created_at_ns", "between", [start, end])

    def expressions(self) -> list[QueryExpression]:
        return list(self._expressions)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({', '.join(map(repr, self._expressions))})"


class QuerySequence(_CatalogQuery):
    __slots__ = ()
    _scope = "sequence"

    def with_user_metadata(self, key: str, **operator_kwargs: Any) -> QuerySequence:
        return super().with_user_metadata(key, **operator_kwargs)

    def with_name(self, name: str) -> QuerySequence:
        return super().with_name(name)

    def with_name_match(self, name: str) -> QuerySequence:
        return super().with_name_match(name)

    def with_created_timestamp(self, time_start: int | None = None, time_end: int | None = None) -> QuerySequence:
        return super().with_created_timestamp(time_start, time_end)


class QueryTopic(_CatalogQuery):
    __slots__ = ()
    _scope = "topic"

    def with_user_metadata(self, key: str, **operator_kwargs: Any) -> QueryTopic:
        return super().with_user_metadata(key, **operator_kwargs)

    def with_name(self, name: str) -> QueryTopic:
        return super().with_name(name)

    def with_name_match(self, name: str) -> QueryTopic:
        return super().with_name_match(name)

    def with_ontology_tag(self, ontology_tag: str) -> QueryTopic:
        return self._with("ontology_tag", "eq", _text("ontology_tag", ontology_tag))

    def with_created_timestamp(self, time_start: int | None = None, time_end: int | None = None) -> QueryTopic:
        return super().with_created_timestamp(time_start, time_end)


class QueryOntologyCatalog:
    __slots__ = ("_expressions",)

    def __init__(self, *expressions: QueryExpression | _QueryExpression) -> None:
        self._expressions: list[QueryExpression] = []
        for expression in expressions:
            self.with_expression(expression)

    def with_expression(self, expr: QueryExpression | _QueryExpression) -> QueryOntologyCatalog:
        if isinstance(expr, QueryExpression) and expr._scope == "ontology":
            self._expressions.append(expr)
            return self
        if isinstance(expr, _QueryCatalogExpression):
            self._expressions.append(_sdk_expression(expr, "ontology"))
            return self
        raise TypeError(
            "Invalid expression type. Expected an expression of a .Q field, QueryableNumeric, "
            f"QueryableString or QueryableBool, but got '{type(expr).__name__}'."
        )

    def expressions(self) -> list[QueryExpression]:
        return list(self._expressions)

    def __repr__(self) -> str:
        return f"QueryOntologyCatalog({', '.join(map(repr, self._expressions))})"


QueryPart = (
    QuerySequence
    | QueryTopic
    | QueryOntologyCatalog
    | _sdk.QuerySequence
    | _sdk.QueryTopic
    | _sdk.QueryOntologyCatalog
)

_PARTS: tuple[tuple[type, str], ...] = (
    (QuerySequence, "sequence"),
    (QueryTopic, "topic"),
    (QueryOntologyCatalog, "ontology"),
    (_sdk.QuerySequence, "sequence"),
    (_sdk.QueryTopic, "topic"),
    (_sdk.QueryOntologyCatalog, "ontology"),
)


def _part_kind(part: Any) -> str:
    for kind, name in _PARTS:
        if isinstance(part, kind):
            return name
    raise TypeError(
        "a query part must be a QuerySequence, QueryTopic or QueryOntologyCatalog, "
        f"not {type(part).__name__}"
    )


class Query:
    __slots__ = ("_parts",)

    def __init__(self, *queries: QueryPart) -> None:
        self._parts: dict[str, Any] = {}
        self.append(*queries)

    def append(self, *queries: QueryPart) -> Query:
        kinds: list[str] = []
        for part in queries:
            kind = _part_kind(part)
            if kind in self._parts or kind in kinds:
                raise InvalidArgumentError(
                    f"Duplicate query type detected: '{type(part).__name__}'. "
                    "Multiple instances of the same type will override each other when encoded."
                )
            kinds.append(kind)
        self._parts.update(zip(kinds, queries))
        return self

    def __repr__(self) -> str:
        return f"Query({', '.join(map(repr, self._parts.values()))})"


def _own_expressions(part: Any, scope: str) -> list[QueryExpression]:
    if isinstance(part, (_CatalogQuery, QueryOntologyCatalog)):
        return part._expressions
    return [_sdk_expression(expression, scope) for expression in part.expressions()]


def _catalog_entries(part: Any, scope: str) -> list[tuple[str, str, Any]] | None:
    if part is None:
        return None
    return [(expression.key, expression.op, expression.value) for expression in _own_expressions(part, scope)]


def _data_entries(part: Any) -> list[tuple[str, str | None, str, Any]] | None:
    if part is None:
        return None
    return [
        (expression.key, expression.aggregator, expression.op, expression.value)
        for expression in _own_expressions(part, "ontology")
    ]


def _timeout(timeout: float | None) -> float | None:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError(f"timeout must be a number of seconds or None, not {type(timeout).__name__}")
    try:
        return float(timeout)
    except OverflowError:
        raise InvalidArgumentError("timeout too large") from None


def _dt(name: str, value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an int, not bool")
    try:
        number = operator.index(value)
    except TypeError:
        raise TypeError(f"{name} must be an int, not {type(value).__name__}") from None
    if not 0 <= number <= _U64_MAX:
        raise InvalidArgumentError(f"{name} must be between 0 and 2**64 - 1, got {_number(number)}")
    return number


def _cluster_dt(name: str, value: Any) -> int:
    if value is None:
        return _dt("QueryResponseItemTopic.DEFAULT_CLUSTERING_DT", QueryResponseItemTopic.DEFAULT_CLUSTERING_DT)
    return _dt(name, value)


def _clustering_map(clustering_map: Mapping[str, int] | None) -> dict[str, int]:
    if clustering_map is None:
        return {}
    if not isinstance(clustering_map, Mapping):
        raise TypeError(f"clustering_map must be a dict, not {type(clustering_map).__name__}")
    entries = {}
    for tag, dt in clustering_map.items():
        entries[_text("a clustering_map key", tag)] = _cluster_dt(f"clustering_map[{tag!r}]", dt)
    return entries


def _bounds(timestamp_range: Any) -> tuple[int | None, int | None]:
    if timestamp_range is None:
        return None, None
    try:
        start, end = timestamp_range.start, timestamp_range.end
    except AttributeError:
        raise TypeError(
            f"timestamp_range must be a TimestampRange, not {type(timestamp_range).__name__}"
        ) from None
    return _timestamp("timestamp_range.start", start), _timestamp("timestamp_range.end", end)


def _clusters(raw: list[tuple[int, int, int]]) -> list[TopicCluster]:
    return [TopicCluster(id=id, timerange=TimestampRange(start=start, end=end)) for id, start, end in raw]


def _handles(topics: Sequence[Any], what: str) -> list[_core.ResponseTopic]:
    handles = []
    for topic in topics:
        if not isinstance(topic, QueryResponseItemTopic):
            raise TypeError(f"{what} must hold QueryResponseItemTopic objects, not {type(topic).__name__}")
        handles.append(topic._core)
    return handles


def _intersect(
    topics: list[Any],
    intersect_dt_ns: int | None,
    clustering_map: Mapping[str, int] | None,
    override_clustering_dt_ns: int | None,
    timeout: float | None,
) -> list[TopicCluster]:
    handles = _handles(topics, "intersect")
    raw = _core.intersect_topics(
        handles,
        _dt("intersect_dt_ns", intersect_dt_ns),
        _cluster_dt("override_clustering_dt_ns", override_clustering_dt_ns),
        _clustering_map(clustering_map),
        _timeout(timeout),
    )
    return _clusters(raw)


@dataclass
class QueryResponseItemSequence:
    name: str


class QueryResponseItemTopic:
    __slots__ = ("_core", "locator", "ontology_tag", "name", "sequence_name")
    DEFAULT_CLUSTERING_DT: ClassVar[int] = 0

    def __init__(self, core: _core.ResponseTopic) -> None:
        self._core = core
        self.locator: str = core.locator
        self.ontology_tag: str = core.ontology_tag
        self.name: str = core.name
        self.sequence_name: str = core.sequence_name

    def clusterize(
        self,
        clustering_dt_ns: int | None = None,
        timestamp_range: TimestampRange | None = None,
        *,
        timeout: float | None = None,
    ) -> list[TopicCluster]:
        start, end = _bounds(timestamp_range)
        raw = self._core.clusterize(_cluster_dt("clustering_dt_ns", clustering_dt_ns), start, end, _timeout(timeout))
        return _clusters(raw)

    def intersect(
        self,
        *query_response_item_topics: QueryResponseItemTopic,
        intersect_dt_ns: int = 0,
        clustering_map: Mapping[str, int] | None = None,
        override_clustering_dt_ns: int | None = None,
        timeout: float | None = None,
    ) -> list[TopicCluster]:
        return _intersect(
            [self, *query_response_item_topics],
            intersect_dt_ns,
            clustering_map,
            override_clustering_dt_ns,
            timeout,
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, QueryResponseItemTopic):
            return NotImplemented
        return (
            self.locator == other.locator
            and self.ontology_tag == other.ontology_tag
            and self.name == other.name
            and self._core == other._core
        )

    def __repr__(self) -> str:
        return (
            f"QueryResponseItemTopic(locator={self.locator!r}, "
            f"ontology_tag={self.ontology_tag!r}, name={self.name!r})"
        )


class QueryResponseItem:
    __slots__ = ("sequence", "topics")

    def __init__(self, sequence: QueryResponseItemSequence, topics: list[QueryResponseItemTopic]) -> None:
        self.sequence = sequence
        self.topics = topics

    def clusterize_all(
        self,
        clustering_map: Mapping[str, int] | None = None,
        override_clustering_dt_ns: int | None = None,
        *,
        timeout: float | None = None,
    ) -> dict[str, list[TopicCluster]]:
        pairs = _core.clusterize_topics(
            _handles(self.topics, "topics"),
            _cluster_dt("override_clustering_dt_ns", override_clustering_dt_ns),
            _clustering_map(clustering_map),
            _timeout(timeout),
        )
        return {name: _clusters(raw) for name, raw in pairs}

    def intersect(
        self,
        *query_response_item: QueryResponseItem,
        intersect_dt_ns: int = 0,
        clustering_map: Mapping[str, int] | None = None,
        override_clustering_dt_ns: int | None = None,
        timeout: float | None = None,
    ) -> list[TopicCluster]:
        topics = list(self.topics)
        for item in query_response_item:
            if not isinstance(item, QueryResponseItem):
                raise TypeError(f"intersect takes QueryResponseItem objects, not {type(item).__name__}")
            topics.extend(item.topics)
        return _intersect(topics, intersect_dt_ns, clustering_map, override_clustering_dt_ns, timeout)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, QueryResponseItem):
            return NotImplemented
        return self.sequence == other.sequence and self.topics == other.topics

    def __repr__(self) -> str:
        return f"QueryResponseItem(sequence={self.sequence!r}, topics={self.topics!r})"


class QueryResponse:
    __slots__ = ("items",)

    def __init__(self, items: list[QueryResponseItem] | None = None) -> None:
        self.items: list[QueryResponseItem] = [] if items is None else list(items)

    def __len__(self) -> int:
        return len(self.items)

    def __iter__(self) -> Iterator[QueryResponseItem]:
        return iter(self.items)

    @overload
    def __getitem__(self, index: int) -> QueryResponseItem: ...

    @overload
    def __getitem__(self, index: slice) -> list[QueryResponseItem]: ...

    def __getitem__(self, index: int | slice) -> QueryResponseItem | list[QueryResponseItem]:
        return self.items[index]

    def is_empty(self) -> bool:
        return not self.items

    def to_query_sequence(self) -> QuerySequence:
        if not self.items:
            raise InvalidArgumentError("cannot build a QuerySequence from an empty response")
        names = sorted({item.sequence.name for item in self.items})
        return QuerySequence()._with("name", "in", names)

    def to_query_topic(self) -> QueryTopic:
        if not self.items:
            raise InvalidArgumentError("cannot build a QueryTopic from an empty response")
        names = sorted({topic.name for item in self.items for topic in item.topics})
        return QueryTopic()._with("name", "in", names)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, QueryResponse):
            return NotImplemented
        return self.items == other.items

    def __repr__(self) -> str:
        return f"QueryResponse(items={self.items!r})"


def run_query(
    core: _core.Client,
    queries: tuple[Any, ...],
    query: Query | _sdk.Query | None,
    timeout: float | None,
) -> QueryResponse:
    if queries and query is not None:
        raise InvalidArgumentError("pass the query parts or query=, not both")
    if len(queries) == 1 and isinstance(queries[0], (Query, _sdk.Query)):
        query = queries[0]
    elif queries:
        query = Query(*queries)
    elif query is None:
        raise InvalidArgumentError("Expected input queries or a 'Query' object")
    if isinstance(query, _sdk.Query):
        sdk_parts: list[Any] = list(query._queries)
        query = Query(*sdk_parts)
    if not isinstance(query, Query):
        raise TypeError(f"query must be a Query, not {type(query).__name__}")
    parts = query._parts
    items = core.query(
        _catalog_entries(parts.get("sequence"), "sequence"),
        _catalog_entries(parts.get("topic"), "topic"),
        _data_entries(parts.get("ontology")),
        _timeout(timeout),
    )
    return QueryResponse(
        [
            QueryResponseItem(
                QueryResponseItemSequence(name=sequence_name),
                [QueryResponseItemTopic(topic) for topic in topics],
            )
            for sequence_name, topics in items
        ]
    )
