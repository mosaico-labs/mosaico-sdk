import collections
import re
from collections.abc import Iterator
from typing import Any

import pytest
from mosaicolabs import IMU, RobotJoint
from mosaicolabs.models.core.serializable import _SCHEMA_REGISTRY
from mosaicolabs.proto.v1 import query_pb2
from mosaicolabs.query import builders as sdk
from mosaicolabs.query.expressions import _QueryCatalogExpression
from mosaicolabs.query.generation import api as qapi
from mosaicolabs.query.generation import mixins

import mosaico_rs as m
from mosaico_rs import Query, QueryOntologyCatalog, QuerySequence, QueryTopic

from .fake_flight import FakeServer, decode_query, fixed, query_body

SAMPLES = ("max", "min", "first", "last")
NUMERIC_AGGREGATORS = ("max", "min", "range", "count", "count_valid", "mean", "var", "std", "first", "last", "rate")
LIST_AGGREGATORS = ("max", "min", "range", "count", "rate")


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    fake.reply("query", fixed(query_body([])))
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server: FakeServer) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def sent(client: m.MosaicoClient, server: FakeServer, *parts: Any, **kwargs: Any) -> Any:
    before = len(server.bodies("query"))
    client.query(*parts, **kwargs)
    bodies = server.bodies("query")
    assert len(bodies) == before + 1
    return decode_query(bodies[-1])


def attempt(build: Any) -> Any:
    try:
        return build()
    except (TypeError, ValueError, AttributeError):
        return None


def scalar_cases(field: Any) -> list[Any]:
    if isinstance(field, mixins._QueryableBool):
        builds = [
            lambda: field.eq(True), lambda: field.eq(False), lambda: field.max().eq(True), lambda: field.min().eq(False),
        ]
    elif isinstance(field, mixins._QueryableString):
        builds = [
            lambda: field.eq("a"), lambda: field.match("a*"), lambda: field.lt("b"), lambda: field.leq("b"),
            lambda: field.gt("a"), lambda: field.geq("a"), lambda: field.in_("a", "b"),
            lambda: field.between("a", "b"), lambda: field.outside("a", "b"),
        ]
        builds += [lambda name=name: getattr(field, name)().eq("a") for name in SAMPLES]
        builds += [lambda name=name: getattr(field, name)().match("a*") for name in SAMPLES]
        builds += [lambda name=name: getattr(field, name)().gt(1) for name in ("count", "count_valid", "rate")]
    elif isinstance(field, mixins._QueryableNumeric):
        builds = [
            lambda: field.eq(2), lambda: field.neq(2), lambda: field.neq(2.5), lambda: field.lt(2.5),
            lambda: field.leq(2), lambda: field.gt(2), lambda: field.gt(2.5), lambda: field.geq(2.0),
            lambda: field.lt(3), lambda: field.in_(1, 2), lambda: field.between(1, 2),
            lambda: field.outside(1.5, 2.5), lambda: field.neq(2.0), lambda: field.gt(2.0),
            lambda: field.between(1.0, 2.0), lambda: field.in_(1.0, 2.0),
        ]
        builds += [lambda name=name: getattr(field, name)().gt(1.5) for name in NUMERIC_AGGREGATORS]
    else:
        return []
    return [expression for expression in map(attempt, builds) if expression is not None]


def list_cases(proxy: Any) -> list[Any]:
    cases = []
    for select in (lambda: proxy.any(), lambda: proxy.all(), lambda: proxy[0]):
        element = attempt(select)
        if element is not None:
            cases += scalar_cases(element)[:3]
    for name in LIST_AGGREGATORS:
        aggregated = attempt(lambda name=name: getattr(proxy, name)())
        if aggregated is not None:
            cases += [expression for expression in (attempt(lambda: aggregated.gt(1.5)), attempt(lambda: aggregated.eq("a"))) if expression]
    return cases


def flattened_cases(proxy: Any) -> list[Any]:
    cases = []
    for name in proxy.__schema__:
        child = attempt(lambda name=name: getattr(proxy, name))
        if isinstance(child, qapi._FlattenedField):
            cases += list_cases(child)
        elif isinstance(child, qapi._FlattenedProxy):
            cases += flattened_cases(child)
    return cases


def q_cases(node: Any) -> list[Any]:
    cases = []
    for name in node.__schema__:
        child = attempt(lambda name=name: getattr(node, name))
        if isinstance(child, qapi._QueryStructListProxy):
            for select in (lambda: child.any(), lambda: child.all(), lambda: child[0]):
                selected = attempt(select)
                if selected is not None:
                    cases += q_cases(selected)
            cases += flattened_cases(child)
        elif isinstance(child, qapi._QueryValueListProxy):
            cases += list_cases(child)
        elif isinstance(child, qapi._QueryProxy):
            cases += q_cases(child)
        elif child is not None:
            cases += scalar_cases(child)
    return cases


def to_integer(value: query_pb2.Value) -> None:
    if value.HasField("float") and value.float == int(value.float):
        value.integer = int(value.float)
    elif value.HasField("float_array") and all(v == int(v) for v in value.float_array.values):
        value.integer_array.values[:] = [int(v) for v in value.float_array.values]


def expected(predicate: query_pb2.OntologyPredicate) -> query_pb2.OntologyPredicate | None:
    result = query_pb2.OntologyPredicate()
    result.CopyFrom(predicate)
    condition = result.condition
    kind = condition.value.WhichOneof("kind")
    if result.HasField("aggregator"):
        name = query_pb2.Aggregator.Name(result.aggregator).removeprefix("AGGREGATOR_").lower()
        if kind == "boolean" or (kind == "text" and name not in SAMPLES):
            return None
        if condition.op == query_pb2.OPERATOR_MATCH and name not in SAMPLES:
            return None
        return result
    if result.field.split(".", 1)[1] == "timestamp_ns":
        to_integer(condition.value)
        kind = condition.value.WhichOneof("kind")
        if condition.value.HasField("integer") and condition.op in (query_pb2.OPERATOR_GT, query_pb2.OPERATOR_LT):
            step = 1 if condition.op == query_pb2.OPERATOR_GT else -1
            condition.op = query_pb2.OPERATOR_GE if step == 1 else query_pb2.OPERATOR_LE
            condition.value.integer += step
    if condition.op == query_pb2.OPERATOR_NE:
        if kind == "boolean" and "[!]" not in result.field:
            flipped = not condition.value.boolean
            condition.op = query_pb2.OPERATOR_EQ
            condition.value.boolean = flipped
        elif kind in ("integer", "text") or (kind == "float" and condition.value.float == condition.value.float):
            single = getattr(condition.value, kind)
            condition.op = query_pb2.OPERATOR_OUTSIDE
            array = getattr(condition.value, f"{kind}_array")
            array.values[:] = [single, single]
    return result


def test_q_expressions() -> None:
    catalog = QueryOntologyCatalog(IMU.Q.acceleration.x.gt(1.0)).with_expression(IMU.Q.acceleration.y.max().lt(3))
    first, second = catalog.expressions()
    assert (first.key, first.aggregator, first.op, first.value) == ("IMU.acceleration.x", None, "gt", 1.0)
    assert (second.key, second.aggregator, second.op, second.value) == ("IMU.acceleration.y", "max", "lt", 3)
    assert first.get_expr_tag() == "IMU"
    (listed,) = QueryOntologyCatalog(RobotJoint.Q.positions.any().between(0.0, 1.0)).expressions()
    assert (listed.key, listed.op, listed.value) == ("RobotJoint.positions[?]", "between", [0.0, 1.0])
    (whole,) = QueryOntologyCatalog(RobotJoint.Q.positions.max().gt(2.0)).expressions()
    assert (whole.key, whole.aggregator) == ("RobotJoint.positions", "max")


def test_q_wrong_kind() -> None:
    (topic_expression,) = sdk.QueryTopic().with_name("imu").expressions()
    with pytest.raises(TypeError, match="Invalid expression type"):
        QueryOntologyCatalog(topic_expression)
    with pytest.raises(m.InvalidArgumentError, match="unsupported operator"):
        QueryOntologyCatalog(_QueryCatalogExpression("IMU.acceleration.x", query_pb2.OPERATOR_UNSPECIFIED, 1.0))
    for aggregator in (query_pb2.AGGREGATOR_P50, query_pb2.AGGREGATOR_P90, query_pb2.AGGREGATOR_P99):
        with pytest.raises(m.InvalidArgumentError, match="unsupported aggregator"):
            QueryOntologyCatalog(_QueryCatalogExpression("IMU.acceleration.x", query_pb2.OPERATOR_GT, 1.0, aggregator))
    unset = _QueryCatalogExpression("IMU.acceleration.x", query_pb2.OPERATOR_GT, 1.0, query_pb2.AGGREGATOR_UNSPECIFIED)
    assert QueryOntologyCatalog(unset).expressions()[0].aggregator is None


def sdk_parts(api: Any) -> list[tuple[Any, ...]]:
    return [
        (
            api.QuerySequence().with_name("run").with_user_metadata("project.id", in_=[1, 2])
            .with_created_timestamp(time_start=10, time_end=20),
            api.QueryTopic().with_name_match("cam*").with_ontology_tag("IMU").with_user_metadata("rate", ex=True),
            api.QueryOntologyCatalog(
                IMU.Q.acceleration.x.neq(1.5), IMU.Q.timestamp_ns.gt(7), IMU.Q.acceleration.y.max().lt(3),
            ),
        ),
        (
            api.QuerySequence().with_name_match("run_*").with_user_metadata("owner", match="ann*"),
            api.QueryTopic().with_name("imu").with_created_timestamp(time_start=5).with_user_metadata("rate", ex=False),
        ),
    ]


def test_sdk_builders(client: m.MosaicoClient, server: FakeServer) -> None:
    for ours_parts, sdk_parts_ in zip(sdk_parts(m), sdk_parts(sdk)):
        ours = sent(client, server, *ours_parts)
        assert sent(client, server, *sdk_parts_) == ours
        assert sent(client, server, query=sdk.Query(*sdk_parts_)) == ours
        assert sent(client, server, sdk.Query(*sdk_parts_)) == ours
        assert sent(client, server, Query(*sdk_parts_)) == ours
        assert sent(client, server, ours_parts[0], *sdk_parts_[1:]) == ours
    first = sent(client, server, *sdk_parts(sdk)[0])
    assert first.ontology.predicates[0].condition.op == query_pb2.OPERATOR_OUTSIDE


def test_sdk_metadata(client: m.MosaicoClient, server: FakeServer) -> None:
    operators = {
        "eq": 1, "neq": "a", "lt": 2.5, "leq": 3, "gt": -1, "geq": 0, "between": [1, 2],
        "outside": [1.5, 2.5], "in_": ["a", "b"], "match": "a*", "ex": True,
    }
    for kind in ("QuerySequence", "QueryTopic"):
        for name, value in [*operators.items(), ("ex", False)]:
            ours = sent(client, server, getattr(m, kind)().with_user_metadata("k.v", **{name: value}))
            theirs = sent(client, server, getattr(sdk, kind)().with_user_metadata("k.v", **{name: value}))
            assert theirs == ours, (kind, name)


def test_sdk_builders_checked(client: m.MosaicoClient, server: FakeServer) -> None:
    with pytest.raises(m.InvalidArgumentError, match="Duplicate query type"):
        Query(QueryTopic(), sdk.QueryTopic())
    with pytest.raises(m.InvalidArgumentError, match="Duplicate query type"):
        client.query(QuerySequence(), sdk.QuerySequence())
    for part in (
        sdk.QueryTopic().with_user_metadata("tags", eq=["a", "b"]),
        sdk.QuerySequence().with_name_match(""),
        sdk.QueryOntologyCatalog(IMU.Q.acceleration.x.gt(2**63)),
    ):
        with pytest.raises(m.InvalidArgumentError):
            client.query(part)
    assert server.bodies("query") == []
    with pytest.raises(TypeError, match="query must be a Query"):
        client.query(query=sdk.QueryTopic())  # type: ignore[arg-type]


def categories(predicate: query_pb2.OntologyPredicate) -> list[str]:
    kind = predicate.condition.value.WhichOneof("kind")
    aggregated = predicate.HasField("aggregator")
    checks = {
        "any": "[?]" in predicate.field,
        "all": "[!]" in predicate.field,
        "index": "[0]" in predicate.field,
        "struct list": re.search(r"\]\.", predicate.field) is not None,
        "aggregated": aggregated,
        "aggregated text": aggregated and kind == "text",
        "aggregated list": aggregated and predicate.field.split(".", 1)[1] in LIST_FIELDS,
        "bool": kind == "boolean",
        "timestamp": predicate.field.endswith(".timestamp_ns"),
        "outside": predicate.condition.op == query_pb2.OPERATOR_OUTSIDE,
    }
    return [name for name, hit in checks.items() if hit]


LIST_FIELDS = {"acceleration.covariance", "positions", "names"}


def test_q_parity(client: m.MosaicoClient, server: FakeServer) -> None:
    total = refused = 0
    seen: collections.Counter[str] = collections.Counter()
    for tag, model in sorted(_SCHEMA_REGISTRY.items()):
        proxy = model.__dict__.get("Q")
        if proxy is None or not model.__module__.startswith("mosaicolabs."):
            continue
        cases = q_cases(proxy)
        assert cases, tag
        predicates = [case._to_predicate() for case in cases]
        wanted = [expected(predicate) for predicate in predicates]
        accepted = [case for case, want in zip(cases, wanted) if want is not None]
        got = list(sent(client, server, QueryOntologyCatalog(*accepted)).ontology.predicates)
        assert got == [want for want in wanted if want is not None], tag
        seen.update(name for predicate in got for name in categories(predicate))
        for case, want in zip(cases, wanted):
            if want is None:
                with pytest.raises(m.InvalidArgumentError, match="aggregator error"):
                    client.query(QueryOntologyCatalog(case))
                refused += 1
        total += len(cases)
    assert total > 5000
    assert 0 < refused < 100
    wanted_kinds = ("any", "all", "index", "struct list", "aggregated", "aggregated text", "aggregated list",
                    "bool", "timestamp", "outside")
    assert all(seen[name] > 10 for name in wanted_kinds), seen
