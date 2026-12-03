import sys
import threading
import time
from collections.abc import Callable, Iterator

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from mosaicolabs import IMU
from mosaicolabs.proto.v1 import query_pb2

import mosaico_rs as m
from mosaico_rs import (
    Query,
    QueryableBool,
    QueryableNumeric,
    QueryableString,
    QueryOntologyCatalog,
    QuerySequence,
    QueryTopic,
    TimestampRange,
    TopicCluster,
)

from .fake_flight import (
    FakeServer,
    cluster_body,
    decode_clusterize,
    decode_intersect,
    decode_query,
    failing,
    fixed,
    hang,
    query_body,
)

I64_MIN = -(2**63)
I64_MAX = 2**63 - 1
ACC_X = QueryableNumeric("IMU.acceleration.x")


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server: FakeServer) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def response(client: m.MosaicoClient, server: FakeServer, *parts: object) -> m.QueryResponse:
    server.reply("query", fixed(query_body([("run", [("run/imu", "IMU"), ("run/imu2", "IMU"), ("run/cam", "Image")])])))
    default = (QueryOntologyCatalog(ACC_X.gt(1.0), QueryableNumeric("Image.width").gt(5)),)
    return client.query(*parts or default)  # type: ignore[arg-type]


def test_part_twice() -> None:
    with pytest.raises(m.InvalidArgumentError, match="Duplicate query type detected: 'QuerySequence'"):
        Query(QuerySequence(), QuerySequence())
    query = Query(QueryTopic())
    with pytest.raises(m.InvalidArgumentError, match="Duplicate query type"):
        query.append(QuerySequence(), QueryTopic())
    assert list(query._parts) == ["topic"]
    with pytest.raises(TypeError, match="query part"):
        Query(ACC_X.gt(1.0))  # type: ignore[arg-type]


def test_key_twice() -> None:
    with pytest.raises(m.InvalidArgumentError, match="already contains the key 'name'"):
        QuerySequence().with_name("a").with_name_match("b*")
    with pytest.raises(m.InvalidArgumentError, match="already contains the key 'user_metadata.k'"):
        QueryTopic().with_user_metadata("k", eq=1).with_user_metadata("k", gt=0)
    QueryTopic().with_user_metadata("k", eq=1).with_user_metadata("j", eq="v").with_ontology_tag("IMU")
    QueryOntologyCatalog(ACC_X.gt(1.0), ACC_X.lt(5.0))


def test_field_value_types() -> None:
    frame_id = QueryableString("IMU.header.frame_id")
    rectify = QueryableBool("ROI.do_rectify")
    builds = (
        lambda: ACC_X.eq("1"),  # type: ignore[arg-type]
        lambda: ACC_X.gt(True),
        lambda: frame_id.eq(1),  # type: ignore[arg-type]
        lambda: rectify.eq(1),  # type: ignore[arg-type]
        lambda: frame_id.match(None),  # type: ignore[arg-type]
    )
    for build in builds:
        with pytest.raises(TypeError, match="Invalid type"):
            build()
    with pytest.raises(TypeError, match="All values must be of the same type"):
        ACC_X.in_(1, 2.0)
    with pytest.raises(TypeError, match="All values must be of the same type"):
        ACC_X.between(1, 2.0)
    with pytest.raises(m.InvalidArgumentError, match="at least one value"):
        ACC_X.in_()
    with pytest.raises(m.InvalidArgumentError, match="exactly two values"):
        ACC_X.between(1.0)
    with pytest.raises(m.InvalidArgumentError, match="first value less than"):
        ACC_X.outside(2.0, 1.0)
    assert ACC_X.between([1.0, 2.0]).value == [1.0, 2.0]
    assert ACC_X.in_([1, 2]).value == [1, 2]
    assert ACC_X.in_(3).value == [3]
    expression = QueryableString("IMU.header.frame_id").max().geq("a")
    assert (expression.key, expression.aggregator, expression.op, expression.value) == (
        "IMU.header.frame_id", "max", "geq", "a")


def test_field_aggregators() -> None:
    with pytest.raises(TypeError, match=r"already aggregated with 'max\(\)'"):
        ACC_X.max().min()
    with pytest.raises(TypeError, match="not supported on list elements"):
        QueryableNumeric("IMU.acceleration.covariance[?]").mean()
    counted = QueryableString("IMU.header.frame_id").count()
    assert isinstance(counted, QueryableNumeric)
    assert counted.gt(100).aggregator == "count"
    assert isinstance(QueryableBool("ROI.do_rectify").min(), QueryableBool)
    with pytest.raises(TypeError, match="Invalid type"):
        QueryableBool("ROI.do_rectify").max().eq("x")  # type: ignore[arg-type]


def test_unknown_operator() -> None:
    with pytest.raises(AttributeError, match="object has no operator 'lt'"):
        QueryableBool("ROI.do_rectify").lt  # noqa: B018
    with pytest.raises(AttributeError, match="object has no operator 'match'"):
        ACC_X.match  # noqa: B018
    with pytest.raises(AttributeError, match="object has no operator 'badaggr'"):
        ACC_X.badaggr()  # type: ignore[attr-defined]
    with pytest.raises(AttributeError, match="has no operator 'like'"):
        QuerySequence().with_user_metadata("k", like="x")
    with pytest.raises(m.InvalidArgumentError, match="unknown query operator 'in_'"):
        m.QueryExpression("IMU.acceleration.x", "in_", [1.0])
    with pytest.raises(m.InvalidArgumentError, match="unknown aggregator 'avg'"):
        m.QueryExpression("IMU.acceleration.x", "gt", 1.0, "avg")


def test_metadata_operators() -> None:
    with pytest.raises(m.InvalidArgumentError, match="exactly one operator"):
        QuerySequence().with_user_metadata("k")
    with pytest.raises(m.InvalidArgumentError, match="exactly one operator"):
        QuerySequence().with_user_metadata("k", eq=1, gt=0)
    with pytest.raises(TypeError, match="Invalid type"):
        QuerySequence().with_user_metadata("k", lt=True)
    with pytest.raises(TypeError, match="Invalid type"):
        QuerySequence().with_user_metadata("k", ex="yes")
    keys = [e.key for e in QuerySequence().with_user_metadata(1, eq=1).expressions()]  # type: ignore[arg-type]
    assert keys == ["user_metadata.1"]
    entries = (
        QueryTopic()
        .with_user_metadata("a", ex=True)
        .with_user_metadata("b", ex=False)
        .with_user_metadata("c", in_=["x", "y"])
        .with_user_metadata("d", between=(1, 2))
        .with_user_metadata("e", in_=5)
        .expressions()
    )
    assert [(e.key, e.op, e.value) for e in entries] == [
        ("user_metadata.a", "ex", None),
        ("user_metadata.b", "nex", None),
        ("user_metadata.c", "in", ["x", "y"]),
        ("user_metadata.d", "between", [1, 2]),
        ("user_metadata.e", "in", [5]),
    ]


def test_created_timestamp() -> None:
    def entry(part: QuerySequence) -> tuple[str, object]:
        (expression,) = part.expressions()
        return expression.op, expression.value

    with pytest.raises(m.InvalidArgumentError, match="mandatory"):
        QuerySequence().with_created_timestamp()
    assert entry(QuerySequence().with_created_timestamp(time_start=5)) == ("geq", 5)
    assert entry(QuerySequence().with_created_timestamp(time_end=5)) == ("leq", 5)
    assert entry(QuerySequence().with_created_timestamp(0)) == ("geq", 0)
    assert entry(QuerySequence().with_created_timestamp(3, 3)) == ("between", [3, 3])
    with pytest.raises(m.InvalidArgumentError, match="less than"):
        QuerySequence().with_created_timestamp(4, 3)
    with pytest.raises(TypeError, match="time_start must be an int"):
        QueryTopic().with_created_timestamp(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="not bool"):
        QueryTopic().with_created_timestamp(True)


def test_catalog_expression_type() -> None:
    with pytest.raises(TypeError, match="Invalid expression type"):
        QueryOntologyCatalog().with_expression("IMU.acceleration.x > 1")  # type: ignore[arg-type]
    assert QueryOntologyCatalog(IMU.Q.acceleration.x.gt(1.0)).expressions()[0].key == "IMU.acceleration.x"
    (entry,) = QuerySequence().with_name("a").expressions()
    with pytest.raises(TypeError, match="Invalid expression type"):
        QueryOntologyCatalog(entry)


def test_query_arguments(client: m.MosaicoClient) -> None:
    with pytest.raises(m.InvalidArgumentError, match="Expected input queries"):
        client.query()
    with pytest.raises(m.InvalidArgumentError, match="not both"):
        client.query(QueryTopic(), query=Query())
    with pytest.raises(TypeError, match="query part"):
        client.query("topic")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="query must be a Query"):
        client.query(query=QueryTopic())  # type: ignore[arg-type]


def test_request_rewrites(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("query", fixed(query_body([])))
    client.query(
        QuerySequence().with_name("/run").with_created_timestamp(10, 20),
        QueryTopic().with_name_match("cam*").with_user_metadata("robot.id", in_=[1, 2]),
        QueryOntologyCatalog(ACC_X.neq(1.5), QueryableNumeric("IMU.timestamp_ns").gt(7), ACC_X.max().lt(3)),
    )
    sent = decode_query(server.bodies("query")[-1])
    assert sent.sequence.name.value.text == "run"
    assert sent.sequence.created_at_ns.op == query_pb2.OPERATOR_BETWEEN
    assert list(sent.sequence.created_at_ns.value.integer_array.values) == [10, 20]
    assert sent.topic.name.op == query_pb2.OPERATOR_MATCH
    assert sent.topic.name.value.text == "/cam*"
    assert list(sent.topic.user_metadata["robot.id"].value.integer_array.values) == [1, 2]
    neq, strict, aggregated = sent.ontology.predicates
    assert (neq.condition.op, neq.condition.value.float) == (query_pb2.OPERATOR_NE, 1.5)
    assert (strict.condition.op, strict.condition.value.integer) == (query_pb2.OPERATOR_GE, 8)
    assert aggregated.aggregator == query_pb2.AGGREGATOR_MAX


def test_core_checks(client: m.MosaicoClient, server: FakeServer) -> None:
    for parts in (
        (QueryOntologyCatalog(QueryableNumeric("IMU..x").gt(1.0)),),
        (QuerySequence().with_user_metadata("k", in_=list(range(51))),),
        (QuerySequence().with_user_metadata("a--b", eq=1),),
        (QuerySequence().with_user_metadata("k", eq=[1, 2]),),
        (QueryTopic().with_name_match(""),),
        (QueryOntologyCatalog(ACC_X.gt(2**63)),),
    ):
        with pytest.raises(m.InvalidArgumentError):
            client.query(*parts)
    assert server.bodies("query") == []


def test_nothing_sent(client: m.MosaicoClient, server: FakeServer) -> None:
    assert client.query(Query()).is_empty()
    assert len(client.query(QuerySequence(), QueryOntologyCatalog())) == 0
    assert server.bodies("query") == []


def test_response_sorted(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("query", fixed(query_body([("seq_b", [("seq_b/z", "IMU"), ("/seq_b/a", "IMU")]), ("seq_a", [])])))
    result = client.query(QueryTopic().with_ontology_tag("IMU"))
    assert [item.sequence.name for item in result] == ["seq_a", "seq_b"]
    assert [(t.name, t.locator, t.ontology_tag) for t in result[1].topics] == [
        ("/a", "seq_b/a", "IMU"), ("/z", "seq_b/z", "IMU")]
    assert result[0].sequence == m.QueryResponseItemSequence(name="seq_a")
    assert [item.sequence.name for item in result[0:5]] == ["seq_a", "seq_b"]
    assert len(result) == 2 and not result.is_empty() and bool(result)


def test_response_conversions(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("query", fixed(query_body([("b", [("b/imu", "IMU")]), ("a", [("a/imu", "IMU"), ("a/cam", "Image")])])))
    result = client.query(QueryTopic().with_ontology_tag("IMU"))
    (sequences,) = result.to_query_sequence().expressions()
    assert (sequences.key, sequences.op, sequences.value) == ("name", "in", ["a", "b"])
    (topics,) = result.to_query_topic().expressions()
    assert topics.value == ["/cam", "/imu"]
    with pytest.raises(m.InvalidArgumentError, match="already contains the key 'name'"):
        result.to_query_topic().with_name("x")
    empty = m.QueryResponse()
    with pytest.raises(m.InvalidArgumentError, match="empty response"):
        empty.to_query_sequence()


def test_clusterize_request(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server, QueryOntologyCatalog(ACC_X.gt(1.0), ACC_X.max().lt(9.0),
                                                           QueryableNumeric("Image.width").gt(5)))
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 5, 9), cluster_body(1, None, None)))
    imu = result[0].topics[1]
    assert imu.name == "/imu"
    clusters = imu.clusterize(25, TimestampRange(start=3, end=100))
    assert clusters == [
        TopicCluster(id=0, timerange=TimestampRange(start=5, end=9)),
        TopicCluster(id=1, timerange=TimestampRange(start=I64_MIN, end=I64_MAX)),
    ]
    sent = decode_clusterize(server.bodies("topic_filter_clusterize")[-1])
    assert (sent.locator, sent.clustering_dt_ns) == ("run/imu", 25)
    assert [p.field for p in sent.ontology.predicates] == ["IMU.acceleration.x"]
    assert (sent.timestamp_range.start_ns, sent.timestamp_range.end_ns) == (3, 100)
    imu.clusterize()
    sent = decode_clusterize(server.bodies("topic_filter_clusterize")[-1])
    assert sent.clustering_dt_ns == 0 and not sent.HasField("timestamp_range")


def test_clusterize_refused(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server, QueryOntologyCatalog(ACC_X.max().lt(9.0)))
    with pytest.raises(m.InvalidArgumentError):
        result[0].topics[0].clusterize()
    with pytest.raises(m.InvalidArgumentError):
        result[0].topics[1].clusterize(timestamp_range=TimestampRange(start=5, end=5))
    with pytest.raises(m.InvalidArgumentError, match="between 0 and"):
        result[0].topics[1].clusterize(-1)
    with pytest.raises(TypeError, match="clustering_dt_ns must be an int"):
        result[0].topics[1].clusterize(1.5)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="timestamp_range must be a TimestampRange"):
        result[0].topics[1].clusterize(0, (1, 2))  # type: ignore[arg-type]
    assert server.bodies("topic_filter_clusterize") == []


def test_cluster_unfinalized(client: m.MosaicoClient, server: FakeServer) -> None:
    item = response(client, server)[0]
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    server.reply("topic_filter_intersect", fixed(cluster_body(0, 1, 2)))
    server.writing.add("run/imu")
    imu, imu2 = (next(t for t in item.topics if t.name == name) for name in ("/imu", "/imu2"))
    still = "topic 'run/imu' is still being written"
    with pytest.raises(m.InvalidArgumentError, match=still):
        imu.clusterize()
    with pytest.raises(m.InvalidArgumentError, match=still):
        item.clusterize_all()
    with pytest.raises(m.InvalidArgumentError, match=still):
        imu2.intersect(imu)
    assert server.bodies("topic_filter_clusterize") == server.bodies("topic_filter_intersect") == []
    assert imu2.clusterize() == [TopicCluster(id=0, timerange=TimestampRange(start=1, end=2))]


def test_clusterize_all_map(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server, QueryOntologyCatalog(ACC_X.gt(1.0), QueryableNumeric("Image.width").gt(5)))
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    clusters = result[0].clusterize_all({"Image": 7}, override_clustering_dt_ns=3)
    assert list(clusters) == ["/cam", "/imu", "/imu2"]
    assert clusters["/imu"] == [TopicCluster(id=0, timerange=TimestampRange(start=1, end=2))]
    sent = {decode_clusterize(body).locator: decode_clusterize(body).clustering_dt_ns
            for body in server.bodies("topic_filter_clusterize")}
    assert sent == {"run/cam": 7, "run/imu": 3, "run/imu2": 3}
    with pytest.raises(m.InvalidArgumentError, match="between 0 and"):
        result[0].clusterize_all({"IMU": -1})
    with pytest.raises(TypeError, match="clustering_map must be a dict"):
        result[0].clusterize_all([("IMU", 1)])  # type: ignore[arg-type]


def test_clusterize_all_filtered(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server)
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    item = result[0]
    item.topics = [topic for topic in item.topics if topic.name == "/imu2"]
    assert list(item.clusterize_all()) == ["/imu2"]
    assert [decode_clusterize(body).locator for body in server.bodies("topic_filter_clusterize")] == ["run/imu2"]
    item.topics = []
    assert item.clusterize_all() == {}


def test_intersect_request(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server)
    server.reply("topic_filter_intersect", fixed(cluster_body(0, 4, 6)))
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    _, imu, imu2 = result[0].topics
    assert imu2.intersect(imu, imu2, intersect_dt_ns=5, clustering_map={"IMU": 2}) == [
        TopicCluster(id=0, timerange=TimestampRange(start=4, end=6))]
    sent = decode_intersect(server.bodies("topic_filter_intersect")[-1])
    assert [(t.locator, t.clustering_dt_ns) for t in sent.topics] == [("run/imu", 2), ("run/imu2", 2)]
    assert sent.intersect_dt_ns == 5
    assert imu.intersect(imu) == [TopicCluster(id=0, timerange=TimestampRange(start=1, end=2))]
    assert len(server.bodies("topic_filter_intersect")) == 1
    result[0].intersect(override_clustering_dt_ns=9)
    sent = decode_intersect(server.bodies("topic_filter_intersect")[-1])
    assert [t.locator for t in sent.topics] == ["run/cam", "run/imu", "run/imu2"]
    assert [t.clustering_dt_ns for t in sent.topics] == [9, 9, 9]


def test_clustering_default(client: m.MosaicoClient, server: FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    result = response(client, server)
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    server.reply("topic_filter_intersect", fixed(cluster_body(0, 4, 6)))
    monkeypatch.setattr(m.QueryResponseItemTopic, "DEFAULT_CLUSTERING_DT", 25)
    _, imu, imu2 = result[0].topics
    imu.clusterize()
    assert decode_clusterize(server.bodies("topic_filter_clusterize")[-1]).clustering_dt_ns == 25
    result[0].clusterize_all({"Image": 7})
    sent = {decode_clusterize(body).locator: decode_clusterize(body).clustering_dt_ns
            for body in server.bodies("topic_filter_clusterize")[1:]}
    assert sent == {"run/cam": 7, "run/imu": 25, "run/imu2": 25}
    imu.intersect(imu2)
    assert [t.clustering_dt_ns for t in decode_intersect(server.bodies("topic_filter_intersect")[-1]).topics] == [25, 25]
    imu.intersect(imu2, override_clustering_dt_ns=0)
    assert [t.clustering_dt_ns for t in decode_intersect(server.bodies("topic_filter_intersect")[-1]).topics] == [0, 0]
    monkeypatch.setattr(m.QueryResponseItemTopic, "DEFAULT_CLUSTERING_DT", -1)
    with pytest.raises(m.InvalidArgumentError, match="DEFAULT_CLUSTERING_DT"):
        imu.clusterize()


def test_intersect_refused(client: m.MosaicoClient, server: FakeServer) -> None:
    result = response(client, server)
    server.reply("query", fixed(query_body([("other", [("other/imu", "IMU")])])))
    other = client.query(QueryOntologyCatalog(ACC_X.gt(1.0)))
    with pytest.raises(m.InvalidArgumentError, match="must belong to sequence"):
        result[0].topics[1].intersect(other[0].topics[0])
    with pytest.raises(m.InvalidArgumentError, match="must belong to sequence"):
        result[0].intersect(other[0])
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as second:
        server.reply("query", fixed(query_body([("run", [("run/imu", "IMU")])])))
        foreign = second.query(QueryOntologyCatalog(ACC_X.gt(1.0)))
        with pytest.raises(m.InvalidArgumentError, match="another client"):
            result[0].topics[1].intersect(foreign[0].topics[0])
    with pytest.raises(TypeError, match="QueryResponseItemTopic"):
        result[0].topics[1].intersect("run/imu")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="QueryResponseItem objects"):
        result[0].intersect(result[0].topics[0])  # type: ignore[arg-type]
    result[0].topics = []
    with pytest.raises(m.InvalidArgumentError, match="at least one topic"):
        result[0].intersect()
    assert server.bodies("topic_filter_intersect") == []


def test_predicates_kept(client: m.MosaicoClient, server: FakeServer) -> None:
    catalog = QueryOntologyCatalog(ACC_X.gt(1.0))
    result = response(client, server, catalog)
    catalog.with_expression(ACC_X.lt(2.0))
    server.reply("topic_filter_clusterize", fixed())
    assert result[0].topics[1].clusterize() == []
    sent = decode_clusterize(server.bodies("topic_filter_clusterize")[-1])
    assert len(sent.ontology.predicates) == 1


def test_server_errors(client: m.MosaicoClient, server: FakeServer) -> None:
    for error, kind in (
        (pa.ArrowInvalid("bad filter"), m.InvalidArgumentError),
        (fl.FlightServerError("boom"), m.ServerError),
        (fl.FlightUnauthorizedError("denied"), m.PermissionDeniedError),
    ):
        server.reply("query", failing(error))
        with pytest.raises(kind, match=str(error).split(".")[0]):
            client.query(QueryTopic().with_name("imu"))
    result = response(client, server)
    server.reply("topic_filter_clusterize", failing(pa.ArrowInvalid("unexpected aggregator")))
    with pytest.raises(m.InvalidArgumentError, match="topic 'run/imu'.*unexpected aggregator"):
        result[0].topics[1].clusterize()


def test_query_timeout(client: m.MosaicoClient, server: FakeServer) -> None:
    assert issubclass(m.QueryTimeoutError, TimeoutError) and issubclass(m.QueryTimeoutError, m.MosaicoError)
    server.reply("query", hang(3.0))
    started = time.perf_counter()
    with pytest.raises(m.QueryTimeoutError, match="query timed out after 0.2 s"):
        client.query(QueryTopic().with_name("imu"), timeout=0.2)
    assert time.perf_counter() - started < 1.5
    result = response(client, server)
    server.reply("topic_filter_clusterize", hang(3.0, [cluster_body(0, 1, 2)]))
    with pytest.raises(m.QueryTimeoutError, match="clusterize of topic 'run/imu' timed out"):
        result[0].topics[1].clusterize(timeout=0.2)
    with pytest.raises(m.QueryTimeoutError, match="clusterize_all timed out"):
        result[0].clusterize_all(timeout=0.2)
    server.reply("topic_filter_intersect", hang(3.0))
    with pytest.raises(m.QueryTimeoutError, match="intersect timed out"):
        result[0].intersect(timeout=0.2)
    server.reply("topic_filter_clusterize", fixed(cluster_body(0, 1, 2)))
    assert len(result[0].topics[1].clusterize(timeout=5)) == 1


def test_timeout_values(client: m.MosaicoClient, server: FakeServer) -> None:
    for timeout in (0, -1, float("nan"), float("inf")):
        with pytest.raises(m.InvalidArgumentError, match="timeout"):
            client.query(QueryTopic().with_name("imu"), timeout=timeout)
    with pytest.raises(TypeError, match="timeout must be a number"):
        client.query(QueryTopic().with_name("imu"), timeout="1")  # type: ignore[arg-type]
    for timeout in (10**400, 2**1024, 1.9e19):
        with pytest.raises(m.InvalidArgumentError, match="timeout too large"):
            client.query(QueryTopic().with_name("imu"), timeout=timeout)
    assert server.bodies("query") == []


def test_closed_client(server: FakeServer) -> None:
    c = m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3)
    result = response(c, server)
    c.close()
    with pytest.raises(m.StreamClosedError):
        c.query(QueryTopic().with_name("imu"))
    with pytest.raises(m.StreamClosedError):
        result[0].topics[1].clusterize(0, TimestampRange(start=9, end=1))
    with pytest.raises(m.StreamClosedError):
        result[0].clusterize_all()
    with pytest.raises(m.StreamClosedError):
        result[0].intersect()


def test_close_during_call(server: FakeServer) -> None:
    c = m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3)
    server.reply("query", hang(5.0))
    timer = threading.Timer(0.3, c.close)
    timer.start()
    started = time.perf_counter()
    with pytest.raises(m.StreamClosedError):
        c.query(QueryTopic().with_name("imu"))
    assert time.perf_counter() - started < 2.0
    timer.join()


def test_concurrent_queries(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("query", hang(0.5, [query_body([("run", [("run/imu", "IMU")])])]))
    results: list[int] = []
    threads = [threading.Thread(target=lambda: results.append(len(client.query(QueryTopic().with_name("imu")))))
               for _ in range(8)]
    started = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results == [1] * 8
    assert time.perf_counter() - started < 3.0


def test_values_unprintable(client: m.MosaicoClient, server: FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    class Bad:
        def __str__(self) -> str:
            raise RuntimeError("no str")

    seen: list[object] = []
    monkeypatch.setattr(sys, "unraisablehook", seen.append)
    with pytest.raises(m.InvalidArgumentError, match="integer outside the int64 range"):
        client.query(QueryOntologyCatalog(ACC_X.gt(10**5000)))
    with pytest.raises(TypeError, match="Unsupported query value$"):
        client.query(QueryTopic().with_user_metadata("k", in_=[Bad(), Bad()]))
    with pytest.raises(m.InvalidArgumentError, match="an integer of 16610 bits"):
        response(client, server)[0].topics[1].clusterize(10**5000)
    assert seen == []
    assert server.bodies("query") == [server.bodies("query")[0]]


def test_clusterize_all_duplicates(client: m.MosaicoClient, server: FakeServer) -> None:
    server.reply("query", fixed(query_body([("a", [("a/imu", "IMU")]), ("b", [("b/imu", "IMU")])])))
    result = client.query(QueryOntologyCatalog(ACC_X.gt(1.0)))
    a, b = result[0].topics[0], result[1].topics[0]

    def reply(slow: str) -> Callable[[bytes], list[bytes]]:
        def answer(body: bytes) -> list[bytes]:
            locator = decode_clusterize(body).locator
            if locator == slow:
                time.sleep(0.3)
            return [cluster_body(1 if locator == "a/imu" else 2, 0, 1)]

        return answer

    for slow in ("a/imu", "b/imu"):
        server.reply("topic_filter_clusterize", reply(slow))
        for order, kept in (([a, b], 2), ([b, a], 1)):
            item = m.QueryResponseItem(m.QueryResponseItemSequence("a"), order)
            assert item.clusterize_all()["/imu"][0].id == kept


def test_response_equality(client: m.MosaicoClient, server: FakeServer) -> None:
    first, again = response(client, server), response(client, server)
    assert first == again and first[0] == again[0] and first[0].topics[1] == again[0].topics[1]
    assert m.QueryResponse(first.items) == first
    assert first[0].topics[0] != first[0].topics[1]
    other = response(client, server, QueryOntologyCatalog(ACC_X.lt(1.0), QueryableNumeric("Image.width").gt(5)))
    assert first[0].topics[1] != other[0].topics[1] and first != other
    assert first[0].topics[0] == other[0].topics[0]
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as second:
        assert response(second, server) != first
    assert first != "run" and first[0].topics[1] != "run/imu"
    with pytest.raises(TypeError, match="unhashable"):
        hash(first[0].topics[1])
    assert m.QueryResponseItemTopic.DEFAULT_CLUSTERING_DT == 0
    assert ACC_X.gt(1.0).get_expr_tag() == "IMU"


def test_string_list_forms() -> None:
    field = QueryableString("IMU.header.frame_id")
    for expression in (field.in_(["a", "b"]), field.between(["a", "b"]), field.outside(("a", "b"))):
        assert expression.value == ["a", "b"]
