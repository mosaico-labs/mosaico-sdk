import time
import uuid
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any

import mosaicolabs as S
import pyarrow as pa
import pytest
from mosaicolabs import IMU, RobotJoint
from mosaicolabs.query.topic_cluster import TimestampRange

import mosaico_rs as m

from .conftest import PAYLOAD, PORT, STEP_NS, T0, Proxy, imu_rows, timestamps

N = 200
JOINTS = pa.schema(list(RobotJoint.__msco_pyarrow_struct__))
Build = Callable[[Any], tuple[Any, ...]]


def ts(i: int) -> int:
    return T0 + i * STEP_NS


def imu_batch(sign: float) -> pa.RecordBatch:
    rows = imu_rows(0, N)
    for row in rows:
        row["acceleration"]["x"] *= sign  # type: ignore[index]
    return pa.RecordBatch.from_pylist(rows, schema=PAYLOAD)


def joint_batch() -> pa.RecordBatch:
    rows = [
        {"names": ["j0", "j1"], "positions": [float(i), float(-i)], "velocities": [0.0, 0.5], "efforts": [1.0, 2.0]}
        for i in range(N)
    ]
    return pa.RecordBatch.from_pylist(rows, schema=JOINTS)


@pytest.fixture(scope="module")
def data(client: m.MosaicoClient) -> Iterator[dict[str, Any]]:
    prefix = f"pyq_{uuid.uuid4().hex[:10]}"
    a, b = f"{prefix}_a", f"{prefix}_b"
    try:
        with client.sequence_create(a, {"project": {"id": 7}, "owner": "ann", "score": 1.5}) as seq:
            seq.topic_create("/imu", {"rate": 100, "sensor": {"model": "bmi"}}, IMU).push_batch(
                timestamps(0, N), imu_batch(1.0)
            )
            seq.topic_create("/joints", {"rate": 50}, RobotJoint).push_batch(timestamps(0, N), joint_batch())
        with client.sequence_create(b, {"project": {"id": 8}, "owner": "bob"}) as seq:
            seq.topic_create("/imu", {"rate": 200}, IMU).push_batch(timestamps(0, N), imu_batch(-1.0))
        created = {name: client.sequence_handler(name).created_timestamp for name in (a, b)}
        yield {"prefix": prefix, "a": a, "b": b, "created": created}
    finally:
        for name in (a, b):
            try:
                client.sequence_delete(name)
            except m.MosaicoError:
                pass


@pytest.fixture(scope="module")
def sdk(client: m.MosaicoClient) -> Iterator[Any]:
    with S.MosaicoClient.connect("localhost", PORT) as c:
        yield c


def shape(response: Any) -> list[tuple[str, list[str]]]:
    if response is None:
        return []
    return sorted((item.sequence.name, sorted(t.name for t in item.topics)) for item in response)


def spans(clusters: list[Any]) -> list[tuple[int, int]]:
    return [(c.timerange.start, c.timerange.end) for c in clusters]


def topics(response: Any) -> dict[str, Any]:
    return {f"{item.sequence.name}{t.name}": t for item in response for t in item.topics}


def check(client: m.MosaicoClient, sdk: Any, cases: list[tuple[str, Build, list[Any], str | None]]) -> None:
    for label, build, truth, differs in cases:
        ours = shape(client.query(*build(m)))
        assert ours == truth, label
        theirs = shape(sdk.query(*build(S)))
        if differs is None:
            assert theirs == truth, label
        else:
            assert theirs != truth, f"{label}: today's SDK now agrees ({differs})"


def test_catalog_queries(client: m.MosaicoClient, sdk: Any, data: dict[str, Any]) -> None:
    a, b, prefix, created = data["a"], data["b"], data["prefix"], data["created"]
    both = lambda A: A.QuerySequence().with_name_match(f"{prefix}_*")
    meta = lambda A, **kw: (both(A).with_user_metadata(next(iter(kw)), **kw[next(iter(kw))]),)
    full_a, full_b = (a, ["/imu", "/joints"]), (b, ["/imu"])
    imu_ab = [(a, ["/imu"]), (b, ["/imu"])]
    check(client, sdk, [
        ("seq name", lambda A: (A.QuerySequence().with_name(a),), [full_a], None),
        ("seq match", lambda A: (both(A),), [full_a, full_b], None),
        ("meta eq", lambda A: meta(A, **{"project.id": {"eq": 7}}), [full_a], None),
        ("meta gt", lambda A: meta(A, **{"project.id": {"gt": 7}}), [full_b], None),
        ("meta in", lambda A: meta(A, **{"project.id": {"in_": [7, 8]}}), [full_a, full_b], None),
        ("meta between", lambda A: meta(A, **{"project.id": {"between": [8, 9]}}), [full_b], None),
        ("meta match", lambda A: meta(A, **{"owner": {"match": "an*"}}), [full_a], None),
        ("meta neq", lambda A: meta(A, **{"owner": {"neq": "ann"}}), [full_b], None),
        ("meta ex", lambda A: meta(A, score={"ex": True}), [full_a], None),
        ("meta nex", lambda A: meta(A, score={"ex": False}), [full_b], None),
        ("created start", lambda A: (both(A).with_created_timestamp(time_start=created[b]),), [full_b], None),
        ("created end", lambda A: (both(A).with_created_timestamp(time_end=created[b] - 1),), [full_a], None),
        ("topic name", lambda A: (both(A), A.QueryTopic().with_name("/imu")), imu_ab, None),
        ("topic no slash", lambda A: (both(A), A.QueryTopic().with_name("imu")), imu_ab, "names"),
        ("topic match", lambda A: (both(A), A.QueryTopic().with_name_match("/j*")), [(a, ["/joints"])], None),
        ("topic match no slash", lambda A: (both(A), A.QueryTopic().with_name_match("j*")), [(a, ["/joints"])], "names"),
        ("topic tag", lambda A: (both(A), A.QueryTopic().with_ontology_tag("RobotJoint")), [(a, ["/joints"])], None),
        ("topic meta", lambda A: (both(A), A.QueryTopic().with_user_metadata("rate", geq=100)), imu_ab, None),
        ("topic meta nested", lambda A: (both(A), A.QueryTopic().with_user_metadata("sensor.model", eq="bmi")), [(a, ["/imu"])], None),
        ("topic created", lambda A: (both(A), A.QueryTopic().with_created_timestamp(time_start=created[b])), [(b, ["/imu"])], None),
        ("nothing", lambda A: (A.QuerySequence().with_name(f"{prefix}_none"),), [], None),
    ])


def test_data_queries(client: m.MosaicoClient, sdk: Any, data: dict[str, Any]) -> None:
    a, b, prefix = data["a"], data["b"], data["prefix"]

    def on(*expressions: Any) -> Build:
        return lambda A: (
            A.QuerySequence().with_name_match(f"{prefix}_*"),
            A.QueryOntologyCatalog(*(e(A) if callable(e) else e for e in expressions)),
        )

    imu_a, imu_b, joints = [(a, ["/imu"])], [(b, ["/imu"])], [(a, ["/joints"])]
    imu_ab = [(a, ["/imu"]), (b, ["/imu"])]
    x = IMU.Q.acceleration.x
    check(client, sdk, [
        ("gt", on(x.gt(150.0)), imu_a, None),
        ("lt by path", on(lambda A: A.QueryableNumeric("IMU.acceleration.x").lt(-150.0)), imu_b, None),
        ("between", on(x.between(-5.0, 5.0)), imu_ab, None),
        ("outside", on(x.outside(-300.0, 300.0)), [], None),
        ("in", on(x.in_(3.0, 4.0)), imu_a, None),
        ("eq", on(x.eq(5.0)), imu_a, None),
        ("neq", on(x.neq(3.0)), imu_ab, None),
        ("ts gt", on(IMU.Q.timestamp_ns.gt(ts(N - 1) - 1)), imu_ab, "ts_strict"),
        ("ts lt", on(IMU.Q.timestamp_ns.lt(ts(0) + 1)), imu_ab, "ts_strict"),
        ("ts geq", on(IMU.Q.timestamp_ns.geq(ts(N - 1))), imu_ab, None),
        ("agg max", on(x.max().gt(150.0)), imu_a, None),
        ("agg min", on(x.min().geq(0.0)), imu_a, None),
        ("agg mean", on(x.mean().lt(0.0)), imu_b, None),
        ("agg count", on(x.count().eq(N)), imu_ab, None),
        ("string match", on(IMU.Q.header.frame_id.match("im*")), imu_ab, None),
        ("string eq", on(lambda A: A.QueryableString("IMU.header.frame_id").eq("imu")), imu_ab, None),
        ("list any", on(RobotJoint.Q.positions.any().gt(150.0)), joints, None),
        ("list all", on(RobotJoint.Q.positions.all().gt(-1.0)), joints, None),
        ("list index", on(RobotJoint.Q.positions[1].lt(-150.0)), joints, None),
        ("list names", on(RobotJoint.Q.names.any().match("j*")), joints, None),
        ("list agg", on(RobotJoint.Q.positions.max().gt(150.0)), joints, None),
        ("list all none", on(RobotJoint.Q.positions.all().gt(150.0)), [], None),
        ("list any neq", on(RobotJoint.Q.positions.any().neq(5.0)), joints, None),
        ("list all neq", on(RobotJoint.Q.positions.all().neq(5.0)), joints, None),
        ("list index neq", on(RobotJoint.Q.positions[0].neq(5.0)), joints, None),
        ("two tags", on(x.gt(150.0), RobotJoint.Q.positions[0].gt(150.0)), [(a, ["/imu", "/joints"])], None),
    ])


def test_cluster_calls(client: m.MosaicoClient, sdk: Any, data: dict[str, Any]) -> None:
    a = data["a"]
    build: Build = lambda A: (A.QuerySequence().with_name(a), A.QueryOntologyCatalog(IMU.Q.acceleration.x.outside(10.0, 20.0)))
    ours, theirs = topics(client.query(*build(m))), topics(sdk.query(*build(S)))
    assert list(ours) == list(theirs) == [f"{a}/imu"]
    window = TimestampRange(start=ts(50), end=ts(100))
    expected = [
        (0, None, [(ts(0), ts(N - 1))]),
        (STEP_NS, None, [(ts(0), ts(9)), (ts(21), ts(N - 1))]),
        (20 * STEP_NS, None, [(ts(0), ts(N - 1))]),
        (STEP_NS, window, [(ts(50), ts(99))]),
    ]
    for dt, rng, truth in expected:
        assert spans(ours[f"{a}/imu"].clusterize(dt, rng)) == truth, dt
        assert spans(theirs[f"{a}/imu"].clusterize(dt, rng)) == truth, dt
        assert ours[f"{a}/imu"].clusterize(dt, rng) == theirs[f"{a}/imu"].clusterize(dt, rng)


def test_intersect_calls(client: m.MosaicoClient, sdk: Any, data: dict[str, Any]) -> None:
    a = data["a"]
    build: Build = lambda A: (
        A.QuerySequence().with_name(a),
        A.QueryOntologyCatalog(IMU.Q.acceleration.x.outside(10.0, 20.0), RobotJoint.Q.positions[0].gt(5.0)),
    )
    ours_response, sdk_response = client.query(*build(m)), sdk.query(*build(S))
    ours, theirs = topics(ours_response), topics(sdk_response)
    imu, joints = f"{a}/imu", f"{a}/joints"
    split = [(ts(6), ts(9)), (ts(21), ts(N - 1))]
    whole = [(ts(6), ts(N - 1))]
    assert spans(ours[imu].intersect(ours[joints], override_clustering_dt_ns=STEP_NS)) == split
    assert spans(ours[joints].intersect(ours[imu], override_clustering_dt_ns=STEP_NS)) == split
    assert spans(theirs[imu].intersect(theirs[joints], override_clustering_dt_ns=STEP_NS)) == split
    assert spans(ours[imu].intersect(ours[joints])) == whole
    (item,), (sdk_item,) = list(ours_response), list(sdk_response)
    cases: list[tuple[dict[str, Any], Any, Any]] = [
        ({"override_clustering_dt_ns": STEP_NS}, split, {"/imu": [(ts(0), ts(9)), (ts(21), ts(N - 1))], "/joints": whole}),
        ({}, whole, {"/imu": [(ts(0), ts(N - 1))], "/joints": whole}),
        ({"clustering_map": {"IMU": STEP_NS}}, split, {"/imu": [(ts(0), ts(9)), (ts(21), ts(N - 1))], "/joints": whole}),
        ({"clustering_map": {"IMU": 0, "RobotJoint": STEP_NS}, "override_clustering_dt_ns": STEP_NS}, whole,
         {"/imu": [(ts(0), ts(N - 1))], "/joints": whole}),
    ]
    for options, intersected, clustered in cases:
        assert spans(item.intersect(**options)) == intersected, options
        assert spans(sdk_item.intersect(**options)) == intersected, options
        ours_all = {name: spans(c) for name, c in item.clusterize_all(**options).items()}
        sdk_all = {name: spans(c) for name, c in sdk_item.clusterize_all(**options).items()}
        assert ours_all == sdk_all == clustered, options


def test_response_follow_up(client: m.MosaicoClient, data: dict[str, Any]) -> None:
    a, prefix = data["a"], data["prefix"]
    scope = m.QuerySequence().with_name_match(f"{prefix}_*")
    response = client.query(scope, m.QueryTopic().with_name("/joints"))
    assert shape(response) == [(a, ["/joints"])]
    assert not response.is_empty() and len(response) == 1 and response[0].sequence.name == a
    assert shape(client.query(response.to_query_sequence())) == [(a, ["/imu", "/joints"])]
    assert shape(client.query(scope, response.to_query_topic())) == [(a, ["/joints"])]
    again = client.query(scope, m.QueryTopic().with_name("/joints"))
    assert again == response
    (topic,) = response[0].topics
    assert (topic.locator, topic.ontology_tag) == (f"{a}/joints", "RobotJoint")
    assert (topic.sequence_name, topic.name) == (a, "/joints")


def test_sdk_builders_live(client: m.MosaicoClient, data: dict[str, Any]) -> None:
    a = data["a"]
    ours = client.query(m.QuerySequence().with_name(a), m.QueryOntologyCatalog(IMU.Q.acceleration.x.gt(150.0)))
    parts = (S.QuerySequence().with_name(a), S.QueryOntologyCatalog(IMU.Q.acceleration.x.gt(150.0)))
    assert shape(ours) == [(a, ["/imu"])]
    assert client.query(*parts) == ours
    assert client.query(query=S.Query(*parts)) == ours
    assert client.query(m.Query(*parts)) == ours


def test_server_refusals(client: m.MosaicoClient, sdk: Any, data: dict[str, Any]) -> None:
    a = data["a"]
    unknown: Build = lambda A: (A.QuerySequence().with_name(a), A.QueryOntologyCatalog(A.QueryableNumeric("IMU.nope").gt(1.0)))
    assert shape(client.query(*unknown(m))) == shape(sdk.query(*unknown(S)))
    mismatch: Build = lambda A: (
        A.QuerySequence().with_name(a),
        A.QueryOntologyCatalog(A.QueryableString("IMU.acceleration.x").eq("a")),
    )
    try:
        theirs: Any = shape(sdk.query(*mismatch(S)))
    except Exception as error:
        theirs = type(error)
    if isinstance(theirs, type):
        with pytest.raises(m.MosaicoError):
            client.query(*mismatch(m))
    else:
        assert shape(client.query(*mismatch(m))) == theirs


@pytest.mark.parametrize(
    ("values", "found"),
    [
        ([1.0, 2.0, 4.0], True),
        ([3.0, 4.0, 5.0], True),
        ([3.0, 3.0, 5.0], True),
        ([3.0, 3.0, 3.0], False),
        ([1.0, 3.0, 3.0], True),
        ([4.0, 5.0, 6.0], True),
    ],
    ids=list("ABCDEF"),
)
def test_neq_one_chunk(client: m.MosaicoClient, sdk: Any, name: str, values: list[float], found: bool) -> None:
    rows = imu_rows(0, len(values))
    for row, value in zip(rows, values):
        row["acceleration"]["x"] = value  # type: ignore[index]
    with client.sequence_create(name, {}) as seq:
        seq.topic_create("/imu", {}, IMU).push_batch(
            timestamps(0, len(values)), pa.RecordBatch.from_pylist(rows, schema=PAYLOAD)
        )
    build: Build = lambda A: (A.QuerySequence().with_name(name), A.QueryOntologyCatalog(IMU.Q.acceleration.x.neq(3.0)))
    check(client, sdk, [("neq", build, [(name, ["/imu"])] if found else [], None)])


def test_cluster_unfinalized(client: m.MosaicoClient, name: str) -> None:
    build = lambda: (m.QuerySequence().with_name(name), m.QueryOntologyCatalog(IMU.Q.acceleration.x.geq(0.0)))
    with client.sequence_create(name, {}) as seq:
        writer = seq.topic_create("/imu", {}, IMU)
        writer.push_batch(timestamps(0, 10), pa.RecordBatch.from_pylist(imu_rows(0, 10), schema=PAYLOAD))
        writer.flush()
        deadline = time.monotonic() + 10
        while client.topic_handler(name, "/imu", ontology_type=IMU).msg_count != 10:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        (item,) = list(client.query(*build()))
        (imu,) = item.topics
        calls: list[Callable[[], object]] = [partial(imu.clusterize, 0), item.clusterize_all, item.intersect]
        for call in calls:
            with pytest.raises(m.InvalidArgumentError, match="still being written"):
                call()
    assert spans(imu.clusterize(0)) == [(ts(0), ts(9))]
    assert {topic: spans(c) for topic, c in item.clusterize_all().items()} == {"/imu": [(ts(0), ts(9))]}
    assert spans(item.intersect()) == [(ts(0), ts(9))]


def test_finalized_remembered(proxy: Proxy, data: dict[str, Any]) -> None:
    a = data["a"]
    scope = lambda: (m.QuerySequence().with_name(a), m.QueryOntologyCatalog(IMU.Q.acceleration.x.outside(10.0, 20.0)))
    with m.MosaicoClient.connect("127.0.0.1", proxy.port, timeout=3) as c:

        def sent(call: Callable[[], object]) -> int:
            before = sum(proxy.upstream)
            call()
            return sum(proxy.upstream) - before

        fresh = [topics(c.query(*scope()))[f"{a}/imu"] for _ in range(4)]
        fresh[0].clusterize(STEP_NS)
        checked = min(sent(partial(topic.clusterize, STEP_NS)) for topic in fresh[1:])
        remembered = max(sent(partial(fresh[1].clusterize, STEP_NS)) for _ in range(3))
        assert remembered < checked
        assert fresh[1].clusterize(STEP_NS) == fresh[2].clusterize(STEP_NS)


def test_query_timeouts(proxy: Proxy, data: dict[str, Any]) -> None:
    a = data["a"]
    build = lambda: (
        m.QuerySequence().with_name(a),
        m.QueryOntologyCatalog(IMU.Q.acceleration.x.outside(10.0, 20.0), RobotJoint.Q.positions[0].gt(5.0)),
    )
    with m.MosaicoClient.connect("127.0.0.1", proxy.port, timeout=3) as c:
        (item,) = list(c.query(*build()))
        proxy.reply_delay = 1.0
        calls: list[tuple[str, Callable[[], object]]] = [
            ("query timed out after 0.2 s", lambda: c.query(*build(), timeout=0.2)),
            ("clusterize of topic", lambda: item.topics[0].clusterize(timeout=0.2)),
            ("clusterize_all timed out", lambda: item.clusterize_all(timeout=0.2)),
            ("intersect timed out", lambda: item.intersect(timeout=0.2)),
        ]
        for text, call in calls:
            started = time.monotonic()
            with pytest.raises(m.QueryTimeoutError, match=text):
                call()
            assert time.monotonic() - started < 0.9, text
        proxy.reply_delay = 0.0
        assert shape(c.query(*build())) == [(a, ["/imu", "/joints"])]
        assert spans(item.intersect(override_clustering_dt_ns=STEP_NS)) == [(ts(6), ts(9)), (ts(21), ts(N - 1))]


def test_closed_client(data: dict[str, Any]) -> None:
    a = data["a"]
    c = m.MosaicoClient.connect("localhost", PORT, timeout=3)
    (item,) = list(c.query(m.QuerySequence().with_name(a)))
    c.close()
    calls: list[Callable[[], object]] = [
        lambda: c.query(m.QuerySequence().with_name(a)),
        partial(item.topics[0].clusterize, 0),
        item.clusterize_all,
        item.intersect,
    ]
    for call in calls:
        with pytest.raises(m.StreamClosedError):
            call()
