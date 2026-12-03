import logging
from collections.abc import Iterator

import pytest
from mosaicolabs import IMU, Vector3d

import mosaico_rs as m

from .fake_flight import FakeServer, topic_meta


@pytest.fixture
def server() -> Iterator[FakeServer]:
    fake = FakeServer()
    yield fake
    fake.shutdown()


@pytest.fixture
def client(server: FakeServer) -> Iterator[m.MosaicoClient]:
    with m.MosaicoClient.connect("127.0.0.1", server.port, timeout=3) as c:
        yield c


def test_unreadable_topic_skipped(client: m.MosaicoClient, server: FakeServer, caplog: pytest.LogCaptureFixture) -> None:
    server.sequences["seq"] = [topic_meta("seq/b"), b"\xff\xff", topic_meta("seq/bin", b"\xff"), topic_meta("seq/a")]
    with caplog.at_level(logging.ERROR, logger="mosaicolabs.reader"):
        handler = client.sequence_handler("seq")
    assert handler.topics == ["/a", "/b"]
    skipped = [r.getMessage() for r in caplog.records if r.name == "mosaicolabs.reader"]
    assert len(skipped) == 2 and all(r.startswith("Skipping invalid topic endpoint, err: ") for r in skipped)
    assert "topic 'seq/bin': user metadata is not UTF-8" in skipped[1]
    with pytest.raises(m.ServerError, match="user metadata is not UTF-8"):
        handler.topic_handler("/bin", ontology_type=IMU)
    assert handler.topic_handler("/a", ontology_type=IMU).name == "/a"
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger="mosaicolabs.reader"):
        handler.reload()
    assert len([r for r in caplog.records if r.name == "mosaicolabs.reader"]) == 2


def test_message_timestamp() -> None:
    imu = IMU(acceleration=Vector3d(x=1, y=2, z=3), angular_velocity=Vector3d(x=0, y=0, z=0))
    assert m.Message(timestamp_ns=True, data=imu).timestamp_ns == 1
    for bad in (1.5, "1", 2**63, None):
        with pytest.raises(m.InvalidArgumentError, match="'timestamp_ns' must be an int64"):
            m.Message(timestamp_ns=bad, data=imu)  # pyright: ignore[reportArgumentType]
