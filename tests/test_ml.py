import gc
import logging
import math
import uuid
from collections.abc import Callable, Iterator
from typing import Any, cast

import mosaicolabs as S
import pandas as pd
import pyarrow as pa
import pytest
from mosaicolabs import IMU, CompressedImage, ImageFormat, Message, Quaternion, RobotJoint, String, Vector3d
from mosaicolabs.ml import DataFrameExtractor as SdkExtractor

import mosaico_rs as m
from mosaico_rs.ml import DataFrameExtractor

from .conftest import PORT

T0 = 1_700_000_000_000_000_000
MS = 1_000_000
LOGGER = "mosaicolabs.ml.data_frame_extractor"


def vector(x: float) -> Vector3d:
    return Vector3d(x=x, y=1.0, z=2.0)


def imu(k: int) -> IMU:
    orientation = None if k % 7 == 0 else Quaternion(x=0.0, y=0.0, z=0.0, w=1.0)
    return IMU(acceleration=vector(k), angular_velocity=vector(-k), orientation=orientation)


def joint(k: int) -> RobotJoint:
    return RobotJoint(
        names=[f"j{i}" for i in range(k % 3)], positions=[float(k)] * (k % 3), velocities=[], efforts=[]
    )


TOPICS: dict[str, tuple[type[S.Serializable], int, int, Callable[[int], S.Serializable]]] = {
    "/zeta": (IMU, 600, 20, imu),
    "/alpha": (String, 120, 100, lambda k: String(data=f"s{k}")),
    "/mid": (RobotJoint, 240, 50, joint),
    "/beta": (CompressedImage, 24, 500, lambda k: CompressedImage(data=bytes([k]) * 16, format=ImageFormat.JPEG)),
}
LAST = T0 + 11_980 * MS + 1
ORDER = ["/alpha", "/beta", "/mid", "/zeta"]
MARKERS = ["/alpha.String.data", "/beta.CompressedImage.data", "/mid.RobotJoint.names", "/zeta.IMU.acceleration.x"]

CASES = {
    "defaults": {},
    "short": {"window_sec": 0.7},
    "subset": {"topics": ["/mid", "/zeta"], "window_sec": 2.0},
    "wide": {"timestamp_ns_start": T0 - 10**9, "timestamp_ns_end": T0 + 100 * 10**9},
    "inside": {"timestamp_ns_start": T0 + 1_234 * MS, "timestamp_ns_end": T0 + 7_777 * MS, "window_sec": 1.5},
    "full": {"window_sec": 100.0},
    "end_at_max": {"timestamp_ns_end": LAST, "window_sec": 3.0},
}


def write(client: m.MosaicoClient, name: str, ties: bool) -> None:
    with client.sequence_create(name, {}) as seq:
        for offset, (topic, (ontology, rows, step, make)) in enumerate(TOPICS.items(), start=1):
            writer = seq.topic_create(topic, {}, ontology)
            for k in range(rows):
                writer.push(Message(timestamp_ns=T0 + k * step * MS + (0 if ties else offset), data=make(k)))
                if k % 7 == 6:
                    writer.flush()
        seq.topic_create("/empty", {}, IMU)


@pytest.fixture(scope="module")
def sdk(client: m.MosaicoClient) -> Iterator[Any]:
    with S.MosaicoClient.connect("localhost", PORT) as c:
        yield c


def sequence(client: m.MosaicoClient, ties: bool) -> Iterator[str]:
    name = f"pytest_ml_{uuid.uuid4().hex[:12]}"
    write(client, name, ties)
    yield name
    client.sequence_delete(name)


@pytest.fixture(scope="module")
def spread(client: m.MosaicoClient) -> Iterator[str]:
    yield from sequence(client, ties=False)


@pytest.fixture(scope="module")
def ties(client: m.MosaicoClient) -> Iterator[str]:
    yield from sequence(client, ties=True)


def both(client: m.MosaicoClient, sdk: Any, name: str, **kwargs: Any) -> list[tuple[pd.DataFrame, pd.DataFrame]]:
    ours = list(DataFrameExtractor(client.sequence_handler(name)).to_pandas_chunks(**kwargs))
    today = list(SdkExtractor(sdk.sequence_handler(name)).to_pandas_chunks(**kwargs))
    assert len(ours) == len(today) > 0
    for a, b in zip(ours, today):
        assert sorted(a.columns) == sorted(b.columns)
        assert a.columns.is_unique
    return list(zip(ours, today))


@pytest.mark.parametrize("kwargs", CASES.values(), ids=list(CASES))
def test_extractor_parity(client: m.MosaicoClient, sdk: Any, spread: str, kwargs: dict[str, Any]) -> None:
    for a, b in both(client, sdk, spread, **kwargs):
        columns = sorted(b.columns)
        pd.testing.assert_frame_equal(
            a.reindex(columns=columns).reset_index(drop=True), b.reindex(columns=columns).reset_index(drop=True)
        )


def test_extractor_ties(client: m.MosaicoClient, sdk: Any, ties: str) -> None:
    for window in (0.5, 0.1, 100.0):
        for a, b in both(client, sdk, ties, window_sec=window):
            columns = sorted(b.columns)
            assert a["timestamp_ns"].is_monotonic_increasing
            assert a.dtypes[columns].equals(b.dtypes[columns])
            rows = [sorted(map(repr, df[columns].itertuples(index=False))) for df in (a, b)]
            assert rows[0] == rows[1]
            topic = a.reindex(columns=MARKERS).notna().to_numpy().argmax(axis=1)
            for _, group in pd.Series(topic, index=a.index).groupby(a["timestamp_ns"].to_numpy()):
                assert group.is_monotonic_increasing, (window, group.tolist())


def test_extractor_column_order(client: m.MosaicoClient, spread: str) -> None:
    for topics, expected in ((None, ORDER), (["/zeta", "/mid", "/alpha"], ["/alpha", "/mid", "/zeta"])):
        chunks = DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(topics, window_sec=100.0)
        frame = next(chunks)
        chunks.close()
        assert next(chunks, None) is None
        prefixes = [c.split(".")[0] for c in frame.columns if c != "timestamp_ns"]
        assert list(dict.fromkeys(prefixes)) == expected


def test_extractor_errors(client: m.MosaicoClient, sdk: Any, spread: str, name: str) -> None:
    seq = client.sequence_handler(spread)
    with pytest.raises(m.TopicNotFoundError):
        next(DataFrameExtractor(seq).to_pandas_chunks(topics=["/nope"]))
    with pytest.raises(ValueError):
        next(SdkExtractor(sdk.sequence_handler(spread)).to_pandas_chunks(topics=["/nope"]))
    for window in (0.0, -1.0, math.nan, math.inf, 1e-10, 5e-10):
        with pytest.raises(m.InvalidArgumentError, match="window_sec"):
            next(DataFrameExtractor(seq).to_pandas_chunks(window_sec=window))
    assert len(list(DataFrameExtractor(seq).to_pandas_chunks(window_sec=1e300))) == 1
    bad: list[dict[str, Any]] = [{"timestamp_ns_start": T0 + 5, "timestamp_ns_end": T0 + 5}, {"timestamp_ns_start": 1.5}]
    for bounds in bad:
        with pytest.raises(m.InvalidArgumentError, match="timestamp_ns_"):
            next(DataFrameExtractor(seq).to_pandas_chunks(**bounds))
    with client.sequence_create(name, {}) as writer:
        writer.topic_create("/imu", {}, IMU)
    with pytest.raises(m.InvalidArgumentError, match="no data"):
        next(DataFrameExtractor(client.sequence_handler(name)).to_pandas_chunks())
    with pytest.raises(ValueError):
        next(SdkExtractor(sdk.sequence_handler(name)).to_pandas_chunks())


@pytest.mark.parametrize(
    "kwargs",
    [
        {"topics": ["/empty"]},
        {"timestamp_ns_start": LAST + 10**9},
        {"timestamp_ns_end": T0},
        {"timestamp_ns_start": T0 - 10 * 10**9, "timestamp_ns_end": T0 - 5 * 10**9},
    ],
    ids=["empty_topic", "after_last", "before_first", "range_before"],
)
def test_extractor_nothing_selected(
    client: m.MosaicoClient, spread: str, caplog: pytest.LogCaptureFixture, kwargs: dict[str, Any]
) -> None:
    logger = logging.getLogger(LOGGER)
    logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            frames = list(DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(**kwargs))
    finally:
        logger.removeHandler(caplog.handler)
    assert frames == []
    assert caplog.text == ""


def test_extractor_late_topic(client: m.MosaicoClient) -> None:
    name = f"pytest_ml_{uuid.uuid4().hex[:12]}"
    with client.sequence_create(name, {}) as seq:
        writer = seq.topic_create("/imu", {}, IMU)
        for k in range(10):
            writer.push(Message(timestamp_ns=T0 + k * MS, data=imu(k)))
    try:
        with client.sequence_update(name) as updater:
            late = updater.topic_create("/late", {}, IMU)
            for k in range(10):
                late.push(Message(timestamp_ns=T0 + k * MS + 1, data=imu(k)))
            handler = client.sequence_handler(name)
            assert handler.topic_handler("/late", ontology_type=IMU).timestamp_ns_min is None
        frame = pd.concat(DataFrameExtractor(handler).to_pandas_chunks(topics=["/imu", "/late"]))
        assert len(frame["/imu.IMU.acceleration.x"].dropna()) == 10
        assert len(frame["/late.IMU.acceleration.x"].dropna()) == 10
    finally:
        client.sequence_delete(name)


def test_frames_detached() -> None:
    n = 10_000
    gc.collect()
    base = pa.total_allocated_bytes()
    source = pa.RecordBatch.from_arrays(
        [
            pa.array(range(n), pa.int64()),
            pa.array([b"x" * 2048] * n, pa.binary()),
            pa.array([[float(i), 1.0] for i in range(n)], pa.list_(pa.float64())),
            pa.array([[float(i), 1.0, 2.0] for i in range(n)], pa.list_(pa.float64(), 3)),
            pa.array([f"n{i}" for i in range(n)]),
            pa.array([{"inner": [float(i)]} for i in range(n)]),
        ],
        names=["timestamp_ns", "blob", "values", "fixed", "name", "nested"],
    )
    imported = pa.RecordBatch._import_from_c_capsule(*source.__arrow_c_array__())  # pyright: ignore
    del source
    frame = DataFrameExtractor(cast(Any, None))._flatten_and_filter(imported, "/t", "Tag")  # pyright: ignore
    kept = [frame[f"/t.Tag.{name}"].iloc[3] for name in ("values", "fixed", "name", "nested.inner")]
    del frame, imported
    gc.collect()
    assert pa.total_allocated_bytes() - base < 2_000_000
    assert len(kept) == 4


def test_extractor_full_load(client: m.MosaicoClient, spread: str, caplog: pytest.LogCaptureFixture) -> None:
    logger = logging.getLogger(LOGGER)
    logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            frames = list(DataFrameExtractor(client.sequence_handler(spread)).to_pandas_chunks(window_sec=100.0))
    finally:
        logger.removeHandler(caplog.handler)
    assert len(frames) == 1
    assert "larger than sequence duration" in caplog.text

