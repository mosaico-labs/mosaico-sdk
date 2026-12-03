import os
import random
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import numpy as np
import pyarrow as pa
import pytest
from mosaicolabs import IMU, Serializable

import mosaico_rs as m

T0 = 1_700_000_000_000_000_000
STEP_NS = 1_000_000
PAYLOAD = pa.schema(list(IMU.__msco_pyarrow_struct__))
PORT = int(os.environ.get("MOSAICO_PORT", "6726"))


def imu_rows(start: int, n: int) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for i in range(start, start + n):
        rows.append(
            {
                "header": {"timestamp": {"seconds": i, "nanoseconds": 7}, "frame_id": "imu", "sample_counter": i},
                "acceleration": {"x": float(i), "y": 0.5, "z": 9.81},
                "angular_velocity": {"x": 0.1, "y": 0.2, "z": float(-i)},
                "orientation": None if i % 2 else {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0},
            }
        )
    return rows


def imu_batch(start: int, n: int) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(imu_rows(start, n), schema=PAYLOAD)


def timestamps(start: int, n: int) -> pa.Array:
    return pa.array(T0 + np.arange(start, start + n, dtype=np.int64) * STEP_NS)


def random_value(rng: random.Random, field: pa.Field, null_p: float) -> Any:
    t = field.type
    if field.nullable and rng.random() < null_p:
        return None
    if isinstance(t, pa.StructType):
        return {f.name: random_value(rng, f, null_p) for f in t}
    if isinstance(t, pa.FixedSizeListType):
        return [random_value(rng, t.value_field, null_p) for _ in range(t.list_size)]
    if isinstance(t, pa.ListType):
        size = rng.randint(0, 4) if rng.random() < 0.7 else rng.randint(32, 40)
        return [random_value(rng, t.value_field, null_p / 8) for _ in range(size)]
    if pa.types.is_boolean(t):
        return rng.random() < 0.5
    if pa.types.is_integer(t):
        return rng.randint(0, 100)
    if pa.types.is_floating(t):
        return rng.choice([rng.uniform(-1e6, 1e6), -0.0, float("inf"), 1e-40])
    if pa.types.is_string(t):
        return "png" if field.name == "format" else rng.choice(["", "a", "żółw"])
    if pa.types.is_binary(t):
        return rng.randbytes(rng.randint(0, 16))
    raise TypeError(t)


def random_objects(cls: type[Serializable], n: int, rng: random.Random) -> list[Serializable]:
    fields = list(cls.__msco_pyarrow_struct__)
    objects: list[Serializable] = []
    for attempt in range(10 * n):
        if len(objects) == n:
            break
        try:
            objects.append(cls(**{f.name: random_value(rng, f, 0.3 if attempt < 5 * n else 0.0) for f in fields}))
        except Exception:
            pass
    return objects


def write_imu(writer: m.TopicWriter, n: int, batch: int = 1000) -> None:
    for start in range(0, n, batch):
        k = min(batch, n - start)
        writer.push_batch(timestamps(start, k), imu_batch(start, k))


@pytest.fixture(scope="session")
def client() -> Iterator[m.MosaicoClient]:
    try:
        c = m.MosaicoClient.connect("localhost", PORT, timeout=2)
    except m.ConnectError:
        pytest.skip(f"no mosaicod on localhost:{PORT}")
    with c:
        yield c


@pytest.fixture
def name(client: m.MosaicoClient) -> Iterator[str]:
    value = f"pytest_{uuid.uuid4().hex[:12]}"
    yield value
    try:
        client.sequence_delete(value)
    except m.MosaicoError:
        pass


class Proxy:
    def __init__(self, port: int) -> None:
        self._port = port
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._listener.settimeout(0.1)
        self.port: int = self._listener.getsockname()[1]
        self._replies = threading.Event()
        self._replies.set()
        self._closed = threading.Event()
        self._sockets: list[socket.socket] = []
        self.reply_delay = 0.0
        self.upstream: list[int] = []
        threading.Thread(target=self._accept, daemon=True).start()

    def hold_replies(self) -> None:
        self._replies.clear()

    def release_replies(self) -> None:
        self._replies.set()

    @property
    def connections(self) -> int:
        return len(self._sockets) // 2

    def cut_last(self) -> None:
        for sock in self._sockets[-2:]:
            _shut(sock)

    def close(self) -> None:
        self._closed.set()
        self._replies.set()
        for sock in list(self._sockets):
            _shut(sock)
            sock.close()
        self._listener.close()

    def _accept(self) -> None:
        while not self._closed.is_set():
            try:
                downstream, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            upstream = socket.create_connection(("localhost", self._port))
            self._sockets.extend((downstream, upstream))
            threading.Thread(
                target=_pipe, args=(downstream, upstream, None, None, self.upstream.append), daemon=True
            ).start()
            threading.Thread(
                target=_pipe, args=(upstream, downstream, self._replies, lambda: self.reply_delay), daemon=True
            ).start()


def _pipe(
    source: socket.socket,
    sink: socket.socket,
    gate: threading.Event | None,
    delay: Callable[[], float] | None = None,
    count: Callable[[int], None] | None = None,
) -> None:
    try:
        while data := source.recv(1 << 16):
            if count is not None:
                count(len(data))
            if gate is not None:
                gate.wait()
            if delay is not None and (pause := delay()):
                time.sleep(pause)
            sink.sendall(data)
    except OSError:
        pass
    _shut(source)
    _shut(sink)


def _shut(sock: socket.socket) -> None:
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


@pytest.fixture
def proxy() -> Iterator[Proxy]:
    value = Proxy(PORT)
    yield value
    value.close()
