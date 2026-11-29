import threading
import time
from collections.abc import Callable, Iterable, Iterator
from typing import Any

import pyarrow.flight as fl
from mosaicolabs.proto.v1 import requests_pb2, responses_pb2, time_pb2

Reply = Callable[[bytes], Iterable[bytes]]


def info_body() -> bytes:
    return responses_pb2.ServerInfo(
        version="0.9.0-fake",
        semver=responses_pb2.SemVerItem(major=0, minor=9, patch=0, pre="fake"),
        config=responses_pb2.ServerConfig(
            grpc_max_decode_message_size=64 << 20,
            grpc_max_encode_message_size=64 << 20,
            grpc_target_encode_message_size=4 << 20,
        ),
    ).SerializeToString()


def query_body(items: list[tuple[str, list[tuple[str, str]]]]) -> bytes:
    return responses_pb2.Query(
        items=[
            responses_pb2.QueryItem(
                sequence=sequence,
                topics=[responses_pb2.QueryItemTopic(locator=locator, ontology_tag=tag) for locator, tag in topics],
            )
            for sequence, topics in items
        ]
    ).SerializeToString()


def cluster_body(id: int, start: int | None, end: int | None) -> bytes:
    ts = time_pb2.TimestampRange()
    if start is not None:
        ts.start_ns = start
    if end is not None:
        ts.end_ns = end
    return responses_pb2.TopicFilterClusterize(id=id, ts=ts).SerializeToString()


def decode_query(body: bytes) -> Any:
    return requests_pb2.Query.FromString(body).filter


def decode_clusterize(body: bytes) -> Any:
    return requests_pb2.TopicClusterizeParams.FromString(body)


def decode_intersect(body: bytes) -> Any:
    return requests_pb2.TopicFilterIntersect.FromString(body)


class FakeServer(fl.FlightServerBase):
    def __init__(self) -> None:
        super().__init__("grpc://127.0.0.1:0")
        self.calls: list[tuple[str, bytes]] = []
        self.replies: dict[str, Reply] = {}
        self.lock = threading.Lock()

    def reply(self, action: str, reply: Reply) -> None:
        with self.lock:
            self.replies[action] = reply

    def bodies(self, action: str) -> list[bytes]:
        with self.lock:
            return [body for name, body in self.calls if name == action]

    def do_action(self, context: Any, action: fl.Action) -> Iterator[bytes]:
        name = action.type
        body = action.body.to_pybytes()
        if name == "info":
            return iter([info_body()])
        with self.lock:
            self.calls.append((name, body))
            reply = self.replies.get(name)
        if reply is None:
            raise fl.FlightServerError(f"no reply for '{name}'")
        return iter(list(reply(body)))


def hang(seconds: float, then: Iterable[bytes] = ()) -> Reply:
    def reply(body: bytes) -> Iterable[bytes]:
        time.sleep(seconds)
        return list(then)

    return reply


def fixed(*chunks: bytes) -> Reply:
    return lambda body: list(chunks)


def failing(error: Exception) -> Reply:
    def reply(body: bytes) -> Iterable[bytes]:
        raise error

    return reply
