from __future__ import annotations

import functools
import json
import logging
import operator
import time
import warnings
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, overload

import pandas as pd
import pyarrow as pa
from mosaicolabs import Message as SdkMessage
from mosaicolabs import SerializationFormat, Serializable, Session, SessionLevelErrorPolicy, Unmodeled
from typing_extensions import deprecated

from . import _core
from ._errors import InvalidArgumentError, MosaicoError, OntologyMismatchError, SchemaError, StreamClosedError
from ._generic import class_for, spec_for
from ._schema import (
    SPECS,
    OntologySpec,
    check_ontology,
    conform,
    extra_field,
    fill,
    is_int64,
    optional_int64,
    schema_problem,
    served_schema,
)
from ._views import Usage, columns

if TYPE_CHECKING:
    from ._writer import SequenceUpdater

T = TypeVar("T", bound=Serializable)
S = TypeVar("S", bound=Serializable)
R = TypeVar("R")
B = TypeVar("B")

_CONTENDED_NS = 1_000_000


def _user_metadata(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    value = json.loads(raw)
    return {} if value is None else value


_log = logging.getLogger("mosaicolabs.reader")


def _log_skipped(core: _core.SequenceHandler) -> None:
    for error in core.skipped_topics:
        _log.error("Skipping invalid topic endpoint, err: '%s'", error)


class SequenceHandler:
    def __init__(self, client: _core.Client, core: _core.SequenceHandler) -> None:
        self._client = client
        self._core = core
        self._metadata: tuple[_core.SequenceHandler, dict[str, Any]] | None = None
        _log_skipped(core)

    @property
    def name(self) -> str:
        return self._core.name

    @property
    def topics(self) -> list[str]:
        return self._core.topics

    @property
    def sessions(self) -> list[Session]:
        return [
            Session(locator=locator, created_timestamp=created, locked=locked, completed_timestamp=completed, topics=topics)
            for locator, created, completed, topics, locked in self._core.sessions
        ]

    @property
    def user_metadata(self) -> dict[str, Any]:
        core = self._core
        cached = self._metadata
        if cached is not None and cached[0] is core:
            return cached[1]
        value = _user_metadata(core.user_metadata)
        self._metadata = (core, value)
        return value

    @property
    def created_timestamp(self) -> int:
        return self._core.created_timestamp

    @property
    def updated_timestamps(self) -> list[int]:
        return [session.created_timestamp for session in self.sessions]

    @property
    def total_size_bytes(self) -> int:
        return self._core.total_size_bytes

    @property
    def timestamp_ns_min(self) -> int | None:
        return self._core.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> int | None:
        return self._core.timestamp_ns_max

    @overload
    def topic_handler(self, topic_name: str) -> TopicHandler[Serializable]: ...
    @overload
    def topic_handler(self, topic_name: str, *, ontology_type: type[T]) -> TopicHandler[T]: ...
    def topic_handler(self, topic_name: str, *, ontology_type: type[Serializable] = Serializable) -> TopicHandler[Any]:
        return open_topic(lambda: self._core.topic_handler(topic_name), ontology_type)

    def get_data_streamer(
        self,
        topics: Sequence[str | TopicHandler[Any]] | None = None,
        start_timestamp_ns: int | None = None,
        end_timestamp_ns: int | None = None,
    ) -> SequenceDataStreamer:
        if isinstance(topics, str):
            raise InvalidArgumentError(f"topics must be a list of names or TopicHandler objects, not {topics!r}")
        start = optional_int64("start_timestamp_ns", start_timestamp_ns)
        end = optional_int64("end_timestamp_ns", end_timestamp_ns)
        handlers: list[TopicHandler[Any]] = []
        for topic in topics or self._core.topics:
            if isinstance(topic, TopicHandler):
                handlers.append(topic)
            elif isinstance(topic, str):
                core = self._core.topic_handler(topic)
                handlers.append(TopicHandler(core, tag_class(core.ontology_tag), explicit=False))
            else:
                raise InvalidArgumentError(f"topics must hold names or TopicHandler objects, not {topic!r}")
        stream = self._core.get_window_streamer([h._core for h in handlers], start, end, True)
        try:
            readers = [
                handler._reader(pa.schema(holder))  # pyright: ignore[reportArgumentType]
                for handler, holder in zip(handlers, stream.schemas, strict=True)
            ]
        except BaseException:
            stream.close()
            raise
        return SequenceDataStreamer(stream, handlers, readers)

    def update(self, on_error: SessionLevelErrorPolicy = SessionLevelErrorPolicy.Report) -> SequenceUpdater:
        from ._writer import SequenceUpdater

        return SequenceUpdater(self._client, self.name, on_error)

    def reload(self) -> None:
        self._core = self._core.reload()
        _log_skipped(self._core)

    def close(self) -> None:
        self._core.close()


def tag_class(tag: str) -> type[Serializable]:
    ontology = Serializable._get_class_type(tag)
    if ontology is None or issubclass(ontology, Unmodeled):
        return Unmodeled
    return ontology


def open_topic(open_core: Callable[[], _core.TopicHandler], ontology_type: type[T]) -> TopicHandler[T]:
    if ontology_type is Serializable:
        core = open_core()
        return TopicHandler(core, tag_class(core.ontology_tag), explicit=False)  # pyright: ignore[reportReturnType]
    ontology = check_ontology(ontology_type)
    core = open_core()
    tag = core.ontology_tag
    if ontology is Unmodeled:
        registered = Serializable._get_class_type(tag)
        if registered is not None and not issubclass(registered, Unmodeled):
            raise OntologyMismatchError(
                f"topic '{core.sequence_name}{core.name}' holds {tag!r} data, which has its own class: "
                f"pass ontology_type={registered.__name__}"
            )
    elif tag != ontology.__ontology_tag__:
        raise OntologyMismatchError(
            f"topic '{core.sequence_name}{core.name}' holds {tag!r} data, not {ontology.__ontology_tag__!r}"
        )
    return TopicHandler(core, ontology_type)


class TopicHandler(Generic[T]):
    def __init__(self, core: _core.TopicHandler, ontology: type[T], *, explicit: bool = True) -> None:
        self._core = core
        self._ontology = ontology
        self._explicit = explicit
        self._resolved: type[Serializable] | None = None

    def __repr__(self) -> str:
        return f"TopicHandler({self.sequence_name!r}, {self.name!r}, {self._ontology.__name__})"

    def __str__(self) -> str:
        return self.name

    @property
    def name(self) -> str:
        return self._core.name

    @property
    def sequence_name(self) -> str:
        return self._core.sequence_name

    @property
    def ontology_tag(self) -> str:
        return self._core.ontology_tag

    @property
    def ontology_type(self) -> type[T]:
        resolved = self._resolved
        if resolved is None:
            payload = self.ontology_schema
            if len(payload) == 0:
                return self._ontology
            try:
                resolved = self._pick(pa.schema([pa.field("timestamp_ns", pa.int64(), False), *payload]))
            except SchemaError:
                return self._ontology
            self._resolved = resolved
        return resolved  # pyright: ignore[reportReturnType]

    @functools.cached_property
    def user_metadata(self) -> dict[str, Any]:
        return _user_metadata(self._core.user_metadata)

    @property
    def timestamp_ns_min(self) -> int | None:
        return self._core.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> int | None:
        return self._core.timestamp_ns_max

    @property
    def msg_count(self) -> int:
        return self._core.msg_count

    @property
    def created_timestamp(self) -> int:
        return self._core.created_timestamp

    @property
    def completed_timestamp(self) -> int | None:
        return self._core.completed_timestamp

    @property
    def locked(self) -> bool:
        return self._core.locked

    @property
    def serialization_format(self) -> SerializationFormat:
        return SerializationFormat(self._core.serialization_format)

    @property
    def chunks_number(self) -> int:
        return self._core.chunks_number

    @property
    def total_size_bytes(self) -> int:
        return self._core.total_size_bytes

    @property
    def ontology_schema(self) -> pa.StructType:
        return pa.struct(pa.schema(self._core.ontology_schema()))  # pyright: ignore[reportArgumentType]

    def get_data_streamer(
        self, start_timestamp_ns: int | None = None, end_timestamp_ns: int | None = None
    ) -> TopicDataStreamer[T]:
        stream = self._stream(start_timestamp_ns, end_timestamp_ns, join=True)
        try:
            reader = self._reader(pa.schema(stream.schema))  # pyright: ignore[reportArgumentType]
        except BaseException:
            stream.close()
            raise
        return TopicDataStreamer(stream, reader.spec, reader.received, reader.schema)

    def get_batch_streamer(
        self, start_timestamp_ns: int | None = None, end_timestamp_ns: int | None = None
    ) -> TopicBatchStreamer:
        stream, received, _ = self._open(start_timestamp_ns, end_timestamp_ns)
        return TopicBatchStreamer(stream, received)

    def to_arrow(self, start_timestamp_ns: int | None = None, end_timestamp_ns: int | None = None) -> pa.Table:
        stream, received, schema = self._open(start_timestamp_ns, end_timestamp_ns)
        with TopicBatchStreamer(stream, received) as batches:
            collected = list(batches)
        if not received.equals(schema):
            collected = [fill(b, schema) for b in collected]
        return pa.Table.from_batches(collected, schema=schema)

    def to_pandas(
        self,
        start_timestamp_ns: int | None = None,
        end_timestamp_ns: int | None = None,
        *,
        dtype_backend: Literal["pyarrow"] | None = None,
    ) -> pd.DataFrame:
        if dtype_backend not in (None, "pyarrow"):
            raise InvalidArgumentError(f"dtype_backend must be None or 'pyarrow', not {dtype_backend!r}")
        table = self.to_arrow(start_timestamp_ns, end_timestamp_ns)
        while any(isinstance(f.type, pa.StructType) for f in table.schema):
            table = table.flatten()
        if dtype_backend == "pyarrow":
            return table.to_pandas(types_mapper=pd.ArrowDtype)
        return detached(table).to_pandas()

    def close(self) -> None:
        self._core.close()

    def _stream(self, start: int | None, end: int | None, join: bool = False) -> _core.BatchStream:
        return self._core.get_batch_streamer(optional_int64("start_timestamp_ns", start), optional_int64("end_timestamp_ns", end), join)

    def _open(self, start: int | None, end: int | None) -> tuple[_core.BatchStream, pa.Schema, pa.Schema]:
        stream = self._stream(start, end)
        try:
            received, schema = self._batch_schemas(pa.schema(stream.schema))  # pyright: ignore[reportArgumentType]
        except BaseException:
            stream.close()
            raise
        return stream, received, schema

    def _batch_schemas(self, schema: pa.Schema) -> tuple[pa.Schema, pa.Schema]:
        if len(schema) == 0:
            expected = served_schema(self._resolved or self._ontology)
            return expected, expected
        spec = SPECS.get(self._ontology)
        if spec is None or schema_problem(spec, schema) is not None:
            return schema, schema
        return schema, conform(spec.schema, schema)

    def _reader(self, schema: pa.Schema) -> _TopicReader:
        if len(schema) == 0:
            ontology = self._resolved or self._ontology
            expected = served_schema(ontology)
            return _TopicReader(spec_for(ontology), expected, expected)
        ontology = self._resolved = self._pick(schema)
        spec = SPECS.get(ontology)
        if spec is not None:
            return _TopicReader(spec, schema, conform(spec.schema, schema))
        return _TopicReader(spec_for(ontology), schema, schema)

    def _pick(self, schema: pa.Schema) -> type[Serializable]:
        spec = SPECS.get(self._ontology)
        if spec is not None:
            problem = schema_problem(spec, schema)
            if problem is None and extra_field(spec, schema) is None:
                return self._ontology
            if problem is not None and self._explicit:
                raise SchemaError(
                    f"topic '{self.sequence_name}{self.name}' does not match {self._ontology.__name__}: {problem}"
                )
        payload = pa.struct([f for f in schema if f.name != "timestamp_ns"])
        return class_for(self.ontology_tag, payload, self._format())

    def _format(self) -> SerializationFormat | None:
        try:
            return SerializationFormat(self._core.serialization_format)
        except (MosaicoError, ValueError):
            return None


def _is_string(t: pa.DataType) -> bool:
    return pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t)


def _pins(t: pa.DataType) -> bool:
    return (
        _is_string(t)
        or pa.types.is_list(t)
        or pa.types.is_large_list(t)
        or pa.types.is_fixed_size_list(t)
        or pa.types.is_list_view(t)
        or pa.types.is_large_list_view(t)
    )


def detached(table: pa.Table) -> pa.Table:
    for i, field in enumerate(table.schema):
        column = table.column(i)
        if _pins(field.type) and column.num_chunks:
            copy = pa.chunked_array([pa.concat_arrays([chunk]) for chunk in column.chunks], field.type)
            table = table.set_column(i, field, copy)
    return table


def _import(raw: _core.RawBatch, schema: pa.Schema) -> pa.RecordBatch:
    return pa.RecordBatch._import_from_c(raw.array_address(), schema)  # pyright: ignore


def _timed_import(raw: _core.RawBatch, schema: pa.Schema) -> tuple[pa.RecordBatch, bool]:
    started = time.perf_counter_ns()
    batch = _import(raw, schema)
    return batch, time.perf_counter_ns() - started >= _CONTENDED_NS


def _fetch(fetch: Callable[[int], R | None], seq: int, build: Callable[[R], B], close: Callable[[], None]) -> B | None:
    raw = fetch(seq)
    if raw is None:
        return None
    try:
        return build(raw)
    except KeyboardInterrupt:
        raise
    except BaseException:
        close()
        raise


class TopicBatchStreamer:
    def __init__(self, stream: _core.BatchStream, schema: pa.Schema) -> None:
        self._stream = stream
        self._schema = schema
        self._seen = 0

    @property
    def schema(self) -> pa.Schema:
        return self._schema

    def __iter__(self) -> TopicBatchStreamer:
        return self

    def __next__(self) -> pa.RecordBatch:
        seq = self._seen + 1
        batch = _fetch(self._stream.next_batch, seq, lambda raw: _import(raw, self._schema), self.close)
        self._seen = seq
        if batch is None:
            raise StopIteration
        return batch

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        if len(pa.schema(self._stream.schema)) == 0:  # pyright: ignore[reportArgumentType]
            self._stream.close()
            empty = pa.RecordBatchReader.from_batches(self._schema, [])
            return empty.__arrow_c_stream__(requested_schema)  # pyright: ignore[reportArgumentType]
        return self._stream.export(self._seen)

    def __arrow_c_schema__(self) -> object:
        if len(pa.schema(self._stream.schema)) == 0:  # pyright: ignore[reportArgumentType]
            return self._schema.__arrow_c_schema__()
        return self._stream.schema.__arrow_c_schema__()

    def close(self) -> None:
        self._stream.close()

    def __enter__(self) -> TopicBatchStreamer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class TopicDataStreamer(Generic[T]):
    def __init__(self, stream: _core.BatchStream, spec: OntologySpec, received: pa.Schema, schema: pa.Schema) -> None:
        self._stream = stream
        self._spec = spec
        self._received = received
        self._schema = schema
        self._view = spec.view
        self._closed = stream.is_closed
        self._ts: list[int] = []
        self._cols: Any = None
        self._i = 0
        self._n = 0
        self._seen = 0
        self._contended = False
        self._usage = Usage()

    def __iter__(self) -> TopicDataStreamer[T]:
        return self

    def __next__(self) -> Message[T]:
        self._ensure_open()
        i = self._i
        if i >= self._n:
            self._load()
            i = 0
        msg = Message(self._ts[i], self._view(self._cols, i), _spec=self._spec)
        self._i = i + 1
        return msg

    def next_timestamp(self) -> int | None:
        self._ensure_open()
        if self._i >= self._n:
            try:
                self._load()
            except StopIteration:
                return None
        return self._ts[self._i]

    def close(self) -> None:
        self._stream.close()
        self._drop()

    def __enter__(self) -> TopicDataStreamer[T]:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed():
            self.close()
            raise StreamClosedError("stream closed")

    def _drop(self) -> None:
        self._ts, self._cols, self._i, self._n = [], None, 0, 0

    def _load(self) -> None:
        seq = self._seen + 1
        loaded = _fetch(lambda s: self._stream.next_batch(s, self._contended), seq, self._build, self.close)
        if loaded is None:
            self._seen = seq
            self._drop()
            raise StopIteration
        ts, cols = loaded
        self._ts, self._cols, self._i, self._n, self._seen = ts, cols, 0, len(ts), seq

    def _build(self, raw: _core.RawBatch) -> tuple[list[int], Any]:
        batch, self._contended = _timed_import(raw, self._received)
        timestamps = batch.column("timestamp_ns")
        if timestamps.null_count:
            raise SchemaError("null in required field timestamp_ns")
        ts = timestamps.to_numpy().tolist()
        return ts, columns(fill(batch, self._schema), ts, self._usage)


@dataclass(frozen=True)
class _TopicReader:
    spec: OntologySpec
    received: pa.Schema
    schema: pa.Schema


class SequenceDataStreamer:
    def __init__(self, stream: _core.WindowStream, handlers: list[TopicHandler[Any]], readers: list[_TopicReader]) -> None:
        self._stream = stream
        self._handlers = handlers
        self._readers = readers
        self._specs = [r.spec for r in readers]
        self._views = [r.spec.view for r in readers]
        self._closed = stream.is_closed
        self._ts: list[list[int]] = [[] for _ in readers]
        self._cols: list[Any] = [None for _ in readers]
        self._rows = [0 for _ in readers]
        self._order: list[int] = []
        self._pos = 0
        self._seen = 0
        self._contended = False
        self._usages = [Usage() for _ in readers]

    @property
    def topics(self) -> list[TopicHandler[Any]]:
        return list(self._handlers)

    @property
    def msg_count(self) -> int:
        return self._stream.msg_count

    @property
    def timestamp_ns_min(self) -> int | None:
        return self._stream.timestamp_ns_min

    @property
    def timestamp_ns_max(self) -> int | None:
        return self._stream.timestamp_ns_max

    def __iter__(self) -> SequenceDataStreamer:
        return self

    def __next__(self) -> tuple[TopicHandler[Any], Message[Any]]:
        self._ensure_open()
        pos = self._pos
        if pos >= len(self._order):
            self._load()
            pos = 0
        k = self._order[pos]
        i = self._rows[k]
        msg = Message(self._ts[k][i], self._views[k](self._cols[k], i), _spec=self._specs[k])
        self._pos = pos + 1
        self._rows[k] = i + 1
        return self._handlers[k], msg

    def next_timestamp(self) -> int | None:
        self._ensure_open()
        if self._pos >= len(self._order):
            try:
                self._load()
            except StopIteration:
                return None
        k = self._order[self._pos]
        return self._ts[k][self._rows[k]]

    def close(self) -> None:
        self._stream.close()
        self._drop()

    def __enter__(self) -> SequenceDataStreamer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed():
            self.close()
            raise StreamClosedError("stream closed")

    def _drop(self) -> None:
        k = len(self._readers)
        self._ts, self._cols, self._rows = [[] for _ in range(k)], [None] * k, [0] * k
        self._order, self._pos = [], 0

    def _load(self) -> None:
        seq = self._seen + 1
        loaded = _fetch(lambda s: self._stream.next_window(s, self._contended), seq, self._build, self.close)
        if loaded is None:
            self._seen = seq
            self._drop()
            raise StopIteration
        updates, order = loaded
        for k, ts, cols in updates:
            self._ts[k], self._cols[k], self._rows[k] = ts, cols, 0
        self._order, self._pos, self._seen = order, 0, seq

    def _build(
        self, window: tuple[list[tuple[int, _core.RawBatch, list[int]]], list[int]]
    ) -> tuple[list[tuple[int, list[int], Any]], list[int]]:
        batches, order = window
        updates: list[tuple[int, list[int], Any]] = []
        contended = False
        for k, raw, ts in batches:
            reader = self._readers[k]
            batch, slow = _timed_import(raw, reader.received)
            contended = contended or slow
            updates.append((k, ts, columns(fill(batch, reader.schema), ts, self._usages[k])))
        self._contended = contended
        return updates, order


class Message(Generic[T]):
    __slots__ = ("_spec", "data", "timestamp_ns")

    timestamp_ns: int
    data: Any

    def __init__(self, timestamp_ns: int, data: Any, *, _spec: OntologySpec | None = None) -> None:
        if _spec is None:
            if not isinstance(data, Serializable):
                raise InvalidArgumentError(f"message data must be an ontology object, not {type(data).__name__}")
            if not is_int64(timestamp_ns):
                raise InvalidArgumentError(f"'timestamp_ns' must be an int64, got {timestamp_ns!r}")
            timestamp_ns = operator.index(timestamp_ns)
        self.timestamp_ns = timestamp_ns
        self.data = data
        self._spec = _spec

    def __repr__(self) -> str:
        return f"Message(timestamp_ns={self.timestamp_ns}, data={self.data!r})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Message):
            return self.timestamp_ns == other.timestamp_ns and self.get_data() == other.get_data()
        if isinstance(other, SdkMessage):
            return self.timestamp_ns == other.timestamp_ns and self.get_data() == other.data
        return NotImplemented

    @overload
    def get_data(self) -> T: ...
    @overload
    @deprecated(
        "Message.get_data(target_type) is deprecated and will be removed in a future release; "
        "use get_data() instead, and isinstance() to check its type",
        category=FutureWarning,
    )
    def get_data(self, target_type: type[S]) -> S | None: ...
    def get_data(self, target_type: type[Serializable] | None = None) -> Serializable | None:
        if target_type is not None:
            warnings.warn(
                "Message.get_data(target_type) is deprecated and will be removed in a future release; "
                "use get_data() instead, and isinstance() to check its type",
                FutureWarning,
                stacklevel=2,
            )
            if not issubclass(self.ontology_type(), target_type):
                return None
        if self._spec is None:
            return self.data
        return self._spec.build(self.data)

    def ontology_type(self) -> type[Serializable]:
        if self._spec is None:
            return type(self.data)
        return self._spec.ontology

    def ontology_tag(self) -> str:
        if self._spec is None:
            return getattr(self.data, "__ontology_tag__")
        return self._spec.tag
