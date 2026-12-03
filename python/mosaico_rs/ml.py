from __future__ import annotations

import logging
import math
from collections.abc import Generator, Sequence

import pandas as pd
import pyarrow as pa
from mosaicolabs import Serializable

from ._errors import InvalidArgumentError
from ._reader import SequenceHandler, TopicBatchStreamer, TopicHandler, detached
from ._schema import optional_int64

__all__ = ["DataFrameExtractor"]

_log = logging.getLogger("mosaicolabs.ml.data_frame_extractor")


class DataFrameExtractor:
    def __init__(self, sequence_handler: SequenceHandler, timestamp_column_name: str | None = None) -> None:
        self._sequence_handler = sequence_handler
        self._timestamp_column_name = timestamp_column_name or "timestamp_ns"

    def to_pandas_chunks(
        self,
        topics: Sequence[str] | None = None,
        window_sec: float = 5.0,
        timestamp_ns_start: int | None = None,
        timestamp_ns_end: int | None = None,
    ) -> Generator[pd.DataFrame, None, None]:
        seq = self._sequence_handler
        first, last = seq.timestamp_ns_min, seq.timestamp_ns_max
        if first is None or last is None:
            raise InvalidArgumentError(
                f"Unable to extract dataframe from the input sequence {seq.name}. "
                "The sequence might contain no data or could not derive 'min' and 'max' timestamps from topics"
            )
        window_ns = _window_ns(window_sec)
        start = optional_int64("timestamp_ns_start", timestamp_ns_start)
        end = optional_int64("timestamp_ns_end", timestamp_ns_end)
        if start is not None and end is not None and start >= end:
            raise InvalidArgumentError(
                f"invalid time range [{start}, {end}): timestamp_ns_start must be before timestamp_ns_end"
            )
        if start is not None:
            start = max(start, first)
        if end is not None and end > last:
            end = None
        handlers = self._handlers(topics)
        if not handlers or (start is not None and start > last) or (end is not None and end <= first):
            return
        streams = seq._core.get_batch_streamers([h._core for h in handlers], start, end)
        try:
            schemas = [pa.schema(s.schema) for s in streams]  # pyright: ignore[reportArgumentType]
            streamers = {
                h.name: TopicBatchStreamer(s, h._batch_schemas(schema)[0])
                for h, s, schema in zip(handlers, streams, schemas, strict=True)
                if len(schema) > 0
            }
            if not streamers:
                return
            tags = {h.name: h.ontology_tag for h in handlers}
            global_start = start if start is not None else first
            global_end = end if end is not None else last
            yield from self._windows(streamers, tags, window_sec, window_ns, global_start, global_end)
        finally:
            for stream in streams:
                stream.close()

    def _handlers(self, topics: Sequence[str] | None) -> list[TopicHandler[Serializable]]:
        if isinstance(topics, str):
            raise InvalidArgumentError(f"topics must be a list of names, not {topics!r}")
        seq = self._sequence_handler
        order = {name: i for i, name in enumerate(seq.topics)}
        handlers: dict[str, TopicHandler[Serializable]] = {}
        for topic in topics or seq.topics:
            handler = seq.topic_handler(topic, ontology_type=Serializable)
            handlers.setdefault(handler.name, handler)
        return sorted(handlers.values(), key=lambda h: order.get(h.name, len(order)))

    def _windows(
        self,
        streamers: dict[str, TopicBatchStreamer],
        tags: dict[str, str],
        window_sec: float,
        window_ns: int,
        global_start: int,
        global_end: int,
    ) -> Generator[pd.DataFrame, None, None]:
        ts = self._timestamp_column_name
        full_load = window_ns >= global_end - global_start
        if full_load:
            _log.warning(
                "Window size (%ss) is larger than sequence duration (%ss). "
                "The entire sequence will be loaded into RAM. Ensure sufficient memory is available.",
                window_sec,
                (global_end - global_start) / 1e9,
            )
        carry: dict[str, pd.DataFrame] = {name: pd.DataFrame() for name in streamers}
        window_start = global_start
        while True:
            window_end = window_start + window_ns
            last_window = full_load or window_end >= global_end
            parts: list[pd.DataFrame] = []
            for name, streamer in streamers.items():
                frame = carry[name]
                carry[name] = pd.DataFrame()
                while last_window or frame.empty or bool(frame[ts].max() < window_end):
                    batch = next(streamer, None)
                    if batch is None:
                        break
                    frame = pd.concat([frame, self._flatten_and_filter(batch, name, tags[name])], ignore_index=True)
                if not frame.empty:
                    if last_window:
                        parts.append(frame)
                    else:
                        mask = (frame[ts] >= window_start) & (frame[ts] < window_end)
                        parts.append(frame.loc[mask])
                        carry[name] = frame.loc[~mask]
            if parts:
                yield pd.concat(parts, axis=0, ignore_index=True).sort_values(ts, kind="stable")
            if last_window:
                break
            window_start = window_end

    def _flatten_and_filter(self, batch: pa.RecordBatch, topic_name: str, ontology_tag: str | None) -> pd.DataFrame:
        table = pa.Table.from_batches([batch])
        while any(pa.types.is_struct(f.type) for f in table.schema):
            table = table.flatten()
        df = detached(table).to_pandas()
        ts = self._timestamp_column_name
        df.columns = [
            c if c == ts else (f"{topic_name}.{ontology_tag}.{c}" if ontology_tag else f"{topic_name}.{c}")
            for c in df.columns
        ]
        return df


def _window_ns(window_sec: float) -> int:
    nanoseconds = window_sec * 1e9 if math.isfinite(window_sec) else math.nan
    if not nanoseconds >= 1:
        raise InvalidArgumentError(f"window_sec must be a finite number of at least 1e-9 seconds, got {window_sec!r}")
    return int(min(nanoseconds, 2.0**63))
