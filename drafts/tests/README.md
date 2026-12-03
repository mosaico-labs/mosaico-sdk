# Today's SDK and the new SDK, side by side

## Results

Time:

| | Today's SDK | New SDK | New vs today |
|---|---|---|---|
| `EncoderTicks`, write | 136.9 s | 14.3 s | 9.6× faster |
| `EncoderTicks`, read | 39.8 s | 3.5 s | 11.4× faster |
| `IMU`, write | 627.8 s | 42.2 s | 14.9× faster |
| `IMU`, read | 278.7 s | 3.9 s | 71.5× faster |

CPU time of the script's process, all its threads included:

| | Today's SDK | New SDK | New vs today |
|---|---|---|---|
| `EncoderTicks`, write | 136.8 s | 14.3 s | 9.6× less CPU |
| `EncoderTicks`, read | 40.0 s | 3.6 s | 11.1× less CPU |
| `IMU`, write | 626.4 s | 43.4 s | 14.4× less CPU |
| `IMU`, read | 287.4 s | 5.7 s | 50.4× less CPU |

The scripts take their CPU time from `time.process_time()`.

## Moving from today's SDK to the new one, in Python

### The three changes

`1.py` → `2.py` (same for `3.py` → `4.py`):

```diff
 from encoder_ticks import EncoderTicks
-from mosaicolabs import Message, MosaicoClient
+from mosaico_rs import Message, MosaicoClient
 ...
-    for msg in client.topic_handler(SEQUENCE, TOPIC).get_data_streamer():
-        ticks = msg.get_data(EncoderTicks)
+    for msg in client.topic_handler(SEQUENCE, TOPIC, ontology_type=EncoderTicks).get_data_streamer():
+        ticks = msg.data
```

1. Imports
   - from `mosaico_rs`: client, `Message`, handlers, writers, streamers, exceptions
   - from `mosaicolabs`, unchanged: ontology classes (user ones included), `Serializable`, `MosaicoField`, `MosaicoType`, enums
2. `topic_handler(..., ontology_type=Cls)`: required, on the client and on the sequence handler
   - wrong class: `OntologyMismatchError` when the topic is opened
   - any ontology: `ontology_type=Serializable`
3. `msg.data` is a view
   - the object: `msg.get_data()`, for `isinstance`, `==`, `model_dump()`, `to_pillow()`

### Other calls to change

| Today's SDK | New SDK |
|---|---|
| `if client.sequence_handler(name) is None:` | `except SequenceNotFoundError:` |
| `if client.topic_handler(seq, topic) is None:` | `except TopicNotFoundError:` |
| `if seq.topic_create(...) is None:` | `except AlreadyExistsError:` (other errors go to the `with` block) |
| `seq.get_topic_handler(topic)` | `seq.topic_handler(topic, ontology_type=...)` |
| `writer.get_topic_writer(topic)` | `writer.topic_writer(topic)` (raises `TopicNotFoundError`) |
| `writer.session_status` | `writer.status` |
| `for name, msg in seq.get_data_streamer():` | `for topic, msg in seq.get_data_streamer():` (name: `topic.name`) |
| `if seq.reload():` | `seq.reload()` (raises `SequenceNotFoundError` if the sequence is gone) |
| `msg.model_dump()` | `msg.get_data().model_dump()` (`Message` is not pydantic) |
| `except pyarrow.flight.FlightError:` | `except MosaicoError:` or a subclass |
| `from mosaicolabs.ml import DataFrameExtractor` | `from mosaico_rs.ml import DataFrameExtractor` |

No error, wrong result:

- `topic == "/imu"` in a sequence read: always false → `topic.name == "/imu"`
- `if seq.reload():` always false: `reload()` returns `None`
- `isinstance(msg.data, IMU)`, `msg.data == other`: false → `msg.get_data()`

### Behaves differently

Reading

- finalized topic with no data: empty stream (today: raises)
- batch with no rows: skipped (today: ends the stream)
- several streams on one handler: all stay open (today: a new one closes the previous)
- sequence read: same timestamp in `topics=` order, `seq.topics` sorted by name, topics fixed at open or `reload()` (today: asked at every read)
- handlers not cached, `clear_*_handlers_cache()` does nothing

Writing

- `metadata=None` accepted
- sequence names and metadata keys checked before the request: `InvalidArgumentError`
- existing sequence: `AlreadyExistsError`
- `topic_create(..., ontology_type=Unmodeled)`: raises (today: topic with timestamps only)
- topic names normalized (`imu` → `/imu`), lookups take both

Errors and client

- every error is a `MosaicoError`; some are also built-in types: `ConnectError` → `ConnectionError`, `InvalidArgumentError` and `TopicNotFoundError` → `ValueError`, `PermissionDeniedError` → `PermissionError`, `QueryTimeoutError` → `TimeoutError`
- wrong API key: `PermissionDeniedError` at `connect()` (today: `ConnectionError` after the timeout)
- deleting a missing sequence: `SequenceNotFoundError` (today: pyarrow `KeyError`)
- time range with start ≥ end: `InvalidArgumentError` before the request
- `close()` closes every handler and stream; Ctrl+C stops a waiting call

Queries

- `query()` never returns `None`; results sorted by name
- query checked before sending: `InvalidArgumentError` (a `ValueError`) or `TypeError`
- strict `gt`/`lt` on timestamps, sequence and topic names with or without `/`: rewritten so that mosaicod returns what they describe (results differ from today's)

Other

- `DataFrameExtractor`: same arguments and columns, topics in name order, invalid `window_sec` or range → `InvalidArgumentError`
- `image_from_linear_pixels`: same pixels, different PNG bytes

### New, optional

- topic handler: `get_batch_streamer()` (Arrow batches, also for DuckDB and Polars), `to_arrow()`, `to_pandas()`, `msg_count`, `completed_timestamp`, `ontology_type`
- topic writer: `push_stream()`, `flush()`, `set_flush_policy()`, `finalize()` (today's `_finalize`, kept as alias)
- `connect()`: `compression="lz4"` or `"zstd"`, `read_window_size`, `max_streams_per_connection`
- `timeout=` on `query()`, `clusterize`, `clusterize_all`, `intersect`
- PNG: `encode_png`, `decode_png` and their batch forms

### Same as today

- ontology classes, user ones included
- `connect`, `from_env`, `sequence_create`, `topic_create`, `push`, `push_batch`, `get_data_streamer`: same arguments
- `with` blocks and their error policies
- query builders and `.Q` (`query()` takes today's builders too)
- `push()` also takes today's `Message`
- logging: `setup_sdk_logging`
