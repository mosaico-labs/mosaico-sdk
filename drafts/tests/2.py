import time

from encoder_ticks import EncoderTicks
from mosaico_rs import Message, MosaicoClient

ROWS = 10_000_000
SEQUENCE = "encoder_ticks_new"
TOPIC = "/encoder"
START_NS = 1_700_000_000_000_000_000

with MosaicoClient.connect("localhost", 6726) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)

    start, cpu = time.perf_counter(), time.process_time()
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        encoder_writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=EncoderTicks)
        for i in range(ROWS):
            t = START_NS + i * 1_000_000
            ticks = EncoderTicks(left_ticks=i, right_ticks=2 * i, encoder_timestamp=t)
            encoder_writer.push(Message(timestamp_ns=t, data=ticks))
    print(f"write {ROWS:,} rows: {time.perf_counter() - start:.1f} s, CPU {time.process_time() - cpu:.1f} s")

    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    left = 0
    for msg in client.topic_handler(SEQUENCE, TOPIC, ontology_type=EncoderTicks).get_data_streamer():
        ticks = msg.data
        rows += 1
        left += ticks.left_ticks
    print(f"read  {rows:,} rows: {time.perf_counter() - start:.1f} s, CPU {time.process_time() - cpu:.1f} s")

assert rows == ROWS and left == ROWS * (ROWS - 1) // 2
