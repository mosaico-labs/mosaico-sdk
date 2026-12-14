import argparse
import time

from _data import HOST, ONTOLOGY, PORT, SMALL, START_NS, STEP_NS, pool
from mosaicolabs import Message, MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--topics", type=int, default=100)
parser.add_argument("--rows", type=int, default=10_000)
args = parser.parse_args()

SEQUENCE = "bench_write_topics"
TOPICS = {f"/{SMALL[i % len(SMALL)]}_{i:03d}": SMALL[i % len(SMALL)] for i in range(args.topics)}
pools = {kind: pool(kind) for kind in set(TOPICS.values())}

with MosaicoClient.connect(HOST, PORT) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)

    start, cpu = time.perf_counter(), time.process_time()
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        writers = [
            (seq_writer.topic_create(topic, metadata={}, ontology_type=ONTOLOGY[kind]), pools[kind])
            for topic, kind in TOPICS.items()
        ]
        for i in range(args.rows):
            timestamp_ns = START_NS + i * STEP_NS
            for writer, objects in writers:
                writer.push(Message(timestamp_ns=timestamp_ns, data=objects[i % len(objects)]))
    rows = args.topics * args.rows
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"write {args.topics} topics {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

    client.sequence_delete(SEQUENCE)
