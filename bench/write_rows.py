import argparse
import time

from _data import HOST, LISTS, ONTOLOGY, PORT, SMALL, START_NS, STEP_NS, pool
from mosaicolabs import Message, MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--kind", default="imu", choices=SMALL + LISTS)
parser.add_argument("--rows", type=int, default=100_000)
args = parser.parse_args()

SEQUENCE = f"bench_write_{args.kind}"
TOPIC = f"/{args.kind}"
objects = pool(args.kind)

with MosaicoClient.connect(HOST, PORT) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)

    start, cpu = time.perf_counter(), time.process_time()
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=ONTOLOGY[args.kind])
        for i in range(args.rows):
            writer.push(Message(timestamp_ns=START_NS + i * STEP_NS, data=objects[i % len(objects)]))
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"write {args.kind} {args.rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

    client.sequence_delete(SEQUENCE)
