import argparse
import time

import numpy as np
import pyarrow as pa

from _data import HOST, ONTOLOGY, PORT, SMALL, START_NS, STEP_NS, table
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--kind", default="imu", choices=SMALL)
parser.add_argument("--rows", type=int, default=100_000)
args = parser.parse_args()

SEQUENCE = f"bench_write_batch_{args.kind}"
TOPIC = f"/{args.kind}"
samples = table(args.kind)
data = samples.take(pa.array(np.arange(args.rows) % samples.num_rows)).combine_chunks()
timestamps = pa.array(START_NS + np.arange(args.rows, dtype=np.int64) * STEP_NS, type=pa.int64())

with MosaicoClient.connect(HOST, PORT) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)
    batch_rows = max(1, args.rows * client.max_batch_size_bytes // (2 * data.nbytes))
    batches = data.to_batches(max_chunksize=batch_rows)

    start, cpu = time.perf_counter(), time.process_time()
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=ONTOLOGY[args.kind])
        offset = 0
        for batch in batches:
            writer.push_batch(timestamp_ns=timestamps.slice(offset, batch.num_rows), data=batch)
            offset += batch.num_rows
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"write_batch {args.kind} {args.rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

    client.sequence_delete(SEQUENCE)
