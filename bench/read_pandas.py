import argparse
import time

import pandas as pd

from _data import HOST, LISTS, NEW_SDK, PORT, SMALL, home, sequence_name, topic_name
from mosaicolabs import MosaicoClient
from mosaicolabs.ml import DataFrameExtractor

parser = argparse.ArgumentParser()
parser.add_argument("--kind", default="imu", choices=SMALL + LISTS)
parser.add_argument("--rows", type=int, default=100_000)
args = parser.parse_args()

SEQUENCE = sequence_name(home(args.kind), args.rows)
TOPIC = topic_name(args.kind)

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    if NEW_SDK:
        frame = client.topic_handler(SEQUENCE, TOPIC).to_pandas()
    else:
        sequence = client.sequence_handler(SEQUENCE)
        frame = pd.concat(DataFrameExtractor(sequence).to_pandas_chunks(topics=[TOPIC]))
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"read_pandas {args.kind} {len(frame):,} rows: {wall:.3f} s, CPU {used:.3f} s")
    print(f"read_pandas {args.kind} shape: {frame.shape[0]:,} x {frame.shape[1]}")

assert len(frame) == args.rows
