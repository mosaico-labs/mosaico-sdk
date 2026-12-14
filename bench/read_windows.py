import argparse
import time

import numpy as np

from _data import HOST, PORT, SEED, SMALL, START_NS, STEP_NS, USE, sequence_name, topic_name
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--kind", default="imu", choices=SMALL)
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--windows", type=int, default=50)
parser.add_argument("--max-rows", type=int, default=10_000)
args = parser.parse_args()

SEQUENCE = sequence_name("small", args.rows)
TOPIC = topic_name(args.kind)
use = USE[args.kind]

rng = np.random.default_rng(SEED)
WINDOWS = []
for _ in range(args.windows):
    length = int(np.exp(rng.uniform(0.0, np.log(min(args.max_rows, args.rows)))))
    first = int(rng.integers(0, args.rows - length + 1))
    WINDOWS.append((first, first + length))

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    topic = client.topic_handler(SEQUENCE, TOPIC)
    for first, last in WINDOWS:
        first_ns, last_ns = START_NS + first * STEP_NS, START_NS + last * STEP_NS
        for msg in topic.get_data_streamer(start_timestamp_ns=first_ns, end_timestamp_ns=last_ns):
            use(msg.data)
            rows += 1
    topic.close()
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"read_windows {args.kind} {len(WINDOWS)} windows {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

assert rows == sum(last - first for first, last in WINDOWS)
