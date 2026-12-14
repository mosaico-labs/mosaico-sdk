import argparse
import time

from _data import HOST, PORT, sequence_name, topic_name
from mosaicolabs import MosaicoClient
from mosaicolabs.ml import DataFrameExtractor

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--topics", default="imu,motion,ticks,battery")
args = parser.parse_args()

SEQUENCE = sequence_name("small", args.rows)
TOPICS = [topic_name(kind) for kind in args.topics.split(",")]

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    sequence = client.sequence_handler(SEQUENCE)
    for frame in DataFrameExtractor(sequence).to_pandas_chunks(topics=TOPICS):
        rows += len(frame)
    sequence.close()
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"extractor {len(TOPICS)} topics {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")
