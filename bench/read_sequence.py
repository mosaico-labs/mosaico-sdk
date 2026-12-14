import argparse
import time

from _data import HOST, PORT, SMALL, USE, sequence_name, topic_name
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--topics", type=int, default=len(SMALL))
args = parser.parse_args()

SEQUENCE = sequence_name("small", args.rows)
TOPICS = [topic_name(kind) for kind in SMALL[: args.topics]]

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    sequence = client.sequence_handler(SEQUENCE)
    for topic, msg in sequence.get_data_streamer(topics=TOPICS):
        name = topic if isinstance(topic, str) else topic.name
        USE[name[1:]](msg.data)
        rows += 1
    sequence.close()
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"read_sequence {len(TOPICS)} topics {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

assert rows == args.rows * len(TOPICS)
