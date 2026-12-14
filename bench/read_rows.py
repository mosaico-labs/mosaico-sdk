import argparse
import time

from _data import HOST, LISTS, NEW_SDK, ONTOLOGY, PORT, SMALL, USE, home, sequence_name, topic_name
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--kind", default="imu", choices=SMALL + LISTS)
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--mode", default="view", choices=("view", "object"))
args = parser.parse_args()

SEQUENCE = sequence_name(home(args.kind), args.rows)
TOPIC = topic_name(args.kind)
use = USE[args.kind]

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    topic = client.topic_handler(SEQUENCE, TOPIC)
    for msg in topic.get_data_streamer():
        if args.mode == "view":
            use(msg.data)
        elif NEW_SDK:
            use(msg.get_data())
        else:
            use(msg.get_data(ONTOLOGY[args.kind]))
        rows += 1
    topic.close()
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"read {args.kind} {args.mode} {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")

assert rows == args.rows
