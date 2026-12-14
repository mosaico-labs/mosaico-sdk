import argparse
import time

from _data import CAMERAS, HOST, IMAGES, PORT, sequence_name, sequence_topics
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--format", default="png", choices=IMAGES)
parser.add_argument("--frames", type=int, default=1_000)
parser.add_argument("--cameras", type=int, default=1, choices=range(1, CAMERAS + 1))
args = parser.parse_args()

SEQUENCE = sequence_name(args.format, args.frames)
TOPICS = list(sequence_topics(args.format))[: args.cameras]

with MosaicoClient.connect(HOST, PORT) as client:
    start, cpu = time.perf_counter(), time.process_time()
    rows = size = 0
    if args.cameras == 1:
        topic = client.topic_handler(SEQUENCE, TOPICS[0])
        for msg in topic.get_data_streamer():
            size += len(msg.data.data)
            rows += 1
        topic.close()
    else:
        sequence = client.sequence_handler(SEQUENCE)
        for _, msg in sequence.get_data_streamer(topics=TOPICS):
            size += len(msg.data.data)
            rows += 1
        sequence.close()
    label = f"read {args.format} {args.cameras} cameras"
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"{label} {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")
    print(f"{label} size: {size / 1e6:.1f} MB")

assert rows == args.frames * args.cameras
