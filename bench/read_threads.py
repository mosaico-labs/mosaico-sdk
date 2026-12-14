import argparse
import time
from concurrent.futures import ThreadPoolExecutor

from _data import HOST, PORT, USE, sequence_name, sequence_topics
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--threads", default="1,2,4,8")
args = parser.parse_args()

SEQUENCE = sequence_name("threads", args.rows)
TOPICS = list(sequence_topics("threads"))
use = USE["imu"]


def read(topic_name: str) -> int:
    rows = 0
    with MosaicoClient.connect(HOST, PORT) as client:
        topic = client.topic_handler(SEQUENCE, topic_name)
        for msg in topic.get_data_streamer():
            use(msg.data)
            rows += 1
        topic.close()
    return rows


for threads in [int(count) for count in args.threads.split(",")]:
    start, cpu = time.perf_counter(), time.process_time()
    with ThreadPoolExecutor(max_workers=threads) as executor:
        rows = sum(executor.map(read, TOPICS[:threads]))
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"read_threads {threads} threads {rows:,} rows: {wall:.3f} s, CPU {used:.3f} s")
    assert rows == threads * args.rows
