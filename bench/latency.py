import argparse
import statistics
import time

from _data import HOST, PORT, sequence_name
from mosaicolabs import MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=100_000)
parser.add_argument("--repeat", type=int, default=100)
args = parser.parse_args()

SEQUENCE = sequence_name("small", args.rows)
TOPIC = "/imu"


def median_ms(action) -> float:
    times = []
    for _ in range(args.repeat):
        start = time.perf_counter()
        action()
        times.append(time.perf_counter() - start)
    return statistics.median(times) * 1000


with MosaicoClient.connect(HOST, PORT) as client:

    def connect():
        MosaicoClient.connect(HOST, PORT).close()

    def open_topic():
        client.clear_topic_handlers_cache()
        client.topic_handler(SEQUENCE, TOPIC).close()

    def first_message():
        client.clear_topic_handlers_cache()
        topic = client.topic_handler(SEQUENCE, TOPIC)
        next(iter(topic.get_data_streamer()))
        topic.close()

    print(f"latency connect: {median_ms(connect):.2f} ms")
    print(f"latency open topic: {median_ms(open_topic):.2f} ms")
    print(f"latency first message: {median_ms(first_message):.2f} ms")
