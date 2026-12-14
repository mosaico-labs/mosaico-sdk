import argparse
import time

from _data import DATA_VERSION, HOST, ONTOLOGY, PORT, START_NS, STEP_NS, pool, sequence_name, sequence_topics
from mosaicolabs import Message, MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--what", default="small,threads,laser,lidar,png,jpeg")
parser.add_argument("--rows", default="100000")
parser.add_argument("--laser-rows", type=int, default=10_000)
parser.add_argument("--lidar-rows", type=int, default=1_000)
parser.add_argument("--frames", type=int, default=1_000)
args = parser.parse_args()

pools = {}


def sizes(what: str) -> list:
    if what in ("small", "threads"):
        return [int(rows) for rows in args.rows.split(",")]
    return [{"laser": args.laser_rows, "lidar": args.lidar_rows}.get(what, args.frames)]


def seed(client: MosaicoClient, what: str, rows: int) -> None:
    name = sequence_name(what, rows)
    topics = sequence_topics(what)
    metadata = {"bench": "drafts", "rows": rows, "data_version": DATA_VERSION}
    if client.sequence_exists(name):
        sequence = client.sequence_handler(name)
        if sequence is not None and sequence.user_metadata == metadata and sorted(sequence.topics) == sorted(topics):
            print(f"{name}: already written")
            return
        client.sequence_delete(name)
    for kind in topics.values():
        if kind not in pools:
            pools[kind] = pool(kind)
    start = time.perf_counter()
    with client.sequence_create(name, metadata=metadata) as seq_writer:
        writers = [
            (seq_writer.topic_create(topic, metadata={}, ontology_type=ONTOLOGY[kind]), pools[kind])
            for topic, kind in topics.items()
        ]
        for index in range(rows):
            timestamp_ns = START_NS + index * STEP_NS
            for offset, (writer, objects) in enumerate(writers):
                writer.push(Message(timestamp_ns=timestamp_ns, data=objects[(index + 7 * offset) % len(objects)]))
    print(f"{name}: {len(topics)} topics x {rows:,} rows written in {time.perf_counter() - start:.0f} s")


with MosaicoClient.connect(HOST, PORT) as client:
    for what in args.what.split(","):
        for rows in sizes(what):
            seed(client, what, rows)
