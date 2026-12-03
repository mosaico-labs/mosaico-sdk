import sys
import time
from collections import defaultdict

import mosaicolabs.bridges.ros.data_ontology  # noqa: F401
from mosaicolabs import Message, SessionLevelErrorPolicy

import mosaico_rs as m

R2B = ["r2b_galileo", "r2b_galileo2", "r2b_robotarm", "r2b_whitetunnel"]


def read(client: m.MosaicoClient, name: str):
    seq = client.sequence_handler(name)
    rows = defaultdict(list)
    handlers = {}
    for topic, msg in seq.get_data_streamer():
        handlers[topic.name] = topic
        rows[topic.name].append((msg.timestamp_ns, msg.get_data()))
    return seq, rows, handlers


def main() -> None:
    source_port, target_port = int(sys.argv[1]), int(sys.argv[2])
    with m.MosaicoClient.connect("localhost", source_port) as source, m.MosaicoClient.connect("localhost", target_port) as target:
        present = set(target.list_sequences())
        for name in R2B:
            if name in present:
                print(name, "exists", flush=True)
                continue
            started = time.perf_counter()
            seq, rows, handlers = read(source, name)
            with target.sequence_create(name, seq.user_metadata or {}, on_error=SessionLevelErrorPolicy.Delete) as out:
                for topic_name in seq.topics:
                    handler = handlers.get(topic_name) or seq.topic_handler(topic_name)
                    writer = out.topic_create(topic_name, handler.user_metadata or {}, handler.ontology_type)
                    for ts, data in rows.get(topic_name, []):
                        writer.push(Message(timestamp_ns=ts, data=data))
            copied = target.sequence_handler(name)
            same = all(
                source.topic_handler(name, t, ontology_type=handlers[t].ontology_type)
                .to_arrow()
                .equals(target.topic_handler(name, t, ontology_type=handlers[t].ontology_type).to_arrow())
                for t in handlers
            )
            total = sum(len(v) for v in rows.values())
            print(name, "copied", len(copied.topics), "topics", total, "rows", "equal" if same else "DIFFERENT", f"{time.perf_counter() - started:.1f} s", flush=True)


if __name__ == "__main__":
    main()
