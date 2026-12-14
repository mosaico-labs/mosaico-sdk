import argparse
import time

from _data import HOST, IMAGES, ONTOLOGY, PORT, START_NS, STEP_NS, png_image, pool, raw_frames
from mosaicolabs import Message, MosaicoClient

parser = argparse.ArgumentParser()
parser.add_argument("--format", default="png", choices=IMAGES)
parser.add_argument("--frames", type=int, default=1_000)
args = parser.parse_args()

SEQUENCE = f"bench_write_{args.format}"
TOPIC = "/camera_0"
frames = raw_frames() if args.format == "png" else pool(args.format)

with MosaicoClient.connect(HOST, PORT) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)

    start, cpu = time.perf_counter(), time.process_time()
    size = 0
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=ONTOLOGY[args.format])
        for i in range(args.frames):
            image = png_image(frames[i % len(frames)]) if args.format == "png" else frames[i % len(frames)]
            size += len(image.data)
            writer.push(Message(timestamp_ns=START_NS + i * STEP_NS, data=image))
    wall, used = time.perf_counter() - start, time.process_time() - cpu
    print(f"write {args.format} {args.frames:,} rows: {wall:.3f} s, CPU {used:.3f} s")
    print(f"write {args.format} size: {size / 1e6:.1f} MB")

    client.sequence_delete(SEQUENCE)
