import random
import string
import sys
from pathlib import Path

import mosaicolabs.bridges.ros.data_ontology  # noqa: F401
import numpy as np
import pyarrow as pa
from mosaicolabs import Serializable

import mosaico_rs as m
from mosaico_rs._schema import wire_schema

ROWS = 100_000
T0 = 1_700_000_000_000_000_000
STEP_NS = 1_000_000
R2B = ["r2b_galileo", "r2b_galileo2", "r2b_robotarm", "r2b_whitetunnel"]
KINDS = {
    "camera_info": "CameraInfo",
    "frame_transform": "FrameTransform",
    "robot_joint": "RobotJoint",
    "motion_state": "MotionState",
    "battery_state": "BatteryState",
}


def r2b_rows(client: m.MosaicoClient, tag: str) -> list[dict]:
    cls = Serializable._get_class_type(tag)
    rows = []
    for name in R2B:
        seq = client.sequence_handler(name)
        for topic in seq.topics:
            if seq._core.topic_handler(topic).ontology_tag != tag:
                continue
            for msg in seq.topic_handler(topic, ontology_type=cls).get_data_streamer():
                rows.append(msg.get_data().model_dump())
    return rows


def strings() -> list[dict]:
    rng = random.Random(2026_11_29)
    letters = string.ascii_letters + string.digits + " "
    return [{"data": "".join(rng.choices(letters, k=int(np.exp(rng.uniform(np.log(8), np.log(513))))))} for _ in range(ROWS)]


def save(folder: Path, kind: str, tag: str, rows: list[dict]) -> None:
    tiled = [{"timestamp_ns": T0 + i * STEP_NS, **rows[i % len(rows)]} for i in range(ROWS)]
    table = pa.Table.from_pylist(tiled, schema=wire_schema(Serializable._get_class_type(tag)))
    with pa.ipc.new_file(folder / f"{kind}.arrow", table.schema) as w:
        w.write_table(table)
    print(kind, len(rows), "source rows", table.num_rows, "rows", f"{table.nbytes / 2**20:.1f} MiB", flush=True)


def main() -> None:
    folder = Path(sys.argv[2] if len(sys.argv) > 2 else "target/bench-data")
    folder.mkdir(parents=True, exist_ok=True)
    with m.MosaicoClient.connect("localhost", int(sys.argv[1])) as client:
        for kind, tag in KINDS.items():
            save(folder, kind, tag, r2b_rows(client, tag))
    save(folder, "string", "String", strings())


if __name__ == "__main__":
    main()
