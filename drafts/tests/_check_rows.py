import mosaico_rs
import mosaicolabs
from mosaicolabs import IMU, Header, Quaternion, Time, Vector3d

ROWS = 10_000
TOPIC = "/imu"
START_NS = 1_700_000_000_000_000_000
SEQUENCES = {"imu_check_old": mosaicolabs, "imu_check_new": mosaico_rs}


def header(i: int, t: int) -> Header:
    return Header(timestamp=Time.from_nanoseconds(t), frame_id=f"frame_{i % 7}", sample_counter=i)


def extra(i: int, t: int) -> dict:
    return {"covariance": [i + k / 8 for k in range(9)], "covariance_type": i % 4, "header": header(i, t)}


def imu(i: int, t: int) -> IMU:
    if i % 2:
        return IMU(acceleration=Vector3d(x=float(i), y=0.0, z=0.0), angular_velocity=Vector3d(x=0.0, y=1.0, z=0.0))
    return IMU(
        header=header(i, t),
        acceleration=Vector3d(x=i / 3, y=-i / 7, z=9.81, **extra(i + 1, t + 1)),
        angular_velocity=Vector3d(x=i / 11, y=0.5, z=-0.5, **extra(i + 2, t + 2)),
        orientation=Quaternion(x=0.0, y=i / 13, z=0.0, w=1.0, **extra(i + 3, t + 3)),
    )


for sequence, sdk in SEQUENCES.items():
    with sdk.MosaicoClient.connect("localhost", 6726) as client:
        if client.sequence_exists(sequence):
            client.sequence_delete(sequence)
        with client.sequence_create(sequence, metadata={}) as seq_writer:
            imu_writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=IMU)
            for i in range(ROWS):
                t = START_NS + i * 1_000_000
                imu_writer.push(sdk.Message(timestamp_ns=t, data=imu(i, t)))

with mosaico_rs.MosaicoClient.connect("localhost", 6726) as client:
    old, new = (client.topic_handler(sequence, TOPIC, ontology_type=IMU).to_arrow() for sequence in SEQUENCES)

assert old.equals(new), f"{old.schema}\n!=\n{new.schema}"
print(f"IMU: same schema and same {ROWS:,} rows from both SDKs")
