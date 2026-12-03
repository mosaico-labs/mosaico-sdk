import time

from mosaico_rs import Message, MosaicoClient
from mosaicolabs import IMU, Header, Quaternion, Time, Vector3d

ROWS = 10_000_000
SEQUENCE = "imu_new"
TOPIC = "/imu"
START_NS = 1_700_000_000_000_000_000
COVARIANCE = [0.01, 0.0, 0.0, 0.0, 0.01, 0.0, 0.0, 0.0, 0.01]

with MosaicoClient.connect("localhost", 6726) as client:
    if client.sequence_exists(SEQUENCE):
        client.sequence_delete(SEQUENCE)

    start, cpu = time.perf_counter(), time.process_time()
    with client.sequence_create(SEQUENCE, metadata={}) as seq_writer:
        imu_writer = seq_writer.topic_create(TOPIC, metadata={}, ontology_type=IMU)
        for i in range(ROWS):
            t = START_NS + i * 1_000_000
            imu = IMU(
                header=Header(timestamp=Time.from_nanoseconds(t), frame_id="imu_link"),
                acceleration=Vector3d(x=float(i), y=0.1, z=9.81, covariance=COVARIANCE),
                angular_velocity=Vector3d(x=0.01, y=0.02, z=0.03, covariance=COVARIANCE),
                orientation=Quaternion(x=0.0, y=0.0, z=0.0, w=1.0, covariance=COVARIANCE),
            )
            imu_writer.push(Message(timestamp_ns=t, data=imu))
    print(f"write {ROWS:,} rows: {time.perf_counter() - start:.1f} s, CPU {time.process_time() - cpu:.1f} s")

    start, cpu = time.perf_counter(), time.process_time()
    rows = 0
    acc_x = 0.0
    for msg in client.topic_handler(SEQUENCE, TOPIC, ontology_type=IMU).get_data_streamer():
        imu = msg.data
        rows += 1
        acc_x += imu.acceleration.x
    print(f"read  {rows:,} rows: {time.perf_counter() - start:.1f} s, CPU {time.process_time() - cpu:.1f} s")

assert rows == ROWS and acc_x == ROWS * (ROWS - 1) // 2
